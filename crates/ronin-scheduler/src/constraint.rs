//! Constraint operators (public `constraint` block docs).
//!
//! The left target names a node value (see [`crate::interp`]), the right
//! one the value to compare with. Operators: `=` (the default), `!=`,
//! `>`, `>=`, `<`, `<=`, `regexp`, `set_contains` / `set_contains_all`,
//! `set_contains_any`, `version` and `semver` (see [`crate::version`]),
//! `is_set` and `is_not_set`. Ordering is numeric when
//! both sides are integers or both are floats, lexical otherwise. Sets are
//! comma-separated; items are trimmed. Values with units (`2 GiB`,
//! `1500 MHz`) compare within their base unit (see [`crate::units`]);
//! across base units they never match. A `regexp` reads as Go's does, with a
//! filter's budget for the time to compile it ([`filter::compile`]) and up to
//! 10 MiB compiled; one over either matches nothing.
//!
//! A node without the left value matches only `!=` and `is_not_set` (the
//! docs: "The default behavior for `!=` is to include nodes that don't
//! have that attribute set"). A right value naming a missing variable
//! fails. Unknown operators fail. `distinct_hosts` and
//! `distinct_property` depend on other allocations and are checked
//! elsewhere; they pass here.

use std::cmp::Ordering;
use std::collections::HashMap;

use regex::bytes::Regex;
use ronin_structs::{Constraint, Job, Node, filter};

use crate::filters::in_datacenters;
use crate::interp::resolve;
use crate::steps::{Steps, TEXT};
use crate::units::quantity;
use crate::version::VersionReq;

/// The compiled size limits that a pattern is tried with, in KiB, since the
/// crate `regex` does not tell the size: a search takes time in proportion to
/// it. The last one is the limit: the default of the crate, not the 256 KiB of
/// a filter's. A pattern of a stored job over it matches no node any more,
/// which stops the allocations of a system job.
const REGEX_KIB: [usize; 6] = [1, 8, 64, 512, 4096, 10 << 10];
/// The steps to try to compile a pattern, for each of its bytes and for each
/// KiB of the limit.
const COMPILE_BYTE: usize = 60;
const COMPILE_KIB: usize = 25;
/// Of the product of the lengths of a version and its requirement, or of two
/// sets, what is one step.
const VERSION_PRODUCT: usize = 768;
/// Bytes that are parsed in one step, of a version and of a requirement.
const VERSION_BYTES: usize = 16;
const REQUIREMENT_BYTES: usize = 6;
const SET_PRODUCT: usize = 40;

/// The most compiled patterns that a [`Matcher`] keeps, so that they take at
/// most 1 GiB (request limits plan, Q2), and the most version requirements.
const MAX_PATTERNS: usize = 100;

/// A compiled pattern and the limit in KiB that it fits; `None` when it does
/// not compile.
type Compiled = Option<(Regex, usize)>;

/// Checks constraints against nodes, compiling each pattern once, but those
/// behind the first [`MAX_PATTERNS`] at each use. One matcher serves all of a
/// delivery, and counts its [`Steps`]: once they are spent nothing matches.
#[derive(Debug, Default)]
pub struct Matcher {
    /// The work so far.
    pub steps: Steps,
    /// Pattern → compiled regex, at most [`MAX_PATTERNS`].
    patterns: HashMap<String, Compiled>,
    /// (`semver`?, requirement) → parsed requirement (`None` when it does
    /// not parse), at most [`MAX_PATTERNS`].
    versions: HashMap<(bool, String), Option<VersionReq>>,
    /// The `Datacenters` of the job at hand.
    patterns_of_datacenters: Vec<String>,
    /// Datacenter → whether one of them matches it.
    datacenters: HashMap<String, bool>,
}

impl Matcher {
    /// Whether `node` (in `region`) satisfies `c`.
    pub fn matches(&mut self, c: &Constraint, node: &Node, region: &str) -> bool {
        let targets = c.l_target.len() + c.r_target.len();
        if !self.steps.charge(targets / TEXT) {
            return false;
        }
        let left = resolve(&c.l_target, node, region);
        let right = resolve(&c.r_target, node, region);
        self.compare(&c.operand, left.as_deref(), right.as_deref())
    }

    /// Whether `left <op> right` holds, for values already resolved
    /// (`None`: the variable is missing). See the module docs.
    pub fn compare(&mut self, op: &str, left: Option<&str>, right: Option<&str>) -> bool {
        let bytes = [left, right]
            .iter()
            .flatten()
            .map(|v| v.len())
            .sum::<usize>();
        if !self.steps.charge(1 + bytes / TEXT) {
            return false;
        }
        match op {
            "distinct_hosts" | "distinct_property" => return true,
            "is_set" => return left.is_some(),
            "is_not_set" => return left.is_none(),
            _ => {}
        }
        let Some(left) = left else {
            return op == "!=";
        };
        let Some(right) = right else {
            return false;
        };
        // Quantities with units compare within their base unit.
        if let (Some((l, lb)), Some((r, rb))) = (quantity(left), quantity(right))
            && matches!(op, "" | "=" | "!=" | ">" | ">=" | "<" | "<=")
        {
            return lb == rb
                && l.partial_cmp(&r).is_some_and(|o| match op {
                    "" | "=" => o.is_eq(),
                    "!=" => o.is_ne(),
                    ">" => o.is_gt(),
                    ">=" => o.is_ge(),
                    "<" => o.is_lt(),
                    _ => o.is_le(),
                });
        }
        // Each clause can read the whole version, each item the whole set.
        let product = left.len().saturating_mul(right.len());
        let steps = match op {
            "version" => product / VERSION_PRODUCT + left.len() / VERSION_BYTES,
            "semver" => left.len() / VERSION_BYTES,
            "set_contains" | "set_contains_all" | "set_contains_any" => product / SET_PRODUCT,
            _ => 0,
        };
        if !self.steps.charge(steps) {
            return false;
        }
        match op {
            "" | "=" => left == right,
            "!=" => left != right,
            ">" => order(left, right).is_gt(),
            ">=" => order(left, right).is_ge(),
            "<" => order(left, right).is_lt(),
            "<=" => order(left, right).is_le(),
            "regexp" => self.is_match(right, left),
            "version" => self.version(false, right, left),
            "semver" => self.version(true, right, left),
            "set_contains" | "set_contains_all" => {
                let have = items(left);
                items(right).all(|want| have.clone().any(|h| h == want))
            }
            "set_contains_any" => {
                let have = items(left);
                items(right).any(|want| have.clone().any(|h| h == want))
            }
            _ => false,
        }
    }

    /// Whether `datacenter` is one of `job`'s ([`in_datacenters`]). It is
    /// matched once, until a job with other patterns comes ([`Self::of_job`]).
    pub(crate) fn in_datacenters(&mut self, datacenter: &str) -> bool {
        if let Some(known) = self.datacenters.get(datacenter) {
            return *known;
        }
        let patterns = &self.patterns_of_datacenters;
        let matches = in_datacenters(patterns, datacenter, &mut self.steps);
        self.datacenters.insert(datacenter.to_owned(), matches);
        matches
    }

    /// Goes on with `job`.
    pub(crate) fn of_job(&mut self, job: &Job) {
        let patterns = job.datacenters.as_deref().unwrap_or(&[]);
        if self.patterns_of_datacenters != patterns {
            self.patterns_of_datacenters = patterns.to_vec();
            self.datacenters.clear();
        }
    }

    /// The number of compiled patterns that are kept.
    #[must_use]
    pub fn cached_patterns(&self) -> usize {
        self.patterns.len()
    }

    /// The number of version requirements that are kept.
    #[must_use]
    pub fn cached_versions(&self) -> usize {
        self.versions.len()
    }

    fn version(&mut self, semver: bool, req: &str, version: &str) -> bool {
        let key = (semver, req.to_owned());
        if let Some(req) = self.versions.get(&key) {
            return req.as_ref().is_some_and(|req| req.matches(version));
        }
        if !self.steps.charge(req.len() / REQUIREMENT_BYTES) {
            return false;
        }
        let req = if semver {
            VersionReq::parse_semver(req)
        } else {
            VersionReq::parse_version(req)
        };
        let matches = req.as_ref().is_some_and(|req| req.matches(version));
        if self.versions.len() < MAX_PATTERNS {
            self.versions.insert(key, req);
        }
        matches
    }

    fn is_match(&mut self, pattern: &str, text: &str) -> bool {
        if let Some(compiled) = self.patterns.get(pattern) {
            return search(&mut self.steps, compiled, text);
        }
        let compiled = compile(&mut self.steps, pattern);
        let found = search(&mut self.steps, &compiled, text);
        if self.patterns.len() < MAX_PATTERNS {
            self.patterns.insert(pattern.to_owned(), compiled);
        }
        found
    }
}

/// Compiles `pattern` with the first limit that it fits.
fn compile(steps: &mut Steps, pattern: &str) -> Compiled {
    for kib in REGEX_KIB {
        let work = pattern.len().saturating_mul(COMPILE_BYTE);
        if !steps.charge(work.saturating_add(kib * COMPILE_KIB)) {
            return None;
        }
        if let Ok(re) = filter::compile(pattern, kib << 10) {
            return Some((re, kib));
        }
    }
    None
}

/// Whether `text` has a match: at worst each byte takes time in proportion to
/// the size of the pattern.
fn search(steps: &mut Steps, compiled: &Compiled, text: &str) -> bool {
    compiled.as_ref().is_some_and(|(re, kib)| {
        steps.charge(text.len().saturating_mul(*kib)) && re.is_match(text.as_bytes())
    })
}

/// The key of a constraint in `AllocMetric.ConstraintFiltered`.
#[must_use]
pub fn constraint_key(c: &Constraint) -> String {
    format!("{} {} {}", c.l_target, c.operand, c.r_target)
}

/// Numeric when both are integers or both floats, lexical otherwise.
fn order(left: &str, right: &str) -> Ordering {
    if let (Ok(l), Ok(r)) = (left.parse::<i64>(), right.parse::<i64>()) {
        return l.cmp(&r);
    }
    if let (Ok(l), Ok(r)) = (left.parse::<f64>(), right.parse::<f64>())
        && let Some(o) = l.partial_cmp(&r)
    {
        return o;
    }
    left.cmp(right)
}

fn items(list: &str) -> impl Iterator<Item = &str> + Clone {
    list.split(',').map(str::trim)
}
