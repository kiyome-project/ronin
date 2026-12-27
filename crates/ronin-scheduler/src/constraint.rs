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
use ronin_structs::{Constraint, Node, filter};

use crate::interp::resolve;
use crate::units::quantity;
use crate::version::VersionReq;

/// The compiled size limit of a pattern, in bytes: the default of the crate
/// `regex`, not the 256 KiB of a filter's. A pattern of a stored job over it
/// matches no node any more, which stops the allocations of a system job.
const REGEX_SIZE: usize = 10 << 20;

/// The most compiled patterns that a [`Matcher`] keeps, so that they take at
/// most 1 GiB (request limits plan, Q2). A placement has two matchers, so 2 GiB.
const MAX_PATTERNS: usize = 100;

/// Checks constraints against nodes, compiling each pattern once, but those
/// behind the first [`MAX_PATTERNS`] at each use.
#[derive(Debug, Default)]
pub struct Matcher {
    /// Pattern → compiled regex (`None` when it does not compile), at most
    /// [`MAX_PATTERNS`].
    patterns: HashMap<String, Option<Regex>>,
    /// (`semver`?, requirement) → parsed requirement (`None` when it does
    /// not parse).
    versions: HashMap<(bool, String), Option<VersionReq>>,
}

impl Matcher {
    /// Whether `node` (in `region`) satisfies `c`.
    pub fn matches(&mut self, c: &Constraint, node: &Node, region: &str) -> bool {
        let left = resolve(&c.l_target, node, region);
        let right = resolve(&c.r_target, node, region);
        self.compare(&c.operand, left.as_deref(), right.as_deref())
    }

    /// Whether `left <op> right` holds, for values already resolved
    /// (`None`: the variable is missing). See the module docs.
    pub fn compare(&mut self, op: &str, left: Option<&str>, right: Option<&str>) -> bool {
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
        match op {
            "" | "=" => left == right,
            "!=" => left != right,
            ">" => order(left, right).is_gt(),
            ">=" => order(left, right).is_ge(),
            "<" => order(left, right).is_lt(),
            "<=" => order(left, right).is_le(),
            "regexp" => self.is_match(right, left),
            "version" => self
                .version(false, right)
                .is_some_and(|req| req.matches(left)),
            "semver" => self
                .version(true, right)
                .is_some_and(|req| req.matches(left)),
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

    /// The number of compiled patterns that are kept.
    #[must_use]
    pub fn cached_patterns(&self) -> usize {
        self.patterns.len()
    }

    /// The number of distinct version requirements parsed so far.
    #[must_use]
    pub fn cached_versions(&self) -> usize {
        self.versions.len()
    }

    fn version(&mut self, semver: bool, req: &str) -> Option<&VersionReq> {
        self.versions
            .entry((semver, req.to_owned()))
            .or_insert_with(|| {
                if semver {
                    VersionReq::parse_semver(req)
                } else {
                    VersionReq::parse_version(req)
                }
            })
            .as_ref()
    }

    fn is_match(&mut self, pattern: &str, text: &str) -> bool {
        let matches =
            |re: &Option<Regex>| re.as_ref().is_some_and(|re| re.is_match(text.as_bytes()));
        if let Some(re) = self.patterns.get(pattern) {
            return matches(re);
        }
        let re = filter::compile(pattern, REGEX_SIZE).ok();
        let found = matches(&re);
        if self.patterns.len() < MAX_PATTERNS {
            self.patterns.insert(pattern.to_owned(), re);
        }
        found
    }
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
