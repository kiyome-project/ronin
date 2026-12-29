//! Constraint operators (public `constraint` block docs).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only

use indexmap::IndexMap;
use ronin_scheduler::constraint::{Matcher, constraint_key};
use ronin_structs::{Constraint, Node};

fn node(attrs: &[(&str, &str)]) -> Node {
    Node {
        id: "n1".into(),
        attributes: Some(
            attrs
                .iter()
                .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
                .collect::<IndexMap<_, _>>(),
        ),
        ..Default::default()
    }
}

fn c(l: &str, op: &str, r: &str) -> Constraint {
    Constraint {
        l_target: l.into(),
        operand: op.into(),
        r_target: r.into(),
    }
}

/// Whether `${attr.x} <op> <value>` holds on a node whose `x` is `attr`.
fn holds(attr: &str, op: &str, value: &str) -> bool {
    Matcher::default().matches(&c("${attr.x}", op, value), &node(&[("x", attr)]), "global")
}

// req: SCH-002 (constraint operators)
#[test]
fn equality_and_default_operator() {
    assert!(holds("linux", "=", "linux"));
    assert!(holds("linux", "", "linux"));
    assert!(!holds("linux", "=", "windows"));
    assert!(holds("linux", "!=", "windows"));
    assert!(!holds("linux", "!=", "linux"));
}

// req: SCH-002 (constraint operators)
#[test]
fn ordering_is_numeric_for_numbers_and_lexical_otherwise() {
    assert!(holds("10", ">", "9"));
    assert!(!holds("9", ">", "10"));
    assert!(holds("b", ">", "a10"));
    assert!(holds("1.5", "<", "10"));
    assert!(holds("2", ">=", "2"));
    assert!(holds("2", "<=", "2"));
    assert!(!holds("3", "<=", "2"));
    assert!(holds("-1", "<", "0"));
    // Mixed: lexical.
    assert!(holds("10", "<", "9a"));
}

// req: SCH-002 (constraint operators)
#[test]
fn regexp_matches_and_invalid_patterns_fail() {
    let mut m = Matcher::default();
    let n = node(&[("x", "linux")]);
    assert!(m.matches(&c("${attr.x}", "regexp", "^linux$"), &n, "global"));
    assert!(m.matches(&c("${attr.x}", "regexp", "^linux$"), &n, "global"));
    assert_eq!(m.cached_patterns(), 1);
    assert!(!m.matches(&c("${attr.x}", "regexp", "^win"), &n, "global"));
    assert!(!m.matches(&c("${attr.x}", "regexp", "("), &n, "global"));
    assert!(!m.matches(&c("${attr.x}", "regexp", "("), &n, "global"));
    assert_eq!(m.cached_patterns(), 3);
}

// req: SCH-002, ARC-6 (request limits plan, Task 2: at most 100 compiled
// patterns are kept, whether they stand in the job or come from a node; one
// more is still read right, each time)
#[test]
fn at_most_100_patterns_are_kept() {
    let mut m = Matcher::default();
    for _ in 0..2 {
        for i in 0..150 {
            let text = format!("v{i}");
            let pattern = format!("^v{i}$");
            let n = node(&[("x", &text), ("p", &pattern)]);
            assert!(m.matches(&c("${attr.x}", "regexp", &pattern), &n, "global"));
            assert!(m.matches(&c("${attr.x}", "regexp", "${attr.p}"), &n, "global"));
            assert!(!m.matches(&c("w", "regexp", &pattern), &n, "global"));
            assert!(m.cached_patterns() <= 100, "{i}");
        }
    }
    assert_eq!(m.cached_patterns(), 100);
}

// req: SCH-002, ARC-6 (request limits, Task 6: a pattern reads as Go's
// `regexp` does, as in a filter; one that a filter has no room for still
// matches, and one that would take long to compile matches nothing)
#[test]
fn a_regexp_is_read_as_in_a_filter() {
    assert!(holds("7", "regexp", r"^\d$"));
    assert!(!holds("\u{663}", "regexp", r"^\d$"), "an Arabic digit");
    assert!(holds("A", "regexp", r"^\101$"));
    // More than the 256 KiB of a filter's: a stored job may have it.
    assert!(holds("abcdefgh", "regexp", &r"\pL".repeat(8)));
    assert!(holds("a", "regexp", "(?:a{100}){0,1000}"));
    let begun = std::time::Instant::now();
    assert!(!holds(
        "a".repeat(17).as_str(),
        "regexp",
        &r"\pL".repeat(17)
    ));
    assert!(!holds("a", "regexp", &r"\pL*".repeat(8500)));
    // Short, but more than 10 MiB compiled.
    assert!(!holds("a", "regexp", "(?:a{1000}){0,1000}"));
    assert!(begun.elapsed() < std::time::Duration::from_secs(5));
}

// req: SCH-002 (constraint operators)
#[test]
fn sets_contain_all_or_any() {
    assert!(holds("a,b,c", "set_contains", "a, c"));
    assert!(holds("a, b ,c", "set_contains_all", "c,a"));
    assert!(!holds("a,b,c", "set_contains", "a,x"));
    assert!(holds("a,b,c", "set_contains_any", "a,x"));
    assert!(!holds("a,b,c", "set_contains_any", "x,y"));
}

// req: SCH-002 (constraint operators)
#[test]
fn is_set_and_is_not_set() {
    let mut m = Matcher::default();
    let n = node(&[("x", "1")]);
    assert!(m.matches(&c("${attr.x}", "is_set", ""), &n, "global"));
    assert!(!m.matches(&c("${attr.y}", "is_set", ""), &n, "global"));
    assert!(m.matches(&c("${attr.y}", "is_not_set", ""), &n, "global"));
    assert!(!m.matches(&c("${attr.x}", "is_not_set", ""), &n, "global"));
}

// req: SCH-002 (constraint operators)
#[test]
fn missing_attributes_match_only_not_equal_and_is_not_set() {
    let mut m = Matcher::default();
    let n = node(&[]);
    for op in ["!=", "is_not_set"] {
        assert!(m.matches(&c("${attr.x}", op, "v"), &n, "global"), "{op}");
    }
    for op in [
        "=",
        "",
        ">",
        ">=",
        "<",
        "<=",
        "regexp",
        "set_contains",
        "set_contains_any",
        "is_set",
    ] {
        assert!(!m.matches(&c("${attr.x}", op, "v"), &n, "global"), "{op}");
    }
    // A value that names a missing variable fails too.
    let n = node(&[("x", "1")]);
    assert!(!m.matches(&c("${attr.x}", "=", "${meta.y}"), &n, "global"));
}

// req: SCH-002 (constraint operators)
#[test]
fn unknown_operators_fail_and_distinct_ones_are_left_to_their_check() {
    assert!(!holds("a", "==", "a"));
    assert!(!holds("a", "nope", "a"));
    assert!(holds("a", "distinct_hosts", "true"));
    assert!(holds("a", "distinct_property", "1"));
}

// req: SCH-002 (constraint metrics)
#[test]
fn constraint_keys_join_the_three_fields() {
    assert_eq!(
        constraint_key(&c("${attr.kernel.name}", "=", "linux")),
        "${attr.kernel.name} = linux"
    );
}

// req: SCH-002 (constraint operators: version and semver)
#[test]
fn version_operators_use_version_req() {
    assert!(holds("1.6.0", "version", ">= 1.0, < 2"));
    assert!(!holds("1.6.0-beta", "version", ">= 1.0"));
    assert!(holds("1.6.0-beta", "semver", ">= 1.0.0"));
    assert!(!holds("5.15", "semver", ">= 1.0.0"));
    assert!(!holds("1.6.0", "version", "garbage"));
    let mut m = Matcher::default();
    let n = node(&[("x", "1.2")]);
    let ver = c("${attr.x}", "version", "~> 1.1");
    assert!(m.matches(&ver, &n, "global"));
    assert!(m.matches(&ver, &n, "global"));
    assert_eq!(m.cached_versions(), 1);
    // The same text as `semver` is another requirement.
    assert!(!m.matches(&c("${attr.x}", "semver", "~> 1.1"), &n, "global"));
    assert_eq!(m.cached_versions(), 2);
    // Not more than the patterns; those behind them are still checked.
    for i in 0..110 {
        assert!(m.compare("version", Some("200.0"), Some(&format!("> {i}"))));
    }
    assert_eq!(m.cached_versions(), 100);
}

// req: SCH-002 (constraint operators)
#[test]
fn not_a_number_compares_lexically() {
    assert!(holds("NaN", ">", "1"));
    assert!(!holds("NaN", "<", "1.5"));
}

// req: SCH-005 (devices: units)
#[test]
fn quantities_compare_within_their_base_unit() {
    let mut m = Matcher::default();
    let cmp = |m: &mut Matcher, l: &str, op: &str, r: &str| m.compare(op, Some(l), Some(r));
    assert!(cmp(&mut m, "11264 MiB", ">=", "2 GiB"));
    assert!(cmp(&mut m, "1500 MiB", "<", "2 GiB"));
    assert!(cmp(&mut m, "2048 MiB", "=", "2 GiB"));
    assert!(cmp(&mut m, "1 GB", ">", "999 MB"));
    assert!(cmp(&mut m, "1.5 GHz", ">", "1400 MHz"));
    assert!(cmp(&mut m, "2 kW", ">=", "2000 W"));
    assert!(cmp(&mut m, "10 MiB/s", ">", "1 MiB/s"));
    assert!(cmp(&mut m, "1 GiB", "!=", "1 GB"));
    assert!(cmp(&mut m, "1 GiB", ">=", "1024 MiB"));
    assert!(cmp(&mut m, "1 GB", "<=", "1 GiB"));
    assert!(!cmp(&mut m, "1 GiB", "<=", "1 GB"));
    // Different base units do not compare.
    assert!(!cmp(&mut m, "2 GHz", ">=", "1 GiB"));
    assert!(!cmp(&mut m, "2 GHz", "=", "2 GiB"));
    // Plain numbers still compare as numbers.
    assert!(cmp(&mut m, "10", ">", "9"));
}

// req: SCH-005 (devices: units)
#[test]
fn quantity_equality_and_strict_order_are_exact() {
    let mut m = Matcher::default();
    assert!(!m.compare("=", Some("1 MiB"), Some("2 MiB")));
    assert!(!m.compare("", Some("1 MiB"), Some("2 MiB")));
    assert!(!m.compare("<", Some("1 GiB"), Some("1024 MiB")));
    assert!(m.compare("<", Some("1 GB"), Some("1 GiB")));
}
