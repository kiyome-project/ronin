//! `status`, its search by identifier, and the job list it shares with
//! `job status` (`docs/protocol/cli.md`, "Tables", "`status <identifier>`").

use std::fmt::Write as _;
use std::io::Write;

use jiff::Timestamp;
use jiff::tz::TimeZone;
use ronin_api::Client;
use serde_json::Value;
use tokio::runtime::Runtime;

use super::{
    AllocStatusArgs, ERR_NOT_BUILT, ERR_QUERYING_JOBS, ERR_STATUS_ARGS, Env, EvalStatusArgs,
    HELP_HINT_STATUS, HINT_JOBS, JobStatusArgs, NO_RUNNING_JOBS, NodeStatusArgs, StatusArgs,
    alloc_status, cell, connect, eval_status, finish, get_list, job_status, node_status, put,
};
use crate::global::Global;
use crate::lookup::ERR_SHORT_ID;
use crate::output::{NONE, columns, kv};
use crate::report;

/// Prefix of a failed search, followed by the error.
///
/// Provisional (CLI core plan Q22): an error answer to the search is
/// unrecorded.
pub const ERR_SEARCHING: &str = "Error searching for the identifier:";

/// No search context matches; followed by the quoted identifier
/// (`cli-operator-status/status-no-match`).
pub const ERR_UNRESOLVED: &str = "Unable to resolve ID:";

/// Prefix of a failed namespace read after the search, followed by the
/// error.
///
/// Provisional (CLI core plan Q22): unrecorded; it follows the recorded
/// `Error querying jobs:`.
pub const ERR_QUERYING_NAMESPACES: &str = "Error querying namespaces:";

/// Before the matches of several IDs; followed by the quoted identifier
/// (`cli-operator-status/status-two-contexts`).
pub const MULTIPLE_MATCHES: &str = "Multiple matches found for id";

/// `status`: the job list without an argument, the search with one.
pub fn status(a: &StatusArgs, env: Env<'_>, out: &mut dyn Write, err: &mut dyn Write) -> u8 {
    match a.args.as_slice() {
        [] => job_list(&a.global, env, out, err),
        [id] => by_prefix(a, id, env, out, err),
        _ => report(err, &format!("{ERR_STATUS_ARGS}\n{HELP_HINT_STATUS}")),
    }
}

/// `status <identifier>`: `PUT /v1/search` over every context, then the
/// command of the one match (`docs/protocol/cli.md`, "`status
/// <identifier>`"). No match, or more than one ID, ends after the search,
/// unless the one context's IDs hold the identifier itself
/// (`cli-phase1-flags/status-web-web2`: `web` beside `web2`).
fn by_prefix(
    a: &StatusArgs,
    id: &str,
    env: Env<'_>,
    out: &mut dyn Write,
    err: &mut dyn Write,
) -> u8 {
    let conn = match connect(&a.global, env) {
        Ok(c) => c,
        Err(e) => return report(err, &e),
    };
    // The recorded body (`cli-operator-status/status-job`); provisional
    // with `-region`, `-namespace` or a token: unrecorded.
    let body = serde_json::json!({
        "Prefix": id, "Context": "all", "Region": "", "Namespace": "",
        "AllowStale": false, "WaitIndex": 0, "WaitTime": 0, "Params": null,
        "Headers": null, "AuthToken": "", "Filter": "", "PerPage": 0,
        "NextToken": "", "Reverse": false,
    });
    let found = match put(&conn, "/v1/search", "", Some(&body), ERR_SEARCHING) {
        Ok(found) => found,
        Err(e) => return report(err, &e),
    };
    let mut matches: Vec<(&str, Vec<&str>)> = found
        .get("Matches")
        .and_then(Value::as_object)
        .into_iter()
        .flatten()
        .filter_map(|(ctx, ids)| {
            let ids: Vec<&str> = ids.as_array()?.iter().filter_map(Value::as_str).collect();
            (!ids.is_empty()).then_some((ctx.as_str(), ids))
        })
        .collect();
    // The reference prints contexts in random order (`docs/protocol/cli.md`,
    // "Recording procedure"); ronin sorts them.
    matches.sort_unstable();
    match matches.as_slice() {
        [] => report(err, &format!("{ERR_UNRESOLVED} {id:?}")),
        [(ctx, ids)] if ids.len() == 1 || ids.contains(&id) => {
            dispatch(a, &conn, ctx, id, env, out, err)
        }
        _ => {
            let mut text = format!("{MULTIPLE_MATCHES} {id:?}\n");
            for (ctx, ids) in &matches {
                // `Jobs` and `Nodes` are recorded; other headings are
                // provisional (Q22).
                let mut c = ctx.chars();
                let name: String = c
                    .next()
                    .into_iter()
                    .flat_map(char::to_uppercase)
                    .chain(c)
                    .collect();
                let _ = write!(text, "\n{name}:\n{}\n", ids.join(", "));
            }
            report(err, &text)
        }
    }
}

/// Runs the command of the search context `ctx` on `id`, with `status`'s
/// global options and `-verbose` (Q22); a namespace on the search's
/// connection `conn`.
fn dispatch(
    a: &StatusArgs,
    conn: &(Runtime, Client),
    ctx: &str,
    id: &str,
    env: Env<'_>,
    out: &mut dyn Write,
    err: &mut dyn Write,
) -> u8 {
    let (global, verbose, args) = (a.global.clone(), a.verbose, vec![id.to_owned()]);
    match ctx {
        "jobs" => {
            let a = JobStatusArgs {
                global,
                verbose,
                args,
                ..JobStatusArgs::default()
            };
            job_status(&a, env, out, err)
        }
        // Seen in probes, not recorded; exit 1 and no further request are
        // provisional (`docs/protocol/cli.md`, "Open").
        "allocs" | "evals" | "nodes" if id.chars().count() == 1 => report(err, ERR_SHORT_ID),
        "nodes" => {
            let a = NodeStatusArgs {
                global,
                verbose,
                args,
                ..NodeStatusArgs::default()
            };
            node_status(&a, env, out, err)
        }
        "allocs" => {
            let a = AllocStatusArgs {
                global,
                verbose,
                args,
                ..AllocStatusArgs::default()
            };
            alloc_status(&a, env, out, err)
        }
        "evals" => {
            let a = EvalStatusArgs {
                global,
                verbose,
                args,
                ..EvalStatusArgs::default()
            };
            eval_status(&a, env, out, err)
        }
        "namespaces" => namespace(conn, id, env, out, err),
        // Deployments, plugins, volumes, quotas, …: not Phase 1 (R1, Q22).
        _ => report(err, ERR_NOT_BUILT),
    }
}

/// `status <namespace>`: `GET /v1/namespaces?prefix=<identifier>`, then the
/// key block of the namespace named so, else of the only one; no hint
/// (`cli-phase1-flags/status-namespace`, CLI core plan R1). Empty values
/// read `<none>`, empty driver and network mode lists `*` when enabled.
// shortcut: drivers are joined by ",", and the network modes always print `*` and `<none>` (their Capabilities keys are unrecorded); check once a recording sets them.
fn namespace(
    conn: &(Runtime, Client),
    id: &str,
    env: Env<'_>,
    out: &mut dyn Write,
    err: &mut dyn Write,
) -> u8 {
    let query = [("prefix", id.to_owned())];
    let list = match get_list(
        &conn.0,
        &conn.1,
        "/v1/namespaces",
        &query,
        ERR_QUERYING_NAMESPACES,
    ) {
        Ok((list, _)) => list,
        Err(e) => return report(err, &e),
    };
    let exact = list.iter().find(|n| cell(n, "Name") == id);
    let ((Some(ns), _) | (None, [ns])) = (exact, list.as_slice()) else {
        return report(err, &format!("{ERR_UNRESOLVED} {id:?}"));
    };
    let or = |text: String, empty: &str| {
        if text.is_empty() {
            empty.to_owned()
        } else {
            text
        }
    };
    let drivers = |key: &str, empty: &str| {
        let names: Vec<&str> = ns
            .get("Capabilities")
            .and_then(|c| c.get(key))
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
            .filter_map(Value::as_str)
            .collect();
        or(names.join(","), empty)
    };
    let text = kv(&[
        ("Name", cell(ns, "Name")),
        ("Description", or(cell(ns, "Description"), NONE)),
        ("Quota", or(cell(ns, "Quota"), NONE)),
        ("Enabled Drivers", drivers("EnabledTaskDrivers", "*")),
        ("Disabled Drivers", drivers("DisabledTaskDrivers", NONE)),
        ("Enabled Network Modes", "*".to_owned()),
        ("Disabled Network Modes", NONE.to_owned()),
    ]);
    finish(&text, None, conn, env, out, err)
}

/// The job list of `status` and `job status`, with a `Namespace` column
/// for `-namespace=*` (`cli-lists/status`, `status-all-namespaces`).
pub(super) fn job_list(
    global: &Global,
    env: Env<'_>,
    out: &mut dyn Write,
    err: &mut dyn Write,
) -> u8 {
    let conn = match connect(global, env) {
        Ok(c) => c,
        Err(e) => return report(err, &e),
    };
    let jobs = match get_list(&conn.0, &conn.1, "/v1/jobs", &[], ERR_QUERYING_JOBS) {
        Ok((jobs, _)) => jobs,
        Err(e) => return report(err, &e),
    };
    let text = if jobs.is_empty() {
        format!("{NO_RUNNING_JOBS}\n")
    } else {
        let ns = global.config(env).namespace;
        job_table(&jobs, ns.as_deref(), &time_zone(env))
    };
    // `job status` with hints on is unrecorded; it gets the hint `status`
    // gets, as `status` without an argument is `job status`.
    finish(&text, Some((HINT_JOBS, "jobs")), &conn, env, out, err)
}

/// The job table: a `Namespace` column when `ns` is `*`, Submit Dates in
/// `tz` (`cli-lists/status`, `status-all-namespaces`,
/// `cli-job-reads/job-status-ambiguous`).
pub(crate) fn job_table(jobs: &[Value], ns: Option<&str>, tz: &TimeZone) -> String {
    let all = ns == Some("*");
    let mut header = vec!["ID", "Type", "Priority", "Status", "Submit Date"];
    if all {
        header.insert(1, "Namespace");
    }
    let mut rows = vec![header.into_iter().map(str::to_owned).collect()];
    rows.extend(jobs.iter().map(|j| {
        let mut row = vec![
            cell(j, "ID"),
            cell(j, "Type"),
            cell(j, "Priority"),
            cell(j, "Status"),
            date(nanos(j, "SubmitTime"), tz),
        ];
        if all {
            row.insert(1, cell(j, "Namespace"));
        }
        row
    }));
    columns(&rows)
}

/// The CLI's local time zone, as Go picks it: `TZ` names it, an empty or
/// unknown `TZ` is UTC, no `TZ` is the system's.
pub(crate) fn time_zone(env: Env<'_>) -> TimeZone {
    match env("TZ") {
        Some(name) => TimeZone::get(&name).unwrap_or(TimeZone::UTC),
        None => TimeZone::system(),
    }
}

/// The Unix-nanosecond time at `key` of `item` (`SubmitTime`).
pub(crate) fn nanos(item: &Value, key: &str) -> Option<Timestamp> {
    let n = item.get(key).and_then(Value::as_i64)?;
    Timestamp::from_nanosecond(i128::from(n)).ok()
}

/// A time to the second, RFC 3339, in `tz`: `Z` for a zero offset
/// (`cli-lists/status`, `status-time-zone`). Empty without one.
pub(crate) fn date(ts: Option<Timestamp>, tz: &TimeZone) -> String {
    let Some(ts) = ts else {
        return String::new();
    };
    let time = ts.to_zoned(tz.clone());
    let offset = if time.offset().seconds() == 0 {
        "Z"
    } else {
        "%:z"
    };
    time.strftime(&format!("%Y-%m-%dT%H:%M:%S{offset}"))
        .to_string()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::lookup::ERR_SHORT_ID;

    // req: CLI-003 (Submit Date in the CLI's time zone, cli-lists/status,
    // status-time-zone)
    #[test]
    fn submit_dates_follow_the_time_zone() {
        let kolkata = time_zone(&|k| (k == "TZ").then(|| "Asia/Kolkata".to_owned()));
        let y2k = serde_json::json!({"SubmitTime": 946_684_800_000_000_000_i64});
        assert_eq!(
            date(nanos(&y2k, "SubmitTime"), &kolkata),
            "2000-01-01T05:30:00+05:30"
        );
        let utc = time_zone(&|k| (k == "TZ").then(String::new));
        assert_eq!(
            date(nanos(&y2k, "SubmitTime"), &utc),
            "2000-01-01T00:00:00Z"
        );
        assert_eq!(date(nanos(&y2k, "Nope"), &utc), "");
    }

    /// `status <id>` against an agent answering `bodies`: exit, stdout, stderr.
    /// The address goes as `-address`, so the command dispatched to must
    /// get `status`'s global options to reach it.
    fn by_prefix(
        verbose: Option<bool>,
        id: &str,
        bodies: Vec<&'static str>,
    ) -> (u8, String, String) {
        let a = StatusArgs {
            global: Global {
                address: Some(crate::commands::tests::serve(bodies)),
                ..Global::default()
            },
            verbose,
            args: vec![id.to_owned()],
            ..StatusArgs::default()
        };
        let (mut out, mut err) = (Vec::new(), Vec::new());
        let code = status(&a, &|_| None, &mut out, &mut err);
        (
            code,
            String::from_utf8(out).unwrap(),
            String::from_utf8(err).unwrap(),
        )
    }

    // req: CLI-002 (an agent that answers the search with an error: the
    // error, exit 1, no panic; provisional prefix, Q22)
    #[test]
    fn search_error_is_reported() {
        assert_eq!(
            by_prefix(None, "ab", vec!["HTTP/1.1 500 x\r\nboom"]),
            (
                1,
                String::new(),
                format!("{ERR_SEARCHING} Unexpected response code: 500 (boom)\n")
            )
        );
        let (code, _, err) = by_prefix(None, "ab", vec!["not json"]);
        assert_eq!(code, 1);
        assert!(err.starts_with(ERR_SEARCHING), "{err}");
        // An unusable client: nothing is sent.
        let a = StatusArgs {
            global: Global {
                ca_cert: Some("/nonexistent".into()),
                ..Global::default()
            },
            args: vec!["ab".into()],
            ..StatusArgs::default()
        };
        let mut err = Vec::new();
        assert_eq!(status(&a, &|_| None, &mut Vec::new(), &mut err), 1);
        let err = String::from_utf8(err).unwrap();
        assert!(err.starts_with(crate::commands::ERR_CLIENT), "{err}");
    }

    // req: CLI-003 (a namespace match prints its key block: `<none>` for
    // empty values, `*` for no enabled drivers; the named namespace, else
    // the only one; cli-phase1-flags/status-namespace, CLI core plan R1)
    #[test]
    fn namespace_key_block() {
        let found = r#"{"Matches":{"namespaces":["ns1"]}}"#;
        let ns1 = r#"[{"Name":"ns10","Description":"x"},{"Name":"ns1","Capabilities":null,"Description":"","Quota":""}]"#;
        assert_eq!(
            by_prefix(None, "ns1", vec![found, ns1]),
            (
                0,
                "Name                   = ns1\nDescription            = <none>\nQuota                  = <none>\n\
                 Enabled Drivers        = *\nDisabled Drivers       = <none>\n\
                 Enabled Network Modes  = *\nDisabled Network Modes = <none>\n"
                    .to_owned(),
                String::new()
            )
        );
        let set = r#"[{"Name":"ns2","Description":"d","Quota":"q",
            "Capabilities":{"EnabledTaskDrivers":["exec","docker"],"DisabledTaskDrivers":["java"]}}]"#;
        let (code, out, _) = by_prefix(None, "ns", vec![found, set]);
        assert_eq!(code, 0);
        for line in [
            "Name                   = ns2\n",
            "Description            = d\n",
            "Quota                  = q\n",
            "Enabled Drivers        = exec,docker\n",
            "Disabled Drivers       = java\n",
        ] {
            assert!(out.contains(line), "{out}");
        }
        for list in ["[]", r#"[{"Name":"a"},{"Name":"b"}]"#] {
            assert_eq!(
                by_prefix(None, "ns", vec![found, list]),
                (1, String::new(), format!("{ERR_UNRESOLVED} \"ns\"\n"))
            );
        }
        let (code, _, err) = by_prefix(None, "ns", vec![found, "{}"]);
        assert_eq!(code, 1);
        assert!(err.starts_with(ERR_QUERYING_NAMESPACES), "{err}");
    }

    // req: CLI-002 (several matches list every context and pick none, IDs
    // of one context joined by `, `; a context with no command yet; a
    // one-character match of an evaluation, node or allocation is refused;
    // docs/protocol/cli.md, "status <identifier>")
    #[test]
    fn matches_list_refuse_or_wait() {
        let two = r#"{"Matches":{"nodes":["n1"],"evals":["e1","e2"],"jobs":null,"vars":[]}}"#;
        assert_eq!(
            by_prefix(None, "e", vec![two]),
            (
                1,
                String::new(),
                "Multiple matches found for id \"e\"\n\nEvals:\ne1, e2\n\nNodes:\nn1\n".to_owned()
            )
        );
        // Two IDs in one context (the probe of `1`, two evaluations).
        let evals = r#"{"Matches":{"evals":["e1","e2"]}}"#;
        assert_eq!(
            by_prefix(None, "e", vec![evals]).2,
            "Multiple matches found for id \"e\"\n\nEvals:\ne1, e2\n"
        );
        let deployment = r#"{"Matches":{"deployment":["de1"]}}"#;
        assert_eq!(
            by_prefix(None, "de", vec![deployment]),
            (1, String::new(), format!("{ERR_NOT_BUILT}\n"))
        );
        // Several IDs in one context, one of them the identifier itself:
        // that one (cli-phase1-flags/status-web-web2); none: listed.
        let jobs = r#"{"Matches":{"jobs":["web","web2"]}}"#;
        let (code, _, err) = by_prefix(None, "web", vec![jobs]);
        assert_eq!(code, 1);
        assert!(
            err.contains("connection closed before message completed"),
            "{err}"
        );
        assert_eq!(
            by_prefix(None, "we", vec![jobs]).2,
            "Multiple matches found for id \"we\"\n\nJobs:\nweb, web2\n"
        );
        for ctx in ["allocs", "evals", "nodes"] {
            let body = format!(r#"{{"Matches":{{"{ctx}":["fab"]}}}}"#);
            let got = by_prefix(None, "f", vec![Box::leak(body.into_boxed_str())]);
            assert_eq!(
                got,
                (1, String::new(), format!("{ERR_SHORT_ID}\n")),
                "{ctx}"
            );
        }
        // Two characters run the context's command: its lookup fails here,
        // as nothing answers after the search.
        for ctx in ["allocs", "evals", "jobs", "nodes"] {
            let body = format!(r#"{{"Matches":{{"{ctx}":["fab"]}}}}"#);
            let (code, _, err) = by_prefix(None, "fa", vec![Box::leak(body.into_boxed_str())]);
            assert_eq!(code, 1, "{ctx}");
            assert!(
                err.contains("connection closed before message completed"),
                "{ctx}: {err}"
            );
            assert!(!err.contains(":4646/"), "{ctx}: {err}");
        }
        // `-verbose` goes along: full IDs.
        let eval = [
            r#"{"Matches":{"evals":["abcdefgh-full"]}}"#,
            r#"[{"ID":"abcdefgh-full"}]"#,
            r#"{"ID":"abcdefgh-full"}"#,
            "[]",
        ];
        assert!(
            by_prefix(Some(true), "ab", eval.to_vec())
                .1
                .contains("abcdefgh-full")
        );
        assert!(
            !by_prefix(None, "ab", eval.to_vec())
                .1
                .contains("abcdefgh-full")
        );
    }
}
