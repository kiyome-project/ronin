//! ronin command-line interface (spec 04 §3).
//!
//! [`run`] reads a command line in the Go `flag` style of the reference CLI
//! ([`flags`]), with the global options of [`global`], and runs the command
//! (`docs/protocol/cli.md`). `ronin version` and `ronin agent -dev` are
//! ronin's own (jobs HTTP API plan Q20); the API commands are in
//! [`commands`]. Help and usage text is ronin's own (CR-6).

#![cfg_attr(coverage_nightly, feature(coverage_attribute))]

use std::ffi::OsString;
use std::fmt::Write as _;
use std::io::{BufRead, Write};
use std::time::Duration;

use clap::{ArgMatches, Args, Command, FromArgMatches};

pub mod commands;
pub mod drain;
pub mod flags;
pub mod global;
pub mod lookup;
pub mod monitor;
pub mod output;

/// ronin version, from the package manifest.
pub const VERSION: &str = env!("CARGO_PKG_VERSION");

/// The Nomad release whose interfaces ronin targets (spec README, baseline).
pub const COMPAT_BASELINE: &str = "2.0.7";

/// `ronin agent` without `-dev` or `-server` (provisional, raft cluster
/// plan Q4).
pub const ERR_NO_MODE: &str = "only -dev or -server agents are supported yet";
/// `ronin agent -config …` (provisional, plan Q20).
pub const ERR_NO_CONFIG: &str = "-config is not supported yet";

/// `run`, `job run`, `job plan` and `job validate` without `-json`
/// (provisional, CLI core plan Q9: HCL jobspecs have their own plan).
pub const ERR_HCL: &str = "Error: HCL jobspecs are not supported yet; use -json";

/// Exit code without a command or for an unknown one
/// (`cli-basics/no-command`, `cli-basics/unknown-command`).
pub const EXIT_NO_COMMAND: u8 = 127;

/// The `agent` command's flags (public `agent` command docs; jobs HTTP API
/// plan Q20, raft cluster plan Q5). Its `Debug` hides the `-encrypt` key.
#[derive(Clone, Default, PartialEq, Eq, clap::Args)]
pub struct AgentArgs {
    /// Run a development agent.
    #[arg(long, num_args = 0..=1, require_equals = true, default_value = "false",
          default_missing_value = "true", value_parser = flags::go_bool,
          action = clap::ArgAction::Set)]
    pub dev: bool,
    /// The address to bind to.
    #[arg(long)]
    pub bind: Option<String>,
    /// The region.
    #[arg(long)]
    pub region: Option<String>,
    /// The datacenter (not used yet).
    #[arg(long)]
    pub dc: Option<String>,
    /// The node name (not used yet).
    #[arg(long)]
    pub node: Option<String>,
    /// Configuration files or directories (not supported yet).
    #[arg(long)]
    pub config: Vec<String>,
    /// The gossip key: standard base64 of 16, 24 or 32 bytes.
    #[arg(long)]
    pub encrypt: Option<String>,
    /// Run a server agent; needs -data-dir.
    #[arg(long, num_args = 0..=1, require_equals = true, default_value = "false",
          default_missing_value = "true", value_parser = flags::go_bool,
          action = clap::ArgAction::Set)]
    pub server: bool,
    /// Where a server keeps its state.
    #[arg(long)]
    pub data_dir: Option<String>,
    /// The servers to wait for before the first election; 0 waits to be
    /// added.
    #[arg(long, default_value_t = 0)]
    pub bootstrap_expect: u32,
    /// A server's gossip address to join, `host[:port]`; repeatable.
    #[arg(long)]
    pub retry_join: Vec<String>,
    /// The wait between join attempts, as a Go duration.
    #[arg(long, default_value = "30s", value_parser = go_duration)]
    pub retry_interval: Duration,
    /// The join attempts before giving up; 0 retries forever.
    #[arg(long, default_value_t = 0)]
    pub retry_max: u32,
    /// The `server` block's `job_max_count`: no flag, and nothing reads the
    /// configuration files yet.
    #[arg(skip)]
    pub job_max_count: Option<u64>,
    /// The `limits` block's `http_max_conns_per_client`, likewise; 0 for no
    /// limit.
    #[arg(skip)]
    pub http_max_conns_per_client: Option<usize>,
}

/// A Go duration flag value (`1s`, `1m30s`).
fn go_duration(value: &str) -> Result<Duration, String> {
    ronin_structs::duration::parse_go(value).ok_or_else(|| format!("invalid duration {value:?}"))
}

impl std::fmt::Debug for AgentArgs {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // Destructured, so a new flag cannot skip this list.
        let Self {
            dev,
            bind,
            region,
            dc,
            node,
            config,
            encrypt,
            server,
            data_dir,
            bootstrap_expect,
            retry_join,
            retry_interval,
            retry_max,
            job_max_count,
            http_max_conns_per_client,
        } = self;
        f.debug_struct("AgentArgs")
            .field("dev", dev)
            .field("bind", bind)
            .field("region", region)
            .field("dc", dc)
            .field("node", node)
            .field("config", config)
            .field("encrypt", &encrypt.as_ref().map(|_| "<redacted>"))
            .field("server", server)
            .field("data_dir", data_dir)
            .field("bootstrap_expect", bootstrap_expect)
            .field("retry_join", retry_join)
            .field("retry_interval", retry_interval)
            .field("retry_max", retry_max)
            .field("job_max_count", job_max_count)
            .field("http_max_conns_per_client", http_max_conns_per_client)
            .finish()
    }
}

/// What the binary does after the command line was read.
#[derive(Debug, Clone, PartialEq, Eq)]
#[allow(clippy::large_enum_variant)] // one per process
pub enum Outcome {
    /// Exit with this code; the command has run.
    Exit(u8),
    /// Run an agent.
    Agent(AgentArgs),
}

/// A command `ronin` runs, found by its words.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Leaf {
    Version,
    Agent,
    Status,
    JobStatus,
    JobAllocs,
    JobDeployments,
    JobInspect,
    JobHistory,
    JobPlan,
    JobRun,
    JobValidate,
    JobStop,
    JobEval,
    JobScale,
    JobRevert,
    JobDispatch,
    JobPeriodicForce,
    AllocStatus,
    EvalList,
    EvalStatus,
    NodeStatus,
    NodeEligibility,
    NodeDrain,
    ListPeers,
    RemovePeer,
    TransferLeadership,
    ServerMembers,
    ServerJoin,
    ServerForceLeave,
}

/// The commands without a group: name, command, summary (ronin's words).
const TOP: &[(&str, Leaf, &str)] = &[
    (
        "agent",
        Leaf::Agent,
        "Run an agent (-dev or -server so far)",
    ),
    (
        "run",
        Leaf::JobRun,
        "Register a job and follow it (job run)",
    ),
    ("status", Leaf::Status, "List the jobs, or look up any ID"),
    ("stop", Leaf::JobStop, "Stop a job and follow it (job stop)"),
    (
        "version",
        Leaf::Version,
        "Print the ronin version and the compatibility baseline",
    ),
];

/// The command groups: name, summary, subcommands (name, command, summary).
type Group = (
    &'static str,
    &'static str,
    &'static [(&'static str, Leaf, &'static str)],
);
const GROUPS: &[Group] = &[
    (
        "alloc",
        "Work with allocations",
        &[("status", Leaf::AllocStatus, "Show an allocation")],
    ),
    (
        "eval",
        "Work with evaluations",
        &[
            ("list", Leaf::EvalList, "List evaluations"),
            ("status", Leaf::EvalStatus, "Show an evaluation"),
        ],
    ),
    (
        "job",
        "Work with jobs",
        &[
            ("allocs", Leaf::JobAllocs, "List a job's allocations"),
            (
                "deployments",
                Leaf::JobDeployments,
                "List a job's deployments",
            ),
            (
                "dispatch",
                Leaf::JobDispatch,
                "Start an instance of a parameterized job",
            ),
            ("eval", Leaf::JobEval, "Evaluate a job again"),
            ("history", Leaf::JobHistory, "List a job's versions"),
            ("inspect", Leaf::JobInspect, "Print a job as JSON"),
            (
                "periodic force",
                Leaf::JobPeriodicForce,
                "Launch a periodic job now",
            ),
            (
                "plan",
                Leaf::JobPlan,
                "Show what registering a job would do",
            ),
            (
                "revert",
                Leaf::JobRevert,
                "Go back to an earlier job version",
            ),
            ("run", Leaf::JobRun, "Register a job and follow it"),
            ("scale", Leaf::JobScale, "Change a task group's count"),
            ("status", Leaf::JobStatus, "List the jobs or show one"),
            ("stop", Leaf::JobStop, "Stop a job and follow it"),
            ("validate", Leaf::JobValidate, "Check a job file"),
        ],
    ),
    (
        "node",
        "Work with client nodes",
        &[
            ("drain", Leaf::NodeDrain, "Drain a node or stop draining it"),
            (
                "eligibility",
                Leaf::NodeEligibility,
                "Let the scheduler use a node or not",
            ),
            ("status", Leaf::NodeStatus, "List the nodes or show one"),
        ],
    ),
    (
        "operator",
        "Tools for the cluster as a whole",
        &[
            ("raft list-peers", Leaf::ListPeers, "List the Raft servers"),
            (
                "raft remove-peer",
                Leaf::RemovePeer,
                "Drop a server from the Raft peer set",
            ),
            (
                "raft transfer-leadership",
                Leaf::TransferLeadership,
                "Hand leadership to another server",
            ),
        ],
    ),
    (
        "server",
        "Work with the servers' gossip pool",
        &[
            (
                "force-leave",
                Leaf::ServerForceLeave,
                "Force a server out of the pool",
            ),
            ("join", Leaf::ServerJoin, "Join the pool through a server"),
            ("members", Leaf::ServerMembers, "List the pool's servers"),
        ],
    ),
];

/// Runs the CLI: runs a command and says how to exit, or says to run an
/// agent. `env` reads environment variables (`main` passes the process
/// environment; tests pass their own); `input` is what a confirmation
/// reads (`main` passes stdin).
///
/// No command and an unknown command print the usage and exit with 127; a
/// group without a known subcommand prints the group's usage and exits with
/// 1; flag errors exit with 1 (`docs/protocol/cli.md`, "Exit codes and
/// usage errors"). Help output exits with 0.
pub fn run<I, T>(
    args: I,
    env: &dyn Fn(&str) -> Option<String>,
    input: &mut dyn BufRead,
    out: &mut dyn Write,
    err: &mut dyn Write,
) -> Outcome
where
    I: IntoIterator<Item = T>,
    T: Into<OsString> + Clone,
{
    run_os(
        args.into_iter().map(Into::into).collect(),
        env,
        input,
        out,
        err,
    )
}

/// [`run`] on the arguments as collected: one copy of the logic, whatever
/// the caller's argument type.
fn run_os(
    args: Vec<OsString>,
    env: &dyn Fn(&str) -> Option<String>,
    input: &mut dyn BufRead,
    out: &mut dyn Write,
    err: &mut dyn Write,
) -> Outcome {
    let mut words = args.into_iter().skip(1);
    let Some(first) = words.next() else {
        return Outcome::Exit(usage(out, err, &top_usage(), EXIT_NO_COMMAND));
    };
    let first = first.to_str().unwrap_or_default();
    if is_help(first) {
        return Outcome::Exit(usage(out, err, &top_usage(), 0));
    }
    if let Some((name, leaf, about)) = TOP.iter().find(|(n, _, _)| *n == first) {
        return dispatch(*leaf, name, about, words.collect(), env, input, out, err);
    }
    if let Some((group, summary, subs)) = GROUPS.iter().find(|(n, _, _)| *n == first) {
        let mut second = words
            .next()
            .and_then(|s| s.into_string().ok())
            .unwrap_or_default();
        // A subcommand of two words (`job periodic force`) takes the next one.
        let two_words = |(n, _, _): &&(&str, Leaf, &str)| {
            n.split_once(' ').is_some_and(|(first, _)| first == second)
        };
        if subs.iter().any(|s| two_words(&s))
            && let Some(third) = words.next()
        {
            second = format!("{second} {}", third.to_string_lossy());
        }
        if let Some((sub, leaf, about)) = subs.iter().find(|(n, _, _)| *n == second) {
            let name = format!("{group} {sub}");
            return dispatch(*leaf, &name, about, words.collect(), env, input, out, err);
        }
        // `job periodic -h` asks for help too.
        let code = u8::from(!second.split(' ').any(is_help));
        return Outcome::Exit(usage(out, err, &group_usage(group, summary, subs), code));
    }
    Outcome::Exit(usage(out, err, &top_usage(), EXIT_NO_COMMAND))
}

fn is_help(word: &str) -> bool {
    matches!(word, "-h" | "-help" | "--help")
}

/// Parses a command's flags and runs it.
#[allow(clippy::too_many_lines)] // one arm per command
#[allow(clippy::too_many_arguments)] // the command line, its environment and its three streams
fn dispatch(
    leaf: Leaf,
    name: &str,
    about: &str,
    args: Vec<OsString>,
    env: &dyn Fn(&str) -> Option<String>,
    input: &mut dyn BufRead,
    out: &mut dyn Write,
    err: &mut dyn Write,
) -> Outcome {
    let exit = |code| Outcome::Exit(code);
    match leaf {
        Leaf::Version => exit(match version(out) {
            Ok(()) => 0,
            Err(e) => report(err, &e.to_string()),
        }),
        Leaf::Agent => match parse::<AgentArgs>(name, about, args, out, err) {
            Err(code) => exit(code),
            Ok(agent) if !agent.config.is_empty() => exit(report(err, ERR_NO_CONFIG)),
            Ok(agent) if agent.dev || agent.server => Outcome::Agent(agent),
            Ok(_) => exit(report(err, ERR_NO_MODE)),
        },
        Leaf::Status => exit(
            parse(name, about, args, out, err)
                .map_or_else(|c| c, |a| commands::status(&a, env, out, err)),
        ),
        Leaf::JobStatus => exit(
            parse(name, about, args, out, err)
                .map_or_else(|c| c, |a| commands::job_status(&a, env, out, err)),
        ),
        Leaf::JobAllocs => exit(
            parse(name, about, args, out, err)
                .map_or_else(|c| c, |a| commands::job_allocs(&a, env, out, err)),
        ),
        Leaf::JobDeployments => exit(
            parse(name, about, args, out, err)
                .map_or_else(|c| c, |a| commands::job_deployments(&a, env, out, err)),
        ),
        Leaf::JobInspect => exit(
            parse(name, about, args, out, err)
                .map_or_else(|c| c, |a| commands::job_inspect(&a, env, out, err)),
        ),
        Leaf::JobHistory => exit(
            parse(name, about, args, out, err)
                .map_or_else(|c| c, |a| commands::job_history(&a, env, out, err)),
        ),
        Leaf::JobPlan => exit(
            parse(name, about, args, out, err)
                .map_or_else(|c| c, |a| commands::job_plan(&a, env, out, err)),
        ),
        Leaf::JobRun => exit(
            parse(name, about, args, out, err)
                .map_or_else(|c| c, |a| commands::job_run(&a, env, out, err)),
        ),
        Leaf::JobValidate => exit(
            parse(name, about, args, out, err)
                .map_or_else(|c| c, |a| commands::job_validate(&a, env, out, err)),
        ),
        Leaf::JobStop => exit(
            parse(name, about, args, out, err)
                .map_or_else(|c| c, |a| commands::job_stop(&a, env, out, err)),
        ),
        Leaf::JobEval => exit(
            parse(name, about, args, out, err)
                .map_or_else(|c| c, |a| commands::job_eval(&a, env, out, err)),
        ),
        Leaf::JobScale => exit(
            parse(name, about, args, out, err)
                .map_or_else(|c| c, |a| commands::job_scale(&a, env, out, err)),
        ),
        Leaf::JobRevert => exit(
            parse(name, about, args, out, err)
                .map_or_else(|c| c, |a| commands::job_revert(&a, env, out, err)),
        ),
        Leaf::JobDispatch => exit(
            parse(name, about, args, out, err)
                .map_or_else(|c| c, |a| commands::job_dispatch(&a, env, out, err)),
        ),
        Leaf::JobPeriodicForce => exit(
            parse(name, about, args, out, err)
                .map_or_else(|c| c, |a| commands::job_periodic_force(&a, env, out, err)),
        ),
        Leaf::AllocStatus => exit(
            parse(name, about, args, out, err)
                .map_or_else(|c| c, |a| commands::alloc_status(&a, env, out, err)),
        ),
        Leaf::EvalStatus => exit(
            parse(name, about, args, out, err)
                .map_or_else(|c| c, |a| commands::eval_status(&a, env, out, err)),
        ),
        Leaf::EvalList => exit(
            parse(name, about, args, out, err)
                .map_or_else(|c| c, |a| commands::eval_list(&a, env, out, err)),
        ),
        Leaf::NodeStatus => exit(
            parse(name, about, args, out, err)
                .map_or_else(|c| c, |a| commands::node_status(&a, env, out, err)),
        ),
        Leaf::NodeEligibility => exit(
            parse(name, about, args, out, err)
                .map_or_else(|c| c, |a| commands::node_eligibility(&a, env, out, err)),
        ),
        Leaf::ListPeers => exit(
            parse(name, about, args, out, err)
                .map_or_else(|c| c, |a| commands::list_peers(&a, env, out, err)),
        ),
        Leaf::RemovePeer => exit(
            parse_framed(name, about, args, out, err, flags::args_error)
                .map_or_else(|c| c, |a| commands::remove_peer(&a, env, out, err)),
        ),
        Leaf::TransferLeadership => exit(
            parse(name, about, args, out, err)
                .map_or_else(|c| c, |a| commands::transfer_leadership(&a, env, out, err)),
        ),
        Leaf::ServerMembers => exit(
            parse(name, about, args, out, err)
                .map_or_else(|c| c, |a| commands::server_members(&a, env, out, err)),
        ),
        Leaf::ServerJoin => exit(
            parse(name, about, args, out, err)
                .map_or_else(|c| c, |a| commands::server_join(&a, env, out, err)),
        ),
        Leaf::ServerForceLeave => exit(
            parse(name, about, args, out, err)
                .map_or_else(|c| c, |a| commands::server_force_leave(&a, env, err)),
        ),
        Leaf::NodeDrain => exit(
            parse(name, about, args, out, err)
                .map_or_else(|c| c, |a| commands::node_drain(&a, env, input, out, err)),
        ),
    }
}

/// Parses the arguments after a command's name in the Go `flag` style.
///
/// # Errors
///
/// The exit code when the command is not to run: 0 after help (on
/// stdout), 1 after a flag error, which prints the recorded two lines on
/// stderr and the command's usage on stdout (`cli-basics/unknown-flag`).
fn parse<T: Args + FromArgMatches>(
    name: &str,
    about: &str,
    args: Vec<OsString>,
    out: &mut dyn Write,
    err: &mut dyn Write,
) -> Result<T, u8> {
    parse_framed(name, about, args, out, err, flags::usage_error)
}

/// [`parse`] with the flag error's lines from `frame`.
fn parse_framed<T: Args + FromArgMatches>(
    name: &str,
    about: &str,
    args: Vec<OsString>,
    out: &mut dyn Write,
    err: &mut dyn Write,
    frame: fn(&str) -> String,
) -> Result<T, u8> {
    let mut cmd = T::augment_args(
        Command::new("ronin")
            .bin_name(format!("ronin {name}"))
            .about(about.to_owned())
            .no_binary_name(true)
            .disable_version_flag(true),
    );
    let value_flags = flags::value_flags(&cmd);
    let value_flags: Vec<&str> = value_flags.iter().map(String::as_str).collect();
    let matches: Result<ArgMatches, clap::Error> =
        cmd.try_get_matches_from_mut(flags::go_flags(args, &value_flags));
    match matches.and_then(|m| T::from_arg_matches(&m)) {
        Ok(parsed) => Ok(parsed),
        Err(e) if e.kind() == clap::error::ErrorKind::DisplayHelp => {
            Err(usage(out, err, &cmd.render_help().to_string(), 0))
        }
        Err(e) => {
            let _ = write!(err, "{}", frame(&flags::flag_error_text(&e)));
            Err(usage(out, err, &cmd.render_help().to_string(), 1))
        }
    }
}

/// The top-level usage (ronin's own text, CR-6).
fn top_usage() -> String {
    let mut text = String::from("Usage: ronin <command> [options] [args]\n\nCommands:\n");
    let mut rows: Vec<(&str, &str)> = TOP.iter().map(|(n, _, a)| (*n, *a)).collect();
    rows.extend(GROUPS.iter().map(|(n, a, _)| (*n, *a)));
    rows.sort_unstable();
    for (name, about) in rows {
        let _ = writeln!(text, "    {name:<10} {about}");
    }
    text.push_str("\nRun 'ronin <command> -help' for a command's options.\n");
    text
}

/// A group's usage (ronin's own text, CR-6).
fn group_usage(group: &str, summary: &str, subs: &[(&str, Leaf, &str)]) -> String {
    let mut text =
        format!("ronin {group}: {summary}.\n\nRun one of these, then its flags and arguments:\n");
    for (name, _, about) in subs {
        let _ = writeln!(text, "    {name:<10} {about}");
    }
    text
}

/// Prints usage text on stdout and returns `code`, or 1 when stdout fails.
fn usage(out: &mut dyn Write, err: &mut dyn Write, text: &str, code: u8) -> u8 {
    match write!(out, "{text}") {
        Ok(()) => code,
        Err(e) => report(err, &e.to_string()),
    }
}

fn version(out: &mut dyn Write) -> std::io::Result<()> {
    writeln!(out, "ronin v{VERSION}")?;
    writeln!(out, "Nomad compatibility baseline: {COMPAT_BASELINE}")
}

/// Prints `message` and a newline on stderr; returns exit code 1.
fn report(err: &mut dyn Write, message: &str) -> u8 {
    let _ = writeln!(err, "{}", message.trim_end());
    1
}

#[cfg(test)]
mod tests {
    use super::*;

    // req: WIRE-006 (the agent's flags never print the -encrypt key)
    #[test]
    fn agent_args_debug_redacts_the_key() {
        let key = "c2VjcmV0LWtleS0xNmJ5dA==";
        let args = AgentArgs {
            encrypt: Some(key.into()),
            node: Some("n1".into()),
            ..AgentArgs::default()
        };
        for text in [
            format!("{args:?}"),
            format!("{:?}", Outcome::Agent(args.clone())),
        ] {
            assert!(!text.contains(key), "{text}");
            assert!(text.contains(r#"encrypt: Some("<redacted>")"#), "{text}");
            assert!(text.contains(r#"node: Some("n1")"#), "{text}");
            assert!(text.contains("retry_max: 0"), "{text}");
        }
        assert!(format!("{:?}", AgentArgs::default()).contains("encrypt: None"));
    }

    fn run_args(args: &[&str]) -> (Outcome, String, String) {
        let mut out = Vec::new();
        let mut err = Vec::new();
        let code = run(args, &|_| None, &mut std::io::empty(), &mut out, &mut err);
        (
            code,
            String::from_utf8(out).unwrap(),
            String::from_utf8(err).unwrap(),
        )
    }

    #[test]
    fn version_prints_version_and_baseline() {
        let (code, out, err) = run_args(&["ronin", "version"]);
        assert_eq!(code, Outcome::Exit(0));
        assert_eq!(
            out,
            format!("ronin v{VERSION}\nNomad compatibility baseline: 2.0.7\n")
        );
        assert_eq!(err, "");
    }

    // req: CLI-002 (no command and an unknown command exit 127, usage on
    // stdout, cli-basics/no-command, unknown-command)
    #[test]
    fn unknown_command_is_a_usage_error() {
        for args in [&["ronin", "frobnicate"][..], &["ronin"], &["ronin", "-x"]] {
            let (code, out, err) = run_args(args);
            assert_eq!(code, Outcome::Exit(127));
            assert!(out.starts_with("Usage: ronin <command>"), "{out}");
            assert!(
                out.contains("    status     List the jobs, or look up any ID\n"),
                "{out}"
            );
            assert_eq!(err, "");
        }
    }

    // req: CLI-002 (a group without a subcommand exits 1,
    // cli-basics/group-without-subcommand)
    #[test]
    fn group_without_subcommand_prints_its_usage() {
        for args in [&["ronin", "job"][..], &["ronin", "eval", "nope"]] {
            let (code, out, err) = run_args(args);
            assert_eq!(code, Outcome::Exit(1));
            assert!(
                out.starts_with(&format!("ronin {}: Work with ", args[1])),
                "{out}"
            );
            assert_eq!(err, "");
        }
        let (code, out, _) = run_args(&["ronin", "node", "-help"]);
        assert_eq!(code, Outcome::Exit(0));
        assert!(
            out.contains("    status     List the nodes or show one\n"),
            "{out}"
        );
    }

    // req: CLI-005 (unknown flags read as recorded, cli-basics/unknown-flag)
    #[test]
    fn unknown_flag_reads_like_go() {
        let (code, out, err) = run_args(&["ronin", "status", "-nope"]);
        assert_eq!(code, Outcome::Exit(1));
        assert_eq!(
            err,
            "flag provided but not defined: -nope\nError parsing arguments: \"flag provided but not defined: -nope\"\n"
        );
        assert!(out.contains("Usage: ronin status"), "{out}");
        // remove-peer frames it otherwise, and takes no -peer-address
        // (cli-cluster/remove-peer-address).
        let (code, _, err) = run_args(&[
            "ronin",
            "operator",
            "raft",
            "remove-peer",
            "-peer-address=a:1",
        ]);
        assert_eq!(code, Outcome::Exit(1));
        assert_eq!(
            err,
            "flag provided but not defined: -peer-address\nFailed to parse args: flag provided but not defined: -peer-address\n"
        );
    }

    // req: CLI-005 (parsing stops at the first positional argument,
    // cli-basics/flag-after-positional)
    #[test]
    fn flags_after_a_positional_argument_are_arguments() {
        let (code, out, err) = run_args(&["ronin", "job", "status", "web", "-json"]);
        assert_eq!(code, Outcome::Exit(1));
        assert_eq!(out, "");
        assert_eq!(
            err,
            "This command takes either no arguments or one: <job>\nFor additional help try 'nomad status -help'\n"
        );
        let (code, _, err) = run_args(&["ronin", "status", "a", "b"]);
        assert_eq!(code, Outcome::Exit(1));
        assert_eq!(
            err,
            format!(
                "{}\n{}\n",
                commands::ERR_STATUS_ARGS,
                commands::HELP_HINT_STATUS
            )
        );
    }

    // req: CLI-002 (the node writes are commands: a usage error, no request,
    // cli-nodes/eligibility-neither, drain-neither)
    #[test]
    fn node_writes_are_dispatched() {
        let (code, _, err) = run_args(&["ronin", "node", "eligibility", "n1"]);
        assert_eq!(code, Outcome::Exit(1));
        assert!(err.starts_with(commands::ERR_ELIGIBILITY_FLAGS), "{err}");
        let (code, _, err) = run_args(&["ronin", "node", "drain", "-yes", "n1"]);
        assert_eq!(code, Outcome::Exit(1));
        assert!(err.starts_with(commands::ERR_DRAIN_FLAGS), "{err}");
    }

    #[test]
    fn command_help_goes_to_stdout() {
        let (code, out, err) = run_args(&["ronin", "eval", "list", "-h"]);
        assert_eq!(code, Outcome::Exit(0));
        assert!(out.contains("--per-page"), "{out}");
        assert_eq!(err, "");
    }

    #[test]
    fn help_before_a_second_word_succeeds() {
        for help in ["-h", "-help", "--help"] {
            let (code, out, err) = run_args(&["ronin", "job", "periodic", help]);
            assert_eq!(code, Outcome::Exit(0), "{help}");
            assert!(out.contains("periodic force"), "{out}");
            assert_eq!(err, "");
        }
        let (code, _, _) = run_args(&["ronin", "job", "periodic", "nope"]);
        assert_eq!(code, Outcome::Exit(1));
    }

    // req: CLI-002 (`operator raft -h` is help, exit 0; without a
    // subcommand the usage, exit 1; cli-operator-status/operator-raft)
    #[test]
    fn operator_raft_group_help() {
        for (args, want) in [
            (&["ronin", "operator", "raft", "-h"][..], 0),
            (&["ronin", "operator", "raft"], 1),
            (&["ronin", "operator"], 1),
        ] {
            let (code, out, _) = run_args(args);
            assert_eq!(code, Outcome::Exit(want), "{args:?}");
            assert!(out.contains("raft list-peers"), "{out}");
        }
    }

    #[test]
    fn help_goes_to_stdout_with_success() {
        let (code, out, err) = run_args(&["ronin", "--help"]);
        assert_eq!(code, Outcome::Exit(0));
        assert!(out.contains("version"));
        assert_eq!(err, "");
    }

    fn agent(args: &[&str]) -> Result<AgentArgs, (u8, String)> {
        let mut out = Vec::new();
        let mut err = Vec::new();
        match run_outcome(args, &mut out, &mut err) {
            Outcome::Agent(a) => Ok(a),
            Outcome::Exit(code) => Err((code, String::from_utf8(err).unwrap())),
        }
    }

    fn run_outcome(args: &[&str], out: &mut Vec<u8>, err: &mut Vec<u8>) -> Outcome {
        run(
            args.iter().copied(),
            &|_| None,
            &mut std::io::empty(),
            out,
            err,
        )
    }

    // req: ARC-1 (the agent command line, single-dash flags as Nomad's)
    #[test]
    fn agent_dev_parses() {
        let a = agent(&[
            "ronin",
            "agent",
            "-dev",
            "-bind=0.0.0.0",
            "-region",
            "eu",
            "-dc",
            "dc2",
            "-node",
            "n1",
            "-encrypt",
            "a2V5",
        ])
        .unwrap();
        assert_eq!(
            a,
            AgentArgs {
                dev: true,
                bind: Some("0.0.0.0".into()),
                region: Some("eu".into()),
                dc: Some("dc2".into()),
                node: Some("n1".into()),
                config: vec![],
                encrypt: Some("a2V5".into()),
                retry_interval: std::time::Duration::from_secs(30),
                ..AgentArgs::default()
            }
        );
    }

    // req: ARC-1 (the server flags, as the public agent docs name them)
    #[test]
    fn agent_server_parses() {
        let a = agent(&[
            "ronin",
            "agent",
            "-server",
            "-data-dir",
            "d",
            "-bootstrap-expect",
            "3",
            "-retry-join",
            "a",
            "-retry-join",
            "b",
            "-retry-interval",
            "1s",
            "-retry-max",
            "2",
        ])
        .unwrap();
        assert!(a.server);
        assert!(!a.dev);
        assert_eq!(a.data_dir.as_deref(), Some("d"));
        assert_eq!(a.bootstrap_expect, 3);
        assert_eq!(a.retry_join, ["a", "b"]);
        assert_eq!(a.retry_interval, std::time::Duration::from_secs(1));
        assert_eq!(a.retry_max, 2);
        let a = agent(&["ronin", "agent", "-server"]).unwrap();
        assert_eq!(
            (a.bootstrap_expect, a.retry_interval, a.retry_max),
            (0, std::time::Duration::from_secs(30), 0)
        );
        let (code, err) =
            agent(&["ronin", "agent", "-server", "-retry-interval", "soon"]).unwrap_err();
        assert_eq!(code, 1);
        assert!(err.contains("soon"), "{err}");
    }

    #[test]
    fn double_dash_works_too() {
        let a = agent(&["ronin", "agent", "--dev", "--region=eu"]).unwrap();
        assert!(a.dev);
        assert_eq!(a.region.as_deref(), Some("eu"));
    }

    #[test]
    fn only_dev_or_server_agents_are_supported() {
        let (code, err) = agent(&["ronin", "agent", "-region", "eu"]).unwrap_err();
        assert_eq!(
            (code, err.trim_end()),
            (1, "only -dev or -server agents are supported yet")
        );
    }

    #[test]
    fn config_is_not_supported() {
        let (code, err) = agent(&["ronin", "agent", "-dev", "-config", "a.hcl"]).unwrap_err();
        assert_eq!((code, err.trim_end()), (1, ERR_NO_CONFIG));
    }

    #[test]
    fn unknown_agent_flags_are_usage_errors() {
        let (code, err) = agent(&["ronin", "agent", "-dev", "-frob"]).unwrap_err();
        assert_eq!(code, 1);
        assert!(err.contains("frob"), "{err}");
    }

    #[test]
    fn values_never_become_flags() {
        let a = agent(&["ronin", "agent", "-dev", "-bind", "-dev"]).unwrap();
        assert_eq!(a.bind.as_deref(), Some("-dev"));
        let a = agent(&["ronin", "agent", "-dev", "-node", "-x"]).unwrap();
        assert_eq!(a.node.as_deref(), Some("-x"));
    }

    #[test]
    fn agent_bool_flags_take_go_values() {
        let (code, err) = agent(&["ronin", "agent", "-dev=false"]).unwrap_err();
        assert_eq!((code, err.trim_end()), (1, ERR_NO_MODE));
        assert!(agent(&["ronin", "agent", "-dev=true"]).unwrap().dev);
        let (code, out, _) = run_args(&["ronin", "agent", "-help"]);
        assert_eq!(code, Outcome::Exit(0));
        assert!(out.contains("--bind"), "{out}");
    }

    #[test]
    fn version_ignores_its_arguments() {
        let (code, out, _) = run_args(&["ronin", "version", "-dev"]);
        assert_eq!(code, Outcome::Exit(0));
        assert!(out.starts_with("ronin v"));
    }

    struct Broken;

    impl Write for Broken {
        fn write(&mut self, _: &[u8]) -> std::io::Result<usize> {
            Err(std::io::Error::other("closed"))
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    #[test]
    fn write_failures_exit_non_zero() {
        let mut err = Vec::new();
        assert_eq!(
            run(
                ["ronin", "version"],
                &|_| None,
                &mut std::io::empty(),
                &mut Broken,
                &mut err
            ),
            Outcome::Exit(1)
        );
        assert_eq!(String::from_utf8(err).unwrap(), "closed\n");
        assert_eq!(
            run(
                ["ronin", "--help"],
                &|_| None,
                &mut std::io::empty(),
                &mut Broken,
                &mut Vec::new()
            ),
            Outcome::Exit(1)
        );
        Broken.flush().unwrap();
    }
}
