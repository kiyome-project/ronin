//! ronin's `cargo xtask`: the shared gates of `kiyome-xtask` (configured by
//! `xtask.toml`) plus ronin's own commands.
//!
//! | Command | Spec |
//! |---|---|
//! | `gotemplate-golden` | 06 §7: Go `text/template` goldens for `ronin-gotemplate` |
//! | `fixtures cli-proxy\|cli-plan\|cli-assemble` | 02 §3, 08 §5: record black-box CLI fixtures |
//! | `fixtures sched-record` | 08 §5, SCH-004: record scheduler scenarios (`compat-sched`) |
//! | `fixtures rpc-call` | 08 §5, WIRE-001: single RPC calls as a made-up node |
//! | `structs-gen` | ADR-0014: the shared generator plus ronin's field type overrides |
//! | everything else | [`kiyome_xtask::run`]: layers, coverage-gate, exemptions, trace, similarity, mutation-score, ui-vendor, fixtures record/diff, schema-check |

pub mod cli_fixtures;
pub mod gotemplate;
pub mod rpc_call;
pub mod sched_fixtures;
pub mod structs_gen;

use std::ffi::OsString;
use std::io::Write;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result};
use clap::{Parser, Subcommand};
use kiyome_xtask::fixtures;

#[derive(Debug, Parser)]
#[command(name = "xtask", about = "ronin repository tooling")]
struct Cli {
    /// Workspace root (defaults to the nearest ancestor directory holding xtask.toml).
    #[arg(long, global = true)]
    root: Option<PathBuf>,
    #[command(subcommand)]
    command: Command,
}

#[derive(Debug, Subcommand)]
enum Command {
    /// Generate (or check) Go text/template goldens for ronin-gotemplate.
    GotemplateGolden {
        /// Fail if the stored goldens differ instead of writing them.
        #[arg(long)]
        check: bool,
    },
    /// Generate (or check) ronin-structs from the wire schema.
    StructsGen {
        /// Fail if the generated file is stale instead of writing it.
        #[arg(long)]
        check: bool,
    },
    /// Record black-box CLI fixtures and scheduler scenarios.
    Fixtures {
        #[command(subcommand)]
        command: FixturesCommand,
    },
}

#[derive(Debug, Subcommand)]
enum FixturesCommand {
    /// Forward CLI requests to an agent and log every exchange (`fixtures/cli/record.sh`).
    CliProxy {
        /// Address to listen on.
        #[arg(long, default_value = "0.0.0.0:4747")]
        listen: String,
        /// Base URL of the agent.
        #[arg(long)]
        upstream: String,
        /// The exchange log (JSON lines) to write.
        #[arg(long)]
        log: PathBuf,
        /// The CLI scenario whose setup calls run when a step is marked.
        #[arg(long)]
        scenario: PathBuf,
    },
    /// Print the shell commands that run a CLI scenario's steps.
    CliPlan {
        /// The CLI scenario.
        scenario: PathBuf,
        /// `NOMAD_ADDR` for the steps: the proxy as the reference container sees it.
        #[arg(long, default_value = "http://host.containers.internal:4747")]
        address: String,
    },
    /// Join a proxy log and the step outputs into a normalised CLI recording.
    CliAssemble {
        /// The CLI scenario.
        scenario: PathBuf,
        /// The directory with `log.jsonl` and `<step>.stdout`, `.stderr`, `.exit`.
        raw: PathBuf,
        /// The recording to write.
        out: PathBuf,
        /// The `NOMAD_ADDR` the steps ran with, as given to `cli-plan`.
        #[arg(long, default_value = "http://host.containers.internal:4747")]
        address: String,
    },
    /// Record a scheduler scenario against a reference cluster (`fixtures/sched/record.sh`).
    SchedRecord {
        /// Base URL of the agent.
        #[arg(long)]
        target: String,
        /// The directory `<name>.json` goes to.
        #[arg(long)]
        out: PathBuf,
        /// The scheduler scenario.
        scenario: PathBuf,
    },
    /// Call a server's RPC port and print each answer (`devenv/scripts/rpc-errors.sh`).
    RpcCall {
        /// Address of the RPC port.
        #[arg(long)]
        addr: std::net::SocketAddr,
        /// The calls (JSON lines): `name`, `method`, `body`, `with`.
        #[arg(long)]
        calls: PathBuf,
        /// The seconds a call may take.
        #[arg(long, default_value_t = 720)]
        limit: u64,
    },
}

/// Runs xtask with the given arguments. Returns the process exit code.
pub fn run<I, T>(args: I, out: &mut dyn Write, err: &mut dyn Write) -> u8
where
    I: IntoIterator<Item = T>,
    T: Into<OsString> + Clone,
{
    let args: Vec<OsString> = args.into_iter().map(Into::into).collect();
    if !is_ronin_command(&args) {
        let help = is_top_level_help(&args);
        let (mut shared_out, mut shared_err) = (&mut *out, &mut *err);
        let code = kiyome_xtask::run(args, &mut shared_out, &mut shared_err);
        if code == 0 && help {
            let _ = out.write_all(RONIN_HELP.as_bytes());
        }
        return code;
    }
    let cli = match Cli::try_parse_from(args) {
        Ok(cli) => cli,
        Err(e) => {
            let target: &mut dyn Write = if e.use_stderr() { err } else { out };
            let _ = write!(target, "{}", e.render());
            return if e.use_stderr() { 2 } else { 0 };
        }
    };
    let root = cli.root.clone().unwrap_or_else(default_root);
    match execute(cli.command, &root, out) {
        Ok(()) => 0,
        Err(e) => {
            let _ = writeln!(err, "error: {e:#}");
            1
        }
    }
}

/// The first two words that are neither options nor the value of `--root`.
fn words(args: &[OsString]) -> Vec<std::borrow::Cow<'_, str>> {
    let mut words = Vec::new();
    let mut rest = args.iter().skip(1).map(|a| a.to_string_lossy());
    while let Some(arg) = rest.next() {
        if arg == "--root" {
            rest.next();
        } else if !arg.starts_with('-') {
            words.push(arg);
        }
        if words.len() == 2 {
            break;
        }
    }
    words
}

/// True for `gotemplate-golden`, `structs-gen`, `fixtures cli-*`,
/// `fixtures sched-record` and `fixtures rpc-call`.
fn is_ronin_command(args: &[OsString]) -> bool {
    match words(args).as_slice() {
        [first, ..] if first == "gotemplate-golden" || first == "structs-gen" => true,
        [first, second] => {
            first == "fixtures"
                && (second.starts_with("cli-") || second == "sched-record" || second == "rpc-call")
        }
        _ => false,
    }
}

/// True for the top-level help (`--help`, `-h` or `help` without a command).
fn is_top_level_help(args: &[OsString]) -> bool {
    match words(args).as_slice() {
        [] => args.iter().skip(1).any(|a| a == "--help" || a == "-h"),
        [only] => only == "help",
        _ => false,
    }
}

/// Appended to the shared top-level help: the commands only ronin has.
const RONIN_HELP: &str = "\nronin's own commands (see `xtask <command> --help`):\n  \
                          gotemplate-golden                          Generate (or check) Go text/template goldens for ronin-gotemplate\n  \
                          fixtures cli-proxy|cli-plan|cli-assemble   Record black-box CLI fixtures\n  \
                          fixtures sched-record                      Record a scheduler scenario\n  \
                          fixtures rpc-call                          Call a server's RPC port\n";

/// The nearest ancestor of the current directory that holds `xtask.toml`,
/// as in `kiyome_xtask`.
fn default_root() -> PathBuf {
    let cwd = std::env::current_dir().unwrap_or_else(|_| PathBuf::from("."));
    cwd.ancestors()
        .find(|dir| dir.join(kiyome_xtask::config::FILE).is_file())
        .map_or(cwd.clone(), Path::to_path_buf)
}

fn execute(command: Command, root: &Path, out: &mut dyn Write) -> Result<()> {
    match command {
        Command::GotemplateGolden { check } => {
            writeln!(
                out,
                "{}",
                gotemplate::run(root, &gotemplate::GoCommand::default(), check)?
            )?;
            Ok(())
        }
        Command::StructsGen { check } => {
            writeln!(out, "{}", structs_gen::run(root, check)?)?;
            Ok(())
        }
        Command::Fixtures { command } => fixtures_command(command, root, out),
    }
}

fn fixtures_command(command: FixturesCommand, root: &Path, out: &mut dyn Write) -> Result<()> {
    match command {
        FixturesCommand::CliProxy {
            listen,
            upstream,
            log,
            scenario,
        } => {
            let scenario = cli_fixtures::CliScenario::load(&root.join(scenario))?;
            let config = kiyome_xtask::load_config(root)?;
            let index_header = &config.fixtures()?.index_header;
            let proxy =
                cli_fixtures::Proxy::new(&upstream, &root.join(log), scenario, root, index_header)?;
            let listener = std::net::TcpListener::bind(&listen)
                .with_context(|| format!("listening on {listen}"))?;
            writeln!(out, "cli-proxy: listening on {listen}")?;
            out.flush()?;
            cli_fixtures::serve(listener, std::sync::Arc::new(proxy))?;
            writeln!(out, "cli-proxy: stopped")?;
            Ok(())
        }
        FixturesCommand::CliPlan { scenario, address } => {
            let scenario = cli_fixtures::CliScenario::load(&root.join(scenario))?;
            write!(out, "{}", cli_fixtures::plan(&scenario, &address))?;
            Ok(())
        }
        FixturesCommand::CliAssemble {
            scenario,
            raw,
            out: file,
            address,
        } => {
            let scenario = cli_fixtures::CliScenario::load(&root.join(scenario))?;
            let raw = root.join(raw);
            let log = std::fs::read_to_string(raw.join("log.jsonl"))
                .with_context(|| format!("reading {}", raw.join("log.jsonl").display()))?;
            let recording = cli_fixtures::assemble(&scenario, &log, &raw, &address)?;
            let file = root.join(file);
            fixtures::write(&file, &recording)?;
            let steps = scenario.steps.len();
            let (name, file) = (&scenario.name, file.display());
            writeln!(out, "assembled {name} ({steps} steps) to {file}")?;
            Ok(())
        }
        FixturesCommand::SchedRecord {
            target,
            out: dir,
            scenario,
        } => {
            let scenario = sched_fixtures::Scenario::load(&root.join(scenario))?;
            let transport = fixtures::HttpTransport::default();
            let client = sched_fixtures::Client::new(&target, &transport);
            let file = sched_fixtures::record_to(&scenario, &client, &root.join(dir))?;
            writeln!(out, "recorded {} to {}", scenario.name, file.display())?;
            Ok(())
        }
        FixturesCommand::RpcCall { addr, calls, limit } => {
            let file = root.join(calls);
            let context = || format!("reading {}", file.display());
            let calls = std::fs::read_to_string(&file).with_context(context)?;
            let limit = std::time::Duration::from_secs(limit);
            rpc_call::run(addr, &calls, limit, out).with_context(context)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The xtask.toml `fixtures cli-proxy` reads its index header from.
    const CONFIG: &str = "product = \"t\"\n[similarity]\ncorpus_envs = []\nsources = []\n\
                          [fixtures]\nindex_header = \"x-nomad-index\"\n";

    fn run_args(args: &[&str]) -> (u8, String, String) {
        let mut out = Vec::new();
        let mut err = Vec::new();
        let code = run(args, &mut out, &mut err);
        (
            code,
            String::from_utf8(out).unwrap(),
            String::from_utf8(err).unwrap(),
        )
    }

    #[test]
    fn help_and_usage_errors() {
        let (code, out, _) = run_args(&["xtask", "--help"]);
        assert_eq!(code, 0);
        assert!(out.contains("coverage-gate"), "delegated: {out}");
        assert!(out.ends_with(RONIN_HELP), "ronin's commands named: {out}");
        let (_, out, _) = run_args(&["xtask", "help"]);
        assert!(out.ends_with(RONIN_HELP));
        let (_, out, _) = run_args(&["xtask", "-h"]);
        assert!(out.ends_with(RONIN_HELP));
        let (_, out, _) = run_args(&["xtask", "layers", "--help"]);
        assert!(
            !out.contains("gotemplate-golden"),
            "subcommand help unchanged"
        );
        let (code, _, err) = run_args(&["xtask", "bogus"]);
        assert_eq!(code, 2);
        assert!(err.contains("bogus"));
        let (code, out, _) = run_args(&["xtask", "fixtures", "cli-plan", "--help"]);
        assert_eq!(code, 0);
        assert!(out.contains("--address"), "ronin's own: {out}");
        let (code, _, err) = run_args(&["xtask", "gotemplate-golden", "--bogus"]);
        assert_eq!(code, 2);
        assert!(err.contains("--bogus"));
    }

    #[test]
    fn ronin_commands_are_told_apart() {
        let words = |args: &[&str]| {
            let args: Vec<OsString> = args.iter().map(OsString::from).collect();
            is_ronin_command(&args)
        };
        assert!(words(&["xtask", "gotemplate-golden", "--check"]));
        assert!(words(&[
            "xtask", "--root", "fixtures", "fixtures", "cli-plan", "s"
        ]));
        assert!(words(&["xtask", "fixtures", "--root=r", "cli-assemble"]));
        assert!(words(&["xtask", "fixtures", "sched-record", "s.toml"]));
        assert!(words(&["xtask", "fixtures", "rpc-call"]));
        assert!(words(&["xtask", "structs-gen", "--check"]));
        assert!(!words(&["xtask", "fixtures", "sched-diff"]));
        assert!(!words(&["xtask", "trace", "--out", "d"]));
        assert!(!words(&["xtask", "fixtures", "record", "cli-x"]));
        assert!(!words(&["xtask", "--root", "gotemplate-golden", "layers"]));
        assert!(!words(&["xtask", "fixtures"]));
        assert!(!words(&["xtask", "--root"]));
    }

    #[test]
    fn default_root_is_workspace() {
        assert!(default_root().join("Cargo.toml").exists());
        assert!(default_root().join("xtask.toml").is_file());
    }

    #[test]
    fn cli_fixture_commands() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().to_str().unwrap();
        std::fs::write(
            dir.path().join("s.toml"),
            "name = \"s\"\n[[step]]\nname = \"a\"\nargs = [\"status\"]\n",
        )
        .unwrap();
        let (code, out, _) = run_args(&["xtask", "--root", root, "fixtures", "cli-plan", "s.toml"]);
        assert_eq!(code, 0);
        assert!(out.starts_with(
            "mark 'a'\nif podman exec -e 'NOMAD_ADDR=http://host.containers.internal:4747'"
        ));

        std::fs::create_dir(dir.path().join("raw")).unwrap();
        std::fs::write(dir.path().join("raw/log.jsonl"), "{\"step\":\"a\"}\n").unwrap();
        for (ext, text) in [
            ("stdout", "No running jobs\n"),
            ("stderr", ""),
            ("exit", "0\n"),
        ] {
            std::fs::write(dir.path().join(format!("raw/a.{ext}")), text).unwrap();
        }
        let (code, out, err) = run_args(&[
            "xtask",
            "--root",
            root,
            "fixtures",
            "cli-assemble",
            "s.toml",
            "raw",
            "out/s.json",
        ]);
        assert_eq!(code, 0, "{err}");
        assert!(out.starts_with("assembled s (1 steps)"));
        let rec = fixtures::read(&dir.path().join("out/s.json")).unwrap();
        assert_eq!(rec["steps"][0]["stdout"], "No running jobs\n");
        let (code, _, err) = run_args(&[
            "xtask",
            "--root",
            root,
            "fixtures",
            "cli-assemble",
            "s.toml",
            "nope",
            "out/s.json",
        ]);
        assert_eq!(code, 1);
        assert!(err.contains("log.jsonl"));
    }

    #[test]
    fn cli_proxy_command_runs_until_stopped() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().to_str().unwrap();
        std::fs::write(dir.path().join("s.toml"), "name = \"s\"\nstep = []\n").unwrap();
        std::fs::write(dir.path().join("xtask.toml"), CONFIG).unwrap();
        let port = std::net::TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .port();
        let listen = format!("127.0.0.1:{port}");
        let args: Vec<String> = [
            "xtask",
            "--root",
            root,
            "fixtures",
            "cli-proxy",
            "--listen",
            &listen,
            "--upstream",
            "http://127.0.0.1:1",
            "--log",
            "raw/proxy.jsonl",
            "--scenario",
            "s.toml",
        ]
        .iter()
        .map(ToString::to_string)
        .collect();
        let proxy = std::thread::spawn(move || {
            let mut out = Vec::new();
            let mut err = Vec::new();
            let refs: Vec<&str> = args.iter().map(String::as_str).collect();
            let code = run(refs.as_slice(), &mut out, &mut err);
            (code, String::from_utf8(out).unwrap())
        });
        // No loop: whether it goes round would hang on timing, and so its coverage.
        let tries = std::iter::repeat_with(|| {
            std::thread::sleep(std::time::Duration::from_millis(20));
            std::net::TcpStream::connect(&listen)
        });
        let mut stream = tries.take(500).find_map(Result::ok).unwrap();
        stream.write_all(b"PUT /__stop HTTP/1.1\r\n\r\n").unwrap();
        let (code, out) = proxy.join().unwrap();
        assert_eq!(code, 0);
        assert!(out.ends_with("cli-proxy: stopped\n"), "{out}");
        let (code, _, err) = run_args(&[
            "xtask",
            "--root",
            root,
            "fixtures",
            "cli-proxy",
            "--listen",
            "nope",
            "--upstream",
            "http://127.0.0.1:1",
            "--log",
            "raw/proxy.jsonl",
            "--scenario",
            "s.toml",
        ]);
        assert_eq!(code, 1);
        assert!(err.contains("listening on nope"));
    }

    // req: SCH-004 (a command with a missing input names it and fails)
    #[test]
    fn commands_fail_on_missing_inputs() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().to_str().unwrap();
        for args in [
            &["gotemplate-golden", "--check"][..],
            &["fixtures", "cli-plan", "nope.toml"],
            &[
                "fixtures",
                "cli-proxy",
                "--listen",
                "127.0.0.1:0",
                "--upstream",
                "http://127.0.0.1:1",
                "--log",
                "l",
                "--scenario",
                "nope.toml",
            ],
        ] {
            let (code, _, err) = run_args(&[&["xtask", "--root", root][..], args].concat());
            assert_eq!(code, 1, "{args:?}");
            assert!(err.starts_with("error: "), "{err}");
        }
    }

    // req: API-002 (structs-gen checks the generated types against the schema)
    #[test]
    fn structs_gen_command() {
        let repo = format!("{}/..", env!("CARGO_MANIFEST_DIR"));
        let (code, out, _) = run_args(&["xtask", "--root", &repo, "structs-gen", "--check"]);
        assert_eq!(code, 0);
        assert!(out.contains("up to date"), "{out}");
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().to_str().unwrap();
        let (code, _, err) = run_args(&["xtask", "--root", root, "structs-gen", "--check"]);
        assert_eq!(code, 1);
        assert!(err.starts_with("error: "), "{err}");
    }

    // req: SCH-004 (the recorder drives an agent and writes the sched schema)
    #[test]
    fn sched_record_command() {
        use std::io::{BufRead, BufReader, Read};
        // An agent that answers every call alike: no node, no allocation,
        // and every evaluation complete.
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let target = format!("http://{}", listener.local_addr().unwrap());
        std::thread::spawn(move || {
            for stream in listener.incoming().flatten() {
                let mut reader = BufReader::new(stream.try_clone().unwrap());
                let mut length = 0;
                let mut line = String::new();
                while reader.read_line(&mut line).unwrap() > 2 {
                    if let Some(n) = line.to_ascii_lowercase().strip_prefix("content-length:") {
                        length = n.trim().parse().unwrap();
                    }
                    line.clear();
                }
                reader.read_exact(&mut vec![0; length]).unwrap();
                let body = r#"{"EvalID":"e","Status":"complete"}"#;
                let mut w = stream;
                write!(
                    w,
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                )
                .unwrap();
            }
        });
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().to_str().unwrap();
        std::fs::create_dir_all(dir.path().join("jobs")).unwrap();
        std::fs::create_dir_all(dir.path().join("scenarios")).unwrap();
        std::fs::write(dir.path().join("jobs/j.json"), r#"{"Job":{"ID":"j"}}"#).unwrap();
        std::fs::write(
            dir.path().join("scenarios/s.toml"),
            "name = \"s\"\ndeterministic = true\nruns = 1\nsource = \"d\"\n[[step]]\nname = \"a\"\njob = \"j.json\"\n",
        )
        .unwrap();
        let args = [
            "xtask",
            "--root",
            root,
            "fixtures",
            "sched-record",
            "--out",
            "out",
        ];
        let (code, out, err) =
            run_args(&[&args[..], &["--target", &target, "scenarios/s.toml"]].concat());
        assert_eq!(code, 0, "{err}");
        assert!(out.starts_with("recorded s to "), "{out}");
        let rec = fixtures::read(&dir.path().join("out/s.json")).unwrap();
        assert_eq!(
            rec["steps"][0]["runs"][0]["evaluation"]["Status"],
            "complete"
        );
        let (code, _, err) =
            run_args(&[&args[..], &["--target", "http://127.0.0.1:1", "nope.toml"]].concat());
        assert_eq!(code, 1);
        assert!(err.contains("nope.toml"), "{err}");
    }

    // What a server answers: `tests/rpc_call.rs`.
    #[test]
    fn rpc_call_command() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().to_str().unwrap();
        std::fs::write(dir.path().join("none.jsonl"), "").unwrap();
        let args = ["xtask", "--root", root, "fixtures", "rpc-call"];
        let args = [&args[..], &["--addr", "127.0.0.1:1", "--calls"]].concat();
        let (code, out, err) = run_args(&[&args[..], &["none.jsonl"]].concat());
        assert_eq!((code, out.as_str()), (0, ""), "{err}");
        let (code, _, err) = run_args(&[&args[..], &["nope.jsonl"]].concat());
        assert_eq!(code, 1);
        assert!(err.contains("nope.jsonl"), "{err}");
    }

    #[test]
    fn errors_are_reported_on_stderr() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().to_str().unwrap();
        let (code, _, err) = run_args(&["xtask", "--root", root, "exemptions", "--check"]);
        assert_eq!(code, 1);
        assert!(err.starts_with("error: "));
    }
}
