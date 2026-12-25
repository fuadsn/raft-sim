use raft_sim::raft::Command;
use raft_sim::scenarios::Scenario;
use raft_sim::sim::{Action, Config, Event, Simulator, Stage};
use raft_sim::{html, json};
use std::collections::BTreeSet;
use std::fs;
use std::path::PathBuf;
use std::process::{Command as Process, Output};
use std::sync::atomic::{AtomicUsize, Ordering};

fn invoke(args: &[&str]) -> Output {
    Process::new(env!("CARGO_BIN_EXE_raft-sim"))
        .args(args)
        .output()
        .unwrap()
}

struct TempDir(PathBuf);
impl TempDir {
    fn new() -> Self {
        static ID: AtomicUsize = AtomicUsize::new(0);
        let path = std::env::temp_dir().join(format!(
            "raft-sim-test-{}-{}",
            std::process::id(),
            ID.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir(&path).unwrap();
        Self(path)
    }
}
impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn embedded(html: &str) -> &str {
    html.split_once("<script id=\"trace\" type=\"application/json\">")
        .unwrap()
        .1
        .split_once("</script>")
        .unwrap()
        .0
}

#[test]
fn binary_writes_both_exports_with_identical_trace_data_and_offline_controls() {
    let dir = TempDir::new();
    let result = Process::new(env!("CARGO_BIN_EXE_raft-sim"))
        .current_dir(&dir.0)
        .args([
            "--scenario",
            "partition-heal",
            "--ticks",
            "110",
            "--seed",
            "7",
            "--ascii",
            "--html",
            "view.html",
            "--json",
            "trace.json",
        ])
        .output()
        .unwrap();
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
    let ascii = String::from_utf8(result.stdout).unwrap();
    assert!(
        ascii.contains("partition")
            && ascii.contains("heal")
            && ascii.contains("ticks=110")
            && ascii.contains("invariants_verified=440")
    );
    let html = fs::read_to_string(dir.0.join("view.html")).unwrap();
    let json = fs::read_to_string(dir.0.join("trace.json")).unwrap();
    assert_eq!(embedded(&html), json);
    assert!(json.contains(r#""safe":true"#) && json.contains(r#""stage":"dropped""#));
    for id in [
        "scrub", "play", "prev", "next", "topology", "traffic", "cards", "faults", "safety",
    ] {
        assert!(html.contains(&format!("id=\"{id}\"")));
    }
    for remote in [
        "http://",
        "https://",
        "<script src=",
        "<link ",
        "@import",
        "fetch(",
    ] {
        assert!(!html.contains(remote), "viewer contains {remote:?}");
    }
}

#[test]
fn hostile_kv_remains_data_in_json_and_the_html_document() {
    let mut sim = Simulator::new(Config {
        nodes: 1,
        seed: u64::MAX,
        ..Config::default()
    })
    .unwrap();
    sim.run(40).unwrap();
    let command = Command::Set(
        "</script><script>boom()</script>".into(),
        "line\n\"\\\0\u{2028}❄".into(),
    );
    sim.schedule(
        40,
        Action::Submit {
            node: 0,
            command: command.clone(),
        },
    )
    .unwrap();
    sim.step().unwrap();
    assert!(sim.has_applied(&command));
    let data = json::to_string(sim.trace());
    assert!(data.contains(r#"\u003c/script\u003e\u003cscript\u003e"#));
    assert!(data.contains(r#"line\n\"\\\u0000\u2028❄"#));
    assert!(!data.contains("</script>"));
    let mut bytes = Vec::new();
    html::write(sim.trace(), &mut bytes).unwrap();
    let doc = String::from_utf8(bytes).unwrap();
    assert_eq!(embedded(&doc), data);
    assert!(doc.contains("data-seed=\"18446744073709551615\""));
    assert_eq!(doc.matches("</script>").count(), 2);
}

#[test]
fn identical_configuration_produces_byte_identical_replays() {
    fn replay(seed: u64) -> String {
        let mut cfg = Scenario::FlakyNetwork.config();
        cfg.seed = seed;
        let mut sim = Simulator::new(cfg).unwrap();
        Scenario::FlakyNetwork.run(&mut sim, 85).unwrap();
        json::to_string(sim.trace())
    }
    assert_eq!(replay(42), replay(42));
    assert_ne!(replay(42), replay(43));
}

#[test]
fn trace_ids_account_for_in_flight_packets_and_each_terminal_event() {
    let mut sim = Simulator::new(Scenario::FlakyNetwork.config()).unwrap();
    Scenario::FlakyNetwork.run(&mut sim, 180).unwrap();
    let mut sent = BTreeSet::new();
    let mut terminal = BTreeSet::new();
    let (mut delivered, mut dropped) = (0, 0);
    for e in sim.trace().frames.iter().flat_map(|f| &f.events) {
        if let Event::Rpc { stage, message } = e {
            match stage {
                Stage::Sent => assert!(sent.insert(message.id)),
                Stage::Delivered | Stage::Dropped(_) => {
                    assert!(sent.contains(&message.id) && terminal.insert(message.id));
                    if *stage == Stage::Delivered {
                        delivered += 1;
                    } else {
                        dropped += 1;
                    }
                }
            }
        }
    }
    let s = &sim.trace().stats;
    assert_eq!(
        (s.sent, s.delivered, s.dropped),
        (sent.len() as u64, delivered, dropped)
    );
    assert_eq!(s.in_flight(), (sent.len() - terminal.len()) as u64);
}

#[test]
fn command_line_lists_help_scenarios_and_defaults_to_ascii() {
    let list = invoke(&["--list-scenarios"]);
    assert!(list.status.success());
    let text = String::from_utf8(list.stdout).unwrap();
    for s in Scenario::ALL {
        assert!(text.contains(s.name()));
    }
    assert!(String::from_utf8(invoke(&["--help"]).stdout)
        .unwrap()
        .contains("--min-latency"));
    let output = invoke(&[
        "--nodes",
        "1",
        "--seed",
        "18446744073709551615",
        "--ticks",
        "45",
        "--min-latency",
        "0",
        "--max-latency",
        "0",
        "--drop-rate",
        "0",
    ]);
    assert!(output.status.success());
    let ascii = String::from_utf8(output.stdout).unwrap();
    assert!(ascii.contains("seed=18446744073709551615") && ascii.contains("committed_commands=5"));
    let empty = invoke(&["--ticks", "0"]);
    assert!(
        empty.status.success()
            && String::from_utf8(empty.stdout)
                .unwrap()
                .contains("invariants_verified=0")
    );
}

#[test]
fn cli_reports_input_errors_and_export_io_failures() {
    for args in [
        vec!["--bad"],
        vec!["--seed"],
        vec!["--ticks", "-2"],
        vec!["--nodes", "0"],
        vec!["--scenario", "missing"],
        vec!["--drop-rate", "NaN"],
        vec!["--min-latency", "4", "--max-latency", "1"],
        vec!["--scenario", "leader-crash", "--nodes", "2"],
        vec!["--json", "--ascii"],
        vec!["--json", "same", "--html", "same"],
    ] {
        let result = invoke(&args);
        assert!(
            !result.status.success() && !result.stderr.is_empty(),
            "args {args:?}"
        );
    }
    let dir = TempDir::new();
    let io_error = invoke(&["--ticks", "0", "--json", dir.0.to_str().unwrap()]);
    assert!(!io_error.status.success());
    assert!(String::from_utf8(io_error.stderr)
        .unwrap()
        .contains(dir.0.to_str().unwrap()));
}
