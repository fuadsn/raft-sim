use crate::raft::Role;
use crate::scenarios::Scenario;
use crate::sim::{Event, Simulator, Stage, Trace};
use crate::{html, json};
use std::ffi::OsString;
use std::fs::File;
use std::io::{self, BufWriter, Write};
use std::path::{Path, PathBuf};
use std::str::FromStr;

pub const HELP: &str = "\
raft-sim 0.1.0
Deterministic Raft consensus simulator

Usage: raft-sim [OPTIONS]

  --scenario NAME     Workload (default normal)
  --seed N            Unsigned 64-bit seed (default 1)
  --ticks N           Number of virtual ticks (default 240)
  --nodes N           Cluster size (default 5)
  --min-latency N     Minimum one-way message latency in ticks
  --max-latency N     Maximum one-way message latency in ticks
  --drop-rate P       Independent packet loss probability from 0 to 1
  --ascii             Print the milestone timeline (default without exports)
  --json PATH         Write the complete structured trace
  --html PATH         Write the standalone interactive trace viewer
  --list-scenarios    List built-in workloads
  --help, -h          Show this help
";

#[derive(Debug)]
pub enum Cli {
    Help,
    List,
    Run(Options),
}

#[derive(Debug)]
pub struct Options {
    pub scenario: Scenario,
    pub seed: u64,
    pub ticks: u64,
    pub nodes: usize,
    pub min_latency: Option<u64>,
    pub max_latency: Option<u64>,
    pub drop_rate: Option<f64>,
    pub ascii: bool,
    pub json: Option<PathBuf>,
    pub html: Option<PathBuf>,
}

impl Default for Options {
    fn default() -> Self {
        Self {
            scenario: Scenario::Normal,
            seed: 1,
            ticks: 240,
            nodes: 5,
            min_latency: None,
            max_latency: None,
            drop_rate: None,
            ascii: false,
            json: None,
            html: None,
        }
    }
}

pub fn parse(args: impl IntoIterator<Item = OsString>) -> Result<Cli, String> {
    let mut options = Options::default();
    let mut args = args.into_iter();
    while let Some(arg) = args.next() {
        let flag = arg.to_str().ok_or("option name must be UTF-8")?;
        let mut value = || {
            args.next()
                .filter(|s| !s.to_string_lossy().starts_with("--"))
                .ok_or_else(|| format!("missing value for {flag}"))
        };
        match flag {
            "--help" | "-h" => return Ok(Cli::Help),
            "--list-scenarios" => return Ok(Cli::List),
            "--ascii" => options.ascii = true,
            "--scenario" => options.scenario = value_arg(value()?, flag)?,
            "--seed" => options.seed = value_arg(value()?, flag)?,
            "--ticks" => options.ticks = value_arg(value()?, flag)?,
            "--nodes" => options.nodes = value_arg(value()?, flag)?,
            "--min-latency" => options.min_latency = Some(value_arg(value()?, flag)?),
            "--max-latency" => options.max_latency = Some(value_arg(value()?, flag)?),
            "--drop-rate" => options.drop_rate = Some(value_arg(value()?, flag)?),
            "--json" => options.json = Some(value()?.into()),
            "--html" => options.html = Some(value()?.into()),
            _ => return Err(format!("unknown option {flag:?}. Use --help for usage")),
        }
    }
    if options.json.is_some() && options.json == options.html {
        return Err("JSON and HTML need distinct paths".into());
    }
    Ok(Cli::Run(options))
}

fn value_arg<T: FromStr>(s: OsString, flag: &str) -> Result<T, String>
where
    T::Err: std::fmt::Display,
{
    s.to_str()
        .ok_or_else(|| format!("invalid UTF-8 in {flag}"))?
        .parse()
        .map_err(|e| format!("invalid {flag} value {s:?}: {e}"))
}

pub fn execute(cli: Cli, out: &mut impl Write) -> Result<(), String> {
    let options = match cli {
        Cli::Help => return out.write_all(HELP.as_bytes()).map_err(|e| e.to_string()),
        Cli::List => {
            for scenario in Scenario::ALL {
                writeln!(out, "{:<16} {}", scenario.name(), scenario.description())
                    .map_err(|e| e.to_string())?;
            }
            return Ok(());
        }
        Cli::Run(options) => options,
    };
    let mut config = options.scenario.config();
    config.seed = options.seed;
    config.nodes = options.nodes;
    if let Some(min) = options.min_latency {
        config.min_latency = min;
    }
    if let Some(max) = options.max_latency {
        config.max_latency = max;
    }
    if let Some(rate) = options.drop_rate {
        config.drop_rate = rate;
    }
    let mut sim = Simulator::new(config)?;
    let result = options.scenario.run(&mut sim, options.ticks);
    let trace = sim.trace();
    if result.is_err() && trace.frames.is_empty() {
        return result;
    }
    if let Some(path) = &options.json {
        export(path, |w| json::write(trace, w))?;
    }
    if let Some(path) = &options.html {
        export(path, |w| html::write(trace, w))?;
    }
    if options.ascii || (options.html.is_none() && options.json.is_none()) {
        ascii(trace, out).map_err(|e| e.to_string())?;
    }
    result.map_err(|e| format!("{} seed {}: {e}", options.scenario, options.seed))
}

fn export(
    path: &Path,
    write: impl FnOnce(&mut BufWriter<File>) -> io::Result<()>,
) -> Result<(), String> {
    let save = || -> io::Result<()> {
        let mut out = BufWriter::new(File::create(path)?);
        write(&mut out)?;
        out.flush()
    };
    save().map_err(|e| format!("{}: {e}", path.display()))
}

fn milestone(event: &Event) -> Option<String> {
    Some(match event {
        Event::Rpc { .. } => return None,
        Event::Election { node, term } => format!("n{node} campaigns T{term}"),
        Event::RoleChanged {
            role: Role::Candidate,
            ..
        } => return None,
        Event::RoleChanged { node, role, term } => format!("n{node} {} T{term}", role.as_str()),
        Event::Partition { .. } => "partition".into(),
        Event::Heal => "heal".into(),
        Event::Link { from, to, blocked } => format!(
            "n{from}->n{to} {}",
            if *blocked { "blocked" } else { "open" }
        ),
        Event::Crash { node } => format!("n{node} crashed"),
        Event::Restart { node } => format!("n{node} restarted"),
        Event::Client {
            node,
            command,
            accepted_index,
        } => match accepted_index {
            Some(i) => format!("n{node} accepts {command} @{i}"),
            None => format!("n{node} rejects {command}"),
        },
        Event::Committed { index, entry, .. } => format!("commit @{index} {}", entry.command),
    })
}

pub fn ascii(trace: &Trace, out: &mut impl Write) -> io::Result<()> {
    writeln!(
        out,
        "raft-sim  scenario={}  seed={}  nodes={}",
        trace.scenario, trace.config.seed, trace.config.nodes
    )?;
    writeln!(
        out,
        "role/term/commit   F follower   C candidate   L leader   X crashed"
    )?;
    write!(out, "{:>5}", "tick")?;
    for id in 0..trace.config.nodes {
        write!(out, " | {:>8}", format!("n{id}"))?;
    }
    writeln!(out, " | network | events")?;
    for (i, frame) in trace.frames.iter().enumerate() {
        let mut notes: Vec<_> = frame.events.iter().filter_map(milestone).collect();
        if i > 0
            && i + 1 < trace.frames.len()
            && notes.is_empty()
            && frame.violation.is_none()
            && trace.frames[i - 1].nodes == frame.nodes
        {
            continue;
        }
        write!(out, "{:>5}", frame.tick)?;
        for n in &frame.nodes {
            let r = if n.alive {
                match n.role {
                    Role::Follower => 'F',
                    Role::Candidate => 'C',
                    Role::Leader => 'L',
                }
            } else {
                'X'
            };
            write!(
                out,
                " | {:>8}",
                format!("{r}/{}/{}", n.term, n.commit_index)
            )?;
        }
        let groups: Vec<_> = frame
            .topology
            .groups
            .iter()
            .map(|g| g.iter().map(usize::to_string).collect::<Vec<_>>().join(","))
            .collect();
        write!(out, " | [{}]", groups.join("]["))?;
        for (a, b) in &frame.topology.blocked_links {
            write!(out, " !{a}->{b}")?;
        }
        let drops = frame
            .events
            .iter()
            .filter(|e| {
                matches!(
                    e,
                    Event::Rpc {
                        stage: Stage::Dropped(_),
                        ..
                    }
                )
            })
            .count();
        if drops > 0 {
            notes.push(format!("{drops} dropped"));
        }
        if let Some(v) = &frame.violation {
            notes.push(v.to_string());
        }
        writeln!(out, " | {}", notes.join(", "))?;
    }
    let s = &trace.stats;
    writeln!(
        out,
        "ticks={} sent={} delivered={} dropped={} in_flight={}",
        s.ticks,
        s.sent,
        s.delivered,
        s.dropped,
        s.in_flight()
    )?;
    writeln!(
        out,
        "elections={} leaders={} committed_commands={} invariants_verified={}",
        s.elections, s.leaders_elected, s.committed_commands, s.invariants_verified
    )
}
