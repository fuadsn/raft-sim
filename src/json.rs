//! Streaming trace serialization. String escaping also permits embedding in an HTML script element.

use crate::invariants::{Invariant, Violation};
use crate::raft::{AppendResult, Command, Entry, Kv, Rpc, Timing};
use crate::sim::{Config, Event, Frame, NodeState, Stage, Stats, Trace};
use std::collections::BTreeSet;
use std::io::{self, Write};

trait Json {
    fn encode(&self, w: &mut dyn Write) -> io::Result<()>;
}

impl<T: Json + ?Sized> Json for &T {
    fn encode(&self, w: &mut dyn Write) -> io::Result<()> {
        (*self).encode(w)
    }
}

impl Json for str {
    fn encode(&self, w: &mut dyn Write) -> io::Result<()> {
        w.write_all(b"\"")?;
        let mut start = 0;
        for (i, c) in self.char_indices() {
            let escape: &[u8] = match c {
                '"' => br#"\""#,
                '\\' => br"\\",
                '\n' => br"\n",
                '\r' => br"\r",
                '\t' => br"\t",
                '<' => br"\u003c",
                '>' => br"\u003e",
                '&' => br"\u0026",
                '\u{2028}' => br"\u2028",
                '\u{2029}' => br"\u2029",
                '\0'..='\u{1f}' => b"",
                _ => continue,
            };
            w.write_all(&self.as_bytes()[start..i])?;
            if escape.is_empty() {
                write!(w, "\\u{:04x}", c as u32)?;
            } else {
                w.write_all(escape)?;
            }
            start = i + c.len_utf8();
        }
        w.write_all(&self.as_bytes()[start..])?;
        w.write_all(b"\"")
    }
}

impl Json for String {
    fn encode(&self, w: &mut dyn Write) -> io::Result<()> {
        self.as_str().encode(w)
    }
}

macro_rules! scalar {
    ($($ty:ty),+) => { $(impl Json for $ty {
        fn encode(&self, w: &mut dyn Write) -> io::Result<()> { write!(w, "{}", self) }
    })+ };
}
scalar!(u64, usize, bool, f64);

fn object(w: &mut dyn Write, fields: &[(&str, &dyn Json)]) -> io::Result<()> {
    w.write_all(b"{")?;
    for (i, (name, value)) in fields.iter().enumerate() {
        if i != 0 {
            w.write_all(b",")?;
        }
        name.encode(w)?;
        w.write_all(b":")?;
        value.encode(w)?;
    }
    w.write_all(b"}")
}

macro_rules! obj {
    ($w:expr, $($key:literal => $value:expr),+ $(,)?) => {
        object($w, &[$(($key, &$value as &dyn Json)),+])
    }
}

fn array<T: Json>(w: &mut dyn Write, values: impl IntoIterator<Item = T>) -> io::Result<()> {
    w.write_all(b"[")?;
    for (i, x) in values.into_iter().enumerate() {
        if i != 0 {
            w.write_all(b",")?;
        }
        x.encode(w)?;
    }
    w.write_all(b"]")
}

impl<T: Json> Json for Vec<T> {
    fn encode(&self, w: &mut dyn Write) -> io::Result<()> {
        array(w, self)
    }
}

impl<T: Json> Json for Option<T> {
    fn encode(&self, w: &mut dyn Write) -> io::Result<()> {
        match self {
            Some(x) => x.encode(w),
            None => w.write_all(b"null"),
        }
    }
}

impl Json for Kv {
    fn encode(&self, w: &mut dyn Write) -> io::Result<()> {
        w.write_all(b"{")?;
        for (i, (key, value)) in self.iter().enumerate() {
            if i != 0 {
                w.write_all(b",")?;
            }
            key.encode(w)?;
            w.write_all(b":")?;
            value.encode(w)?;
        }
        w.write_all(b"}")
    }
}

impl Json for (usize, usize) {
    fn encode(&self, w: &mut dyn Write) -> io::Result<()> {
        array(w, [self.0, self.1])
    }
}

impl Json for BTreeSet<(usize, usize)> {
    fn encode(&self, w: &mut dyn Write) -> io::Result<()> {
        array(w, self)
    }
}

impl Json for Timing {
    fn encode(&self, w: &mut dyn Write) -> io::Result<()> {
        obj!(w, "election_min" => self.election_min, "election_max" => self.election_max, "heartbeat" => self.heartbeat)
    }
}

impl Json for Config {
    fn encode(&self, w: &mut dyn Write) -> io::Result<()> {
        obj!(w, "nodes" => self.nodes, "seed" => self.seed, "min_latency" => self.min_latency,
            "max_latency" => self.max_latency, "drop_rate" => self.drop_rate,
            "timing" => self.timing, "synchronized_start" => self.synchronized_start)
    }
}

impl Json for Command {
    fn encode(&self, w: &mut dyn Write) -> io::Result<()> {
        match self {
            Self::Set(key, value) => obj!(w, "op" => "set", "key" => key, "value" => value),
            Self::Delete(key) => obj!(w, "op" => "delete", "key" => key),
            Self::Noop => obj!(w, "op" => "noop"),
        }
    }
}

impl Json for Entry {
    fn encode(&self, w: &mut dyn Write) -> io::Result<()> {
        obj!(w, "term" => self.term, "command" => self.command)
    }
}

impl Json for Rpc {
    fn encode(&self, w: &mut dyn Write) -> io::Result<()> {
        let name = self.name();
        match self {
            Self::RequestVoteReq {
                term,
                last_log_index,
                last_log_term,
            } => {
                obj!(w, "type" => name, "term" => term, "last_log_index" => last_log_index, "last_log_term" => last_log_term)
            }
            Self::RequestVoteResp { term, granted } => {
                obj!(w, "type" => name, "term" => term, "granted" => granted)
            }
            Self::AppendEntriesReq {
                term,
                prev_log_index,
                prev_log_term,
                entries,
                leader_commit,
            } => obj!(w, "type" => name, "term" => term, "prev_log_index" => prev_log_index,
                    "prev_log_term" => prev_log_term, "entries" => entries, "leader_commit" => leader_commit),
            Self::AppendEntriesResp {
                term,
                result: AppendResult::Success { match_index },
            } => {
                obj!(w, "type" => name, "term" => term, "success" => true, "match_index" => match_index)
            }
            Self::AppendEntriesResp {
                term,
                result:
                    AppendResult::Conflict {
                        rejected_prev,
                        conflict_term,
                        conflict_index,
                    },
            } => {
                obj!(w, "type" => name, "term" => term, "success" => false, "rejected_prev" => rejected_prev,
                    "conflict_term" => conflict_term, "conflict_index" => conflict_index)
            }
        }
    }
}

impl Json for Event {
    fn encode(&self, w: &mut dyn Write) -> io::Result<()> {
        match self {
            Self::Rpc { stage, message: m } => {
                let (stage, reason) = match stage {
                    Stage::Sent => ("sent", None),
                    Stage::Delivered => ("delivered", None),
                    Stage::Dropped(why) => ("dropped", Some(why.name())),
                };
                obj!(w, "kind" => "rpc", "stage" => stage, "reason" => reason, "id" => m.id,
                    "sent_at" => m.sent_at, "from" => m.from, "to" => m.to, "rpc" => m.rpc)
            }
            Self::Election { node, term } => {
                obj!(w, "kind" => "election", "node" => node, "term" => term)
            }
            Self::RoleChanged { node, role, term } => {
                obj!(w, "kind" => "role", "node" => node, "role" => role.as_str(), "term" => term)
            }
            Self::Partition { groups } => obj!(w, "kind" => "partition", "groups" => groups),
            Self::Link { from, to, blocked } => {
                obj!(w, "kind" => "link", "from" => from, "to" => to, "blocked" => blocked)
            }
            Self::Heal => obj!(w, "kind" => "heal"),
            Self::Crash { node } => obj!(w, "kind" => "crash", "node" => node),
            Self::Restart { node } => obj!(w, "kind" => "restart", "node" => node),
            Self::Client {
                node,
                command,
                accepted_index,
            } => {
                obj!(w, "kind" => "client", "node" => node, "command" => command, "accepted_index" => accepted_index)
            }
            Self::Committed { node, index, entry } => {
                obj!(w, "kind" => "committed", "node" => node, "index" => index, "entry" => entry)
            }
        }
    }
}

impl Json for NodeState {
    fn encode(&self, w: &mut dyn Write) -> io::Result<()> {
        obj!(w, "id" => self.id, "role" => self.role.as_str(), "term" => self.term, "alive" => self.alive,
            "log_len" => self.log_len, "commit_index" => self.commit_index, "last_applied" => self.last_applied, "kv" => self.kv)
    }
}

impl Json for Violation {
    fn encode(&self, w: &mut dyn Write) -> io::Result<()> {
        obj!(w, "tick" => self.tick, "invariant" => self.invariant.name(), "detail" => self.detail)
    }
}

impl Json for Frame {
    fn encode(&self, w: &mut dyn Write) -> io::Result<()> {
        obj!(w, "tick" => self.tick, "safe" => self.violation.is_none(), "violation" => self.violation,
            "groups" => self.topology.groups, "blocked_links" => self.topology.blocked_links,
            "nodes" => self.nodes, "events" => self.events)
    }
}

impl Json for Stats {
    fn encode(&self, w: &mut dyn Write) -> io::Result<()> {
        obj!(w, "ticks" => self.ticks, "sent" => self.sent, "delivered" => self.delivered, "dropped" => self.dropped,
            "in_flight" => self.in_flight(), "elections" => self.elections, "leaders_elected" => self.leaders_elected,
            "committed_commands" => self.committed_commands, "invariants_verified" => self.invariants_verified)
    }
}

pub fn write(trace: &Trace, w: &mut impl Write) -> io::Result<()> {
    let invariants: Vec<_> = Invariant::ALL.iter().map(|i| i.name()).collect();
    obj!(w, "schema_version" => 1_u64, "scenario" => trace.scenario, "config" => trace.config,
        "invariants" => invariants, "stats" => trace.stats, "frames" => trace.frames)
}

pub fn to_string(trace: &Trace) -> String {
    let mut bytes = Vec::new();
    write(trace, &mut bytes).expect("writing to memory");
    String::from_utf8(bytes).expect("serializer emits UTF-8")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sim::Simulator;

    fn encoded(value: &impl Json) -> String {
        let mut bytes = Vec::new();
        value.encode(&mut bytes).unwrap();
        String::from_utf8(bytes).unwrap()
    }

    #[test]
    fn escapes_every_json_control_and_html_script_delimiter() {
        assert_eq!(
            encoded(&"\"\\\t\n\r\0\u{8}\u{1f}<>&\u{2028}\u{2029}雪"),
            r#""\"\\\t\n\r\u0000\u0008\u001f\u003c\u003e\u0026\u2028\u2029雪""#
        );
        for c in '\0'..='\u{1f}' {
            assert!(!encoded(&c.to_string()).contains(c));
        }
    }

    #[test]
    fn rollback_hints_preserve_null_and_full_width_terms() {
        let rpc = Rpc::AppendEntriesResp {
            term: u64::MAX,
            result: AppendResult::Conflict {
                rejected_prev: 4,
                conflict_term: None,
                conflict_index: 2,
            },
        };
        assert_eq!(
            encoded(&rpc),
            r#"{"type":"AppendEntriesResp","term":18446744073709551615,"success":false,"rejected_prev":4,"conflict_term":null,"conflict_index":2}"#
        );
    }

    #[test]
    fn empty_trace_has_complete_metadata_and_valid_empty_arrays() {
        let sim = Simulator::new(Config::default()).unwrap();
        assert_eq!(
            to_string(sim.trace()),
            concat!(
                r#"{"schema_version":1,"scenario":"custom","config":{"nodes":5,"seed":1,"min_latency":1,"max_latency":3,"drop_rate":0,"#,
                r#""timing":{"election_min":18,"election_max":36,"heartbeat":4},"synchronized_start":false},"#,
                r#""invariants":["Election Safety","Log Matching","Leader Completeness","State Machine Safety"],"#,
                r#""stats":{"ticks":0,"sent":0,"delivered":0,"dropped":0,"in_flight":0,"elections":0,"leaders_elected":0,"#,
                r#""committed_commands":0,"invariants_verified":0},"frames":[]}"#
            )
        );
    }
}
