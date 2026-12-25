//! A Raft node owns its log and timers. Its only network effect is an outbound RPC.

use crate::rng::Rng;
use std::collections::{BTreeMap, BTreeSet};
use std::fmt;

pub type NodeId = usize;
pub type Term = u64;
pub type Tick = u64;
pub type Kv = BTreeMap<String, String>;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Role {
    Follower,
    Candidate,
    Leader,
}

impl Role {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Follower => "follower",
            Self::Candidate => "candidate",
            Self::Leader => "leader",
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Command {
    Set(String, String),
    Delete(String),
    Noop,
}

impl Command {
    fn apply(&self, kv: &mut Kv) {
        match self {
            Self::Set(key, value) => {
                kv.insert(key.clone(), value.clone());
            }
            Self::Delete(key) => {
                kv.remove(key);
            }
            Self::Noop => {}
        }
    }
}

impl fmt::Display for Command {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Set(k, v) => write!(f, "set {k:?} {v:?}"),
            Self::Delete(k) => write!(f, "delete {k:?}"),
            Self::Noop => f.write_str("noop"),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Entry {
    pub term: Term,
    pub command: Command,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Timing {
    pub election_min: Tick,
    pub election_max: Tick,
    pub heartbeat: Tick,
}

impl Default for Timing {
    fn default() -> Self {
        Self {
            election_min: 18,
            election_max: 36,
            heartbeat: 4,
        }
    }
}

impl Timing {
    pub fn validate(self) -> Result<(), String> {
        if self.heartbeat == 0 || self.election_min == 0 || self.election_min > self.election_max {
            return Err(
                "timers require a positive heartbeat and 0 < election_min <= election_max".into(),
            );
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AppendResult {
    Success {
        match_index: usize,
    },
    /// Echo the probe so a reordered failure cannot undo newer progress.
    Conflict {
        rejected_prev: usize,
        conflict_term: Option<Term>,
        conflict_index: usize,
    },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Rpc {
    RequestVoteReq {
        term: Term,
        last_log_index: usize,
        last_log_term: Term,
    },
    RequestVoteResp {
        term: Term,
        granted: bool,
    },
    AppendEntriesReq {
        term: Term,
        prev_log_index: usize,
        prev_log_term: Term,
        entries: Vec<Entry>,
        leader_commit: usize,
    },
    AppendEntriesResp {
        term: Term,
        result: AppendResult,
    },
}

impl Rpc {
    pub fn term(&self) -> Term {
        match self {
            Self::RequestVoteReq { term, .. }
            | Self::RequestVoteResp { term, .. }
            | Self::AppendEntriesReq { term, .. }
            | Self::AppendEntriesResp { term, .. } => *term,
        }
    }

    pub fn name(&self) -> &'static str {
        match self {
            Self::RequestVoteReq { .. } => "RequestVoteReq",
            Self::RequestVoteResp { .. } => "RequestVoteResp",
            Self::AppendEntriesReq { .. } => "AppendEntriesReq",
            Self::AppendEntriesResp { .. } => "AppendEntriesResp",
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Outbound {
    pub to: NodeId,
    pub rpc: Rpc,
}

/// Member of a fixed-size cluster. The transport supplies the sender ID with each RPC.
#[derive(Clone, Debug)]
pub struct Node {
    pub id: NodeId,
    pub alive: bool,
    // Persistent state. The sentinel at zero precedes every real entry.
    pub current_term: Term,
    pub voted_for: Option<NodeId>,
    pub log: Vec<Entry>,

    pub role: Role,
    pub commit_index: usize,
    pub last_applied: usize,
    pub kv: Kv,
    pub election_deadline: Tick,
    pub heartbeat_deadline: Tick,
    pub next_index: Vec<usize>,
    pub match_index: Vec<usize>,
    pub votes_received: BTreeSet<NodeId>,

    members: usize,
    timing: Timing,
    rng: Rng,
}

impl Node {
    pub fn new(id: NodeId, members: usize, timing: Timing, seed: u64) -> Self {
        assert!(id < members);
        timing.validate().expect("valid Raft timers");
        let mut node = Self {
            id,
            members,
            timing,
            rng: Rng::new(seed),
            alive: true,
            current_term: 0,
            voted_for: None,
            log: vec![Entry {
                term: 0,
                command: Command::Noop,
            }],
            role: Role::Follower,
            commit_index: 0,
            last_applied: 0,
            kv: Kv::new(),
            election_deadline: 0,
            heartbeat_deadline: 0,
            next_index: Vec::new(),
            match_index: Vec::new(),
            votes_received: BTreeSet::new(),
        };
        node.reset_election_timer(0);
        node
    }

    pub fn last_log_index(&self) -> usize {
        self.log.len() - 1
    }

    fn majority(&self) -> usize {
        self.members / 2 + 1
    }

    fn reset_election_timer(&mut self, now: Tick) {
        self.election_deadline = now.saturating_add(
            self.rng
                .range(self.timing.election_min, self.timing.election_max),
        );
    }

    fn clear_campaign(&mut self) {
        self.role = Role::Follower;
        self.votes_received.clear();
        self.next_index.clear();
        self.match_index.clear();
        self.heartbeat_deadline = 0;
    }

    /// Idempotent power loss. The application is rebuilt by replay after restart.
    pub fn crash(&mut self) {
        self.alive = false;
        self.clear_campaign();
        self.commit_index = 0;
        self.last_applied = 0;
        self.kv.clear();
        self.election_deadline = 0;
    }

    /// Power on a crashed member and draw a fresh election deadline.
    pub fn restart(&mut self, now: Tick) {
        if !self.alive {
            self.alive = true;
            self.reset_election_timer(now);
        }
    }

    /// Fire an expired election or heartbeat timer at the supplied virtual time.
    pub fn tick(&mut self, now: Tick) -> Vec<Outbound> {
        if !self.alive {
            return Vec::new();
        }
        if self.role == Role::Leader {
            if now >= self.heartbeat_deadline {
                self.heartbeat_deadline = now.saturating_add(self.timing.heartbeat);
                return self.broadcast_append();
            }
        } else if now >= self.election_deadline {
            return self.start_election(now);
        }
        Vec::new()
    }

    fn start_election(&mut self, now: Tick) -> Vec<Outbound> {
        self.role = Role::Candidate;
        self.current_term += 1;
        self.voted_for = Some(self.id);
        self.votes_received.clear();
        self.votes_received.insert(self.id);
        self.reset_election_timer(now);
        if self.majority() == 1 {
            return self.become_leader(now);
        }
        let rpc = Rpc::RequestVoteReq {
            term: self.current_term,
            last_log_index: self.last_log_index(),
            last_log_term: self.log[self.last_log_index()].term,
        };
        (0..self.members)
            .filter(|&to| to != self.id)
            .map(|to| Outbound {
                to,
                rpc: rpc.clone(),
            })
            .collect()
    }

    fn become_leader(&mut self, now: Tick) -> Vec<Outbound> {
        self.role = Role::Leader;
        self.votes_received.clear();
        self.election_deadline = 0;
        self.heartbeat_deadline = now.saturating_add(self.timing.heartbeat);
        self.next_index = vec![self.log.len(); self.members];
        self.match_index = vec![0; self.members];
        // Committing this term's no-op also establishes the inherited prefix.
        self.append_local(Command::Noop);
        self.broadcast_append()
    }

    fn append_local(&mut self, command: Command) {
        self.log.push(Entry {
            term: self.current_term,
            command,
        });
        self.match_index[self.id] = self.last_log_index();
        self.next_index[self.id] = self.log.len();
        self.advance_leader_commit();
    }

    /// A live leader returns the proposed index and its replication requests.
    /// Commitment is visible when its commit index reaches the proposal.
    pub fn submit(&mut self, command: Command) -> Option<(usize, Vec<Outbound>)> {
        if !self.alive || self.role != Role::Leader {
            return None;
        }
        self.append_local(command);
        Some((self.last_log_index(), self.broadcast_append()))
    }

    fn append_for(&self, to: NodeId) -> Outbound {
        let next = self.next_index[to];
        let prev = next - 1;
        Outbound {
            to,
            rpc: Rpc::AppendEntriesReq {
                term: self.current_term,
                prev_log_index: prev,
                prev_log_term: self.log[prev].term,
                entries: self.log[next..].to_vec(),
                leader_commit: self.commit_index,
            },
        }
    }

    fn broadcast_append(&self) -> Vec<Outbound> {
        (0..self.members)
            .filter(|&id| id != self.id)
            .map(|id| self.append_for(id))
            .collect()
    }

    fn apply_through(&mut self, index: usize) {
        if index <= self.commit_index {
            return;
        }
        self.commit_index = index;
        while self.last_applied < index {
            self.last_applied += 1;
            self.log[self.last_applied].command.apply(&mut self.kv);
        }
    }

    fn advance_leader_commit(&mut self) -> bool {
        let mut replicated = self.match_index.clone();
        let quorum = self.members - self.majority();
        let (_, index, _) = replicated.select_nth_unstable(quorum);
        if *index > self.commit_index && self.log[*index].term == self.current_term {
            self.apply_through(*index);
            return true;
        }
        false
    }

    pub fn receive(&mut self, from: NodeId, rpc: Rpc, now: Tick) -> Vec<Outbound> {
        if !self.alive || from >= self.members || from == self.id {
            return Vec::new();
        }
        let term = rpc.term();
        if term > self.current_term {
            self.current_term = term;
            self.voted_for = None;
            // Rejected vote requests must not keep a follower from timing out.
            if self.role == Role::Leader {
                self.reset_election_timer(now);
            }
            self.clear_campaign();
        }
        let current = term == self.current_term;
        let reply = match rpc {
            Rpc::RequestVoteReq {
                last_log_index,
                last_log_term,
                ..
            } => {
                let ours = self.last_log_index();
                let granted = current
                    && (self.voted_for.is_none() || self.voted_for == Some(from))
                    && (last_log_term, last_log_index) >= (self.log[ours].term, ours);
                if granted {
                    self.voted_for = Some(from);
                    self.reset_election_timer(now);
                }
                Rpc::RequestVoteResp {
                    term: self.current_term,
                    granted,
                }
            }
            Rpc::RequestVoteResp { granted, .. } => {
                if current && granted && self.role == Role::Candidate {
                    self.votes_received.insert(from);
                    if self.votes_received.len() >= self.majority() {
                        return self.become_leader(now);
                    }
                }
                return Vec::new();
            }
            Rpc::AppendEntriesReq {
                prev_log_index,
                prev_log_term,
                entries,
                leader_commit,
                ..
            } => {
                let result = if current {
                    self.clear_campaign();
                    self.reset_election_timer(now);
                    self.accept_append(prev_log_index, prev_log_term, entries, leader_commit)
                } else {
                    AppendResult::Conflict {
                        rejected_prev: prev_log_index,
                        conflict_term: None,
                        conflict_index: self.log.len(),
                    }
                };
                Rpc::AppendEntriesResp {
                    term: self.current_term,
                    result,
                }
            }
            Rpc::AppendEntriesResp { result, .. } => {
                if current && self.role == Role::Leader {
                    return self.handle_append_reply(from, result);
                }
                return Vec::new();
            }
        };
        vec![Outbound {
            to: from,
            rpc: reply,
        }]
    }

    fn accept_append(
        &mut self,
        prev: usize,
        prev_term: Term,
        entries: Vec<Entry>,
        leader_commit: usize,
    ) -> AppendResult {
        let Some(local) = self.log.get(prev) else {
            return AppendResult::Conflict {
                rejected_prev: prev,
                conflict_term: None,
                conflict_index: self.log.len(),
            };
        };
        if local.term != prev_term {
            let term = local.term;
            return AppendResult::Conflict {
                rejected_prev: prev,
                conflict_term: Some(term),
                conflict_index: self.log.partition_point(|entry| entry.term < term),
            };
        }
        let matched = prev + entries.len();
        if let Some(offset) = entries.iter().enumerate().position(|(i, entry)| {
            self.log.get(prev + 1 + i).map(|local| local.term) != Some(entry.term)
        }) {
            self.log.truncate(prev + 1 + offset);
            self.log.extend(entries.into_iter().skip(offset));
        }
        // A delayed, shorter append proves nothing about the follower's suffix.
        self.apply_through(leader_commit.min(matched));
        AppendResult::Success {
            match_index: matched,
        }
    }

    fn handle_append_reply(&mut self, from: NodeId, result: AppendResult) -> Vec<Outbound> {
        match result {
            AppendResult::Success { match_index } => {
                if match_index <= self.match_index[from] || match_index > self.last_log_index() {
                    return Vec::new();
                }
                self.match_index[from] = match_index;
                self.next_index[from] = match_index + 1;
                if self.advance_leader_commit() {
                    return self.broadcast_append();
                }
                if match_index < self.last_log_index() {
                    return vec![self.append_for(from)];
                }
            }
            AppendResult::Conflict {
                rejected_prev,
                conflict_term,
                conflict_index,
            } => {
                if rejected_prev != self.next_index[from] - 1
                    || rejected_prev <= self.match_index[from]
                {
                    return Vec::new();
                }
                let after_term = conflict_term
                    .and_then(|term| self.log.iter().rposition(|e| e.term == term))
                    .map(|i| i + 1);
                self.next_index[from] = after_term
                    .unwrap_or(conflict_index)
                    .min(rejected_prev)
                    .max(self.match_index[from] + 1);
                return vec![self.append_for(from)];
            }
        }
        Vec::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn node(members: usize) -> Node {
        Node::new(0, members, Timing::default(), 7)
    }
    fn entry(term: Term, command: Command) -> Entry {
        Entry { term, command }
    }
    fn noop(term: Term) -> Entry {
        entry(term, Command::Noop)
    }
    fn set(k: &str, v: &str) -> Command {
        Command::Set(k.into(), v.into())
    }

    fn elect(node: &mut Node) {
        let now = node.election_deadline;
        node.tick(now);
        for from in 1..node.majority() {
            node.receive(
                from,
                Rpc::RequestVoteResp {
                    term: node.current_term,
                    granted: true,
                },
                now + 1,
            );
        }
        assert_eq!(node.role, Role::Leader);
    }

    fn append(term: Term, prev: usize, prev_term: Term, entries: Vec<Entry>, commit: usize) -> Rpc {
        Rpc::AppendEntriesReq {
            term,
            prev_log_index: prev,
            prev_log_term: prev_term,
            entries,
            leader_commit: commit,
        }
    }

    fn reply(n: &mut Node, peer: usize, result: AppendResult) -> Vec<Outbound> {
        n.receive(
            peer,
            Rpc::AppendEntriesResp {
                term: n.current_term,
                result,
            },
            100,
        )
    }

    #[test]
    fn campaign_counts_distinct_current_term_votes() {
        let mut n = node(5);
        assert!(n.submit(set("a", "b")).is_none());
        assert!(n.tick(n.election_deadline - 1).is_empty());
        let requests = n.tick(n.election_deadline);
        assert_eq!(requests.len(), 4);
        assert_eq!(n.role, Role::Candidate);
        assert_eq!(n.voted_for, Some(0));
        let grant = Rpc::RequestVoteResp {
            term: 1,
            granted: true,
        };
        n.receive(1, grant.clone(), 40);
        n.receive(1, grant.clone(), 41);
        n.receive(
            2,
            Rpc::RequestVoteResp {
                term: 0,
                granted: true,
            },
            42,
        );
        assert_eq!(n.role, Role::Candidate);
        assert_eq!(n.votes_received.len(), 2);
        let out = n.receive(2, grant, 43);
        assert_eq!(n.role, Role::Leader);
        assert_eq!(out.len(), 4);
        assert!(out.iter().all(|m|matches!(&m.rpc,Rpc::AppendEntriesReq {prev_log_index:0,entries,..} if entries==&[noop(1)])));
        assert_eq!(n.commit_index, 0);
        assert!(n.tick(n.heartbeat_deadline - 1).is_empty());
        assert_eq!(n.tick(n.heartbeat_deadline).len(), 4);
        n.receive(
            3,
            Rpc::RequestVoteResp {
                term: 2,
                granted: false,
            },
            50,
        );
        assert_eq!(
            (n.role, n.current_term, n.voted_for),
            (Role::Follower, 2, None)
        );
        assert!(n.next_index.is_empty() && n.election_deadline > 50);
    }

    #[test]
    fn freshness_is_lexicographic_and_vote_survives_power_loss() {
        let mut n = node(3);
        n.log.extend([noop(1), noop(3)]);
        n.current_term = 3;
        let request = |last_log_term, last_log_index| Rpc::RequestVoteReq {
            term: 4,
            last_log_term,
            last_log_index,
        };
        let vote = |n: &mut Node, from, rpc| n.receive(from, rpc, 4)[0].rpc.clone();
        let no = Rpc::RequestVoteResp {
            term: 4,
            granted: false,
        };
        let yes = Rpc::RequestVoteResp {
            term: 4,
            granted: true,
        };
        assert_eq!(vote(&mut n, 1, request(2, 99)), no);
        assert_eq!(vote(&mut n, 1, request(3, 1)), no);
        assert_eq!(vote(&mut n, 1, request(4, 1)), yes);
        n.crash();
        n.restart(8);
        assert_eq!(vote(&mut n, 2, request(4, 99)), no);
        assert_eq!(vote(&mut n, 1, request(4, 1)), yes);
    }

    #[test]
    fn matching_term_append_steps_candidate_down_and_stale_term_is_rejected() {
        let mut n = node(3);
        n.tick(n.election_deadline);
        let deadline = n.election_deadline;
        let stale = n.receive(2, append(0, 0, 0, vec![], 0), 42);
        assert!(matches!(
            stale[0].rpc,
            Rpc::AppendEntriesResp {
                term: 1,
                result: AppendResult::Conflict { .. }
            }
        ));
        assert_eq!((n.role, n.election_deadline), (Role::Candidate, deadline));
        n.receive(2, append(1, 0, 0, vec![], 0), 43);
        assert_eq!((n.role, n.voted_for), (Role::Follower, Some(0)));
        assert!(n.election_deadline > 43);
    }

    #[test]
    fn follower_returns_first_index_of_conflict_term_or_missing_suffix() {
        let mut n = node(3);
        n.current_term = 4;
        n.log.extend([noop(1), noop(2), noop(2), noop(2), noop(4)]);
        for (prev, term, expected) in [
            (
                8,
                4,
                AppendResult::Conflict {
                    rejected_prev: 8,
                    conflict_term: None,
                    conflict_index: 6,
                },
            ),
            (
                4,
                3,
                AppendResult::Conflict {
                    rejected_prev: 4,
                    conflict_term: Some(2),
                    conflict_index: 2,
                },
            ),
        ] {
            assert_eq!(
                n.receive(1, append(5, prev, term, vec![], 0), 40)[0].rpc,
                Rpc::AppendEntriesResp {
                    term: 5,
                    result: expected
                }
            );
        }
        assert_eq!(n.last_log_index(), 5);
        n.receive(1, append(5, 1, 1, vec![noop(5)], 2), 41);
        assert_eq!(n.log, vec![noop(0), noop(1), noop(5)]);
        assert_eq!(n.commit_index, 2);
    }

    #[test]
    fn short_reordered_append_proves_only_its_own_prefix() {
        let mut n = node(3);
        n.log
            .extend([entry(1, set("a", "old")), entry(2, set("a", "divergent"))]);
        n.receive(1, append(3, 0, 0, vec![entry(1, set("a", "old"))], 2), 10);
        assert_eq!(n.last_log_index(), 2);
        assert_eq!((n.commit_index, n.kv["a"].as_str()), (1, "old"));
        let ack = n.receive(1, append(3, 0, 0, vec![], 2), 11);
        assert_eq!(
            ack[0].rpc,
            Rpc::AppendEntriesResp {
                term: 3,
                result: AppendResult::Success { match_index: 0 }
            }
        );
        assert_eq!(n.commit_index, 1);
        n.receive(1, append(3, 1, 1, vec![entry(3, set("a", "new"))], 2), 12);
        assert_eq!((n.last_applied, n.kv["a"].as_str()), (2, "new"));
    }

    #[test]
    fn leader_jumps_term_runs_and_ignores_reordered_replies() {
        let mut n = node(3);
        n.current_term = 4;
        n.log.extend([1, 1, 2, 2, 4, 4, 4].map(noop));
        elect(&mut n);
        for (prev, term, hint, next) in [(7, Some(2), 1, 5), (4, Some(3), 2, 2), (1, None, 1, 1)] {
            let retry = reply(
                &mut n,
                1,
                AppendResult::Conflict {
                    rejected_prev: prev,
                    conflict_term: term,
                    conflict_index: hint,
                },
            );
            assert_eq!(n.next_index[1], next);
            assert!(
                matches!(retry[0].rpc,Rpc::AppendEntriesReq {prev_log_index,..} if prev_log_index==next-1)
            );
        }
        reply(&mut n, 1, AppendResult::Success { match_index: 5 });
        for fail in [7, 5, 0] {
            assert!(reply(
                &mut n,
                1,
                AppendResult::Conflict {
                    rejected_prev: fail,
                    conflict_term: None,
                    conflict_index: 1
                }
            )
            .is_empty());
        }
        reply(&mut n, 1, AppendResult::Success { match_index: 1 });
        assert_eq!((n.match_index[1], n.next_index[1]), (5, 6));
    }

    #[test]
    fn figure_eight_old_term_majority_waits_for_current_term_entry() {
        let mut n = node(5);
        n.current_term = 3;
        n.log.extend([noop(1), entry(2, set("key", "inherited"))]);
        elect(&mut n);
        assert_eq!(n.log[3], noop(4));
        for id in [1, 2, 3] {
            reply(&mut n, id, AppendResult::Success { match_index: 2 });
        }
        assert_eq!(n.commit_index, 0);
        assert!(n.kv.is_empty());
        reply(&mut n, 1, AppendResult::Success { match_index: 3 });
        assert_eq!(n.commit_index, 0);
        reply(&mut n, 2, AppendResult::Success { match_index: 3 });
        assert_eq!((n.commit_index, n.last_applied), (3, 3));
        assert_eq!(n.kv["key"], "inherited");
    }

    #[test]
    fn single_node_applies_in_order_and_replays_after_restart() {
        let mut n = node(1);
        elect(&mut n);
        for cmd in [
            set("x", "first"),
            set("keep", "yes"),
            set("x", "last"),
            Command::Noop,
            Command::Delete("x".into()),
            Command::Delete("missing".into()),
        ] {
            assert!(n.submit(cmd).unwrap().1.is_empty());
        }
        assert_eq!(n.kv, Kv::from([("keep".into(), "yes".into())]));
        let durable = (n.current_term, n.voted_for, n.log.clone());
        n.crash();
        n.crash();
        assert_eq!((n.current_term, n.voted_for, n.log.clone()), durable);
        assert_eq!(
            (
                n.role,
                n.commit_index,
                n.last_applied,
                n.heartbeat_deadline,
                n.election_deadline
            ),
            (Role::Follower, 0, 0, 0, 0)
        );
        assert!(
            n.next_index.is_empty()
                && n.match_index.is_empty()
                && n.votes_received.is_empty()
                && n.kv.is_empty()
        );
        assert!(n.tick(100).is_empty() && n.submit(set("x", "lost")).is_none());
        n.restart(100);
        assert!(n.alive && (118..=136).contains(&n.election_deadline));
        assert_eq!((n.current_term, n.voted_for, n.log.clone()), durable);
        elect(&mut n);
        assert_eq!(n.commit_index, durable.2.len());
        assert_eq!(n.kv, Kv::from([("keep".into(), "yes".into())]));
    }
}
