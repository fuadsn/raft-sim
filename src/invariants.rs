//! Independent observers retain evidence across elections, crashes, and replays.

use crate::raft::{Command, Entry, Node, NodeId, Role, Term, Tick};
use std::collections::BTreeMap;
use std::fmt;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Invariant {
    ElectionSafety,
    LogMatching,
    LeaderCompleteness,
    StateMachineSafety,
}

impl Invariant {
    pub const ALL: [Self; 4] = [
        Self::ElectionSafety,
        Self::LogMatching,
        Self::LeaderCompleteness,
        Self::StateMachineSafety,
    ];

    pub fn name(self) -> &'static str {
        match self {
            Self::ElectionSafety => "Election Safety",
            Self::LogMatching => "Log Matching",
            Self::LeaderCompleteness => "Leader Completeness",
            Self::StateMachineSafety => "State Machine Safety",
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Violation {
    pub tick: Tick,
    pub invariant: Invariant,
    pub detail: String,
}

impl fmt::Display for Violation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "tick {} | {} | {}",
            self.tick,
            self.invariant.name(),
            self.detail
        )
    }
}

impl std::error::Error for Violation {}

#[derive(Debug)]
struct Election {
    node: NodeId,
    tick: Tick,
    log: Vec<Entry>,
}

#[derive(Debug)]
struct Witness {
    node: NodeId,
    tick: Tick,
    term: Term,
    command: Command,
}

#[derive(Debug)]
struct PrefixEnd {
    node: NodeId,
    tick: Tick,
    previous_term: Term,
    command: Command,
}

#[derive(Debug, Default)]
pub struct Checker {
    leaders: BTreeMap<Term, Election>,
    prefixes: BTreeMap<(usize, Term), PrefixEnd>,
    // Indexed by (index, entry term). The witness term dates the commitment.
    committed: BTreeMap<(usize, Term), Witness>,
    applied: BTreeMap<usize, Witness>,
}

impl Checker {
    pub fn has_applied(&self, command: &Command) -> bool {
        self.applied.values().any(|w| w.command == *command)
    }

    /// Observe transitions inside a tick, including a leader that immediately steps down.
    pub(crate) fn observe(
        &mut self,
        tick: Tick,
        node: &Node,
        old_commit: usize,
        old_applied: usize,
    ) -> Result<(), Violation> {
        if node.role == Role::Leader {
            let election = self
                .leaders
                .entry(node.current_term)
                .or_insert_with(|| Election {
                    node: node.id,
                    tick,
                    log: node.log.clone(),
                });
            if election.node != node.id {
                return Err(Violation {
                    tick,
                    invariant: Invariant::ElectionSafety,
                    detail: format!(
                        "term {} elected n{} at tick {} and n{} at tick {tick}",
                        node.current_term, election.node, election.tick, node.id
                    ),
                });
            }
        }
        if node.last_applied > node.commit_index || node.commit_index > node.last_log_index() {
            return Err(Violation {
                tick,
                invariant: Invariant::StateMachineSafety,
                detail: format!(
                    "n{} applied {}, committed {}, log ends at {}",
                    node.id,
                    node.last_applied,
                    node.commit_index,
                    node.last_log_index()
                ),
            });
        }
        for i in old_applied + 1..=node.last_applied {
            let command = &node.log[i].command;
            let first = self.applied.entry(i).or_insert_with(|| Witness {
                node: node.id,
                tick,
                term: node.current_term,
                command: command.clone(),
            });
            if first.command != *command {
                return Err(Violation {
                    tick,
                    invariant: Invariant::StateMachineSafety,
                    detail: format!(
                        "index {i} applied {} on n{} at tick {}, then {} on n{} at tick {tick}",
                        first.command, first.node, first.tick, command, node.id
                    ),
                });
            }
        }
        for i in old_commit + 1..=node.commit_index {
            let entry = &node.log[i];
            self.committed
                .entry((i, entry.term))
                .and_modify(|w| {
                    if node.current_term < w.term {
                        w.term = node.current_term;
                        w.tick = tick;
                        w.node = node.id;
                    }
                })
                .or_insert_with(|| Witness {
                    node: node.id,
                    tick,
                    term: node.current_term,
                    command: entry.command.clone(),
                });
        }
        Ok(())
    }

    /// Check a complete tick, including the durable logs of powered-off nodes.
    pub fn check_tick(&mut self, tick: Tick, nodes: &[Node]) -> Result<(), Violation> {
        for node in nodes {
            self.observe(tick, node, 0, 0)?;
        }
        // Induct from the sentinel. A unique command and predecessor term for
        // each (index, term) identify the entire prefix, across runs of a node.
        for node in nodes {
            let mut previous_term = 0;
            for (i, entry) in node.log.iter().enumerate() {
                let first = self
                    .prefixes
                    .entry((i, entry.term))
                    .or_insert_with(|| PrefixEnd {
                        node: node.id,
                        tick,
                        previous_term,
                        command: entry.command.clone(),
                    });
                if first.previous_term != previous_term || first.command != entry.command {
                    return Err(Violation { tick, invariant: Invariant::LogMatching,
                        detail: format!("index {i} term {} on n{} at tick {} had predecessor term {} and {}. On n{} at tick {tick}: predecessor term {previous_term} and {}",
                            entry.term, first.node, first.tick, first.previous_term, first.command, node.id, entry.command) });
                }
                previous_term = entry.term;
            }
        }
        for (&(index, entry_term), witness) in &self.committed {
            // Entries inherited from an older term can first commit in a later term.
            // Compare with all elections after that proof, even if observed out of order.
            use std::ops::Bound::{Excluded, Unbounded};
            let elections = self
                .leaders
                .range((Excluded(witness.term), Unbounded))
                .map(|(&term, e)| (term, e.node, e.tick, &e.log));
            let active = nodes
                .iter()
                .filter(|n| n.role == Role::Leader && n.current_term > witness.term)
                .map(|n| (n.current_term, n.id, tick, &n.log));
            for (term, id, observed, log) in elections.chain(active) {
                let actual = log.get(index);
                if !actual.is_some_and(|e| e.term == entry_term && e.command == witness.command) {
                    return Err(Violation { tick, invariant: Invariant::LeaderCompleteness,
                        detail: format!("n{} committed index {index} (entry term {entry_term}, {}) in term {} at tick {}. Leader n{id} in term {term} at tick {observed} had {actual:?}",
                            witness.node, witness.command, witness.term, witness.tick) });
                }
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::raft::Timing;

    fn member(id: usize, term: Term, role: Role) -> Node {
        let mut node = Node::new(id, 3, Timing::default(), 0);
        node.current_term = term;
        node.role = role;
        node
    }

    fn write(term: Term, v: &str) -> Entry {
        Entry {
            term,
            command: Command::Set("key".into(), v.into()),
        }
    }

    #[test]
    fn election_evidence_survives_a_crash_and_tick_boundary() {
        let mut checker = Checker::default();
        let mut first = member(0, 4, Role::Leader);
        checker.check_tick(5, std::slice::from_ref(&first)).unwrap();
        first.crash();
        let error = checker
            .check_tick(19, &[first, member(1, 4, Role::Leader)])
            .unwrap_err();
        assert_eq!(
            (error.tick, error.invariant),
            (19, Invariant::ElectionSafety)
        );
        assert!(error.detail.contains("term 4") && error.detail.contains("tick 5"));
    }

    #[test]
    fn log_matching_detects_a_different_prefix_before_equal_entries() {
        let mut a = member(0, 4, Role::Follower);
        let mut b = member(1, 4, Role::Follower);
        a.log.extend([write(1, "a"), write(3, "same")]);
        b.log.extend([write(2, "b"), write(3, "same")]);
        let e = Checker::default().check_tick(3, &[a, b]).unwrap_err();
        assert_eq!(e.invariant, Invariant::LogMatching);
        assert!(e.detail.contains("index 2 term 3"));
    }

    #[test]
    fn log_matching_detects_equal_terms_with_different_commands() {
        let mut a = member(0, 2, Role::Follower);
        let mut b = member(1, 2, Role::Follower);
        a.log.push(write(2, "a"));
        b.log.push(write(2, "b"));
        assert_eq!(
            Checker::default()
                .check_tick(5, &[a, b])
                .unwrap_err()
                .invariant,
            Invariant::LogMatching
        );
    }

    #[test]
    fn completeness_checks_past_elections_when_commit_evidence_arrives_late() {
        let mut checker = Checker::default();
        checker
            .check_tick(12, &[member(1, 3, Role::Leader)])
            .unwrap();
        let mut original = member(0, 2, Role::Leader);
        original.log.push(write(2, "required"));
        original.commit_index = 1;
        let err = checker.check_tick(13, &[original]).unwrap_err();
        assert_eq!(err.invariant, Invariant::LeaderCompleteness);
        assert!(err.detail.contains("index 1") && err.detail.contains("term 3"));
    }

    #[test]
    fn completeness_dates_inherited_entries_by_the_term_of_commitment() {
        let mut checker = Checker::default();
        checker
            .check_tick(2, &[member(1, 2, Role::Leader)])
            .unwrap();
        let mut newer = member(0, 3, Role::Leader);
        newer.log.extend([write(1, "inherited"), write(3, "new")]);
        newer.commit_index = 2;
        checker.check_tick(3, &[newer]).unwrap();
        let err = checker
            .check_tick(4, &[member(2, 4, Role::Leader)])
            .unwrap_err();
        assert_eq!(err.invariant, Invariant::LeaderCompleteness);
    }

    #[test]
    fn active_leader_must_retain_previously_committed_entries() {
        let mut checker = Checker::default();
        let mut n = member(0, 1, Role::Follower);
        n.log.push(write(1, "kept"));
        n.commit_index = 1;
        checker.check_tick(1, &[n.clone()]).unwrap();
        n.role = Role::Leader;
        n.current_term = 2;
        checker.check_tick(10, &[n.clone()]).unwrap();
        n.commit_index = 0;
        n.log.truncate(1);
        assert_eq!(
            checker.check_tick(11, &[n]).unwrap_err().invariant,
            Invariant::LeaderCompleteness
        );
    }

    #[test]
    fn state_machine_evidence_outlives_the_original_application() {
        let mut checker = Checker::default();
        let mut a = member(1, 2, Role::Follower);
        a.log.push(write(2, "a"));
        a.last_applied = 1;
        a.commit_index = 1;
        checker.check_tick(3, &[a.clone()]).unwrap();
        a.crash();
        let mut b = member(2, 5, Role::Follower);
        b.log.push(write(5, "b"));
        b.last_applied = 1;
        b.commit_index = 1;
        let error = checker.check_tick(8, &[a, b]).unwrap_err();
        assert_eq!(error.invariant, Invariant::StateMachineSafety);
        assert!(
            error.detail.contains("index 1")
                && error.detail.contains("n1")
                && error.detail.contains("n2")
        );
    }
}
