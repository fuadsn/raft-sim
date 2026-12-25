//! Scripted workloads react to elections and commits observed in the simulation.

use crate::raft::{Command, NodeId, Role, Term, Tick, Timing};
use crate::sim::{Action, Config, Simulator};
use std::{fmt, str::FromStr};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Scenario {
    Normal,
    PartitionHeal,
    FlakyNetwork,
    LeaderCrash,
    SplitVote,
}

impl Scenario {
    pub const ALL: [Self; 5] = [
        Self::Normal,
        Self::PartitionHeal,
        Self::FlakyNetwork,
        Self::LeaderCrash,
        Self::SplitVote,
    ];

    pub fn name(self) -> &'static str {
        match self {
            Self::Normal => "normal",
            Self::PartitionHeal => "partition-heal",
            Self::FlakyNetwork => "flaky-network",
            Self::LeaderCrash => "leader-crash",
            Self::SplitVote => "split-vote",
        }
    }

    pub fn description(self) -> &'static str {
        match self {
            Self::Normal => "Elect a leader and replicate two batches of key-value writes.",
            Self::PartitionHeal => "Isolate the leader, fork its log, then heal and converge.",
            Self::FlakyNetwork => "Commit through 28% packet loss and variable latency.",
            Self::LeaderCrash => {
                "Crash during replication, elect a successor, and replay on restart."
            }
            Self::SplitVote => {
                "Start all elections together and resolve the split with randomized retries."
            }
        }
    }

    pub fn config(self) -> Config {
        match self {
            Self::FlakyNetwork => Config {
                drop_rate: 0.28,
                max_latency: 8,
                timing: Timing {
                    election_min: 30,
                    election_max: 60,
                    heartbeat: 4,
                },
                ..Config::default()
            },
            Self::SplitVote => Config {
                synchronized_start: true,
                timing: Timing {
                    election_min: 14,
                    election_max: 30,
                    heartbeat: 3,
                },
                ..Config::default()
            },
            _ => Config::default(),
        }
    }

    /// Drive the workload for the supplied tick budget, then retain its trace in the simulator.
    pub fn run(self, sim: &mut Simulator, ticks: Tick) -> Result<(), String> {
        let count = sim.nodes().len();
        let minimum = match self {
            Self::PartitionHeal | Self::LeaderCrash => 3,
            Self::SplitVote => 2,
            _ => 1,
        };
        if count < minimum {
            return Err(format!("{self} needs at least {minimum} nodes"));
        }
        sim.set_scenario(self.name());
        let all: Vec<_> = (0..count).collect();
        let end = sim
            .next_tick()
            .checked_add(ticks)
            .ok_or("tick budget overflows virtual time")?;
        let mut run = Workload { sim, end };
        match self {
            Self::PartitionHeal => run.partition_heal(&all)?,
            Self::LeaderCrash => run.leader_crash(&all)?,
            _ => {
                run.replicate(&all, &[set("route", "north"), set("mode", "warm")])?;
                run.replicate(
                    &all,
                    &[
                        set("route", "east"),
                        Command::Delete("mode".into()),
                        set("status", "ready"),
                    ],
                )?;
            }
        }
        run.sim
            .run(end - run.sim.next_tick())
            .map_err(|err| err.to_string())
    }
}

impl fmt::Display for Scenario {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.name())
    }
}

impl FromStr for Scenario {
    type Err = String;
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Self::ALL
            .into_iter()
            .find(|s1| s1.name() == s)
            .ok_or_else(|| {
                format!("unknown scenario {s:?}. Use --list-scenarios to see the available names")
            })
    }
}

fn set(key: &str, value: &str) -> Command {
    Command::Set(key.into(), value.into())
}

struct Workload<'a> {
    sim: &'a mut Simulator,
    end: Tick,
}

impl Workload<'_> {
    fn leader(&self, group: &[NodeId]) -> Option<(Term, NodeId)> {
        group
            .iter()
            .map(|&id| &self.sim.nodes()[id])
            .filter(|n| n.alive && n.role == Role::Leader)
            .map(|n| (n.current_term, n.id))
            .max()
    }

    fn wait_for_leader(&mut self, group: &[NodeId]) -> Result<Option<NodeId>, String> {
        while self.sim.next_tick() < self.end {
            if let Some((_, id)) = self.leader(group) {
                return Ok(Some(id));
            }
            self.sim.step().map_err(|e| e.to_string())?;
        }
        Ok(None)
    }

    fn enqueue(&mut self, action: Action) -> Result<(), String> {
        self.sim.schedule(self.sim.next_tick(), action)
    }

    fn submit(&mut self, node: NodeId, command: Command) -> Result<(), String> {
        self.enqueue(Action::Submit { node, command })
    }

    // Scenario operations have distinct payloads. Re-propose outstanding work
    // when leadership changes. The ordinary client API addresses a specific node.
    fn replicate(&mut self, group: &[NodeId], commands: &[Command]) -> Result<(), String> {
        let mut proposed_to = None;
        while self.sim.next_tick() < self.end {
            if commands.iter().all(|c| self.sim.has_applied(c)) {
                break;
            }
            if let Some(leader) = self.leader(group) {
                if proposed_to != Some(leader) {
                    for command in commands {
                        if !self.sim.has_applied(command) {
                            self.submit(leader.1, command.clone())?;
                        }
                    }
                    proposed_to = Some(leader);
                }
            }
            self.sim.step().map_err(|e| e.to_string())?;
        }
        Ok(())
    }

    fn partition_heal(&mut self, all: &[NodeId]) -> Result<(), String> {
        self.replicate(all, &[set("epoch", "original")])?;
        let Some(leader) = self.wait_for_leader(all)? else {
            return Ok(());
        };
        let others: Vec<_> = all.iter().copied().filter(|&id| id != leader).collect();
        let companions = (all.len() - 1) / 2 - 1;
        let (companions, majority) = others.split_at(companions);
        let mut minority = vec![leader];
        minority.extend_from_slice(companions);
        self.enqueue(Action::Partition(vec![minority, majority.to_vec()]))?;
        self.submit(leader, set("minority", "discarded"))?;
        self.submit(leader, set("branch", "stale"))?;
        self.replicate(
            majority,
            &[set("branch", "majority"), set("owner", "quorum")],
        )?;
        if self.sim.next_tick() < self.end {
            self.enqueue(Action::Heal)?;
            self.replicate(majority, &[set("status", "healed")])?;
        }
        Ok(())
    }

    fn leader_crash(&mut self, all: &[NodeId]) -> Result<(), String> {
        self.replicate(all, &[set("epoch", "original")])?;
        let Some(leader) = self.wait_for_leader(all)? else {
            return Ok(());
        };
        // Replication packets enter the network before power loss. Replies
        // cannot reach this leader between two actions in the same tick.
        self.submit(leader, set("handoff", "in-flight"))?;
        self.enqueue(Action::Crash(leader))?;
        let survivors: Vec<_> = all.iter().copied().filter(|&id| id != leader).collect();
        self.replicate(
            &survivors,
            &[set("owner", "successor"), set("phase", "recovery")],
        )?;
        if self.sim.next_tick() < self.end {
            self.enqueue(Action::Restart(leader))?;
            self.replicate(&survivors, &[set("status", "rejoined")])?;
        }
        Ok(())
    }
}
