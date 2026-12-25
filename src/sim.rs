//! Deterministic virtual time. Scheduled actions and equal-time packets retain insertion order.

use crate::invariants::{Checker, Invariant, Violation};
use crate::raft::{Command, Entry, Kv, Node, NodeId, Outbound, Role, Rpc, Term, Tick, Timing};
use crate::rng::Rng;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

#[derive(Clone, Debug, PartialEq)]
pub struct Config {
    pub nodes: usize,
    pub seed: u64,
    pub min_latency: Tick,
    pub max_latency: Tick,
    pub drop_rate: f64,
    pub timing: Timing,
    pub synchronized_start: bool,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            nodes: 5,
            seed: 1,
            min_latency: 1,
            max_latency: 3,
            drop_rate: 0.0,
            timing: Timing::default(),
            synchronized_start: false,
        }
    }
}

impl Config {
    pub fn validate(&self) -> Result<(), String> {
        if self.nodes == 0 {
            return Err("a cluster needs at least one node".into());
        }
        if self.min_latency > self.max_latency {
            return Err("min_latency exceeds max_latency".into());
        }
        if !(0.0..=1.0).contains(&self.drop_rate) {
            return Err("drop_rate must be between 0 and 1".into());
        }
        self.timing.validate()
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Action {
    Partition(Vec<Vec<NodeId>>),
    SetLink {
        from: NodeId,
        to: NodeId,
        blocked: bool,
    },
    Heal,
    Crash(NodeId),
    Restart(NodeId),
    Submit {
        node: NodeId,
        command: Command,
    },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Topology {
    pub groups: Vec<Vec<NodeId>>,
    pub blocked_links: BTreeSet<(NodeId, NodeId)>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DropReason {
    Partition,
    DirectionalLink,
    ReceiverDown,
    PacketLoss,
}

impl DropReason {
    pub fn name(self) -> &'static str {
        match self {
            Self::Partition => "partition",
            Self::DirectionalLink => "directional_link",
            Self::ReceiverDown => "receiver_down",
            Self::PacketLoss => "packet_loss",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Stage {
    Sent,
    Delivered,
    Dropped(DropReason),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Message {
    pub id: u64,
    pub sent_at: Tick,
    pub from: NodeId,
    pub to: NodeId,
    pub rpc: Rpc,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Event {
    Rpc {
        stage: Stage,
        message: Arc<Message>,
    },
    Election {
        node: NodeId,
        term: Term,
    },
    RoleChanged {
        node: NodeId,
        role: Role,
        term: Term,
    },
    Partition {
        groups: Vec<Vec<NodeId>>,
    },
    Link {
        from: NodeId,
        to: NodeId,
        blocked: bool,
    },
    Heal,
    Crash {
        node: NodeId,
    },
    Restart {
        node: NodeId,
    },
    Client {
        node: NodeId,
        command: Command,
        accepted_index: Option<usize>,
    },
    Committed {
        node: NodeId,
        index: usize,
        entry: Entry,
    },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NodeState {
    pub id: NodeId,
    pub alive: bool,
    pub role: Role,
    pub term: Term,
    pub log_len: usize,
    pub commit_index: usize,
    pub last_applied: usize,
    pub kv: Kv,
}

impl From<&Node> for NodeState {
    fn from(node: &Node) -> Self {
        Self {
            id: node.id,
            alive: node.alive,
            role: node.role,
            term: node.current_term,
            log_len: node.last_log_index(),
            commit_index: node.commit_index,
            last_applied: node.last_applied,
            kv: node.kv.clone(),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Frame {
    pub tick: Tick,
    pub nodes: Vec<NodeState>,
    pub topology: Topology,
    pub events: Vec<Event>,
    pub violation: Option<Violation>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Stats {
    pub ticks: Tick,
    pub sent: u64,
    pub delivered: u64,
    pub dropped: u64,
    pub elections: u64,
    pub leaders_elected: u64,
    pub committed_commands: u64,
    pub invariants_verified: u64,
}

impl Stats {
    pub fn in_flight(&self) -> u64 {
        self.sent - self.delivered - self.dropped
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct Trace {
    pub scenario: String,
    pub config: Config,
    pub frames: Vec<Frame>,
    pub stats: Stats,
}

struct Before {
    role: Role,
    term: Term,
    commit: usize,
    applied: usize,
}

impl From<&Node> for Before {
    fn from(n: &Node) -> Self {
        Self {
            role: n.role,
            term: n.current_term,
            commit: n.commit_index,
            applied: n.last_applied,
        }
    }
}

pub struct Simulator {
    nodes: Vec<Node>,
    network_rng: Rng,
    scheduled: BTreeMap<Tick, Vec<Action>>,
    in_flight: BTreeMap<Tick, Vec<Arc<Message>>>,
    topology: Topology,
    events: Vec<Event>,
    checker: Checker,
    reported_commit: usize,
    trace: Trace,
}

impl Simulator {
    pub fn new(config: Config) -> Result<Self, String> {
        config.validate()?;
        let mut streams = Rng::new(config.seed);
        let network_rng = Rng::new(streams.next_u64());
        let nodes = (0..config.nodes)
            .map(|id| {
                let mut node = Node::new(id, config.nodes, config.timing, streams.next_u64());
                if config.synchronized_start {
                    node.election_deadline = config.timing.election_min;
                }
                node
            })
            .collect();
        Ok(Self {
            nodes,
            network_rng,
            scheduled: BTreeMap::new(),
            in_flight: BTreeMap::new(),
            topology: Topology {
                groups: vec![(0..config.nodes).collect()],
                blocked_links: BTreeSet::new(),
            },
            events: Vec::new(),
            checker: Checker::default(),
            reported_commit: 0,
            trace: Trace {
                scenario: "custom".into(),
                config,
                frames: Vec::new(),
                stats: Stats::default(),
            },
        })
    }

    pub fn nodes(&self) -> &[Node] {
        &self.nodes
    }
    pub fn trace(&self) -> &Trace {
        &self.trace
    }
    pub fn into_trace(self) -> Trace {
        self.trace
    }
    pub fn next_tick(&self) -> Tick {
        self.trace.stats.ticks
    }
    pub fn has_applied(&self, command: &Command) -> bool {
        self.checker.has_applied(command)
    }

    pub(crate) fn set_scenario(&mut self, name: &str) {
        self.trace.scenario = name.into();
    }

    /// Queue an action at an absolute tick, starting at zero. Actions at one
    /// tick execute in submission order before packet delivery and timers.
    pub fn schedule(&mut self, tick: Tick, action: Action) -> Result<(), String> {
        if tick < self.next_tick() {
            return Err(format!("tick {tick} is in the past"));
        }
        let count = self.nodes.len();
        let check = |id| {
            if id < count {
                Ok(())
            } else {
                Err(format!("unknown node n{id} in a {count}-node cluster"))
            }
        };
        match &action {
            Action::Crash(id) | Action::Restart(id) | Action::Submit { node: id, .. } => {
                check(*id)?
            }
            Action::SetLink { from, to, .. } => {
                check(*from)?;
                check(*to)?;
            }
            Action::Partition(groups) => {
                let mut seen = BTreeSet::new();
                for group in groups {
                    if group.is_empty() {
                        return Err("partition groups must be nonempty".into());
                    }
                    for &id in group {
                        check(id)?;
                        if !seen.insert(id) {
                            return Err(format!("n{id} appears in multiple partition positions"));
                        }
                    }
                }
                if seen.len() != count {
                    return Err("partition groups must cover every node".into());
                }
            }
            Action::Heal => {}
        }
        self.scheduled.entry(tick).or_default().push(action);
        Ok(())
    }

    /// Run additional ticks. A failed frame is retained, and the simulator stops there.
    pub fn run(&mut self, ticks: Tick) -> Result<(), Violation> {
        for _ in 0..ticks {
            self.step()?;
        }
        Ok(())
    }

    pub fn step(&mut self) -> Result<(), Violation> {
        if let Some(failure) = self
            .trace
            .frames
            .last()
            .and_then(|frame| frame.violation.as_ref())
        {
            return Err(failure.clone());
        }
        let tick = self.next_tick();
        let result = self
            .advance(tick)
            .and_then(|()| self.checker.check_tick(tick, &self.nodes));
        if result.is_ok() {
            self.trace.stats.invariants_verified += Invariant::ALL.len() as u64;
        }
        self.trace.frames.push(Frame {
            tick,
            nodes: self.nodes.iter().map(NodeState::from).collect(),
            topology: self.topology.clone(),
            events: std::mem::take(&mut self.events),
            violation: result.as_ref().err().cloned(),
        });
        self.trace.stats.ticks += 1;
        result
    }

    fn advance(&mut self, tick: Tick) -> Result<(), Violation> {
        for action in self.scheduled.remove(&tick).unwrap_or_default() {
            self.apply_action(tick, action)?;
        }
        self.deliver_due(tick)?;
        for id in 0..self.nodes.len() {
            let before = Before::from(&self.nodes[id]);
            let outbound = self.nodes[id].tick(tick);
            self.finish_transition(tick, id, before, outbound)?;
        }
        // Also deliver zero-latency packets produced by this tick's timers.
        self.deliver_due(tick)
    }

    fn apply_action(&mut self, tick: Tick, action: Action) -> Result<(), Violation> {
        match action {
            Action::Partition(groups) => {
                self.topology.groups.clone_from(&groups);
                self.events.push(Event::Partition { groups });
            }
            Action::SetLink { from, to, blocked } => {
                if blocked {
                    self.topology.blocked_links.insert((from, to));
                } else {
                    self.topology.blocked_links.remove(&(from, to));
                }
                self.events.push(Event::Link { from, to, blocked });
            }
            Action::Heal => {
                self.topology.groups = vec![(0..self.nodes.len()).collect()];
                self.topology.blocked_links.clear();
                self.events.push(Event::Heal);
            }
            Action::Crash(node) => {
                self.nodes[node].crash();
                self.events.push(Event::Crash { node });
            }
            Action::Restart(node) => {
                self.nodes[node].restart(tick);
                self.events.push(Event::Restart { node });
            }
            Action::Submit { node, command } => {
                let before = Before::from(&self.nodes[node]);
                let accepted = self.nodes[node].submit(command.clone());
                let accepted_index = accepted.as_ref().map(|(i, _)| *i);
                self.events.push(Event::Client {
                    node,
                    command,
                    accepted_index,
                });
                if let Some((_, outbound)) = accepted {
                    self.finish_transition(tick, node, before, outbound)?;
                }
            }
        }
        Ok(())
    }

    fn finish_transition(
        &mut self,
        tick: Tick,
        id: NodeId,
        before: Before,
        outbound: Vec<Outbound>,
    ) -> Result<(), Violation> {
        let node = &self.nodes[id];
        self.checker
            .observe(tick, node, before.commit, before.applied)?;
        if node.current_term > before.term && node.role != Role::Follower {
            self.trace.stats.elections += 1;
            self.events.push(Event::Election {
                node: id,
                term: node.current_term,
            });
        }
        if node.role != before.role {
            self.events.push(Event::RoleChanged {
                node: id,
                role: node.role,
                term: node.current_term,
            });
            if node.role == Role::Leader {
                self.trace.stats.leaders_elected += 1;
            }
        }
        for (index, entry) in node.log[..=node.commit_index]
            .iter()
            .enumerate()
            .skip(self.reported_commit + 1)
        {
            if entry.command != Command::Noop {
                self.trace.stats.committed_commands += 1;
                self.events.push(Event::Committed {
                    node: id,
                    index,
                    entry: entry.clone(),
                });
            }
        }
        self.reported_commit = self.reported_commit.max(node.commit_index);
        for message in outbound {
            self.send(tick, id, message);
        }
        Ok(())
    }

    fn unavailable(&self, from: NodeId, to: NodeId) -> Option<DropReason> {
        if !self.nodes[to].alive {
            return Some(DropReason::ReceiverDown);
        }
        if self.topology.blocked_links.contains(&(from, to)) {
            return Some(DropReason::DirectionalLink);
        }
        if !self
            .topology
            .groups
            .iter()
            .any(|g| g.contains(&from) && g.contains(&to))
        {
            return Some(DropReason::Partition);
        }
        None
    }

    fn drop_message(&mut self, message: Arc<Message>, why: DropReason) {
        self.trace.stats.dropped += 1;
        self.events.push(Event::Rpc {
            stage: Stage::Dropped(why),
            message,
        });
    }

    fn send(&mut self, tick: Tick, from: NodeId, outbound: Outbound) {
        self.trace.stats.sent += 1;
        let message = Arc::new(Message {
            id: self.trace.stats.sent,
            sent_at: tick,
            from,
            to: outbound.to,
            rpc: outbound.rpc,
        });
        self.events.push(Event::Rpc {
            stage: Stage::Sent,
            message: Arc::clone(&message),
        });
        let config = &self.trace.config;
        let why = self.unavailable(from, message.to).or_else(|| {
            self.network_rng
                .chance(config.drop_rate)
                .then_some(DropReason::PacketLoss)
        });
        if let Some(why) = why {
            self.drop_message(message, why);
        } else {
            let latency = self
                .network_rng
                .range(config.min_latency, config.max_latency);
            self.in_flight
                .entry(tick.saturating_add(latency))
                .or_default()
                .push(message);
        }
    }

    fn deliver_due(&mut self, tick: Tick) -> Result<(), Violation> {
        while let Some(batch) = self.in_flight.remove(&tick) {
            for message in batch {
                if let Some(why) = self.unavailable(message.from, message.to) {
                    self.drop_message(message, why);
                    continue;
                }
                let id = message.to;
                self.trace.stats.delivered += 1;
                let before = Before::from(&self.nodes[id]);
                let outbound = self.nodes[id].receive(message.from, message.rpc.clone(), tick);
                self.events.push(Event::Rpc {
                    stage: Stage::Delivered,
                    message,
                });
                self.finish_transition(tick, id, before, outbound)?;
            }
        }
        Ok(())
    }
}
