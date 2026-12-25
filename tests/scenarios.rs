use raft_sim::raft::{Command, Kv, Role};
use raft_sim::scenarios::Scenario;
use raft_sim::sim::{Action, DropReason, Event, Frame, Simulator, Stage};

fn run(scenario: Scenario, nodes: usize, seed: u64, ticks: u64) -> Simulator {
    let mut config = scenario.config();
    config.nodes = nodes;
    config.seed = seed;
    let mut sim = Simulator::new(config).unwrap();
    scenario.run(&mut sim, ticks).unwrap();
    assert_eq!(sim.trace().stats.invariants_verified, 4 * ticks);
    assert!(sim.trace().frames.iter().all(|f| f.violation.is_none()));
    sim
}

fn assert_converged(sim: &Simulator) -> &Kv {
    let nodes = sim.nodes();
    assert_eq!(nodes.iter().filter(|n| n.role == Role::Leader).count(), 1);
    for n in nodes {
        assert!(n.alive);
        assert_eq!(n.log, nodes[0].log);
        assert_eq!(n.commit_index, n.last_log_index());
        assert_eq!(n.last_applied, n.commit_index);
        assert_eq!(n.kv, nodes[0].kv);
    }
    &nodes[0].kv
}

fn expected_kv() -> Kv {
    Kv::from([
        ("route".into(), "east".into()),
        ("status".into(), "ready".into()),
    ])
}

#[test]
fn healthy_clusters_commit_batches_in_order_at_odd_even_and_single_sizes() {
    for (nodes, seed) in [(1, 0), (2, 7), (4, 31), (5, 1), (7, u64::MAX)] {
        let sim = run(Scenario::Normal, nodes, seed, 180);
        assert_eq!(assert_converged(&sim), &expected_kv());
        let s = &sim.trace().stats;
        assert_eq!((s.committed_commands, s.dropped), (5, 0));
        let commits: Vec<_> = sim
            .trace()
            .frames
            .iter()
            .flat_map(|f| &f.events)
            .filter_map(|e| match e {
                Event::Committed { index, entry, .. } => Some((*index, entry.command.clone())),
                _ => None,
            })
            .collect();
        assert_eq!(commits.len(), 5);
        assert!(commits.windows(2).all(|p| p[0].0 < p[1].0));
        assert_eq!(commits[3].1, Command::Delete("mode".into()));
    }
}

#[test]
fn synchronized_elections_split_the_entire_first_term() {
    let sim = run(Scenario::SplitVote, 5, 1, 180);
    let frames = &sim.trace().frames;
    assert!(frames.iter().any(|f| f
        .nodes
        .iter()
        .all(|n| n.term == 1 && n.role == Role::Candidate)));
    assert!(!frames.iter().flat_map(|f| &f.events).any(|e| matches!(
        e,
        Event::RoleChanged {
            role: Role::Leader,
            term: 1,
            ..
        }
    )));
    assert!(sim.trace().stats.elections >= 6);
    assert!(frames.iter().any(|f| f
        .events
        .iter()
        .any(|e| matches!(e,Event::RoleChanged {role:Role::Leader,term,..} if *term>=2))));
    assert_eq!(assert_converged(&sim), &expected_kv());
}

#[test]
fn isolated_minority_accepts_writes_that_majority_overwrites_after_heal() {
    for (nodes, seed) in [(3, 2), (4, 0), (5, 1), (6, 9)] {
        let sim = run(Scenario::PartitionHeal, nodes, seed, 240);
        let frames = &sim.trace().frames;
        let isolated: Vec<&Frame> = frames
            .iter()
            .filter(|f| f.topology.groups.len() > 1)
            .collect();
        let minority = &isolated[0].topology.groups[0];
        let majority = &isolated[0].topology.groups[1];
        assert!(minority.len() * 2 < nodes && majority.len() * 2 > nodes);
        let stale: Vec<_> = isolated[0]
            .events
            .iter()
            .filter_map(|e| match e {
                Event::Client {
                    node,
                    command,
                    accepted_index: Some(_),
                } if minority.contains(node) => Some(command),
                _ => None,
            })
            .collect();
        assert_eq!(stale.len(), 2);
        assert!(isolated
            .iter()
            .any(|f| f.nodes.iter().filter(|n| n.role == Role::Leader).count() == 2));
        assert!(isolated
            .iter()
            .flat_map(|f| &f.events)
            .any(|e| matches!(e,Event::Committed {node,..} if majority.contains(node))));
        for f in frames {
            for e in &f.events {
                if let Event::Committed { entry, .. } = e {
                    assert!(!stale.contains(&&entry.command));
                }
            }
        }
        assert!(frames
            .iter()
            .flat_map(|f| &f.events)
            .any(|e| matches!(e, Event::Heal)));
        assert!(sim
            .nodes()
            .iter()
            .all(|n| n.log.iter().all(|e| !stale.contains(&&e.command))));
        let kv = assert_converged(&sim);
        assert_eq!(kv["status"], "healed");
        assert_eq!(kv["branch"], "majority");
        assert!(!kv.contains_key("minority"));
    }
}

#[test]
fn flaky_network_commits_with_real_loss_and_variable_delays() {
    for seed in [1, 5, 13, 255] {
        let sim = run(Scenario::FlakyNetwork, 5, seed, 330);
        let mut latencies = std::collections::BTreeSet::new();
        let mut lost = 0;
        for f in &sim.trace().frames {
            for e in &f.events {
                if let Event::Rpc { stage, message } = e {
                    match stage {
                        Stage::Dropped(DropReason::PacketLoss) => lost += 1,
                        Stage::Delivered => {
                            latencies.insert(f.tick - message.sent_at);
                        }
                        _ => {}
                    }
                }
            }
        }
        assert!(lost > 0 && latencies.len() > 2);
        assert_eq!(lost, sim.trace().stats.dropped);
        assert_eq!(assert_converged(&sim), &expected_kv());
    }
}

#[test]
fn crashing_leader_has_replication_in_flight_and_recovers_the_complete_log() {
    let sim = run(Scenario::LeaderCrash, 5, 7, 220);
    let frames = &sim.trace().frames;
    let (frame, crash_index, id) = frames
        .iter()
        .find_map(|f| {
            f.events.iter().enumerate().find_map(|(i, e)| match e {
                Event::Crash { node } => Some((f, i, *node)),
                _ => None,
            })
        })
        .unwrap();
    let submission = frame.events[..crash_index]
        .iter()
        .position(|e| matches!(e,Event::Client {node,accepted_index:Some(_),..} if *node==id))
        .unwrap();
    assert!(frame.events[submission + 1..crash_index]
        .iter()
        .any(|e| matches!(e,Event::Rpc {stage:Stage::Sent,message} if message.from==id)));
    assert_eq!(frame.nodes[id].commit_index, 0);
    assert!(frame.nodes[id].kv.is_empty() && !frame.nodes[id].alive);
    let restart = frames
        .iter()
        .find(|f| {
            f.events
                .iter()
                .any(|e| matches!(e,Event::Restart {node} if *node==id))
        })
        .unwrap();
    assert!(frames.iter().filter(|f|f.tick>frame.tick && f.tick<restart.tick).flat_map(|f|&f.events)
        .any(|e|matches!(e,Event::Committed {node,entry,..} if *node!=id && entry.command==Command::Set("owner".into(),"successor".into()))));
    let kv = assert_converged(&sim);
    assert_eq!(kv["status"], "rejoined");
    assert_eq!(kv["owner"], "successor");
}

#[test]
fn full_cluster_restart_recovers_previously_committed_kv_without_new_clients() {
    let mut sim = run(Scenario::Normal, 5, 3, 100);
    let saved: Vec<_> = sim
        .nodes()
        .iter()
        .map(|n| (n.current_term, n.voted_for, n.log.clone()))
        .collect();
    let clients = sim.trace().stats.committed_commands;
    for id in 0..5 {
        sim.schedule(100, Action::Crash(id)).unwrap();
        sim.schedule(105, Action::Restart(id)).unwrap();
    }
    sim.step().unwrap();
    for (n, durable) in sim.nodes().iter().zip(&saved) {
        assert_eq!(&(n.current_term, n.voted_for, n.log.clone()), durable);
        assert!(!n.alive && n.kv.is_empty() && n.commit_index == 0 && n.last_applied == 0);
    }
    sim.run(150).unwrap();
    assert_eq!(assert_converged(&sim), &expected_kv());
    assert_eq!(sim.trace().stats.committed_commands, clients);
}
