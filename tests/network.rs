use raft_sim::raft::{Command, Role, Timing};
use raft_sim::sim::{Action, Config, DropReason, Event, Simulator, Stage};

fn synchronized(nodes: usize) -> Simulator {
    Simulator::new(Config {
        nodes,
        min_latency: 2,
        max_latency: 2,
        synchronized_start: true,
        timing: Timing {
            election_min: 5,
            election_max: 15,
            heartbeat: 2,
        },
        ..Config::default()
    })
    .unwrap()
}

#[test]
fn partition_drops_in_flight_messages_on_delivery_in_both_directions() {
    let mut sim = synchronized(3);
    sim.schedule(6, Action::Partition(vec![vec![0], vec![1, 2]]))
        .unwrap();
    sim.schedule(16, Action::Heal).unwrap();
    sim.run(150).unwrap();
    let f = &sim.trace().frames[7];
    let directions: Vec<_> = f
        .events
        .iter()
        .filter_map(|e| match e {
            Event::Rpc {
                stage: Stage::Dropped(DropReason::Partition),
                message,
            } if message.sent_at == 5 => Some((message.from, message.to)),
            _ => None,
        })
        .collect();
    assert_eq!(directions.len(), 4);
    for pair in [(0, 1), (1, 0), (0, 2), (2, 0)] {
        assert!(directions.contains(&pair));
    }
    assert!(f.events.iter().any(|e|matches!(e,Event::Rpc {stage:Stage::Delivered,message} if message.from==1 && message.to==2)));
    assert_eq!(sim.trace().frames[16].topology.groups, vec![vec![0, 1, 2]]);
    assert!(sim.nodes().iter().all(|n| n.commit_index > 0));
}

#[test]
fn asymmetric_drop_passes_reverse_traffic_and_heal_clears_link_rules() {
    let mut sim = synchronized(2);
    sim.schedule(
        0,
        Action::SetLink {
            from: 0,
            to: 1,
            blocked: true,
        },
    )
    .unwrap();
    sim.schedule(16, Action::Heal).unwrap();
    sim.run(100).unwrap();
    let restricted: Vec<_> = sim.trace().frames[..16]
        .iter()
        .flat_map(|f| &f.events)
        .collect();
    assert!(restricted.iter().any(|e|matches!(e,Event::Rpc {stage:Stage::Dropped(DropReason::DirectionalLink),message} if (message.from,message.to)==(0,1))));
    assert!(restricted.iter().any(|e|matches!(e,Event::Rpc {stage:Stage::Delivered,message} if (message.from,message.to)==(1,0))));
    assert!(!restricted.iter().any(|e|matches!(e,Event::Rpc {stage:Stage::Delivered,message} if (message.from,message.to)==(0,1))));
    assert!(sim.trace().frames[16].topology.blocked_links.is_empty());
    assert!(sim.trace().frames[18..].iter().flat_map(|f|&f.events)
        .any(|e|matches!(e,Event::Rpc {stage:Stage::Delivered,message} if (message.from,message.to)==(0,1))));
    assert_eq!(
        sim.nodes()
            .iter()
            .filter(|n| n.role == Role::Leader)
            .count(),
        1
    );
}

#[test]
fn scheduled_actions_keep_insertion_order_and_crashed_clients_are_rejected() {
    let mut sim = synchronized(3);
    let cmd = Command::Set("before".into(), "election".into());
    for a in [
        Action::Crash(0),
        Action::Submit {
            node: 0,
            command: cmd.clone(),
        },
        Action::Restart(0),
        Action::SetLink {
            from: 1,
            to: 2,
            blocked: true,
        },
        Action::SetLink {
            from: 1,
            to: 2,
            blocked: false,
        },
    ] {
        sim.schedule(0, a).unwrap();
    }
    sim.step().unwrap();
    let f = &sim.trace().frames[0];
    assert!(matches!(
        &f.events[..],
        [
            Event::Crash { node: 0 },
            Event::Client {
                accepted_index: None,
                ..
            },
            Event::Restart { node: 0 },
            Event::Link { blocked: true, .. },
            Event::Link { blocked: false, .. }
        ]
    ));
    assert!(f.nodes[0].alive && f.topology.blocked_links.is_empty());
    assert!(!sim.has_applied(&cmd));
    assert!(sim.schedule(0, Action::Heal).is_err());
}

#[test]
fn zero_latency_drains_same_tick_responses_to_quiescence() {
    let mut sim = Simulator::new(Config {
        min_latency: 0,
        max_latency: 0,
        ..Config::default()
    })
    .unwrap();
    sim.run(90).unwrap();
    let s = &sim.trace().stats;
    assert!(s.sent > 0 && s.delivered == s.sent && s.in_flight() == 0);
    for f in &sim.trace().frames {
        for e in &f.events {
            if let Event::Rpc {
                stage: Stage::Delivered,
                message,
            } = e
            {
                assert_eq!(message.sent_at, f.tick);
            }
        }
    }
    assert!(sim.nodes().iter().all(|n| n.commit_index > 0));
}

#[test]
fn total_loss_permits_campaigns_but_no_majority() {
    let mut sim = Simulator::new(Config {
        drop_rate: 1.0,
        ..Config::default()
    })
    .unwrap();
    sim.run(100).unwrap();
    let s = &sim.trace().stats;
    assert_eq!((s.sent, s.delivered, s.leaders_elected), (s.dropped, 0, 0));
    assert!(s.elections >= 5);
    assert_eq!(s.invariants_verified, 400);
}

#[test]
fn invalid_configuration_groups_and_node_ids_return_errors() {
    for config in [
        Config {
            nodes: 0,
            ..Config::default()
        },
        Config {
            drop_rate: f64::NAN,
            ..Config::default()
        },
        Config {
            drop_rate: 1.1,
            ..Config::default()
        },
        Config {
            min_latency: 5,
            max_latency: 4,
            ..Config::default()
        },
        Config {
            timing: Timing {
                election_min: 1,
                election_max: 4,
                heartbeat: 0,
            },
            ..Config::default()
        },
    ] {
        assert!(Simulator::new(config).is_err());
    }
    let mut sim = synchronized(3);
    for a in [
        Action::Crash(3),
        Action::SetLink {
            from: 0,
            to: 9,
            blocked: false,
        },
        Action::Partition(vec![vec![0, 1]]),
        Action::Partition(vec![vec![0, 1], vec![], vec![2]]),
        Action::Partition(vec![vec![0, 1], vec![1, 2]]),
    ] {
        assert!(sim.schedule(1, a).is_err());
    }
}
