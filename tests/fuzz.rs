use raft_sim::raft::{Command, Kv, Role, Timing};
use raft_sim::rng::Rng;
use raft_sim::sim::{Action, Config, Event, Simulator};

const SEEDS: u64 = 96;

fn step(sim: &mut Simulator, seed: u64) {
    sim.step()
        .unwrap_or_else(|e| panic!("fault schedule seed {seed}: {e}"));
    assert_eq!(
        sim.trace().stats.invariants_verified,
        sim.next_tick() * 4,
        "seed {seed}"
    );
}

fn leader(sim: &Simulator) -> Option<(u64, usize)> {
    sim.nodes()
        .iter()
        .filter(|n| n.alive && n.role == Role::Leader)
        .map(|n| (n.current_term, n.id))
        .max()
}

fn random_fault(rng: &mut Rng, count: usize) -> Action {
    let a = rng.range(0, count as u64 - 1) as usize;
    let b = (a + rng.range(1, count as u64 - 1) as usize) % count;
    match rng.range(0, 7) {
        0 | 1 => {
            let (mut left, mut right) = (vec![a], vec![b]);
            for id in (0..count).filter(|&id| id != a && id != b) {
                if rng.chance(0.5) {
                    left.push(id);
                } else {
                    right.push(id);
                }
            }
            Action::Partition(vec![left, right])
        }
        2 => Action::SetLink {
            from: a,
            to: b,
            blocked: true,
        },
        3 => Action::SetLink {
            from: a,
            to: b,
            blocked: false,
        },
        4 => Action::Crash(a),
        5 | 6 => Action::Restart(a),
        _ => Action::Heal,
    }
}

#[test]
fn randomized_fault_schedules_preserve_safety_and_recover_after_heal() {
    for seed in 0..SEEDS {
        let mut rng = Rng::new(seed);
        let count = rng.range(2, 7) as usize;
        let config = Config {
            nodes: count,
            seed: rng.next_u64(),
            min_latency: rng.range(0, 1),
            max_latency: rng.range(2, 6),
            drop_rate: rng.range(0, 30) as f64 / 100.0,
            synchronized_start: rng.chance(0.3),
            timing: Timing {
                election_min: 16,
                election_max: 39,
                heartbeat: 3,
            },
        };
        let mut sim = Simulator::new(config).unwrap();
        for tick in 0..210 {
            if (35..200).contains(&tick) && rng.chance(0.27) {
                let when = tick + rng.range(0, 4);
                sim.schedule(when, random_fault(&mut rng, count)).unwrap();
            }
            if rng.chance(0.22) {
                let random_node = rng.range(0, count as u64 - 1) as usize;
                let node = if rng.chance(0.8) {
                    leader(&sim).map_or(random_node, |(_, id)| id)
                } else {
                    random_node
                };
                let key = format!("k{}", rng.range(0, 5));
                let command = if rng.chance(0.25) {
                    Command::Delete(key)
                } else {
                    Command::Set(key, tick.to_string())
                };
                sim.schedule(tick, Action::Submit { node, command })
                    .unwrap();
            }
            step(&mut sim, seed);
        }

        // Restart all members and remove every link fault. Independent packet loss continues.
        let repair = sim.next_tick();
        sim.schedule(repair, Action::Heal).unwrap();
        for id in 0..count {
            sim.schedule(repair, Action::Restart(id)).unwrap();
        }
        let barrier = Command::Set("recovered".into(), seed.to_string());
        let mut proposed_to = None;
        let mut converged = false;
        for _ in 0..600 {
            if let Some(current) = leader(&sim) {
                if !sim.has_applied(&barrier) && proposed_to != Some(current) {
                    sim.schedule(
                        sim.next_tick(),
                        Action::Submit {
                            node: current.1,
                            command: barrier.clone(),
                        },
                    )
                    .unwrap();
                    proposed_to = Some(current);
                }
            }
            step(&mut sim, seed);
            let first = &sim.nodes()[0];
            if sim.has_applied(&barrier)
                && sim.nodes().iter().all(|n| {
                    n.alive
                        && n.log == first.log
                        && n.commit_index == n.last_log_index()
                        && n.kv == first.kv
                })
            {
                converged = true;
                break;
            }
        }
        assert!(converged, "seed {seed} failed to converge after repair");

        // Replay the trace with an independent KV model. Followers and restarted nodes
        // must have exactly the value produced by the first commit of each client entry.
        let mut expected = Kv::new();
        let mut previous = 0;
        for event in sim.trace().frames.iter().flat_map(|frame| &frame.events) {
            if let Event::Committed { index, entry, .. } = event {
                assert!(
                    *index > previous,
                    "seed {seed} duplicated commit at {index}"
                );
                previous = *index;
                match &entry.command {
                    Command::Set(k, v) => {
                        expected.insert(k.clone(), v.clone());
                    }
                    Command::Delete(k) => {
                        expected.remove(k);
                    }
                    Command::Noop => panic!("no-op counted as a client commit"),
                }
            }
        }
        assert_eq!(expected["recovered"], seed.to_string());
        for n in sim.nodes() {
            assert_eq!(n.kv, expected, "seed {seed}, node {}", n.id);
        }
    }
}
