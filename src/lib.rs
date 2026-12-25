//! A fixed-membership Raft state machine and deterministic network simulator.
//!
//! Schedule faults by virtual tick, then inspect the resulting states and trace.
//!
//! ```
//! use raft_sim::sim::{Action, Config, Simulator};
//!
//! let mut sim = Simulator::new(Config::default())?;
//! sim.schedule(40, Action::SetLink { from: 0, to: 2, blocked: true })?;
//! sim.schedule(60, Action::Heal)?;
//! sim.run(100)?;
//! assert_eq!(sim.trace().stats.invariants_verified, 400);
//! # Ok::<(), Box<dyn std::error::Error>>(())
//! ```

pub mod cli;
pub mod html;
pub mod invariants;
pub mod json;
pub mod raft;
pub mod rng;
pub mod scenarios;
pub mod sim;
