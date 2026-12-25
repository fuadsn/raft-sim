# raft-sim

A deterministic Raft consensus engine and tick-driven network simulator written in Rust with zero third-party dependencies.

## What it simulates

- **Raft core (`src/raft.rs`)**: Follower, Candidate, and Leader state transitions; seeded randomized election timeouts; `RequestVote` and `AppendEntries` RPCs; conflict backtracking; current-term commit advancement (Figure 8 safety); and a replicated key-value state machine (`Set`, `Delete`, `Noop`).
- **Crash & restart persistence**: `crash()` / `restart()` preserves persistent state (`current_term`, `voted_for`, `log`) while resetting volatile state (`commit_index`, `last_applied`, leader replication indices, role).
- **Fault-injecting network (`src/sim.rs`)**: Seeded PRNG (`src/rng.rs`) controlling per-message latency, independent packet loss, symmetric partition groups, asymmetric directional link drops, partition heals, and scheduled client writes.
- **Live safety invariants (`src/invariants.rs`)**: Checked on every single tick:
  1. **Election Safety** — at most one leader per term.
  2. **Log Matching** — identical `(index, term)` implies identical log prefixes.
  3. **Leader Completeness** — any committed entry appears in the logs of all leaders in higher terms.
  4. **State Machine Safety** — no two nodes apply different commands at the same log index.
- **Outputs**: ASCII milestone timeline, complete structured JSON trace (`--json`), and a standalone offline HTML5 interactive message-passing & partition timeline viewer (`--html`, zero external URLs/CDNs).

## Build & Run

```bash
cargo build --release --offline
./target/release/raft-sim --list-scenarios
```

### Built-in scenarios

| Scenario | Description |
| --- | --- |
| `normal` | Elect a leader and replicate two batches of key-value writes. |
| `partition-heal` | Isolate the leader, fork its log, then heal and converge. |
| `flaky-network` | Commit through 28% packet loss and variable latency. |
| `leader-crash` | Crash during replication, elect a successor, and replay on restart. |
| `split-vote` | Start all elections together and resolve the split with randomized retries. |

### Examples

```bash
# Run partition-heal and print the ASCII timeline
cargo run --release --offline -- --scenario partition-heal --ascii

# Export a structured JSON trace and a standalone offline HTML5 viewer
cargo run --release --offline -- \
  --scenario partition-heal \
  --seed 1 \
  --ticks 240 \
  --json trace.json \
  --html viewer.html

# Override fault parameters on any scenario
cargo run --release --offline -- --scenario flaky-network --nodes 7 --drop-rate 0.30 --seed 42
```

## Sample Output

Running `cargo run --release --offline -- --scenario partition-heal --ascii`:

```text
raft-sim  scenario=partition-heal  seed=1  nodes=5
role/term/commit   F follower   C candidate   L leader   X crashed
 tick |       n0 |       n1 |       n2 |       n3 |       n4 | network | events
    0 |    F/0/0 |    F/0/0 |    F/0/0 |    F/0/0 |    F/0/0 | [0,1,2,3,4] |
   18 |    F/0/0 |    C/1/0 |    F/0/0 |    F/0/0 |    F/0/0 | [0,1,2,3,4] | n1 campaigns T1
   22 |    F/1/0 |    L/1/0 |    F/1/0 |    F/1/0 |    F/1/0 | [0,1,2,3,4] | n1 leader T1
   26 |    F/1/1 |    L/1/2 |    F/1/0 |    F/1/0 |    F/1/1 | [0,1,2,3,4] | commit @2 set "epoch" "original"
   27 |    F/1/1 |    L/1/2 |    F/1/0 |    F/1/0 |    F/1/1 | [1,0][2,3,4] | partition, n1 accepts set "minority" "discarded" @3, n1 accepts set "branch" "stale" @4, 12 dropped
   49 |    F/1/2 |    L/1/2 |    F/2/0 |    L/2/0 |    F/2/1 | [1,0][2,3,4] | n3 leader T2, 2 dropped
   55 |    F/1/2 |    L/1/2 |    F/2/3 |    L/2/4 |    F/2/3 | [1,0][2,3,4] | commit @4 set "branch" "majority", 2 dropped
   56 |    F/1/2 |    L/1/2 |    F/2/4 |    L/2/5 |    F/2/4 | [1,0][2,3,4] | commit @5 set "owner" "quorum", 2 dropped
   57 |    F/1/2 |    L/1/2 |    F/2/4 |    L/2/5 |    F/2/4 | [0,1,2,3,4] | heal, n3 accepts set "status" "healed" @6
   58 |    F/2/5 |    F/2/5 |    F/2/5 |    L/2/5 |    F/2/5 | [0,1,2,3,4] | n1 follower T2
   59 |    F/2/5 |    F/2/5 |    F/2/5 |    L/2/6 |    F/2/5 | [0,1,2,3,4] | commit @6 set "status" "healed"
  239 |    F/2/6 |    F/2/6 |    F/2/6 |    L/2/6 |    F/2/6 | [0,1,2,3,4] |
ticks=240 sent=522 delivered=462 dropped=57 in_flight=3
elections=2 leaders=2 committed_commands=4 invariants_verified=960
```

## Tests

```bash
cargo test --offline
cargo test --release --offline
```

The test suite runs 41 tests (21 unit tests, 6 network tests, 6 scenario tests, 6 export tests, 1 multi-seed randomized fault-schedule fuzz test, and 1 doc-test) with zero external dependencies.

## License

MIT
