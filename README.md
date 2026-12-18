# kestrel

A limit order book matching engine, replicated with Raft, plus a deterministic simulator whose only job is to break it.

An exchange's matching engine is a deterministic state machine: same orders in the same sequence, same fills out. That makes it a natural fit for state machine replication. Put the order stream in a Raft log and every replica rebuilds the same book. The hard part isn't writing that. The hard part is believing it still works when the leader dies halfway through replicating a fill, a client retries an order nobody acknowledged, and one node's clock runs 40% fast.

So most of this repo is about the believing part. Everything runs inside a single-threaded discrete-event simulator, in the spirit of FoundationDB and TigerBeetle. Network delay, packet loss, duplication, partitions, crashes that lose unsynced writes, clock skew and client behaviour all come from one seed. Every run is reproducible exactly from that seed, and invariant checkers watch every step.

```
$ kestrel-sim --seeds 0:10000
seeds 0..9999: 0 of 10000 failed
simulated 450000 cluster-seconds in 203.0s wall (2217x real time, 2 threads)
  events 902357688, messages 544559585 (22060295 dropped), crashes 333474, partitions 84274
  leaders elected 151423, highest term 275, highest commit 35354406, snapshots installed 502667
  client ops acked 34424942, retries 6420117, deduplicated 779060, filled qty 56822156
```

It didn't start out at zero, though. See [bugs the simulator found](#bugs-the-simulator-found).

## Layout

```
src/kestrel/engine/   order book, reference book, replicated exchange state machine
src/kestrel/raft/     Raft as a pure state machine, storage interface, on-disk WAL
src/kestrel/sim/      deterministic cluster simulator and invariant checkers
tools/                kestrel-sim, kestrel-bench
tests/                unit tests, differential fuzzing, Raft scenarios
docs/design.md        the longer version of this README
```

C++20 with no dependencies outside the standard library. Even the test harness is ~80 lines in `tests/test.hpp`.

## The pieces

**Order book** (`engine/order_book.*`)
- Price-time priority, GTC / IOC / FOK, post-only, cancel and cancel/replace (shrinking keeps queue position; anything else loses it), and cancel-resting self-trade prevention.
- Each side is a flat array of price levels indexed by tick. Finding the best price after a level empties uses a 3-layer hierarchical bitmap, so it costs a few `ctz`/`clz` instructions no matter how sparse the book is.
- Orders live in a preallocated pool and are linked into per-level FIFOs with 32-bit indices. Id lookup is open addressing with backward-shift deletion, so no tombstones pile up after millions of cancels.
- Nothing on the submit/cancel path allocates once the id table has grown to its working size.
- `ReferenceBook` is the obvious `std::map<Price, std::list<Order>>` version. It's the oracle for differential fuzzing (every event and the depth at every price have to match exactly) and the baseline in the benchmark.

**Exchange state machine** (`engine/exchange.*`)
- This is what Raft replicates. Commands carry `(client, seq)`, and a session table answers a retried command with its original result instead of executing it again. Without that, a client that retries after a leader failover places its order twice. The simulator finds that in about 95% of seeds.
- Order ids come from a counter inside the state machine, so every replica assigns the same ones. Cancels and modifies are checked against the owning account.
- Snapshots hold sessions plus resting orders in queue order. Restoring gives back the same time priority, and the simulator checks that a restored replica's digest matches the replica that produced the snapshot.

**Raft** (`raft/node.*`)
- Written as a pure state machine, like etcd/raft. Ticks and messages go in; messages, committed entries and snapshots to install come out. There are no threads, sockets or clocks inside, which is what makes deterministic simulation possible.
- Implements leader election, log replication with conflict-term hints (it backs up a whole term per round trip), optimistic pipelining for healthy followers, a leader noop on election, PreVote and CheckQuorum (Ongaro's thesis, section 9.6), and snapshot-based log compaction with InstallSnapshot.
- Storage is an interface with an explicit `sync()`, and the node always syncs before letting any message out. A vote or an append ack is never sent for state that a crash could lose.
- `FileStorage` is the on-disk version. It has a CRC32C-framed write-ahead log and atomically replaced hard-state and snapshot files (write to a temp file, fsync, rename, fsync the directory). On recovery it cuts off torn tails. It handles the window where a crash lands between replacing the snapshot and rewriting the log, which has a different correct answer for local compaction than for a leader-installed snapshot. It's tested differentially against `MemStorage` with random crash points, by cutting the log at every byte offset, and with bit flips.

**Simulator** (`sim/sim.cpp`)
- **Faults:** latency, drops, duplicates, partitions (random split, isolated node, one-way "can hear but can't speak"), crashes that throw away unsynced writes, whole-cluster power loss, per-node clock skew, and crashes or isolations aimed at the current leader.
- **Swarm testing:** each seed also randomizes the environment itself: cluster size, loss rates, latency, fault rates, downtimes (including restarts within one election round), election window, batch size, snapshot interval, and whether PreVote and CheckQuorum are on. A sweep covers thousands of different worlds rather than one world thousands of times.
- **Checked continuously:**
  - at most one leader per term
  - every replica applies the same entry at each index
  - every replica computes the same result for each entry, including after snapshot restore and crash replay
  - each `(client, seq)` executes at most once
  - clients only ever see results that are actually in the log
- **Checked at the end, after the faults stop:**
  - every request completes
  - all replicas converge on one state digest
  - linearizability: if op A was acknowledged before op B was sent, A must sit earlier in the log
- A failing seed prints the broken invariant. `kestrel-sim --seed N --trace` replays the exact same execution with a readable event log.

## Bugs the simulator found

These are real bugs in this code, found while building it. Each fix commit names the seed that caught it.

| # | What broke | Seed / config | Root cause |
|---|---|---|---|
| 1 | A follower stuck forever at a higher term while the leader resent the same snapshot to it | 349 (3 nodes, check-quorum on, prevote off) | Stale `Append` got a reply carrying the newer term; stale `InstallSnapshot` was silently dropped. A probing leader sends nothing else, and check-quorum's lease made everyone ignore the follower's vote requests. |
| 2 | Cluster never elects a leader again after all faults heal (livelock) | 1003, 1744, 3757 | One node had a stale log and a 40% fast clock, so it kept starting elections it couldn't win. `become_follower` reset the election timer on every higher term, which kept pushing back the nodes that *could* win. Figure 2 of the paper only resets on leader contact or when granting a vote. |
| 3 | Event queue explodes 0.4s into the run | 58 with `--bug skip-noop` | A probing follower's ack didn't end probing unless match grew (with an empty log it never grows), and every ack triggered a resend: an endless append/ack loop, plus one more for every duplicated packet. Clean runs had been running smaller versions of it all along. The fix made 1000-seed sweeps 4x faster and cut message volume by about 40%. |
| 4 | "n3 applied 1306 but commit is 1307" at the end of a run | 365 | Not a Raft bug: the checker sampled the end state while the last heartbeat was in flight. It now waits up to 10s for the cluster to quiesce. |

The first 3,000 seeds with a fixed environment all passed, and so did 300 seeds with a planted bug. That told me the environment was too tame, not that the code was right. Swarm testing found the first six failures within 1,000 seeds.

## Does the checker actually catch things?

A simulator that never fails proves nothing on its own, so `--bug` plants known mistakes:

| Planted bug | Invariant that fires | Seeds caught |
|---|---|---|
| `no-dedup`: state machine re-executes retried commands | exactly-once | 953 / 1000 |
| `forget-vote`: votedFor not persisted, so a restarted node can vote twice in a term | election safety | 44 / 5000 |
| `commit-old-terms` + `skip-noop`: commit old-term entries by counting replicas (Raft paper, Figure 8) | state machine safety | 1 / 8000 |
| `commit-old-terms` alone | none | 0 / 4000 |

Figure 8 is the humbling one. Random search reaches that interleaving about once in 8,000 seeds, and with the leader noop in place I haven't seen it at all, which is a pretty good argument for the noop. Since search alone can't be trusted with it, `tests/raft_test.cpp` builds the Figure 8 scenario by hand and checks that only the buggy rule commits the entry.

## Order book performance

`kestrel-bench` replays 5M pre-generated operations: a mid-price random walk, order distance from the touch drawn from a geometric distribution, log-uniform sizes, and a mix of about 72% new / 23% cancel / 5% modify. It reports one untimed pass for throughput and one pass where every operation is timed individually with `rdtsc`.

Thin book (about 1.2k resting orders near the touch):

| | ops/s | p50 | p99 | p99.9 |
|---|---|---|---|---|
| kestrel `OrderBook` | 27.0M | 53ns | 231ns | 375ns |
| `ReferenceBook` (std::map + std::list) | 10.1M | 97ns | 503ns | 831ns |

Deep book (about 120k resting orders across about 1.2k price levels):

| | ops/s | p50 | p99 | p99.9 |
|---|---|---|---|---|
| kestrel `OrderBook` | 9.9M | 175ns | 767ns | 1.47µs |
| `ReferenceBook` | 2.0M | 287ns | 3.1µs | 17.4µs |

Machine: a shared 2-vCPU cloud VM (Xeon @ 2.30GHz), GCC 13.3, `-O3`, single-threaded. Latencies include about 19ns of timer overhead per sample. Throughput moves about ±20% between runs on this box. The gap is the useful part, and it widens on the deep book, where the reference version's pointer chasing and allocations push its p99.9 tail out to 17µs.

One lesson from getting here: the first version was barely faster than `std::map`. The id hash table was preallocated for the worst case (2M slots for 1M max orders) while only about 2k orders were ever live, so every probe was a cache miss. It now grows on demand.

## Building

```
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build -j
./build/kestrel-tests                         # unit + fuzz + raft + sim smoke, ~2s
./build/kestrel-sim --seeds 0:1000            # swarm sweep
./build/kestrel-sim --seed 349 --trace        # replay one run
./build/kestrel-sim --seeds 0:500 --bug no-dedup
./build/kestrel-bench --profile deep --reference
```

`-DKESTREL_SANITIZE=ON` builds with ASan and UBSan. CI runs the tests in both configurations plus a seed sweep on every push.

## What it doesn't do (yet)

- **No network transport.** `raft::Node` has no I/O, so this is "only" a TCP event loop, but it isn't written yet. The cluster runs inside the simulator. A single node can run on real disk through `FileStorage`.
- **The simulator's disk model is simpler than the real disk.** In the simulator a crash loses exactly what wasn't synced. Torn writes and bit flips are tested directly against `FileStorage`, but the simulator doesn't inject them into a running cluster yet.
- **Static membership.** No joint consensus or learners.
- **Snapshots are sent whole.** That's fine for a book with a few thousand orders, but would need chunking for a real one.
- **One instrument.** A real venue shards instruments across Raft groups.
- **All reads go through the log.** No ReadIndex or lease reads.

## References

- Diego Ongaro and John Ousterhout, *In Search of an Understandable Consensus Algorithm* (2014), and Ongaro's PhD thesis (2014) for PreVote, CheckQuorum and log compaction
- etcd/raft, for the "Raft as a library with no I/O" structure
- FoundationDB's simulation testing talk (Will Wilson, Strange Loop 2014), and TigerBeetle's VOPR
- Alex Groce et al., *Swarm Testing* (ISSTA 2012)
- Kyle Kingsbury's Jepsen analyses, for the habit of not trusting distributed systems that haven't been attacked
