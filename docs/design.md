# Design notes

This is the long version: why things are shaped the way they are, and what exactly the simulator checks.

## 1. Why replicate a matching engine at all

A matching engine is about as deterministic as software gets. Feed it the same sequence of commands and it emits the same fills. So fault tolerance comes almost for free in principle: agree on the order of commands (consensus), and every replica that applies them in that order ends up with an identical book. That's state machine replication, and it's how several real venues work.

"Almost for free" hides a few requirements the state machine itself has to meet:

- **No hidden inputs.** No wall clock, no randomness, no iteration over hash tables whose order depends on addresses or insertion history. Order ids are assigned from a counter inside the state machine, never by the gateway that received the order. The session table is a `std::map`, so iterating it in a snapshot or a digest gives the same order on every replica.
- **Snapshots must preserve time priority.** Two orders at the same price are not interchangeable. `OrderBook::for_each` walks each level in queue order, and restore appends in that order, so a restored book matches exactly as the original would have.
- **Retries must be idempotent.** This is the subtle one; see section 3.

To check all of this cheaply, `Exchange::digest()` folds the book, the session table, the id counter, the applied index and a running hash of every event ever emitted into one 64-bit value. If two replicas are at the same applied index, their digests have to match.

## 2. Raft as a library with no I/O

`raft::Node` never touches a socket, a thread or a clock. Its whole interface is:

```cpp
void tick();                         // one unit of logical time
void step(const Message&);           // a message arrived
Index propose(std::string);          // leader only
std::optional<Snapshot> take_snapshot();
std::vector<Entry> take_committed();
std::vector<Message> take_messages();
void compact(Index, std::string);    // the app snapshotted up to Index
```

The caller decides what a tick means (10ms of real time, or of simulated time) and how messages travel. That's what lets the identical object run inside the simulator. etcd's raft package is built the same way, for the same reason.

### Sync before send

Storage is an interface with buffered writes and an explicit `sync()`. Every public method on the node ends by syncing if anything was written. Messages only leave the node through `take_messages()`, which the caller can only invoke after that method has returned. So a vote, or an acknowledgement of appended entries, is never visible to anyone before the state it promises is durable.

The simulator's `MemStorage` models exactly that contract: writes since the last `sync()` sit in a pending list, and `crash()` throws them away. The planted `forget-vote` bug skips persisting `votedFor`. A node that votes, crashes and restarts can then vote again in the same term, and the simulator catches two leaders in one term in roughly 1 seed in 100.

### What's implemented

- Elections with randomized timeouts. The timer resets only on contact from a current leader or when granting a vote. Resetting on every higher-term message caused a livelock; see bug 2 in the README.
- **PreVote.** A node first asks "would you vote for me?" without bumping its term. A node that was partitioned away therefore comes back without forcing a pointless election.
- **CheckQuorum.** A leader that hasn't heard from a majority within an election timeout steps down. Followers that heard from a live leader recently ignore vote requests (the "leader lease"). This combination is what made bug 1 possible: once followers ignore vote requests, a node at a higher term *must* get its term to the leader some other way, which is the reply to a stale `Append` or `InstallSnapshot`.
- Log replication. A follower in "probe" state gets one batch at a time until the match point is found. After that it's in "replicate" state, where the leader pipelines batches and advances `next` optimistically.
- Conflict hints. A rejecting follower reports the term of its conflicting entry and the first index of that term, so the leader skips a whole term per round trip instead of one entry.
- The leader appends a noop on election. Raft only commits entries from the current term by counting replicas (Figure 8), so without the noop, entries from earlier terms might wait indefinitely for a new client write.
- Log compaction. The application calls `compact(index, bytes)` after snapshotting its state, and followers that fall behind the compaction point get `InstallSnapshot`.

## 3. Exactly-once, or: why the session table exists

The client protocol is the simplest one that can be correct. Each client has one request outstanding at a time, tagged `(client_id, seq)`, and resends it, to another node if necessary, until it gets an answer.

Here's the failure that forces deduplication:

1. The client sends `seq=9: buy 10 @ 100` to leader A.
2. A appends it, replicates it to a majority, and the entry commits.
3. A crashes before it answers the client.
4. The client times out and resends `seq=9` to the new leader B.
5. B appends it again. It's now in the log twice.

Without deduplication, both copies execute and the client has bought 20. With it, the state machine remembers the last `(seq, result)` per client. The second copy is answered from the table, including the *original* log index, and isn't executed again. A `seq` lower than the client's latest is answered `Stale`.

The simulator checks this directly. For each `(client, seq)` it records the index at which it actually executed (results not served from the session table), and a second execution at a different index is a violation.

## 4. The simulator

### One thread, one clock, one RNG

All "concurrency" in a run is a priority queue of events ordered by `(time, insertion order)`. The event types are node ticks, message deliveries, client requests and responses, client timeouts, and fault-schedule events. Time is an integer in microseconds. A single xoshiro256** generator, seeded from the run's seed, makes every random decision: latencies, drops, duplicates, which node crashes, how long it stays down, what each client orders, and with swarm testing even the environment parameters themselves.

Because there's only one source of nondeterminism and it's seeded, a run is a pure function of `(seed, config)`. `--check-determinism` runs every seed twice and compares a fingerprint hashed over every processed event and every replica's final digest. Over 1,000 seeds run twice each it has never differed, and CI checks it on every push. The fingerprint is also identical between GCC and Clang builds, so a seed reported by CI reproduces on a laptop with a different compiler. That's why the RNG is hand-rolled: `std::uniform_int_distribution` and friends are allowed to differ between standard libraries.

Each node's tick period is scaled by `1 ± skew` when the run starts, so with `skew = 0.4` one node's clock can be 40% faster than another's. That knob is what exposed the election timer livelock.

### Fault model

- **Network:** uniform latency between `latency_min` and `latency_max`, independent drop and duplicate probabilities per message, and reordering for free (two messages on the same link with different latencies).
- **Partitions:**
  - random bipartitions
  - isolating one node, either at random or aimed at the current leader with probability `leader_bias`
  - one-way: a node that can receive but not send, which is nasty for leader leases
- **Crashes:** the node's in-memory state is discarded, along with every storage write since its last `sync()`. It restarts after a random downtime: 30ms is short enough to come back inside one election round, and 3s long enough to need a snapshot. Some runs also have whole-cluster power loss.
- **Two phases:** faults are injected for `chaos` seconds (30 by default). Then everything heals and restarts, and the cluster gets `settle` seconds (15) to converge. Clients keep working throughout and stop issuing new requests three seconds before the end.

### Swarm testing

The single biggest improvement to the simulator's bug-finding power was making the *environment* part of the seed (Groce et al., ISSTA 2012). With one fixed configuration, 3,000 seeds passed and so did 300 seeds with a planted bug. Some interleavings are effectively unreachable in a "reasonable" environment: a node restarting within one election round, or a three-node cluster with a 2-tick election window and 40% clock skew. The first 1,000 swarm seeds produced six failures, which turned out to be three distinct real bugs plus one checker false positive.

`sim::effective(cfg)` derives the knobs from the seed, and `--trace` prints them on the first line. `--no-swarm`, or any explicit environment flag, falls back to a fixed configuration.

### Invariants

Checked as events happen:

| Invariant | How |
|---|---|
| Election safety | A global map from term to leader. A second node acting as leader in the same term is a violation. |
| State machine safety | The first replica to apply index *i* records a hash of `(term, kind, data)`. Every later application of *i*, by any replica including after crash replay, must match. |
| Determinism | The same, for the `Result` each replica computes at *i*. |
| Snapshot fidelity | When a replica snapshots at index *i*, the state digest is recorded. Another replica's digest at *i* must match, and so must a replica's digest right after restoring that snapshot. |
| Exactly-once | Each `(client, seq)` is executed at most once, at a single index. |
| Responses are real | A client's result must equal the canonical result at the index it claims, and that entry must be the client's own `(client, seq)`. |
| Never truncate committed entries | The node reports it if asked to truncate at or below its commit index. In production this is a `CHECK` that kills the process. |
| No message explosion | More than 500k queued events means something is multiplying messages (bug 3). |

Checked at the end, once the cluster has quiesced (up to 10s of grace after the settle phase):

- **Liveness:** no client still waiting, a leader exists, and every replica has applied up to the highest commit index.
- **Convergence:** every replica's digest is identical.
- **Linearizability:** see below.

### Linearizability, cheaply

General linearizability checking (Wing & Gong, or Knossos/Porcupine) is NP-hard in the worst case. This system has structure that makes it easy:

1. Every operation takes effect at exactly one log index, the one where it executed. Retries served from the session table report that original index.
2. The state machine is deterministic, and the checker already verifies that each client's result equals the result computed at that index in log order.

So the log order is a sequential history that produces exactly the results clients saw. It remains to check that this order respects real time: if A's response arrived before B was invoked, A's index must be below B's. That's an O(n log n) sweep (sort by invocation, walk acknowledgements in time order, keep the highest index acknowledged so far), and it runs over tens of thousands of operations per seed.

## 5. Order book internals

Per side, a `std::vector<Level>` is indexed by `price - min_price`, where a `Level` holds a head, a tail, a count and a total. For the default band of 2^16 ticks that's about 1.5MB per side. Only the cache lines near the touch stay hot in practice.

Finding the best price after a level empties is the operation that makes naive arrays slow, because the next level might be thousands of ticks away. The hierarchical bitmap solves it:

- Layer 0 has one bit per price level.
- Layer 1 has one bit per non-zero word of layer 0, and so on up to a single word.
- With 2^18 levels that's 4096 + 64 + 1 words.
- `next(i)` climbs until it finds a set bit at or after the right position, then descends with `ctz`. `prev(i)` does the same with `clz`.
- Both are under 10 instructions per layer.

Orders sit in one `std::vector<Order>` pool sized for `max_orders`, with a LIFO free list, so a slot freed by a cancel is the next one reused and is still in cache. Orders link into their level's FIFO through 32-bit indices rather than pointers, which keeps `Order` at 40 bytes.

`OrderId → slot` uses linear probing with backward-shift deletion. There are no tombstones, so lookups stay short after any number of cancels, and the table grows at load factor 0.5. It used to be preallocated for `max_orders`. That made every probe a cache miss, because 2M slots were spread over 25MB while only about 2k orders were live, and the whole book ran barely faster than the `std::map` version. That's a good reminder that "preallocate everything" is advice about allocation, not about memory locality.

## 6. On-disk storage

`FileStorage` keeps three files: `hardstate`, `snapshot` and `wal`. Every file's contents are framed as `[len][crc32c][payload]`, so a torn or flipped write is always detectable.

- **WAL records** are `Append(entry)`, `Truncate(from)` and, at the head of a rewritten log, `Base(snapshot_index)`. Recovery replays records until the first short or bad one. It then truncates the file there, so new records never land behind garbage. That's safe because nothing past the last `fdatasync` was ever acknowledged.
- **Sync order:** the hard state goes first, then the log. A crash in between can lose new entries, which were never acknowledged, but can never leave the log holding an entry from a term newer than the persisted current term.
- **Hard state and snapshot** are replaced atomically: write `name.tmp`, fsync it, `rename` it over the old file, fsync the directory.
- **The snapshot crash window.** Installing a snapshot replaces two files, the snapshot and then the WAL rewritten without the covered prefix. If the process dies in between, the old WAL is still there with entries past the snapshot, and what to do with them depends on where the snapshot came from:
  - from local compaction, those entries were acknowledged and must survive;
  - from a leader that replaced a conflicting log, they are stale and must not come back.

  So the snapshot file stores a `keep_suffix` flag. Load uses it whenever the WAL's `Base` is older than the snapshot. `tests/file_storage_test.cpp` reproduces both sides of that window, and dropping the flag makes the test fail.

## 7. Known gaps

- **Torn writes and bit flips aren't in the simulator.** `FileStorage` is tested against them directly, but the cluster simulator still uses `MemStorage`, where a crash loses exactly the unsynced writes.
- **No membership changes.**
- **Snapshots aren't chunked.** They're also produced synchronously on the apply path, which is fine at this scale.
- **All reads go through the log.** Lease reads would need bounded clock drift, which is exactly the assumption the clock-skew knob is there to break.
