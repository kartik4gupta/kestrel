#pragma once

#include <cstdint>
#include <string>
#include <vector>

#include "kestrel/raft/node.hpp"

namespace kestrel::sim {

struct SimConfig {
  uint64_t seed = 1;
  int nodes = 5;
  int clients = 6;

  // times in microseconds of simulated time
  uint64_t chaos_us = 30'000'000;   // faults are injected during this phase
  uint64_t settle_us = 15'000'000;  // then everything is healed and must converge
  uint64_t tick_us = 10'000;        // one raft tick
  double clock_skew = 0.15;         // each node's tick period is off by up to +-15%

  // network
  uint64_t latency_min_us = 200;
  uint64_t latency_max_us = 12'000;
  double drop = 0.03;
  double duplicate = 0.02;

  // faults, as rates per simulated second during the chaos phase
  double crash_rate = 0.25;
  double partition_rate = 0.30;
  double total_outage_rate = 0.01;  // every node loses power at once
  uint64_t downtime_max_us = 3'000'000;
  uint64_t partition_max_us = 4'000'000;
  // chance that a crash or an isolation goes after the current leader rather
  // than a random node. leaders are where the interesting state is.
  double leader_bias = 0.3;

  // raft + app
  int election_min_ticks = 15;
  int election_max_ticks = 30;
  int heartbeat_ticks = 3;
  size_t max_batch = 16;
  uint64_t snapshot_every = 128;  // entries applied between snapshots
  bool pre_vote = true;
  bool check_quorum = true;

  // planted bugs
  raft::Bugs bugs;
  bool dedup = true;

  // swarm testing: derive the environment (cluster size, loss, latency, fault
  // rates, timeouts, batch sizes...) from the seed as well, so a sweep covers
  // many different worlds instead of one world many times
  bool swarm = true;

  bool trace = false;
};

// the config a seed actually runs with once swarm knobs are applied
SimConfig effective(const SimConfig& cfg);
std::string describe(const SimConfig& cfg);

struct Stats {
  uint64_t events = 0;
  uint64_t messages = 0;
  uint64_t dropped = 0;
  uint64_t crashes = 0;
  uint64_t partitions = 0;
  uint64_t elections = 0;  // distinct (term, leader) pairs
  uint64_t max_term = 0;
  uint64_t committed = 0;  // highest index committed anywhere
  uint64_t snapshots_installed = 0;
  uint64_t client_ops = 0;  // acknowledged
  uint64_t client_retries = 0;
  uint64_t dedup_hits = 0;
  uint64_t fills = 0;
};

struct Result {
  bool ok = true;
  std::string violation;  // first invariant that broke, empty if ok
  uint64_t violation_at_us = 0;
  Stats stats;
  uint64_t fingerprint = 0;  // hash of the whole run, for determinism checks
};

Result run(const SimConfig& cfg);

}  // namespace kestrel::sim
