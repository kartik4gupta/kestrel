// kestrel-sim: run the deterministic cluster simulation.
//
//   kestrel-sim --seed 1234 --trace          replay one seed, printing what happens
//   kestrel-sim --seeds 0:10000 --jobs 8     sweep seeds, report any that fail
//   kestrel-sim --seeds 0:500 --bug forget-vote   check the checker
//
// A failing seed prints the invariant that broke. Rerun it with --seed and
// --trace and you get the exact same execution, every time.

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include "kestrel/sim/sim.hpp"

using namespace kestrel;

namespace {

void usage(const char* argv0) {
  std::fprintf(stderr,
               "usage: %s [--seed N | --seeds A:B] [options]\n"
               "  --jobs J             threads for a sweep (default: all cores)\n"
               "  --nodes N            cluster size (default 5)\n"
               "  --clients N          concurrent clients (default 6)\n"
               "  --chaos SEC          length of the fault-injection phase (default 30)\n"
               "  --settle SEC         healed phase that must converge (default 15)\n"
               "  --drop P             message drop probability (default 0.03)\n"
               "  --no-swarm           use one fixed environment instead of per-seed random knobs\n"
               "                       (implied by --nodes, --clients, --drop, --no-prevote,\n"
               "                       --no-check-quorum)\n"
               "  --no-prevote         disable PreVote\n"
               "  --no-check-quorum    disable CheckQuorum\n"
               "  --bug NAME           plant a bug: commit-old-terms, forget-vote, no-dedup, skip-noop\n"
               "                       (repeatable)\n"
               "  --check-determinism  run every seed twice and compare fingerprints\n"
               "  --trace              print an event trace (single seed only)\n",
               argv0);
}

bool parse_range(const char* s, uint64_t& a, uint64_t& b) {
  const char* colon = std::strchr(s, ':');
  if (!colon) return false;
  a = std::strtoull(s, nullptr, 10);
  b = std::strtoull(colon + 1, nullptr, 10);
  return b > a;
}

void print_stats(const sim::Stats& s, double wall) {
  std::printf("  events %llu, messages %llu (%llu dropped), crashes %llu, partitions %llu\n",
              (unsigned long long)s.events, (unsigned long long)s.messages, (unsigned long long)s.dropped,
              (unsigned long long)s.crashes, (unsigned long long)s.partitions);
  std::printf("  leaders elected %llu, highest term %llu, highest commit %llu, snapshots installed %llu\n",
              (unsigned long long)s.elections, (unsigned long long)s.max_term, (unsigned long long)s.committed,
              (unsigned long long)s.snapshots_installed);
  std::printf("  client ops acked %llu, retries %llu, deduplicated %llu, filled qty %llu\n",
              (unsigned long long)s.client_ops, (unsigned long long)s.client_retries,
              (unsigned long long)s.dedup_hits, (unsigned long long)s.fills);
  if (wall > 0) std::printf("  wall time %.2fs\n", wall);
}

}  // namespace

int main(int argc, char** argv) {
  sim::SimConfig cfg;
  uint64_t lo = 1, hi = 2;
  bool sweep = false;
  bool determinism = false;
  unsigned jobs = std::max(1u, std::thread::hardware_concurrency());

  for (int i = 1; i < argc; ++i) {
    auto arg = [&](const char* name) { return !std::strcmp(argv[i], name) && i + 1 < argc; };
    if (arg("--seed")) {
      lo = std::strtoull(argv[++i], nullptr, 10);
      hi = lo + 1;
    } else if (arg("--seeds")) {
      if (!parse_range(argv[++i], lo, hi)) {
        usage(argv[0]);
        return 2;
      }
      sweep = true;
    } else if (arg("--jobs")) {
      jobs = static_cast<unsigned>(std::max(1, std::atoi(argv[++i])));
    } else if (arg("--nodes")) {
      cfg.nodes = std::atoi(argv[++i]);
      cfg.swarm = false;
    } else if (arg("--clients")) {
      cfg.clients = std::atoi(argv[++i]);
      cfg.swarm = false;
    } else if (arg("--chaos")) {
      cfg.chaos_us = static_cast<uint64_t>(std::atof(argv[++i]) * 1e6);
    } else if (arg("--settle")) {
      cfg.settle_us = static_cast<uint64_t>(std::atof(argv[++i]) * 1e6);
    } else if (arg("--drop")) {
      cfg.drop = std::atof(argv[++i]);
      cfg.swarm = false;
    } else if (!std::strcmp(argv[i], "--no-swarm")) {
      cfg.swarm = false;
    } else if (!std::strcmp(argv[i], "--no-prevote")) {
      cfg.pre_vote = false;
      cfg.swarm = false;
    } else if (!std::strcmp(argv[i], "--no-check-quorum")) {
      cfg.check_quorum = false;
      cfg.swarm = false;
    } else if (arg("--bug")) {
      const std::string b = argv[++i];
      if (b == "commit-old-terms") cfg.bugs.commit_old_terms = true;
      else if (b == "forget-vote") cfg.bugs.forget_vote = true;
      else if (b == "skip-noop") cfg.bugs.skip_leader_noop = true;
      else if (b == "no-dedup") cfg.dedup = false;
      else {
        std::fprintf(stderr, "unknown bug %s\n", b.c_str());
        return 2;
      }
    } else if (!std::strcmp(argv[i], "--check-determinism")) {
      determinism = true;
    } else if (!std::strcmp(argv[i], "--trace")) {
      cfg.trace = true;
    } else {
      usage(argv[0]);
      return 2;
    }
  }
  if (cfg.trace && hi - lo > 1) {
    std::fprintf(stderr, "--trace only makes sense with a single --seed\n");
    return 2;
  }

  const auto t0 = std::chrono::steady_clock::now();

  if (!sweep) {
    cfg.seed = lo;
    const sim::Result r = sim::run(cfg);
    const double wall = std::chrono::duration<double>(std::chrono::steady_clock::now() - t0).count();
    std::printf("seed %llu: %s\n", (unsigned long long)lo, r.ok ? "ok" : "FAILED");
    std::printf("  %s\n", sim::describe(sim::effective(cfg)).c_str());
    if (!r.ok) std::printf("  at %.6fs: %s\n", static_cast<double>(r.violation_at_us) / 1e6, r.violation.c_str());
    std::printf("  fingerprint %016llx\n", (unsigned long long)r.fingerprint);
    print_stats(r.stats, wall);
    if (determinism) {
      const sim::Result again = sim::run(cfg);
      const bool same = again.fingerprint == r.fingerprint;
      std::printf("  determinism: %s\n", same ? "identical rerun" : "RERUN DIFFERED");
      if (!same) return 1;
    }
    return r.ok ? 0 : 1;
  }

  std::atomic<uint64_t> next{lo};
  std::atomic<uint64_t> done{0};
  std::mutex mu;
  std::vector<std::pair<uint64_t, std::string>> failures;
  sim::Stats total;
  uint64_t first_fail = UINT64_MAX;

  auto worker = [&] {
    for (;;) {
      const uint64_t seed = next.fetch_add(1);
      if (seed >= hi) return;
      sim::SimConfig c = cfg;
      c.seed = seed;
      sim::Result r = sim::run(c);
      std::string problem;
      if (!r.ok) problem = r.violation;
      else if (determinism && sim::run(c).fingerprint != r.fingerprint) problem = "nondeterministic rerun";
      std::lock_guard<std::mutex> lk(mu);
      total.events += r.stats.events;
      total.messages += r.stats.messages;
      total.dropped += r.stats.dropped;
      total.crashes += r.stats.crashes;
      total.partitions += r.stats.partitions;
      total.elections += r.stats.elections;
      total.max_term = std::max(total.max_term, r.stats.max_term);
      total.committed += r.stats.committed;
      total.snapshots_installed += r.stats.snapshots_installed;
      total.client_ops += r.stats.client_ops;
      total.client_retries += r.stats.client_retries;
      total.dedup_hits += r.stats.dedup_hits;
      total.fills += r.stats.fills;
      if (!problem.empty()) {
        failures.emplace_back(seed, problem);
        first_fail = std::min(first_fail, seed);
      }
      const uint64_t d = ++done;
      if (d % 100 == 0 || d == hi - lo) {
        std::fprintf(stderr, "\r  %llu/%llu seeds, %zu failed", (unsigned long long)d,
                     (unsigned long long)(hi - lo), failures.size());
      }
    }
  };
  std::vector<std::thread> pool;
  for (unsigned j = 0; j < jobs; ++j) pool.emplace_back(worker);
  for (auto& t : pool) t.join();
  std::fprintf(stderr, "\n");

  const double wall = std::chrono::duration<double>(std::chrono::steady_clock::now() - t0).count();
  const double sim_s = static_cast<double>(hi - lo) * static_cast<double>(cfg.chaos_us + cfg.settle_us) / 1e6;
  std::printf("seeds %llu..%llu: %zu of %llu failed\n", (unsigned long long)lo, (unsigned long long)hi - 1,
              failures.size(), (unsigned long long)(hi - lo));
  std::sort(failures.begin(), failures.end());
  for (size_t i = 0; i < failures.size() && i < 20; ++i)
    std::printf("  seed %llu: %s\n", (unsigned long long)failures[i].first, failures[i].second.c_str());
  if (failures.size() > 20) std::printf("  ... and %zu more\n", failures.size() - 20);
  std::printf("simulated %.0f cluster-seconds in %.1fs wall (%.0fx real time, %u threads)\n", sim_s, wall,
              sim_s / wall, jobs);
  print_stats(total, 0);
  if (!failures.empty()) std::printf("reproduce: kestrel-sim --seed %llu --trace\n", (unsigned long long)first_fail);
  return failures.empty() ? 0 : 1;
}
