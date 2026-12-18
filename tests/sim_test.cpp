#include "kestrel/sim/sim.hpp"
#include "test.hpp"

using namespace kestrel;

namespace {

sim::SimConfig quick(uint64_t seed) {
  sim::SimConfig c;
  c.seed = seed;
  c.chaos_us = 8'000'000;
  c.settle_us = 6'000'000;
  return c;
}

}  // namespace

TEST(sim_smoke_sweep) {
  for (uint64_t seed = 0; seed < 60; ++seed) {
    sim::Result r = sim::run(quick(seed));
    if (!r.ok) std::fprintf(stderr, "  seed %llu: %s\n", (unsigned long long)seed, r.violation.c_str());
    EXPECT(r.ok);
    EXPECT(r.stats.client_ops > 0);
  }
}

TEST(sim_is_deterministic) {
  for (uint64_t seed : {3u, 42u, 1001u}) {
    sim::Result a = sim::run(quick(seed));
    sim::Result b = sim::run(quick(seed));
    EXPECT_EQ(a.fingerprint, b.fingerprint);
    EXPECT_EQ(a.stats.messages, b.stats.messages);
  }
}

TEST(sim_catches_missing_dedup) {
  int caught = 0;
  for (uint64_t seed = 0; seed < 10; ++seed) {
    sim::SimConfig c = quick(seed);
    c.dedup = false;
    sim::Result r = sim::run(c);
    if (!r.ok && r.violation.find("exactly-once") != std::string::npos) ++caught;
  }
  EXPECT(caught >= 8);
}
