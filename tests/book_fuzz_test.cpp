// Differential fuzzing: drive OrderBook and ReferenceBook with the same random
// operations and require byte-identical event streams.

#include <algorithm>
#include <cstdio>

#include "kestrel/common/rng.hpp"
#include "kestrel/engine/order_book.hpp"
#include "kestrel/engine/reference_book.hpp"
#include "print.hpp"
#include "test.hpp"

using namespace kestrel;

namespace {

void run_fuzz(uint64_t seed, int steps, BookConfig cfg, int accounts) {
  Rng rng(seed);
  OrderBook fast(cfg);
  ReferenceBook ref(cfg);
  Events ef, er;
  OrderId next_id = 1;
  std::vector<OrderId> ids;  // ids we've used; many will be dead, which is fine
  const Price span = cfg.max_price - cfg.min_price;
  Price mid = cfg.min_price + span / 2;

  for (int step = 0; step < steps; ++step) {
    ef.clear();
    er.clear();
    const uint64_t r = rng.below(100);
    // drift the mid so the book keeps getting swept in both directions
    mid = std::clamp<Price>(mid + rng.range(-2, 2), cfg.min_price + 5, cfg.max_price - 5);

    if (r < 55 || ids.empty()) {
      NewOrder o;
      // occasionally reuse an id or send garbage to hit the reject paths
      o.id = rng.chance(0.02) && !ids.empty() ? ids[rng.below(ids.size())] : next_id++;
      o.account = static_cast<AccountId>(rng.below(accounts)) + 1;
      o.side = rng.chance(0.5) ? Side::Buy : Side::Sell;
      o.price = rng.chance(0.01) ? cfg.max_price + 3 : mid + rng.range(-12, 12);
      o.qty = rng.chance(0.01) ? 0 : rng.range(1, 40);
      const uint64_t t = rng.below(10);
      o.tif = t < 7 ? Tif::GTC : (t < 9 ? Tif::IOC : Tif::FOK);
      o.post_only = rng.chance(0.1);
      ids.push_back(o.id);
      fast.submit(o, ef);
      ref.submit(o, er);
    } else if (r < 85) {
      const OrderId id = rng.chance(0.05) ? next_id + 1000 : ids[rng.below(ids.size())];
      fast.cancel(id, ef);
      ref.cancel(id, er);
    } else {
      const OrderId id = ids[rng.below(ids.size())];
      const Price px = rng.chance(0.4) ? -1 : mid + rng.range(-12, 12);
      const Qty q = rng.range(-1, 50);
      // px == -1 means "keep price": look it up so we test the in-place path
      Price use_px = px;
      if (px == -1) {
        auto v = fast.find(id);
        use_px = v ? v->price : mid;
      }
      fast.modify(id, use_px, q, ef);
      ref.modify(id, use_px, q, er);
    }

    if (ef != er) {
      std::ostringstream a, b;
      a << ef;
      b << er;
      std::fprintf(stderr, "  seed %llu step %d diverged\n    fast: %s\n    ref:  %s\n",
                   static_cast<unsigned long long>(seed), step, a.str().c_str(), b.str().c_str());
      ++test::failures();
      return;
    }
    if (fast.best_bid() != ref.best_bid() || fast.best_ask() != ref.best_ask() ||
        fast.order_count() != ref.order_count()) {
      std::fprintf(stderr, "  seed %llu step %d: top of book differs\n", static_cast<unsigned long long>(seed), step);
      ++test::failures();
      return;
    }
    // aggregate depth isn't visible in events, so check it directly around the mid
    for (Price px = mid - 14; px <= mid + 14; ++px) {
      for (Side sd : {Side::Buy, Side::Sell}) {
        if (fast.volume_at(sd, px) != ref.volume_at(sd, px)) {
          std::fprintf(stderr, "  seed %llu step %d: depth at %lld differs (%lld vs %lld)\n",
                       static_cast<unsigned long long>(seed), step, static_cast<long long>(px),
                       static_cast<long long>(fast.volume_at(sd, px)), static_cast<long long>(ref.volume_at(sd, px)));
          ++test::failures();
          return;
        }
      }
    }
    if (step % 97 == 0 && fast.digest() != ref.digest()) {
      std::fprintf(stderr, "  seed %llu step %d: digest differs\n", static_cast<unsigned long long>(seed), step);
      ++test::failures();
      return;
    }
  }
  EXPECT_EQ(fast.digest(), ref.digest());
}

}  // namespace

TEST(fuzz_book_vs_reference) {
  BookConfig cfg;
  cfg.min_price = 1;
  cfg.max_price = 300;
  cfg.max_orders = 400;  // small on purpose so BookFull shows up
  for (uint64_t seed = 1; seed <= 40; ++seed) run_fuzz(seed, 20000, cfg, 6);
}

TEST(fuzz_book_vs_reference_single_account) {
  // everything self-trades; mostly an STP stress test
  BookConfig cfg;
  cfg.min_price = 50;
  cfg.max_price = 120;
  cfg.max_orders = 1000;
  for (uint64_t seed = 100; seed < 110; ++seed) run_fuzz(seed, 10000, cfg, 1);
}

TEST(fuzz_book_wide_band) {
  BookConfig cfg;
  cfg.min_price = 1;
  cfg.max_price = 1 << 18;
  cfg.max_orders = 5000;
  for (uint64_t seed = 500; seed < 505; ++seed) run_fuzz(seed, 20000, cfg, 20);
}
