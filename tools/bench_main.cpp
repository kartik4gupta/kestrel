// kestrel-bench: replays a pre-generated order flow through the order book and
// reports throughput plus per-operation latency.
//
//   kestrel-bench [--ops N] [--seed S] [--profile touch|deep] [--reference] [--csv]
//
// The op stream is generated up front (outside the timed region) so the numbers
// only cover the book itself. Each op is timed individually with rdtsc, which
// has a fixed cost (measured and printed as "timer overhead" -- it is NOT
// subtracted from the percentiles). The throughput number comes from a separate
// untimed pass so it isn't polluted by that overhead.

#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <string>

#if defined(__x86_64__)
#include <x86intrin.h>
#endif

#include "kestrel/common/histogram.hpp"
#include "kestrel/engine/flow.hpp"
#include "kestrel/engine/order_book.hpp"
#include "kestrel/engine/reference_book.hpp"

using namespace kestrel;
using Clock = std::chrono::steady_clock;

namespace {

inline uint64_t ticks() {
#if defined(__x86_64__)
  _mm_lfence();
  const uint64_t t = __rdtsc();
  _mm_lfence();
  return t;
#else
  return static_cast<uint64_t>(Clock::now().time_since_epoch().count());
#endif
}

double ticks_per_ns() {
#if defined(__x86_64__)
  const auto t0 = Clock::now();
  const uint64_t c0 = ticks();
  while (Clock::now() - t0 < std::chrono::milliseconds(200)) {
  }
  const uint64_t c1 = ticks();
  const double ns = std::chrono::duration<double, std::nano>(Clock::now() - t0).count();
  return static_cast<double>(c1 - c0) / ns;
#else
  return 1.0;
#endif
}

// median cost of an empty ticks()/ticks() pair, in ns
uint64_t timer_overhead(double tpn) {
  Histogram h;
  for (int i = 0; i < 200000; ++i) {
    const uint64_t a = ticks();
    const uint64_t b = ticks();
    h.record(static_cast<uint64_t>(static_cast<double>(b - a) / tpn));
  }
  return h.quantile(0.5);
}

template <class Book>
inline void apply(Book& book, const Op& op, Events& ev) {
  switch (op.kind) {
    case OpKind::New: book.submit(op.order, ev); break;
    case OpKind::Cancel: book.cancel(op.id, ev); break;
    case OpKind::Modify: book.modify(op.id, op.price, op.qty, ev); break;
  }
}

struct Result {
  double mops = 0;
  Histogram lat[3];  // per op kind, in ns
  Histogram all;
  uint64_t fills = 0;
  uint64_t events = 0;
};

template <class Book>
Result run(const std::vector<Op>& ops, const BookConfig& cfg, double tpn) {
  Result r;
  Events ev;
  ev.reserve(4096);

  // pass 1: throughput, no per-op timing
  {
    Book book(cfg);
    const auto t0 = Clock::now();
    for (const Op& op : ops) {
      ev.clear();
      apply(book, op, ev);
      r.events += ev.size();
    }
    const double s = std::chrono::duration<double>(Clock::now() - t0).count();
    r.mops = static_cast<double>(ops.size()) / s / 1e6;
  }

  // pass 2: latency
  {
    Book book(cfg);
    for (const Op& op : ops) {
      ev.clear();
      const uint64_t a = ticks();
      apply(book, op, ev);
      const uint64_t b = ticks();
      const uint64_t ns = static_cast<uint64_t>(static_cast<double>(b - a) / tpn);
      r.lat[static_cast<int>(op.kind)].record(ns);
      r.all.record(ns);
      for (const Event& e : ev) r.fills += e.type == EventType::Fill;
    }
  }
  return r;
}

void print(const char* name, const Result& r, bool csv) {
  static const char* kinds[] = {"new", "cancel", "modify"};
  if (csv) {
    for (int k = 0; k < 3; ++k) {
      const Histogram& h = r.lat[k];
      std::printf("%s,%s,%.3f,%llu,%llu,%llu,%llu,%llu\n", name, kinds[k], r.mops,
                  (unsigned long long)h.count(), (unsigned long long)h.quantile(0.5),
                  (unsigned long long)h.quantile(0.99), (unsigned long long)h.quantile(0.999),
                  (unsigned long long)h.max());
    }
    return;
  }
  std::printf("\n%s: %.2f M ops/s  (%llu fills)\n", name, r.mops, (unsigned long long)r.fills);
  std::printf("  %-8s %10s %8s %8s %8s %8s %10s\n", "op", "count", "p50", "p90", "p99", "p99.9", "max");
  auto row = [](const char* k, const Histogram& h) {
    std::printf("  %-8s %10llu %6lluns %6lluns %6lluns %6lluns %8lluns\n", k, (unsigned long long)h.count(),
                (unsigned long long)h.quantile(0.5), (unsigned long long)h.quantile(0.9),
                (unsigned long long)h.quantile(0.99), (unsigned long long)h.quantile(0.999),
                (unsigned long long)h.max());
  };
  for (int k = 0; k < 3; ++k) row(kinds[k], r.lat[k]);
  row("all", r.all);
}

}  // namespace

int main(int argc, char** argv) {
  size_t n = 5'000'000;
  uint64_t seed = 42;
  bool reference = false;
  bool csv = false;
  std::string profile = "touch";
  for (int i = 1; i < argc; ++i) {
    if (!std::strcmp(argv[i], "--ops") && i + 1 < argc) n = std::strtoull(argv[++i], nullptr, 10);
    else if (!std::strcmp(argv[i], "--seed") && i + 1 < argc) seed = std::strtoull(argv[++i], nullptr, 10);
    else if (!std::strcmp(argv[i], "--profile") && i + 1 < argc) profile = argv[++i];
    else if (!std::strcmp(argv[i], "--reference")) reference = true;
    else if (!std::strcmp(argv[i], "--csv")) csv = true;
    else {
      std::fprintf(stderr, "usage: %s [--ops N] [--seed S] [--profile touch|deep] [--reference] [--csv]\n", argv[0]);
      return 2;
    }
  }

  BookConfig cfg;
  cfg.min_price = 1;
  cfg.max_price = 1 << 16;
  cfg.max_orders = 1 << 20;

  if (!csv) std::fprintf(stderr, "generating %zu ops (seed %llu)...\n", n, (unsigned long long)seed);
  FlowParams params;
  if (profile == "touch") params = FlowParams::touch();
  else if (profile == "deep") params = FlowParams::deep();
  else {
    std::fprintf(stderr, "unknown profile %s\n", profile.c_str());
    return 2;
  }
  FlowGenerator gen(seed, cfg, params);
  const std::vector<Op> ops = gen.generate(n);
  size_t counts[3] = {};
  for (const Op& op : ops) ++counts[static_cast<int>(op.kind)];
  if (!csv)
    std::fprintf(stderr, "mix: %zu new / %zu cancel / %zu modify\n", counts[0], counts[1], counts[2]);

  const double tpn = ticks_per_ns();
  if (!csv) std::fprintf(stderr, "profile: %s, timer overhead: ~%lluns per sample\n", profile.c_str(),
                         (unsigned long long)timer_overhead(tpn));
  if (csv) std::printf("book,op,mops,count,p50_ns,p99_ns,p999_ns,max_ns\n");

  print("kestrel::OrderBook", run<OrderBook>(ops, cfg, tpn), csv);
  if (reference) print("ReferenceBook (std::map + std::list)", run<ReferenceBook>(ops, cfg, tpn), csv);
  return 0;
}
