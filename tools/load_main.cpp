// kestrel-load: drive a running kestreld cluster with order flow.
//
//   kestrel-load --cluster 1=127.0.0.1:7001,... --clients 32 --duration 20
//   kestrel-load --cluster ... --status          # one line per node
//   kestrel-load --cluster ... --leader          # print the leader id
//
// Each client keeps one request outstanding and retries it (same seq) on
// another node after a timeout (--timeout-ms, default 400) or a not-leader reply, which is exactly the
// situation the exchange's session dedup exists for. Prints a line per second
// so a leader failover shows up as a visible dip, then waits for every node
// to report the same applied index and state digest.

#include <poll.h>
#include <signal.h>

#include <algorithm>
#include <chrono>
#include <cinttypes>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <map>
#include <optional>
#include <string>
#include <thread>
#include <vector>

#include "kestrel/common/histogram.hpp"
#include "kestrel/common/rng.hpp"
#include "kestrel/engine/exchange.hpp"
#include "kestrel/net/wire.hpp"

using namespace kestrel;
using Clock = std::chrono::steady_clock;

namespace {

const net::Addr* addr_of(const std::vector<net::Addr>& cl, raft::NodeId id) {
  for (const auto& a : cl)
    if (a.id == id) return &a;
  return nullptr;
}

// blocking request/response with a deadline, for status queries
std::optional<net::StatusInfo> query_status(const net::Addr& a, int timeout_ms) {
  bool in_progress = false;
  net::Conn c;
  c.fd = net::connect_tcp(a.host, a.port, in_progress);
  if (c.fd < 0) return std::nullopt;
  c.connecting = in_progress;
  c.out = net::frame(net::Kind::Status, "");
  const auto deadline = Clock::now() + std::chrono::milliseconds(timeout_ms);
  while (Clock::now() < deadline) {
    pollfd p{c.fd, static_cast<short>(POLLIN | (c.out.empty() && !c.connecting ? 0 : POLLOUT)), 0};
    ::poll(&p, 1, 20);
    if (c.connecting && (p.revents & (POLLOUT | POLLERR | POLLHUP))) {
      if (!net::finish_connect(c)) break;
    }
    if (!c.connecting && !c.out.empty() && !net::write_some(c)) break;
    if (p.revents & (POLLIN | POLLHUP)) {
      if (!net::read_some(c)) break;
      bool bad = false;
      for (auto& f : net::take_frames(c.in, bad)) {
        if (f.kind == net::Kind::StatusReply) {
          auto st = net::decode_status(f.payload);
          net::close_conn(c);
          return st;
        }
      }
    }
  }
  net::close_conn(c);
  return std::nullopt;
}

const char* role_name(uint8_t r) {
  static const char* names[] = {"follower", "pre-candidate", "candidate", "leader"};
  return r < 4 ? names[r] : "?";
}

struct Client {
  uint64_t id = 0;
  AccountId account = 0;
  uint64_t seq = 0;
  raft::NodeId target = 1;
  net::Conn conn;
  raft::NodeId conn_to = 0;
  bool waiting = false;
  std::string bytes;
  Clock::time_point sent;
  Clock::time_point first_sent;
  CmdType type = CmdType::New;
  OrderId target_order = 0;
  std::vector<OrderId> resting;
};

class Load {
 public:
  Load(std::vector<net::Addr> cluster, int clients, uint64_t seed, int timeout_ms)
      : cluster_(std::move(cluster)), rng_(seed), timeout_(std::chrono::milliseconds(timeout_ms)) {
    // fresh client ids every run: the cluster remembers sessions, and reusing
    // an id with seq starting at 1 again would (correctly) be answered Stale
    const uint64_t base = static_cast<uint64_t>(std::chrono::system_clock::now().time_since_epoch().count()) << 8;
    for (int i = 0; i < clients; ++i) {
      Client c;
      c.id = base + static_cast<uint64_t>(i);
      c.account = static_cast<AccountId>(i % 8 + 1);
      c.target = cluster_[static_cast<size_t>(i) % cluster_.size()].id;
      clients_.push_back(std::move(c));
    }
  }

  void run(double seconds) {
    const auto start = Clock::now();
    const auto end = start + std::chrono::duration_cast<Clock::duration>(std::chrono::duration<double>(seconds));
    auto next_report = start + std::chrono::seconds(1);
    for (Client& c : clients_) issue(c);

    std::vector<pollfd> fds;
    while (Clock::now() < end) {
      fds.clear();
      for (Client& c : clients_) {
        if (c.conn.fd < 0) continue;
        short ev = POLLIN;
        if (!c.conn.out.empty() || c.conn.connecting) ev |= POLLOUT;
        fds.push_back({c.conn.fd, ev, 0});
      }
      ::poll(fds.data(), fds.size(), 5);
      size_t k = 0;
      for (Client& c : clients_) {
        if (c.conn.fd < 0) continue;
        const short rev = fds[k++].revents;
        if (rev) service(c, rev);
      }
      const auto now = Clock::now();
      for (Client& c : clients_) {
        if (c.waiting && now - c.sent > timeout_) {
          ++retries_;
          retarget(c, next_node(c.target));
        }
      }
      if (now >= next_report) {
        report(std::chrono::duration<double>(now - start).count());
        next_report += std::chrono::seconds(1);
      }
    }
    summary(std::chrono::duration<double>(Clock::now() - start).count());
  }

 private:
  raft::NodeId next_node(raft::NodeId id) {
    for (size_t i = 0; i < cluster_.size(); ++i)
      if (cluster_[i].id == id) return cluster_[(i + 1) % cluster_.size()].id;
    return cluster_[0].id;
  }

  void ensure_conn(Client& c) {
    if (c.conn.fd >= 0 && c.conn_to == c.target) return;
    net::close_conn(c.conn);
    const net::Addr* a = addr_of(cluster_, c.target);
    bool in_progress = false;
    c.conn.fd = net::connect_tcp(a->host, a->port, in_progress);
    c.conn.connecting = in_progress;
    c.conn_to = c.target;
  }

  void transmit(Client& c) {
    ensure_conn(c);
    c.sent = Clock::now();
    if (c.conn.fd >= 0) c.conn.out += net::frame(net::Kind::Request, c.bytes);
  }

  void issue(Client& c) {
    Command cmd;
    cmd.client = c.id;
    cmd.seq = ++c.seq;
    cmd.account = c.account;
    if (rng_.chance(0.3)) mid_ = std::clamp<Price>(mid_ + rng_.range(-1, 1), 1000, 60000);
    const uint64_t r = rng_.below(100);
    if (r < 30 && !c.resting.empty()) {
      cmd.type = CmdType::Cancel;
      cmd.target = c.resting[rng_.below(c.resting.size())];
    } else {
      cmd.type = CmdType::New;
      cmd.side = rng_.chance(0.5) ? Side::Buy : Side::Sell;
      cmd.price = mid_ + rng_.range(-8, 8);
      cmd.qty = rng_.range(1, 50);
      cmd.tif = rng_.chance(0.1) ? Tif::IOC : Tif::GTC;
    }
    c.type = cmd.type;
    c.target_order = cmd.target;
    c.bytes = encode(cmd);
    c.waiting = true;
    c.first_sent = Clock::now();
    transmit(c);
  }

  void retarget(Client& c, raft::NodeId to) {
    c.target = to;
    transmit(c);
  }

  void service(Client& c, short rev) {
    if (c.conn.connecting) {
      if (!net::finish_connect(c.conn)) return fail_conn(c);
    }
    if (!c.conn.out.empty() && !net::write_some(c.conn)) return fail_conn(c);
    if (rev & (POLLIN | POLLHUP)) {
      if (!net::read_some(c.conn)) return fail_conn(c);
      bool bad = false;
      for (auto& f : net::take_frames(c.conn.in, bad)) {
        if (f.kind != net::Kind::Response) continue;
        auto rep = net::decode_reply(f.payload);
        if (!rep || !c.waiting || rep->seq != c.seq) continue;
        if (rep->not_leader) {
          ++redirects_;
          retarget(c, rep->leader_hint ? rep->leader_hint : next_node(c.target));
          continue;
        }
        done(c, rep->result);
      }
      if (bad) fail_conn(c);
    }
  }

  void fail_conn(Client& c) {
    net::close_conn(c.conn);
    c.conn_to = 0;
    // leave c.waiting set; the timeout moves it to another node
  }

  void done(Client& c, const Result& r) {
    const auto now = Clock::now();
    const uint64_t us = static_cast<uint64_t>(std::chrono::duration_cast<std::chrono::microseconds>(now - c.first_sent).count());
    lat_.record(us);
    sec_lat_.record(us);
    ++acked_;
    ++sec_acked_;
    if (r.duplicate) ++dedup_;
    leader_seen_ = c.target;
    if (c.type == CmdType::New && r.resting > 0) c.resting.push_back(r.order);
    if (c.type == CmdType::Cancel)
      c.resting.erase(std::remove(c.resting.begin(), c.resting.end(), c.target_order), c.resting.end());
    if (c.resting.size() > 64) c.resting.erase(c.resting.begin());
    c.waiting = false;
    issue(c);
  }

  void report(double t) {
    std::printf("t=%5.1fs  %7llu ops/s  p50 %6.2fms  p99 %7.2fms  retries %llu  redirects %llu  leader n%u\n", t,
                (unsigned long long)sec_acked_, static_cast<double>(sec_lat_.quantile(0.5)) / 1000.0,
                static_cast<double>(sec_lat_.quantile(0.99)) / 1000.0, (unsigned long long)retries_,
                (unsigned long long)redirects_, leader_seen_);
    std::fflush(stdout);
    sec_acked_ = 0;
    sec_lat_ = Histogram{};
  }

  void summary(double secs) {
    std::printf("\n%llu ops acked in %.1fs (%.0f ops/s), %zu clients\n", (unsigned long long)acked_, secs,
                static_cast<double>(acked_) / secs, clients_.size());
    std::printf("latency: p50 %.2fms  p90 %.2fms  p99 %.2fms  max %.2fms\n",
                static_cast<double>(lat_.quantile(0.5)) / 1000.0, static_cast<double>(lat_.quantile(0.9)) / 1000.0,
                static_cast<double>(lat_.quantile(0.99)) / 1000.0, static_cast<double>(lat_.max()) / 1000.0);
    std::printf("timeouts/retries %llu, not-leader redirects %llu, answered from session table %llu\n",
                (unsigned long long)retries_, (unsigned long long)redirects_, (unsigned long long)dedup_);
  }

  std::vector<net::Addr> cluster_;
  Rng rng_;
  Clock::duration timeout_;
  std::vector<Client> clients_;
  Price mid_ = 30000;
  Histogram lat_, sec_lat_;
  uint64_t acked_ = 0, sec_acked_ = 0, retries_ = 0, redirects_ = 0, dedup_ = 0;
  raft::NodeId leader_seen_ = 0;
};

// wait until every node answers with the same applied index and digest
int converge(const std::vector<net::Addr>& cluster, int seconds) {
  const auto deadline = Clock::now() + std::chrono::seconds(seconds);
  std::vector<std::optional<net::StatusInfo>> st;
  while (Clock::now() < deadline) {
    st.clear();
    bool all = true;
    for (const auto& a : cluster) {
      st.push_back(query_status(a, 500));
      all &= st.back().has_value();
    }
    bool same = all;
    for (size_t i = 1; same && i < st.size(); ++i)
      same = st[i]->applied == st[0]->applied && st[i]->digest == st[0]->digest;
    if (same) {
      std::printf("all %zu nodes converged: applied %" PRIu64 ", digest %016" PRIx64 "\n", st.size(), st[0]->applied,
                  st[0]->digest);
      return 0;
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(200));
  }
  std::printf("nodes did NOT converge within %ds:\n", seconds);
  for (size_t i = 0; i < cluster.size(); ++i) {
    if (st[i])
      std::printf("  n%u applied %" PRIu64 " digest %016" PRIx64 "\n", cluster[i].id, st[i]->applied, st[i]->digest);
    else
      std::printf("  n%u unreachable\n", cluster[i].id);
  }
  return 1;
}

}  // namespace

int main(int argc, char** argv) {
  std::string spec;
  int clients = 16;
  double duration = 10;
  uint64_t seed = 1;
  int timeout_ms = 400;
  bool status = false, leader = false, no_converge = false;
  for (int i = 1; i < argc; ++i) {
    auto val = [&]() -> const char* { return i + 1 < argc ? argv[++i] : ""; };
    if (!std::strcmp(argv[i], "--cluster")) spec = val();
    else if (!std::strcmp(argv[i], "--clients")) clients = std::atoi(val());
    else if (!std::strcmp(argv[i], "--duration")) duration = std::atof(val());
    else if (!std::strcmp(argv[i], "--seed")) seed = std::strtoull(val(), nullptr, 10);
    else if (!std::strcmp(argv[i], "--timeout-ms")) timeout_ms = std::atoi(val());
    else if (!std::strcmp(argv[i], "--status")) status = true;
    else if (!std::strcmp(argv[i], "--leader")) leader = true;
    else if (!std::strcmp(argv[i], "--no-converge")) no_converge = true;
  }
  auto cluster = net::parse_cluster(spec);
  if (!cluster) {
    std::fprintf(stderr,
                 "usage: %s --cluster 1=HOST:PORT,... [--clients N] [--duration SEC] [--seed S] [--timeout-ms MS]\n"
                 "       %s --cluster ... --status | --leader\n",
                 argv[0], argv[0]);
    return 2;
  }
  ::signal(SIGPIPE, SIG_IGN);

  if (status || leader) {
    raft::NodeId l = 0;
    for (const auto& a : *cluster) {
      auto st = query_status(a, 500);
      if (!st) {
        if (status) std::printf("n%u  unreachable\n", a.id);
        continue;
      }
      if (st->role == 3) l = st->id;
      if (status)
        std::printf("n%u  %-13s term %-4" PRIu64 " leader n%u  commit %-8" PRIu64 " applied %-8" PRIu64
                    " snapshot %-8" PRIu64 " digest %016" PRIx64 "\n",
                    st->id, role_name(st->role), st->term, st->leader, st->commit, st->applied, st->snapshot,
                    st->digest);
    }
    if (leader) {
      if (!l) return 1;
      std::printf("%u\n", l);
    }
    return 0;
  }

  Load load(*cluster, clients, seed, timeout_ms);
  load.run(duration);
  if (no_converge) return 0;
  return converge(*cluster, 15);
}
