// kestreld: one kestrel node over real TCP and a real disk.
//
//   kestreld --id 1 --cluster 1=127.0.0.1:7001,2=127.0.0.1:7002,3=127.0.0.1:7003 --data ./n1
//
// It's the same raft::Node and Exchange the simulator runs, wired to a poll()
// loop instead of an event queue and to FileStorage instead of MemStorage.
// One port serves both peers and clients. Client requests that arrive in the
// same loop iteration are proposed together (group commit: one fsync, one
// round of appends).

#include <poll.h>
#include <signal.h>

#include <chrono>
#include <cinttypes>
#include <cstdarg>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <map>
#include <memory>
#include <string>
#include <vector>

#include "kestrel/engine/exchange.hpp"
#include "kestrel/net/wire.hpp"
#include "kestrel/raft/codec.hpp"
#include "kestrel/raft/file_storage.hpp"
#include "kestrel/raft/node.hpp"

using namespace kestrel;
using Clock = std::chrono::steady_clock;

namespace {

volatile sig_atomic_t g_stop = 0;
void on_signal(int) { g_stop = 1; }

constexpr size_t kMaxOutbound = 32u << 20;  // per connection; beyond that we drop (raft retries)

struct Pending {
  uint64_t conn;
  uint64_t client;
  uint64_t seq;
};

class Daemon {
 public:
  Daemon(raft::NodeId id, std::vector<net::Addr> cluster, std::string data_dir, uint64_t snapshot_every)
      : id_(id), cluster_(std::move(cluster)), storage_(data_dir), snapshot_every_(snapshot_every) {
    raft::Config rc;
    rc.id = id;
    for (const auto& a : cluster_) rc.voters.push_back(a.id);
    rc.election_min = 15;  // 150-300ms with 10ms ticks
    rc.election_max = 30;
    rc.heartbeat = 3;
    rc.max_batch = 512;
    rc.seed = static_cast<uint64_t>(Clock::now().time_since_epoch().count()) ^ id;
    node_ = std::make_unique<raft::Node>(rc, storage_);

    ExchangeOptions eo;
    eo.book.min_price = 1;
    eo.book.max_price = 1 << 16;
    eo.book.max_orders = 1 << 20;
    sm_ = std::make_unique<Exchange>(eo);

    for (const auto& a : cluster_)
      if (a.id == id) me_ = a;
    listen_fd_ = net::listen_tcp(me_.host, me_.port);
    start_ = Clock::now();
    log("listening on %s:%u (term %" PRIu64 ", log %" PRIu64 ", snapshot %" PRIu64 ")", me_.host.c_str(), me_.port,
        node_->term(), node_->last_index(), node_->snapshot_index());
    pump();
  }

  void run() {
    const auto tick = std::chrono::milliseconds(10);
    auto next_tick = Clock::now() + tick;
    std::vector<pollfd> fds;
    std::vector<uint64_t> ids;

    while (!g_stop) {
      dial_peers();

      fds.clear();
      ids.clear();
      fds.push_back({listen_fd_, POLLIN, 0});
      ids.push_back(0);
      for (auto& [cid, c] : conns_) {
        short ev = POLLIN;
        if (!c.out.empty() || c.connecting) ev |= POLLOUT;
        fds.push_back({c.fd, ev, 0});
        ids.push_back(cid);
      }
      const auto now = Clock::now();
      const int timeout =
          next_tick > now ? static_cast<int>(std::chrono::duration_cast<std::chrono::milliseconds>(next_tick - now).count())
                          : 0;
      ::poll(fds.data(), fds.size(), timeout);

      if (fds[0].revents & POLLIN) accept_all();
      for (size_t i = 1; i < fds.size(); ++i) {
        if (!fds[i].revents) continue;
        auto it = conns_.find(ids[i]);
        if (it == conns_.end()) continue;
        if (!service(it->first, it->second, fds[i].revents)) drop(it->first);
      }
      flush_proposals();

      if (Clock::now() >= next_tick) {
        node_->tick();
        pump();
        next_tick += tick;
        if (next_tick < Clock::now()) next_tick = Clock::now() + tick;  // fell behind (fsync stall)
      }
      for (auto& [cid, c] : conns_)
        if (!c.out.empty() && !c.connecting) net::write_some(c);
    }
    log("shutting down");
  }

 private:
  void log(const char* fmt, ...) __attribute__((format(printf, 2, 3))) {
    const double t = std::chrono::duration<double>(Clock::now() - start_).count();
    std::fprintf(stderr, "[n%u %8.3fs] ", id_, t);
    va_list ap;
    va_start(ap, fmt);
    std::vfprintf(stderr, fmt, ap);
    va_end(ap);
    std::fprintf(stderr, "\n");
  }

  // ---- connections ----------------------------------------------------------------

  void accept_all() {
    for (;;) {
      const int fd = net::accept_tcp(listen_fd_);
      if (fd < 0) return;
      net::Conn c;
      c.fd = fd;
      conns_[next_conn_++] = std::move(c);
    }
  }

  void dial_peers() {
    const auto now = Clock::now();
    for (const auto& a : cluster_) {
      if (a.id == id_ || peer_conn_.count(a.id)) continue;
      auto& when = next_dial_[a.id];
      if (now < when) continue;
      when = now + std::chrono::milliseconds(200);
      bool in_progress = false;
      const int fd = net::connect_tcp(a.host, a.port, in_progress);
      if (fd < 0) continue;
      net::Conn c;
      c.fd = fd;
      c.connecting = in_progress;
      const uint64_t cid = next_conn_++;
      conns_[cid] = std::move(c);
      peer_conn_[a.id] = cid;
      conn_peer_[cid] = a.id;
    }
  }

  void drop(uint64_t cid) {
    auto it = conns_.find(cid);
    if (it == conns_.end()) return;
    net::close_conn(it->second);
    conns_.erase(it);
    auto p = conn_peer_.find(cid);
    if (p != conn_peer_.end()) {
      peer_conn_.erase(p->second);
      conn_peer_.erase(p);
    }
  }

  bool service(uint64_t cid, net::Conn& c, short revents) {
    if (c.connecting) {
      if (!(revents & (POLLOUT | POLLERR | POLLHUP))) return true;
      if (!net::finish_connect(c)) return false;
    }
    if (revents & (POLLERR | POLLNVAL)) return false;
    if (revents & (POLLIN | POLLHUP)) {
      if (!net::read_some(c)) return false;
      bool bad = false;
      for (net::Frame& f : net::take_frames(c.in, bad)) handle(cid, f);
      if (bad) return false;
    }
    if ((revents & POLLOUT) && !net::write_some(c)) return false;
    return true;
  }

  void send(uint64_t cid, net::Kind k, std::string_view payload) {
    auto it = conns_.find(cid);
    if (it == conns_.end() || it->second.out.size() > kMaxOutbound) return;
    it->second.out += net::frame(k, payload);
  }

  // ---- protocol ---------------------------------------------------------------------

  void handle(uint64_t cid, const net::Frame& f) {
    switch (f.kind) {
      case net::Kind::Raft: {
        auto m = raft::decode_message(f.payload);
        if (!m || m->to != id_) return;
        node_->step(*m);
        pump();
        break;
      }
      case net::Kind::Request: {
        auto cmd = decode(f.payload);
        if (!cmd) return;
        if (node_->role() != raft::Role::Leader) {
          net::Reply r;
          r.client = cmd->client;
          r.seq = cmd->seq;
          r.not_leader = true;
          r.leader_hint = node_->leader();
          send(cid, net::Kind::Response, net::encode_reply(r));
          return;
        }
        batch_.push_back({cid, cmd->client, cmd->seq});
        batch_data_.push_back(f.payload);
        break;
      }
      case net::Kind::Status: {
        net::StatusInfo st;
        st.id = id_;
        st.role = static_cast<uint8_t>(node_->role());
        st.term = node_->term();
        st.leader = node_->leader();
        st.commit = node_->commit_index();
        st.applied = sm_->applied();
        st.snapshot = node_->snapshot_index();
        st.digest = sm_->digest();
        send(cid, net::Kind::StatusReply, net::encode_status(st));
        break;
      }
      default:
        break;
    }
  }

  void flush_proposals() {
    if (batch_.empty()) return;
    const raft::Index first = node_->propose_batch(std::move(batch_data_));
    if (first) {
      for (size_t i = 0; i < batch_.size(); ++i) pending_[first + i] = batch_[i];
    }
    batch_.clear();
    batch_data_.clear();
    pump();
  }

  void pump() {
    if (auto snap = node_->take_snapshot()) {
      sm_->restore(snap->data);
      pending_.erase(pending_.begin(), pending_.upper_bound(snap->index));
      log("installed snapshot @%" PRIu64, snap->index);
    }
    for (raft::Entry& e : node_->take_committed()) {
      if (e.kind == raft::EntryKind::Noop) {
        sm_->skip(e.index);
        continue;
      }
      const Result r = sm_->apply(e.index, e.data);
      auto p = pending_.find(e.index);
      if (p == pending_.end()) continue;
      const auto cmd = decode(e.data);
      if (cmd && cmd->client == p->second.client && cmd->seq == p->second.seq) {
        net::Reply rep;
        rep.client = cmd->client;
        rep.seq = cmd->seq;
        rep.result = r;
        send(p->second.conn, net::Kind::Response, net::encode_reply(rep));
      }
      pending_.erase(p);
    }
    if (snapshot_every_ && sm_->applied() >= node_->snapshot_index() + snapshot_every_) {
      node_->compact(sm_->applied(), sm_->snapshot());
    }
    for (raft::Message& m : node_->take_messages()) {
      auto pc = peer_conn_.find(m.to);
      if (pc == peer_conn_.end()) continue;  // not connected: raft will resend
      send(pc->second, net::Kind::Raft, raft::encode_message(m));
    }
    if (node_->role() != last_role_ || node_->term() != last_term_) {
      log("%s, term %" PRIu64 ", leader n%u, commit %" PRIu64, raft::to_string(node_->role()), node_->term(),
          node_->leader(), node_->commit_index());
      last_role_ = node_->role();
      last_term_ = node_->term();
    }
  }

  raft::NodeId id_;
  std::vector<net::Addr> cluster_;
  net::Addr me_{};
  raft::FileStorage storage_;
  uint64_t snapshot_every_;
  std::unique_ptr<raft::Node> node_;
  std::unique_ptr<Exchange> sm_;
  int listen_fd_ = -1;
  Clock::time_point start_;

  std::map<uint64_t, net::Conn> conns_;
  uint64_t next_conn_ = 1;
  std::map<raft::NodeId, uint64_t> peer_conn_;
  std::map<uint64_t, raft::NodeId> conn_peer_;
  std::map<raft::NodeId, Clock::time_point> next_dial_;

  std::vector<Pending> batch_;
  std::vector<std::string> batch_data_;
  std::map<raft::Index, Pending> pending_;
  raft::Role last_role_ = raft::Role::Follower;
  raft::Term last_term_ = 0;
};

}  // namespace

int main(int argc, char** argv) {
  raft::NodeId id = 0;
  std::string cluster_spec, data;
  uint64_t snapshot_every = 20000;
  for (int i = 1; i + 1 < argc; i += 2) {
    if (!std::strcmp(argv[i], "--id")) id = static_cast<raft::NodeId>(std::atoi(argv[i + 1]));
    else if (!std::strcmp(argv[i], "--cluster")) cluster_spec = argv[i + 1];
    else if (!std::strcmp(argv[i], "--data")) data = argv[i + 1];
    else if (!std::strcmp(argv[i], "--snapshot-every")) snapshot_every = std::strtoull(argv[i + 1], nullptr, 10);
  }
  auto cluster = net::parse_cluster(cluster_spec);
  bool found = false;
  if (cluster)
    for (auto& a : *cluster) found |= a.id == id;
  if (!cluster || !found || data.empty()) {
    std::fprintf(stderr,
                 "usage: %s --id N --cluster 1=HOST:PORT,2=HOST:PORT,... --data DIR [--snapshot-every N]\n",
                 argv[0]);
    return 2;
  }
  ::signal(SIGPIPE, SIG_IGN);
  ::signal(SIGINT, on_signal);
  ::signal(SIGTERM, on_signal);
  try {
    Daemon d(id, *cluster, data, snapshot_every);
    d.run();
  } catch (const std::exception& e) {
    std::fprintf(stderr, "kestreld: %s\n", e.what());
    return 1;
  }
  return 0;
}
