// Deterministic simulation of a kestrel cluster.
//
// Everything that could make two runs differ -- message latency, drops,
// duplicates, partitions, crashes, clock drift, client timing -- comes from one
// seeded RNG, and all "concurrency" is an ordered event queue on a single
// thread. So any failure reproduces exactly from its seed, which is the point:
// you find the bug once and then you can step through it as often as you like.
//
// Checked continuously:
//   - election safety: at most one leader per term
//   - state machine safety: every replica applies the same entry at each index
//   - determinism: every replica computes the same result for each entry,
//     including after restoring from a snapshot or replaying after a crash
//   - exactly-once: a (client, seq) executes at most once, however often the
//     client retried
//   - clients only ever see results that are actually in the log
// Checked at the end, after all faults are healed:
//   - liveness: every request completes, all replicas converge to one digest
//   - linearizability: if op A was acknowledged before op B was sent, A comes
//     before B in the log

#include "kestrel/sim/sim.hpp"

#include <algorithm>
#include <cinttypes>
#include <cstdarg>
#include <cstdio>
#include <map>
#include <memory>

#include "kestrel/common/check.hpp"
#include "kestrel/common/hash.hpp"
#include "kestrel/common/rng.hpp"
#include "kestrel/engine/exchange.hpp"
#include "kestrel/raft/node.hpp"
#include "kestrel/raft/storage.hpp"

namespace kestrel::sim {
namespace {

using raft::Index;
using raft::Message;
using raft::NodeId;
using raft::Term;

constexpr uint64_t kClientTimeoutUs = 400'000;
constexpr size_t kMaxQueued = 500'000;

struct Request {
  uint64_t client = 0;
  uint64_t seq = 0;
  std::string bytes;
};

struct Response {
  uint64_t client = 0;
  uint64_t seq = 0;
  bool not_leader = false;
  NodeId hint = raft::kNobody;
  kestrel::Result result;
};

enum class Kind : uint8_t {
  Tick,
  RaftMsg,
  Request,
  Response,
  ClientTimeout,
  ClientNext,
  Chaos,
  Restart,
  Heal,
  EndChaos,
  StopClients,
  End,
};

struct Ev {
  uint64_t at = 0;
  uint64_t order = 0;  // tie-breaker so equal timestamps stay deterministic
  Kind kind{};
  int who = 0;       // server id (1-based) or client index
  uint64_t gen = 0;  // server incarnation / client seq / partition generation
  uint64_t aux = 0;  // client attempt number
  Message msg;
  Request req;
  Response resp;
};

inline Ev make(Kind k) {
  Ev e;
  e.kind = k;
  return e;
}

struct Later {
  bool operator()(const Ev& a, const Ev& b) const { return a.at != b.at ? a.at > b.at : a.order > b.order; }
};

struct Server {
  NodeId id = 0;
  bool up = false;
  uint64_t gen = 0;
  uint64_t tick_us = 0;
  raft::MemStorage storage;
  std::unique_ptr<raft::Node> node;
  std::unique_ptr<Exchange> sm;
  std::map<Index, std::pair<uint64_t, uint64_t>> pending;  // index -> (client, seq)
  raft::Role last_role = raft::Role::Follower;
  Term last_term = 0;
};

struct Client {
  uint64_t id = 0;
  AccountId account = 0;
  uint64_t seq = 0;
  bool waiting = false;
  bool stopped = false;
  Command cmd;
  std::string bytes;
  uint64_t invoked = 0;
  NodeId target = 1;
  uint64_t attempt = 0;
  std::vector<OrderId> resting;
};

struct OpRecord {
  uint64_t client, seq, invoked, acked, index;
};

// what the cluster as a whole has decided for one log index
struct Canon {
  bool set = false;
  uint64_t entry_hash = 0;
  Term term = 0;
  bool has_result = false;
  kestrel::Result result;
};

class World {
 public:
  explicit World(const SimConfig& cfg) : cfg_(cfg), rng_(cfg.seed) {
    KESTREL_CHECK(cfg.nodes >= 1 && cfg.nodes <= 9);
    blocked_.assign(static_cast<size_t>(cfg.nodes + 1), std::vector<bool>(static_cast<size_t>(cfg.nodes + 1), false));
    servers_.resize(static_cast<size_t>(cfg.nodes));
    for (int i = 0; i < cfg.nodes; ++i) {
      Server& s = servers_[static_cast<size_t>(i)];
      s.id = static_cast<NodeId>(i + 1);
      const double skew = 1.0 + cfg.clock_skew * (2.0 * rng_.unit() - 1.0);
      s.tick_us = static_cast<uint64_t>(static_cast<double>(cfg.tick_us) * skew);
    }
    clients_.resize(static_cast<size_t>(cfg.clients));
    for (int i = 0; i < cfg.clients; ++i) {
      Client& c = clients_[static_cast<size_t>(i)];
      c.id = static_cast<uint64_t>(i + 1);
      c.account = static_cast<AccountId>(i % 3 + 1);  // clients share accounts so STP gets exercised
      c.target = static_cast<NodeId>(rng_.range(1, cfg.nodes));
    }
  }

  Result run() {
    trace("config: %s", describe(cfg_).c_str());
    for (Server& s : servers_) start(s);
    for (size_t i = 0; i < clients_.size(); ++i) {
      Ev e;
      e.kind = Kind::ClientNext;
      e.who = static_cast<int>(i);
      schedule(rng_.below(100'000), std::move(e));
    }
    for (uint64_t t = 50'000; t < cfg_.chaos_us; t += 50'000) {
      Ev e;
      e.kind = Kind::Chaos;
      schedule_at(t, std::move(e));
    }
    schedule_at(cfg_.chaos_us, make(Kind::EndChaos));
    const uint64_t end = cfg_.chaos_us + cfg_.settle_us;
    schedule_at(end > 3'000'000 ? end - 3'000'000 : end, make(Kind::StopClients));
    schedule_at(end, make(Kind::End));

    while (!heap_.empty() && result_.ok && !done_) {
      std::pop_heap(heap_.begin(), heap_.end(), Later{});
      Ev e = std::move(heap_.back());
      heap_.pop_back();
      now_ = e.at;
      ++result_.stats.events;
      fp_.add(e.at).add(static_cast<uint64_t>(e.kind) << 32 | static_cast<uint32_t>(e.who));
      dispatch(e);
    }
    for (const Server& s : servers_) fp_.add(s.sm ? s.sm->digest() : 0);
    result_.fingerprint = fp_.value();
    return result_;
  }

 private:
  // ---- plumbing ---------------------------------------------------------------------

  void schedule(uint64_t delay, Ev e) { schedule_at(now_ + delay, std::move(e)); }
  void schedule_at(uint64_t at, Ev e) {
    // a healthy run keeps a few thousand events queued. hundreds of thousands
    // means something is multiplying messages (a retransmit loop, a response
    // that triggers more than one request...) and the run would eventually
    // eat all memory, so treat it as a failure in its own right
    if (heap_.size() > kMaxQueued) {
      fail(fmt("message explosion: %zu events queued", heap_.size()));
      return;
    }
    e.at = at;
    e.order = order_++;
    heap_.push_back(std::move(e));
    std::push_heap(heap_.begin(), heap_.end(), Later{});
  }

  void trace(const char* fmt, ...) __attribute__((format(printf, 2, 3))) {
    if (!cfg_.trace) return;
    std::printf("[%9.3fs] ", static_cast<double>(now_) / 1e6);
    va_list ap;
    va_start(ap, fmt);
    std::vprintf(fmt, ap);
    va_end(ap);
    std::printf("\n");
  }

  void fail(std::string what) {
    if (!result_.ok) return;
    result_.ok = false;
    result_.violation = std::move(what);
    result_.violation_at_us = now_;
    trace("VIOLATION: %s", result_.violation.c_str());
  }

  static std::string fmt(const char* f, ...) __attribute__((format(printf, 1, 2))) {
    char buf[512];
    va_list ap;
    va_start(ap, f);
    std::vsnprintf(buf, sizeof buf, f, ap);
    va_end(ap);
    return buf;
  }

  Server& server(NodeId id) { return servers_[id - 1]; }

  uint64_t latency() { return static_cast<uint64_t>(rng_.range(cfg_.latency_min_us, cfg_.latency_max_us)); }

  void net_send(NodeId from, Message m) {
    ++result_.stats.messages;
    if (blocked_[from][m.to] || rng_.chance(cfg_.drop)) {
      ++result_.stats.dropped;
      return;
    }
    if (rng_.chance(cfg_.duplicate)) {
      Ev d;
      d.kind = Kind::RaftMsg;
      d.who = static_cast<int>(m.to);
      d.msg = m;
      schedule(latency(), std::move(d));
    }
    Ev e;
    e.kind = Kind::RaftMsg;
    e.who = static_cast<int>(m.to);
    e.msg = std::move(m);
    schedule(latency(), std::move(e));
  }

  void send_request(Client& c) {
    if (rng_.chance(cfg_.drop)) return;
    Ev e;
    e.kind = Kind::Request;
    e.who = static_cast<int>(c.target);
    e.req = Request{c.id, c.seq, c.bytes};
    schedule(latency(), std::move(e));
  }

  void send_response(uint64_t client, Response r) {
    if (rng_.chance(cfg_.drop)) return;
    Ev e;
    e.kind = Kind::Response;
    e.who = static_cast<int>(client - 1);
    e.resp = std::move(r);
    schedule(latency(), std::move(e));
  }

  void dispatch(Ev& e) {
    switch (e.kind) {
      case Kind::Tick: on_tick(e); break;
      case Kind::RaftMsg: on_raft_msg(e); break;
      case Kind::Request: on_request(e); break;
      case Kind::Response: on_response(e); break;
      case Kind::ClientTimeout: on_client_timeout(e); break;
      case Kind::ClientNext: client_next(clients_[static_cast<size_t>(e.who)]); break;
      case Kind::Chaos: on_chaos(); break;
      case Kind::Restart:
        if (!server(static_cast<NodeId>(e.who)).up) start(server(static_cast<NodeId>(e.who)));
        break;
      case Kind::Heal:
        if (e.gen == partition_gen_) heal();
        break;
      case Kind::EndChaos: end_chaos(); break;
      case Kind::StopClients:
        for (Client& c : clients_) c.stopped = true;
        break;
      case Kind::End: final_checks(); break;
    }
  }

  // ---- servers ----------------------------------------------------------------------

  void start(Server& s) {
    raft::Config rc;
    rc.id = s.id;
    for (int i = 1; i <= cfg_.nodes; ++i) rc.voters.push_back(static_cast<NodeId>(i));
    rc.election_min = cfg_.election_min_ticks;
    rc.election_max = cfg_.election_max_ticks;
    rc.heartbeat = cfg_.heartbeat_ticks;
    rc.max_batch = cfg_.max_batch;
    rc.pre_vote = cfg_.pre_vote;
    rc.check_quorum = cfg_.check_quorum;
    rc.seed = rng_.next();
    rc.abort_on_violation = false;
    rc.bugs = cfg_.bugs;

    ExchangeOptions eo;
    eo.book.min_price = 1;
    eo.book.max_price = 2000;
    eo.book.max_orders = 4096;
    eo.dedup = cfg_.dedup;

    s.up = true;
    ++s.gen;
    s.node = std::make_unique<raft::Node>(rc, s.storage);
    s.sm = std::make_unique<Exchange>(eo);
    s.pending.clear();
    s.last_role = raft::Role::Follower;
    s.last_term = s.node->term();
    trace("n%u up (term %" PRIu64 ", log %" PRIu64 ", snapshot %" PRIu64 ")", s.id, s.node->term(),
          s.node->last_index(), s.node->snapshot_index());
    pump(s);
    Ev t;
    t.kind = Kind::Tick;
    t.who = static_cast<int>(s.id);
    t.gen = s.gen;
    schedule(rng_.below(s.tick_us) + 1, std::move(t));
  }

  void crash(Server& s) {
    if (!s.up) return;
    ++result_.stats.crashes;
    trace("n%u CRASH (term %" PRIu64 ", %s)", s.id, s.node->term(), raft::to_string(s.node->role()));
    s.up = false;
    ++s.gen;
    s.storage.crash();  // lose anything not synced
    s.node.reset();
    s.sm.reset();
    s.pending.clear();
  }

  void on_tick(const Ev& e) {
    Server& s = server(static_cast<NodeId>(e.who));
    if (!s.up || s.gen != e.gen) return;
    s.node->tick();
    pump(s);
    Ev t;
    t.kind = Kind::Tick;
    t.who = e.who;
    t.gen = s.gen;
    schedule(s.tick_us, std::move(t));
  }

  void on_raft_msg(const Ev& e) {
    Server& s = server(static_cast<NodeId>(e.who));
    if (!s.up) return;
    s.node->step(e.msg);
    pump(s);
  }

  void on_request(const Ev& e) {
    Server& s = server(static_cast<NodeId>(e.who));
    if (!s.up) return;
    if (s.node->role() == raft::Role::Leader) {
      const Index idx = s.node->propose(e.req.bytes);
      if (idx) s.pending[idx] = {e.req.client, e.req.seq};
      pump(s);
      return;
    }
    Response r;
    r.client = e.req.client;
    r.seq = e.req.seq;
    r.not_leader = true;
    r.hint = s.node->leader();
    send_response(e.req.client, std::move(r));
  }

  // drain everything the node produced: snapshot to install, entries to apply,
  // messages to send. then check the invariants that can be checked locally.
  void pump(Server& s) {
    raft::Node& n = *s.node;

    if (auto snap = n.take_snapshot()) {
      s.sm->restore(snap->data);
      KESTREL_CHECK(s.sm->applied() == snap->index);
      ++result_.stats.snapshots_installed;
      auto it = snapshot_digest_.find(snap->index);
      if (it != snapshot_digest_.end() && it->second != s.sm->digest()) {
        fail(fmt("n%u: state restored from snapshot at %" PRIu64 " differs from the state that produced it", s.id,
                 snap->index));
        return;
      }
      s.pending.erase(s.pending.begin(), s.pending.upper_bound(snap->index));
      trace("n%u installed snapshot @%" PRIu64, s.id, snap->index);
    }

    for (raft::Entry& e : n.take_committed()) {
      apply(s, e);
      if (!result_.ok) return;
    }

    if (s.sm->applied() >= n.snapshot_index() + cfg_.snapshot_every) {
      std::string data = s.sm->snapshot();
      const uint64_t d = s.sm->digest();
      auto [it, fresh] = snapshot_digest_.emplace(s.sm->applied(), d);
      if (!fresh && it->second != d) {
        fail(fmt("n%u: state at index %" PRIu64 " differs from another replica's state at the same index", s.id,
                 s.sm->applied()));
        return;
      }
      n.compact(s.sm->applied(), std::move(data));
    }

    for (Message& m : n.take_messages()) net_send(s.id, std::move(m));

    if (!n.violation().empty()) {
      fail(fmt("n%u: %s", s.id, n.violation().c_str()));
      return;
    }

    if (n.role() != s.last_role || n.term() != s.last_term) {
      if (n.role() == raft::Role::Leader) trace("n%u is leader for term %" PRIu64, s.id, n.term());
      s.last_role = n.role();
      s.last_term = n.term();
    }
    if (n.role() == raft::Role::Leader) {
      auto [it, fresh] = leaders_.emplace(n.term(), s.id);
      if (fresh) ++result_.stats.elections;
      else if (it->second != s.id) {
        fail(fmt("election safety: n%u and n%u are both leader in term %" PRIu64, it->second, s.id, n.term()));
        return;
      }
    }
    result_.stats.max_term = std::max(result_.stats.max_term, n.term());
    result_.stats.committed = std::max(result_.stats.committed, n.commit_index());
  }

  void apply(Server& s, const raft::Entry& e) {
    if (canon_.size() <= e.index) canon_.resize(e.index + 1024);
    Canon& c = canon_[e.index];
    const uint64_t eh = Digest().add(e.term).add(static_cast<uint64_t>(e.kind)).add(e.data).value();
    if (!c.set) {
      c.set = true;
      c.entry_hash = eh;
      c.term = e.term;
    } else if (c.entry_hash != eh) {
      fail(fmt("state machine safety: n%u applied a different entry at index %" PRIu64 " (term %" PRIu64
               ", others applied term %" PRIu64 ")",
               s.id, e.index, e.term, c.term));
      return;
    }

    if (e.kind == raft::EntryKind::Noop) {
      s.sm->skip(e.index);
      return;
    }

    const kestrel::Result r = s.sm->apply(e.index, e.data);
    const auto cmd = decode(e.data);
    KESTREL_CHECK(cmd.has_value());

    if (!c.has_result) {
      c.has_result = true;
      c.result = r;
      if (r.duplicate) ++result_.stats.dedup_hits;
      result_.stats.fills += static_cast<uint64_t>(r.filled);
      if (!r.duplicate && r.status != Status::Stale) {
        auto [it, fresh] = executed_.emplace(std::make_pair(cmd->client, cmd->seq), e.index);
        if (!fresh && it->second != e.index) {
          fail(fmt("exactly-once: client %" PRIu64 " seq %" PRIu64 " executed twice, at index %" PRIu64
                   " and %" PRIu64,
                   cmd->client, cmd->seq, it->second, e.index));
          return;
        }
      }
    } else if (!c.result.same_outcome(r) || c.result.duplicate != r.duplicate) {
      fail(fmt("determinism: n%u computed a different result for index %" PRIu64, s.id, e.index));
      return;
    }

    auto p = s.pending.find(e.index);
    if (p != s.pending.end()) {
      if (p->second == std::make_pair(cmd->client, cmd->seq)) {
        Response resp;
        resp.client = cmd->client;
        resp.seq = cmd->seq;
        resp.result = r;
        send_response(cmd->client, std::move(resp));
      }
      // otherwise our proposal was overwritten by another leader's entry; the
      // client will time out and retry
      s.pending.erase(p);
    }
  }

  // ---- clients ----------------------------------------------------------------------

  void client_next(Client& c) {
    if (c.stopped || !result_.ok) return;
    if (rng_.chance(0.5)) mid_ = std::clamp<Price>(mid_ + rng_.range(-1, 1), 100, 1900);

    Command cmd;
    cmd.client = c.id;
    cmd.seq = ++c.seq;
    cmd.account = c.account;
    const uint64_t r = rng_.below(100);
    if (r < 25 && !c.resting.empty()) {
      cmd.type = CmdType::Cancel;
      cmd.target = c.resting[rng_.below(c.resting.size())];
    } else if (r < 40 && !c.resting.empty()) {
      cmd.type = CmdType::Modify;
      cmd.target = c.resting[rng_.below(c.resting.size())];
      cmd.price = mid_ + rng_.range(-6, 6);
      cmd.qty = rng_.range(1, 20);
    } else {
      cmd.type = CmdType::New;
      cmd.side = rng_.chance(0.5) ? Side::Buy : Side::Sell;
      cmd.price = mid_ + rng_.range(-6, 6);
      cmd.qty = rng_.range(1, 20);
      const uint64_t t = rng_.below(20);
      cmd.tif = t < 16 ? Tif::GTC : (t < 19 ? Tif::IOC : Tif::FOK);
      cmd.post_only = rng_.chance(0.1);
    }
    c.cmd = cmd;
    c.bytes = encode(cmd);
    c.waiting = true;
    c.invoked = now_;
    c.attempt = 0;
    send_request(c);
    arm_timeout(c);
  }

  void arm_timeout(Client& c) {
    Ev e;
    e.kind = Kind::ClientTimeout;
    e.who = static_cast<int>(c.id - 1);
    e.gen = c.seq;
    e.aux = c.attempt;
    schedule(kClientTimeoutUs, std::move(e));
  }

  void retry(Client& c, NodeId target) {
    ++c.attempt;
    ++result_.stats.client_retries;
    c.target = target;
    send_request(c);
    arm_timeout(c);
  }

  void on_client_timeout(const Ev& e) {
    Client& c = clients_[static_cast<size_t>(e.who)];
    if (!c.waiting || c.seq != e.gen || c.attempt != e.aux) return;
    retry(c, static_cast<NodeId>(c.target % static_cast<NodeId>(cfg_.nodes) + 1));
  }

  void on_response(const Ev& e) {
    Client& c = clients_[static_cast<size_t>(e.who)];
    const Response& r = e.resp;
    if (!c.waiting || r.seq != c.seq) return;  // late or duplicated reply

    if (r.not_leader) {
      const NodeId next = r.hint != raft::kNobody ? r.hint : static_cast<NodeId>(c.target % cfg_.nodes + 1);
      retry(c, next);
      return;
    }

    // the result must be exactly what the log says happened
    const kestrel::Result& res = r.result;
    if (res.index >= canon_.size() || !canon_[res.index].has_result) {
      fail(fmt("client %" PRIu64 " got a result for index %" PRIu64 " that no replica applied", c.id, res.index));
      return;
    }
    const Canon& canon = canon_[res.index];
    if (!canon.result.same_outcome(res)) {
      fail(fmt("client %" PRIu64 " seq %" PRIu64 " got a result that differs from the log at index %" PRIu64, c.id,
               c.seq, res.index));
      return;
    }

    ops_.push_back(OpRecord{c.id, c.seq, c.invoked, now_, res.index});
    ++result_.stats.client_ops;

    if (c.cmd.type == CmdType::New && res.resting > 0) c.resting.push_back(res.order);
    if (c.cmd.type == CmdType::Cancel || (c.cmd.type == CmdType::Modify && res.resting == 0)) {
      c.resting.erase(std::remove(c.resting.begin(), c.resting.end(), c.cmd.target), c.resting.end());
    }
    if (c.resting.size() > 40) c.resting.erase(c.resting.begin());

    c.waiting = false;
    Ev n;
    n.kind = Kind::ClientNext;
    n.who = e.who;
    schedule(rng_.below(30'000), std::move(n));
  }

  // ---- faults -----------------------------------------------------------------------

  // the up node that believes it leads the highest term, if any
  Server* current_leader() {
    Server* best = nullptr;
    for (Server& s : servers_)
      if (s.up && s.node->role() == raft::Role::Leader && (!best || s.node->term() > best->node->term())) best = &s;
    return best;
  }

  std::vector<Server*> up_servers() {
    std::vector<Server*> v;
    for (Server& s : servers_)
      if (s.up) v.push_back(&s);
    return v;
  }

  void on_chaos() {
    const double dt = 0.05;  // seconds per chaos event
    if (rng_.chance(cfg_.crash_rate * dt)) {
      auto up = up_servers();
      if (!up.empty()) {
        Server* s = up[rng_.below(up.size())];
        if (Server* l = current_leader(); l && rng_.chance(cfg_.leader_bias)) s = l;
        crash(*s);
        schedule_restart(*s);
      }
    }
    if (rng_.chance(cfg_.total_outage_rate * dt)) {
      trace("TOTAL OUTAGE");
      for (Server& s : servers_) {
        if (s.up) {
          crash(s);
          schedule_restart(s);
        }
      }
    }
    if (!partitioned_ && rng_.chance(cfg_.partition_rate * dt)) partition();
  }

  void schedule_restart(Server& s) {
    Ev e;
    e.kind = Kind::Restart;
    e.who = static_cast<int>(s.id);
    schedule(static_cast<uint64_t>(rng_.range(10'000, static_cast<int64_t>(cfg_.downtime_max_us))), std::move(e));
  }

  void partition() {
    ++result_.stats.partitions;
    partitioned_ = true;
    const int n = cfg_.nodes;
    const uint64_t mode = rng_.below(3);
    if (mode == 0) {
      // random split into two sides
      std::vector<int> side(static_cast<size_t>(n + 1));
      do {
        for (int i = 1; i <= n; ++i) side[static_cast<size_t>(i)] = static_cast<int>(rng_.below(2));
      } while (std::count(side.begin() + 1, side.end(), 0) == 0 || std::count(side.begin() + 1, side.end(), 1) == 0);
      std::string desc;
      for (int a = 1; a <= n; ++a) {
        desc += side[static_cast<size_t>(a)] ? 'B' : 'A';
        for (int b = 1; b <= n; ++b) blocked_[a][b] = side[static_cast<size_t>(a)] != side[static_cast<size_t>(b)];
      }
      trace("PARTITION split %s", desc.c_str());
    } else if (mode == 1) {
      int x = static_cast<int>(rng_.range(1, n));
      if (Server* l = current_leader(); l && rng_.chance(cfg_.leader_bias)) x = static_cast<int>(l->id);
      for (int b = 1; b <= n; ++b) blocked_[x][b] = blocked_[b][x] = b != x;
      trace("PARTITION isolate n%d", x);
    } else {
      // one-way: x can hear everyone but nobody hears x. the nasty one.
      const int x = static_cast<int>(rng_.range(1, n));
      for (int b = 1; b <= n; ++b) blocked_[x][b] = b != x;
      trace("PARTITION n%d can't send", x);
    }
    Ev h;
    h.kind = Kind::Heal;
    h.gen = ++partition_gen_;
    schedule(static_cast<uint64_t>(rng_.range(100'000, static_cast<int64_t>(cfg_.partition_max_us))), std::move(h));
  }

  void heal() {
    for (auto& row : blocked_) std::fill(row.begin(), row.end(), false);
    if (partitioned_) trace("HEAL");
    partitioned_ = false;
  }

  void end_chaos() {
    trace("chaos over, healing everything");
    ++partition_gen_;
    heal();
    for (Server& s : servers_)
      if (!s.up) start(s);
  }

  // ---- end-of-run checks ----------------------------------------------------------------

  // After the settle period the cluster has to go quiet: no client waiting,
  // a leader, every replica applied up to the same commit index with the same
  // digest. Work can legitimately still be in flight at the exact end time (a
  // retry that lands at 44.99s), so keep checking every 100ms for up to
  // kGraceUs before calling it a liveness failure.
  static constexpr uint64_t kGraceUs = 10'000'000;

  std::string unconverged() {
    for (const Client& c : clients_) {
      if (c.waiting)
        return fmt("client %" PRIu64 " seq %" PRIu64 " sent at %.3fs never completed", c.id, c.seq,
                   static_cast<double>(c.invoked) / 1e6);
    }
    bool have_leader = false;
    Index commit = 0;
    for (Server& s : servers_) {
      if (s.node->role() == raft::Role::Leader) have_leader = true;
      commit = std::max(commit, s.node->commit_index());
    }
    if (!have_leader) return "no leader";
    uint64_t digest = 0;
    for (Server& s : servers_) {
      if (s.sm->applied() != commit)
        return fmt("n%u applied %" PRIu64 " but commit is %" PRIu64, s.id, s.sm->applied(), commit);
      if (digest == 0) digest = s.sm->digest();
      else if (digest != s.sm->digest()) return fmt("n%u has a different state digest at index %" PRIu64, s.id, commit);
    }
    return {};
  }

  void final_checks() {
    if (end_at_ == 0) end_at_ = now_;
    const std::string problem = unconverged();
    if (problem.empty()) {
      done_ = true;
      check_linearizable();
      return;
    }
    if (problem.find("different state digest") != std::string::npos) {
      // replicas at the same index with different state never fixes itself
      fail("convergence: " + problem);
      return;
    }
    if (now_ - end_at_ >= kGraceUs) {
      fail(fmt("liveness: still not converged %.0fs after the settle period: ", static_cast<double>(kGraceUs) / 1e6) +
           problem);
      return;
    }
    schedule(100'000, make(Kind::End));
  }

  // For a replicated log, linearizability boils down to: the log order must
  // respect real time. If A was acked before B was invoked, A's index < B's.
  void check_linearizable() {
    std::vector<OpRecord> by_ack = ops_;
    std::sort(by_ack.begin(), by_ack.end(), [](auto& a, auto& b) { return a.acked < b.acked; });
    std::vector<OpRecord> by_invoke = ops_;
    std::sort(by_invoke.begin(), by_invoke.end(), [](auto& a, auto& b) { return a.invoked < b.invoked; });
    size_t j = 0;
    const OpRecord* latest = nullptr;  // highest-index op acked so far
    for (const OpRecord& b : by_invoke) {
      while (j < by_ack.size() && by_ack[j].acked < b.invoked) {
        if (!latest || by_ack[j].index > latest->index) latest = &by_ack[j];
        ++j;
      }
      if (latest && latest->index >= b.index) {
        fail(fmt("linearizability: client %" PRIu64 " seq %" PRIu64 " was acked at %.6fs (index %" PRIu64
                 ") before client %" PRIu64 " seq %" PRIu64 " was sent at %.6fs, but executed later (index %" PRIu64
                 ")",
                 latest->client, latest->seq, static_cast<double>(latest->acked) / 1e6, latest->index, b.client,
                 b.seq, static_cast<double>(b.invoked) / 1e6, b.index));
        return;
      }
    }
  }

  SimConfig cfg_;
  Rng rng_;
  uint64_t now_ = 0;
  uint64_t order_ = 0;
  bool done_ = false;
  uint64_t end_at_ = 0;
  std::vector<Ev> heap_;
  std::vector<Server> servers_;
  std::vector<Client> clients_;
  std::vector<std::vector<bool>> blocked_;
  bool partitioned_ = false;
  uint64_t partition_gen_ = 0;
  Price mid_ = 1000;

  std::vector<Canon> canon_;
  std::map<Term, NodeId> leaders_;
  std::map<std::pair<uint64_t, uint64_t>, Index> executed_;
  std::map<Index, uint64_t> snapshot_digest_;
  std::vector<OpRecord> ops_;

  Result result_;
  Digest fp_;
};

}  // namespace

SimConfig effective(const SimConfig& base) {
  if (!base.swarm) return base;
  SimConfig c = base;
  Rng r(base.seed ^ 0xa0761d6478bd642fULL);
  auto pick = [&r](std::initializer_list<double> xs) { return *(xs.begin() + r.below(xs.size())); };
  c.nodes = static_cast<int>(pick({3, 3, 5, 5, 5, 7}));
  c.clients = static_cast<int>(pick({1, 4, 6, 12}));
  c.drop = pick({0.0, 0.01, 0.03, 0.10});
  c.duplicate = pick({0.0, 0.02, 0.10});
  c.latency_max_us = static_cast<uint64_t>(pick({2'000, 12'000, 40'000}));
  c.clock_skew = pick({0.0, 0.15, 0.40});
  c.crash_rate = pick({0.0, 0.25, 1.0, 3.0});
  c.total_outage_rate = pick({0.0, 0.01, 0.1});
  // very short downtimes matter: a node that restarts within one election
  // round is exactly what exposes lost votes
  c.downtime_max_us = static_cast<uint64_t>(pick({30'000, 300'000, 3'000'000}));
  c.partition_rate = pick({0.0, 0.3, 1.0});
  c.partition_max_us = static_cast<uint64_t>(pick({300'000, 4'000'000}));
  c.election_min_ticks = static_cast<int>(pick({10, 15}));
  // a narrow window means candidates time out together and split the vote
  c.election_max_ticks = c.election_min_ticks + static_cast<int>(pick({2, 5, 15}));
  c.heartbeat_ticks = static_cast<int>(pick({1, 3}));
  c.max_batch = static_cast<size_t>(pick({1, 4, 16, 64}));
  c.snapshot_every = static_cast<uint64_t>(pick({16, 128, 1024}));
  c.leader_bias = pick({0.0, 0.3, 0.8});
  c.pre_vote = r.chance(0.75);
  c.check_quorum = r.chance(0.75);
  return c;
}

std::string describe(const SimConfig& c) {
  char buf[512];
  std::snprintf(buf, sizeof buf,
                "nodes=%d clients=%d drop=%.2f dup=%.2f lat<=%llums skew=%.2f crash/s=%.2f outage/s=%.2f "
                "down<=%llums part/s=%.2f leader-bias=%.1f election=%d-%d hb=%d batch=%zu snap=%llu prevote=%d checkquorum=%d",
                c.nodes, c.clients, c.drop, c.duplicate, (unsigned long long)(c.latency_max_us / 1000), c.clock_skew,
                c.crash_rate, c.total_outage_rate, (unsigned long long)(c.downtime_max_us / 1000), c.partition_rate, c.leader_bias,
                c.election_min_ticks, c.election_max_ticks, c.heartbeat_ticks, c.max_batch,
                (unsigned long long)c.snapshot_every, c.pre_vote, c.check_quorum);
  return buf;
}

Result run(const SimConfig& cfg) {
  World w(effective(cfg));
  return w.run();
}

}  // namespace kestrel::sim
