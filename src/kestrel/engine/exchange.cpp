#include "kestrel/engine/exchange.hpp"

#include <cstring>

#include "kestrel/common/check.hpp"
#include "kestrel/common/hash.hpp"

namespace kestrel {

namespace {

// little-endian, fixed width. explicit byte shuffling rather than memcpy of
// structs so the format doesn't depend on padding or host endianness.
class Writer {
 public:
  void u8(uint8_t v) { s_.push_back(static_cast<char>(v)); }
  void u32(uint32_t v) {
    for (int i = 0; i < 4; ++i) u8(static_cast<uint8_t>(v >> (8 * i)));
  }
  void u64(uint64_t v) {
    for (int i = 0; i < 8; ++i) u8(static_cast<uint8_t>(v >> (8 * i)));
  }
  void i64(int64_t v) { u64(static_cast<uint64_t>(v)); }
  std::string take() { return std::move(s_); }

 private:
  std::string s_;
};

class Reader {
 public:
  explicit Reader(std::string_view s) : s_(s) {}
  bool ok() const { return ok_; }
  bool done() const { return pos_ == s_.size(); }
  uint8_t u8() {
    if (pos_ >= s_.size()) {
      ok_ = false;
      return 0;
    }
    return static_cast<uint8_t>(s_[pos_++]);
  }
  uint32_t u32() {
    uint32_t v = 0;
    for (int i = 0; i < 4; ++i) v |= static_cast<uint32_t>(u8()) << (8 * i);
    return v;
  }
  uint64_t u64() {
    uint64_t v = 0;
    for (int i = 0; i < 8; ++i) v |= static_cast<uint64_t>(u8()) << (8 * i);
    return v;
  }
  int64_t i64() { return static_cast<int64_t>(u64()); }

 private:
  std::string_view s_;
  size_t pos_ = 0;
  bool ok_ = true;
};

constexpr uint8_t kCmdVersion = 1;
constexpr uint32_t kSnapMagic = 0x4b535431;  // "KST1"

void put_result(Writer& w, const Result& r) {
  w.u8(static_cast<uint8_t>(r.status));
  w.u8(static_cast<uint8_t>(r.reject));
  w.u64(r.index);
  w.u64(r.order);
  w.i64(r.filled);
  w.i64(r.resting);
  w.u32(r.events);
  w.u64(r.events_hash);
}

Result get_result(Reader& rd) {
  Result r;
  r.status = static_cast<Status>(rd.u8());
  r.reject = static_cast<Reject>(rd.u8());
  r.index = rd.u64();
  r.order = rd.u64();
  r.filled = rd.i64();
  r.resting = rd.i64();
  r.events = rd.u32();
  r.events_hash = rd.u64();
  return r;
}

}  // namespace

std::string encode(const Command& c) {
  Writer w;
  w.u8(kCmdVersion);
  w.u8(static_cast<uint8_t>(c.type));
  w.u64(c.client);
  w.u64(c.seq);
  w.u32(c.account);
  w.u8(static_cast<uint8_t>(c.side));
  w.u8(static_cast<uint8_t>(c.tif));
  w.u8(c.post_only ? 1 : 0);
  w.i64(c.price);
  w.i64(c.qty);
  w.u64(c.target);
  return w.take();
}

std::optional<Command> decode(std::string_view bytes) {
  Reader rd(bytes);
  if (rd.u8() != kCmdVersion) return std::nullopt;
  Command c;
  const uint8_t type = rd.u8();
  if (type < 1 || type > 3) return std::nullopt;
  c.type = static_cast<CmdType>(type);
  c.client = rd.u64();
  c.seq = rd.u64();
  c.account = rd.u32();
  const uint8_t side = rd.u8();
  const uint8_t tif = rd.u8();
  const uint8_t po = rd.u8();
  if (side > 1 || tif > 2 || po > 1) return std::nullopt;
  c.side = static_cast<Side>(side);
  c.tif = static_cast<Tif>(tif);
  c.post_only = po == 1;
  c.price = rd.i64();
  c.qty = rd.i64();
  c.target = rd.u64();
  if (!rd.ok() || !rd.done()) return std::nullopt;
  return c;
}

Exchange::Exchange(const ExchangeOptions& opts) : opts_(opts), book_(opts.book) { scratch_.reserve(256); }

void Exchange::skip(uint64_t index) {
  KESTREL_CHECK(index == applied_ + 1);
  applied_ = index;
}

Result Exchange::apply(uint64_t index, std::string_view bytes) {
  // a gap or a replay here means the log and the state machine disagree about
  // where we are, which would silently fork the replicas
  KESTREL_CHECK(index == applied_ + 1);
  applied_ = index;

  const auto cmd = decode(bytes);
  if (!cmd) {
    Result r;
    r.status = Status::Malformed;
    r.index = index;
    return r;
  }

  if (opts_.dedup) {
    auto it = sessions_.find(cmd->client);
    if (it != sessions_.end()) {
      if (cmd->seq == it->second.seq) {
        Result r = it->second.last;
        r.duplicate = true;
        return r;
      }
      if (cmd->seq < it->second.seq) {
        Result r;
        r.status = Status::Stale;
        r.index = index;
        return r;
      }
    }
  }

  Result r = execute(index, *cmd);
  Session& s = sessions_[cmd->client];
  s.seq = cmd->seq;
  s.last = r;
  return r;
}

Result Exchange::execute(uint64_t index, const Command& c) {
  ++executions_;
  scratch_.clear();
  Result r;
  r.index = index;

  switch (c.type) {
    case CmdType::New: {
      NewOrder o;
      o.id = next_order_++;
      o.account = c.account;
      o.side = c.side;
      o.price = c.price;
      o.qty = c.qty;
      o.tif = c.tif;
      o.post_only = c.post_only;
      r.order = o.id;
      book_.submit(o, scratch_);
      break;
    }
    case CmdType::Cancel:
    case CmdType::Modify: {
      // you can only touch your own orders. answer "unknown" rather than
      // "not yours" so ids of other accounts' orders don't leak
      auto v = book_.find(c.target);
      r.order = c.target;
      if (!v || v->account != c.account) {
        Event e;
        e.type = EventType::Rejected;
        e.reject = Reject::UnknownOrder;
        e.order = c.target;
        scratch_.push_back(e);
      } else if (c.type == CmdType::Cancel) {
        book_.cancel(c.target, scratch_);
      } else {
        book_.modify(c.target, c.price, c.qty, scratch_);
      }
      break;
    }
  }

  Digest d;
  for (const Event& e : scratch_) {
    d.add(static_cast<uint64_t>(e.type) | (static_cast<uint64_t>(e.side) << 8) |
          (static_cast<uint64_t>(e.reject) << 16) | (static_cast<uint64_t>(e.reason) << 24))
        .add(e.order)
        .add(e.maker)
        .add(e.price)
        .add(e.qty)
        .add(e.leaves)
        .add(e.maker_leaves);
    if (e.type == EventType::Fill && e.order == r.order) r.filled += e.qty;
    if (e.type == EventType::Rejected && r.reject == Reject::None) {
      r.status = Status::Rejected;
      r.reject = e.reject;
    }
  }
  r.events = static_cast<uint32_t>(scratch_.size());
  r.events_hash = d.value();
  if (auto v = book_.find(r.order)) r.resting = v->qty;
  stream_hash_ = mix64(stream_hash_ ^ r.events_hash ^ index);
  return r;
}

uint64_t Exchange::digest() const {
  Digest d;
  d.add(book_.digest()).add(next_order_).add(applied_).add(executions_).add(stream_hash_);
  for (const auto& [client, s] : sessions_) d.add(client).add(s.seq).add(s.last.index).add(s.last.events_hash);
  return d.value();
}

std::string Exchange::snapshot() const {
  Writer w;
  w.u32(kSnapMagic);
  w.u64(applied_);
  w.u64(next_order_);
  w.u64(executions_);
  w.u64(stream_hash_);
  w.u64(sessions_.size());
  for (const auto& [client, s] : sessions_) {
    w.u64(client);
    w.u64(s.seq);
    put_result(w, s.last);
  }
  w.u64(book_.order_count());
  // for_each yields queue order within each level, so restoring in this order
  // rebuilds identical time priority
  book_.for_each([&](const OrderView& o) {
    w.u64(o.id);
    w.u32(o.account);
    w.u8(static_cast<uint8_t>(o.side));
    w.i64(o.price);
    w.i64(o.qty);
  });
  return w.take();
}

void Exchange::restore(std::string_view data) {
  Reader rd(data);
  KESTREL_CHECK(rd.u32() == kSnapMagic);
  applied_ = rd.u64();
  next_order_ = rd.u64();
  executions_ = rd.u64();
  stream_hash_ = rd.u64();
  sessions_.clear();
  const uint64_t ns = rd.u64();
  for (uint64_t i = 0; i < ns; ++i) {
    const uint64_t client = rd.u64();
    Session s;
    s.seq = rd.u64();
    s.last = get_result(rd);
    sessions_[client] = s;
  }
  book_.clear();
  const uint64_t no = rd.u64();
  for (uint64_t i = 0; i < no; ++i) {
    OrderView o;
    o.id = rd.u64();
    o.account = rd.u32();
    o.side = static_cast<Side>(rd.u8());
    o.price = rd.i64();
    o.qty = rd.i64();
    book_.restore_resting(o);
  }
  KESTREL_CHECK(rd.ok() && rd.done());
}

}  // namespace kestrel
