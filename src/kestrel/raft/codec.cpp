#include "kestrel/raft/codec.hpp"

#include <memory>

namespace kestrel::raft {

namespace {

class W {
 public:
  void u8(uint8_t v) { s.push_back(static_cast<char>(v)); }
  void u32(uint32_t v) {
    for (int i = 0; i < 4; ++i) u8(static_cast<uint8_t>(v >> (8 * i)));
  }
  void u64(uint64_t v) {
    for (int i = 0; i < 8; ++i) u8(static_cast<uint8_t>(v >> (8 * i)));
  }
  void bytes(const std::string& b) {
    u32(static_cast<uint32_t>(b.size()));
    s += b;
  }
  std::string s;
};

class R {
 public:
  explicit R(std::string_view s) : s_(s) {}
  bool ok() const { return ok_; }
  bool done() const { return p_ == s_.size(); }
  uint8_t u8() {
    if (p_ >= s_.size()) {
      ok_ = false;
      return 0;
    }
    return static_cast<uint8_t>(s_[p_++]);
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
  std::string bytes() {
    const uint32_t n = u32();
    if (!ok_ || s_.size() - p_ < n) {
      ok_ = false;
      return {};
    }
    std::string b(s_.substr(p_, n));
    p_ += n;
    return b;
  }

 private:
  std::string_view s_;
  size_t p_ = 0;
  bool ok_ = true;
};

}  // namespace

std::string encode_message(const Message& m) {
  W w;
  w.u8(static_cast<uint8_t>(m.type));
  w.u32(m.from);
  w.u32(m.to);
  w.u64(m.term);
  w.u64(m.log_index);
  w.u64(m.log_term);
  w.u8(m.reject ? 1 : 0);
  w.u64(m.commit);
  w.u64(m.index);
  w.u64(m.hint_index);
  w.u64(m.hint_term);
  w.u32(static_cast<uint32_t>(m.entries.size()));
  for (const Entry& e : m.entries) {
    w.u64(e.term);
    w.u64(e.index);
    w.u8(static_cast<uint8_t>(e.kind));
    w.bytes(e.data);
  }
  w.u8(m.snapshot ? 1 : 0);
  if (m.snapshot) {
    w.u64(m.snapshot->index);
    w.u64(m.snapshot->term);
    w.bytes(m.snapshot->data);
  }
  return std::move(w.s);
}

std::optional<Message> decode_message(std::string_view bytes) {
  R r(bytes);
  Message m;
  const uint8_t type = r.u8();
  if (type > static_cast<uint8_t>(MsgType::InstallSnapshot)) return std::nullopt;
  m.type = static_cast<MsgType>(type);
  m.from = r.u32();
  m.to = r.u32();
  m.term = r.u64();
  m.log_index = r.u64();
  m.log_term = r.u64();
  m.reject = r.u8() != 0;
  m.commit = r.u64();
  m.index = r.u64();
  m.hint_index = r.u64();
  m.hint_term = r.u64();
  const uint32_t n = r.u32();
  if (!r.ok() || n > bytes.size()) return std::nullopt;  // a count larger than the buffer is garbage
  m.entries.reserve(n);
  for (uint32_t i = 0; i < n && r.ok(); ++i) {
    Entry e;
    e.term = r.u64();
    e.index = r.u64();
    const uint8_t kind = r.u8();
    if (kind > 1) return std::nullopt;
    e.kind = static_cast<EntryKind>(kind);
    e.data = r.bytes();
    m.entries.push_back(std::move(e));
  }
  if (r.u8()) {
    auto s = std::make_shared<Snapshot>();
    s->index = r.u64();
    s->term = r.u64();
    s->data = r.bytes();
    m.snapshot = std::move(s);
  }
  if (!r.ok() || !r.done()) return std::nullopt;
  if (m.type == MsgType::InstallSnapshot && !m.snapshot) return std::nullopt;
  return m;
}

}  // namespace kestrel::raft
