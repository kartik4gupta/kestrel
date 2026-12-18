#include "kestrel/common/rng.hpp"
#include "kestrel/net/wire.hpp"
#include "kestrel/raft/codec.hpp"
#include "test.hpp"

using namespace kestrel;
using namespace kestrel::raft;

TEST(raft_codec_roundtrip) {
  Rng rng(4);
  for (int i = 0; i < 500; ++i) {
    Message m;
    m.type = static_cast<MsgType>(rng.below(7));
    m.from = static_cast<NodeId>(rng.below(9) + 1);
    m.to = static_cast<NodeId>(rng.below(9) + 1);
    m.term = rng.next();
    m.log_index = rng.next();
    m.log_term = rng.next();
    m.reject = rng.chance(0.5);
    m.commit = rng.next();
    m.index = rng.next();
    m.hint_index = rng.next();
    m.hint_term = rng.next();
    for (uint64_t k = rng.below(5); k > 0; --k) {
      Entry e;
      e.term = rng.next();
      e.index = rng.next();
      e.kind = rng.chance(0.2) ? EntryKind::Noop : EntryKind::Normal;
      e.data = std::string(rng.below(100), static_cast<char>(rng.below(256)));
      m.entries.push_back(e);
    }
    if (m.type == MsgType::InstallSnapshot || rng.chance(0.1)) {
      auto s = std::make_shared<Snapshot>();
      s->index = rng.next();
      s->term = rng.next();
      s->data = std::string(rng.below(1000), 'x');
      m.snapshot = s;
    }
    auto d = decode_message(encode_message(m));
    ASSERT(d.has_value());
    EXPECT(d->type == m.type && d->from == m.from && d->to == m.to && d->term == m.term);
    EXPECT(d->log_index == m.log_index && d->log_term == m.log_term && d->reject == m.reject);
    EXPECT(d->commit == m.commit && d->index == m.index && d->hint_index == m.hint_index && d->hint_term == m.hint_term);
    EXPECT(d->entries == m.entries);
    EXPECT_EQ(d->snapshot != nullptr, m.snapshot != nullptr);
    if (m.snapshot) EXPECT(d->snapshot->data == m.snapshot->data && d->snapshot->index == m.snapshot->index);
  }
}

// truncations and random bytes must be rejected, never crash or over-allocate
TEST(raft_codec_rejects_garbage) {
  Message m;
  m.type = MsgType::Append;
  m.entries.resize(3);
  m.entries[1].data = "hello";
  const std::string good = encode_message(m);
  for (size_t cut = 0; cut < good.size(); ++cut) EXPECT(!decode_message(good.substr(0, cut)).has_value());
  EXPECT(!decode_message(good + "z").has_value());
  Rng rng(8);
  for (int i = 0; i < 2000; ++i) {
    std::string junk(rng.below(200), '\0');
    for (char& c : junk) c = static_cast<char>(rng.below(256));
    (void)decode_message(junk);
  }
}

TEST(wire_frames_and_replies) {
  std::string buf = net::frame(net::Kind::Request, "abc") + net::frame(net::Kind::Status, "");
  std::string partial = net::frame(net::Kind::Raft, "0123456789");
  buf += partial.substr(0, 7);
  bool bad = false;
  auto fs = net::take_frames(buf, bad);
  EXPECT(!bad);
  ASSERT(fs.size() == 2);
  EXPECT(fs[0].kind == net::Kind::Request && fs[0].payload == "abc");
  EXPECT(fs[1].kind == net::Kind::Status && fs[1].payload.empty());
  EXPECT_EQ(buf.size(), 7u);  // the incomplete frame stays buffered
  buf += partial.substr(7);
  fs = net::take_frames(buf, bad);
  ASSERT(fs.size() == 1);
  EXPECT(fs[0].payload == "0123456789");

  std::string evil = "\xff\xff\xff\xff\x01";
  net::take_frames(evil, bad);
  EXPECT(bad);

  net::Reply r;
  r.client = 7;
  r.seq = 9;
  r.not_leader = true;
  r.leader_hint = 3;
  r.result.index = 42;
  r.result.filled = 5;
  r.result.duplicate = true;
  auto d = net::decode_reply(net::encode_reply(r));
  ASSERT(d.has_value());
  EXPECT(d->client == 7 && d->seq == 9 && d->not_leader && d->leader_hint == 3);
  EXPECT(d->result.index == 42 && d->result.filled == 5 && d->result.duplicate);

  auto cl = net::parse_cluster("1=127.0.0.1:7001,2=10.0.0.2:7002");
  ASSERT(cl.has_value() && cl->size() == 2);
  EXPECT((*cl)[1].id == 2 && (*cl)[1].host == "10.0.0.2" && (*cl)[1].port == 7002);
  EXPECT(!net::parse_cluster("nonsense").has_value());
  EXPECT(!net::parse_cluster("1=127.0.0.1:port").has_value());
}
