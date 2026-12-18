#include "kestrel/common/rng.hpp"
#include "kestrel/engine/exchange.hpp"
#include "test.hpp"

using namespace kestrel;

namespace {

ExchangeOptions opts() {
  ExchangeOptions o;
  o.book.min_price = 1;
  o.book.max_price = 1000;
  o.book.max_orders = 1000;
  return o;
}

Command new_order(uint64_t client, uint64_t seq, AccountId acct, Side side, Price px, Qty q) {
  Command c;
  c.type = CmdType::New;
  c.client = client;
  c.seq = seq;
  c.account = acct;
  c.side = side;
  c.price = px;
  c.qty = q;
  return c;
}

}  // namespace

TEST(codec_roundtrip) {
  Command c = new_order(7, 99, 3, Side::Sell, 123, 45);
  c.tif = Tif::FOK;
  c.post_only = true;
  c.target = 0xdeadbeef;
  auto d = decode(encode(c));
  ASSERT(d.has_value());
  EXPECT(*d == c);
}

TEST(codec_rejects_garbage) {
  const std::string good = encode(new_order(1, 1, 1, Side::Buy, 10, 1));
  EXPECT(!decode("").has_value());
  EXPECT(!decode(good.substr(0, good.size() - 1)).has_value());
  EXPECT(!decode(good + "x").has_value());
  std::string bad = good;
  bad[1] = 9;  // command type
  EXPECT(!decode(bad).has_value());
}

TEST(exchange_assigns_ids_and_fills) {
  Exchange ex(opts());
  Result a = ex.apply(1, encode(new_order(1, 1, 10, Side::Sell, 100, 5)));
  Result b = ex.apply(2, encode(new_order(2, 1, 20, Side::Buy, 100, 3)));
  EXPECT_EQ(a.order, 1u);
  EXPECT_EQ(a.resting, 5);
  EXPECT_EQ(b.order, 2u);
  EXPECT_EQ(b.filled, 3);
  EXPECT_EQ(b.resting, 0);
  EXPECT_EQ(ex.book().volume_at(Side::Sell, 100), 2);
}

TEST(exchange_dedups_retries) {
  Exchange ex(opts());
  const std::string cmd = encode(new_order(1, 1, 10, Side::Sell, 100, 5));
  Result first = ex.apply(1, cmd);
  // the same request shows up again further down the log (client retried
  // after a leader change)
  Result again = ex.apply(2, cmd);
  EXPECT(again.duplicate);
  EXPECT(again.same_outcome(first));
  EXPECT_EQ(again.index, 1u);  // reports where it really executed
  EXPECT_EQ(ex.book().order_count(), 1u);
  EXPECT_EQ(ex.executions(), 1u);

  // an older seq than the latest is stale
  ex.apply(3, encode(new_order(1, 2, 10, Side::Sell, 101, 1)));
  Result stale = ex.apply(4, cmd);
  EXPECT(stale.status == Status::Stale);
  EXPECT_EQ(ex.book().order_count(), 2u);
}

TEST(exchange_without_dedup_double_executes) {
  ExchangeOptions o = opts();
  o.dedup = false;
  Exchange ex(o);
  const std::string cmd = encode(new_order(1, 1, 10, Side::Sell, 100, 5));
  ex.apply(1, cmd);
  ex.apply(2, cmd);
  EXPECT_EQ(ex.book().order_count(), 2u);  // which is exactly the bug
}

TEST(exchange_cancel_only_own_orders) {
  Exchange ex(opts());
  Result r = ex.apply(1, encode(new_order(1, 1, 10, Side::Buy, 50, 5)));
  Command cxl;
  cxl.type = CmdType::Cancel;
  cxl.client = 2;
  cxl.seq = 1;
  cxl.account = 99;  // not the owner
  cxl.target = r.order;
  Result bad = ex.apply(2, encode(cxl));
  EXPECT(bad.status == Status::Rejected && bad.reject == Reject::UnknownOrder);
  EXPECT_EQ(ex.book().order_count(), 1u);
  cxl.account = 10;
  cxl.seq = 2;
  Result ok = ex.apply(3, encode(cxl));
  EXPECT(ok.status == Status::Ok);
  EXPECT_EQ(ex.book().order_count(), 0u);
}

TEST(exchange_malformed_still_advances) {
  Exchange ex(opts());
  Result r = ex.apply(1, "not a command");
  EXPECT(r.status == Status::Malformed);
  EXPECT_EQ(ex.applied(), 1u);
}

// snapshot at a random point, restore into a fresh replica, then feed both the
// same tail: they must stay identical, queue priority included
TEST(exchange_snapshot_roundtrip) {
  Rng rng(3);
  Exchange a(opts());
  std::vector<std::string> log;
  for (int i = 0; i < 3000; ++i) {
    Command c;
    const uint64_t client = rng.below(5) + 1;
    c.client = client;
    c.seq = static_cast<uint64_t>(i + 1);
    c.account = static_cast<AccountId>(client);
    const uint64_t r = rng.below(10);
    if (r < 7) {
      c = new_order(client, c.seq, c.account, rng.chance(0.5) ? Side::Buy : Side::Sell, 500 + rng.range(-10, 10),
                    rng.range(1, 30));
    } else {
      c.type = r < 9 ? CmdType::Cancel : CmdType::Modify;
      c.target = rng.below(static_cast<uint64_t>(i) + 1) + 1;
      c.price = 500 + rng.range(-10, 10);
      c.qty = rng.range(1, 30);
    }
    log.push_back(encode(c));
    // some retries mixed in
    if (rng.chance(0.05)) log.push_back(log.back());
  }

  const size_t cut = 1700;
  for (size_t i = 0; i < cut; ++i) a.apply(i + 1, log[i]);
  const std::string snap = a.snapshot();
  Exchange b(opts());
  b.restore(snap);
  EXPECT_EQ(b.digest(), a.digest());
  EXPECT_EQ(b.applied(), a.applied());
  for (size_t i = cut; i < log.size(); ++i) {
    Result ra = a.apply(i + 1, log[i]);
    Result rb = b.apply(i + 1, log[i]);
    if (!ra.same_outcome(rb)) {
      EXPECT(ra.same_outcome(rb));
      break;
    }
  }
  EXPECT_EQ(b.digest(), a.digest());
}
