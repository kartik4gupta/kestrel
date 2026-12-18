#include "kestrel/engine/order_book.hpp"
#include "print.hpp"
#include "test.hpp"

using namespace kestrel;

namespace {

BookConfig small() {
  BookConfig c;
  c.min_price = 1;
  c.max_price = 1000;
  c.max_orders = 64;
  return c;
}

NewOrder lim(OrderId id, Side s, Price px, Qty q, AccountId acct = 1, Tif tif = Tif::GTC) {
  NewOrder o;
  o.id = id;
  o.account = acct;
  o.side = s;
  o.price = px;
  o.qty = q;
  o.tif = tif;
  return o;
}

std::vector<Event> fills(const Events& ev) {
  std::vector<Event> f;
  for (auto& e : ev)
    if (e.type == EventType::Fill) f.push_back(e);
  return f;
}

}  // namespace

TEST(book_rest_and_touch) {
  OrderBook b(small());
  Events ev;
  b.submit(lim(1, Side::Buy, 99, 10), ev);
  b.submit(lim(2, Side::Buy, 98, 5), ev);
  b.submit(lim(3, Side::Sell, 101, 7), ev);
  EXPECT_EQ(b.best_bid(), std::optional<long>(99));
  EXPECT_EQ(b.best_ask(), std::optional<long>(101));
  EXPECT_EQ(b.order_count(), 3u);
  EXPECT_EQ(b.volume_at(Side::Buy, 98), 5);
  EXPECT_EQ(ev.size(), 3u);  // three acks, nothing traded
}

TEST(book_price_time_priority) {
  OrderBook b(small());
  Events ev;
  b.submit(lim(1, Side::Sell, 100, 5, 1), ev);
  b.submit(lim(2, Side::Sell, 100, 5, 2), ev);
  b.submit(lim(3, Side::Sell, 99, 5, 3), ev);
  ev.clear();
  b.submit(lim(4, Side::Buy, 100, 12, 9), ev);
  auto f = fills(ev);
  ASSERT(f.size() == 3);
  // better price first, then FIFO at 100
  EXPECT_EQ(f[0].maker, 3u);
  EXPECT_EQ(f[0].price, 99);
  EXPECT_EQ(f[1].maker, 1u);
  EXPECT_EQ(f[2].maker, 2u);
  EXPECT_EQ(f[2].qty, 2);
  EXPECT_EQ(f[2].leaves, 0);
  EXPECT_EQ(f[2].maker_leaves, 3);
  EXPECT_EQ(b.volume_at(Side::Sell, 100), 3);
  EXPECT_EQ(b.best_bid(), std::optional<long>());
}

TEST(book_sweep_then_rest) {
  OrderBook b(small());
  Events ev;
  b.submit(lim(1, Side::Sell, 100, 5, 1), ev);
  b.submit(lim(2, Side::Sell, 102, 5, 1), ev);
  ev.clear();
  b.submit(lim(3, Side::Buy, 101, 8, 2), ev);
  EXPECT_EQ(fills(ev).size(), 1u);
  EXPECT_EQ(b.best_bid(), std::optional<long>(101));
  EXPECT_EQ(b.volume_at(Side::Buy, 101), 3);
  EXPECT_EQ(b.best_ask(), std::optional<long>(102));
}

TEST(book_ioc_remainder_cancelled) {
  OrderBook b(small());
  Events ev;
  b.submit(lim(1, Side::Sell, 100, 5, 1), ev);
  ev.clear();
  b.submit(lim(2, Side::Buy, 100, 8, 2, Tif::IOC), ev);
  ASSERT(ev.size() == 3);
  EXPECT(ev.back().type == EventType::Cancelled);
  EXPECT(ev.back().reason == CancelReason::IocRemainder);
  EXPECT_EQ(ev.back().qty, 3);
  EXPECT_EQ(b.order_count(), 0u);
}

TEST(book_fok) {
  OrderBook b(small());
  Events ev;
  b.submit(lim(1, Side::Sell, 100, 5, 1), ev);
  b.submit(lim(2, Side::Sell, 101, 5, 7), ev);  // same account as the FOK below
  ev.clear();
  // 10 shown but 5 of it is our own, so this can't fill
  b.submit(lim(3, Side::Buy, 101, 10, 7, Tif::FOK), ev);
  ASSERT(ev.size() == 2);
  EXPECT(ev[1].reason == CancelReason::FokUnfillable);
  EXPECT_EQ(b.order_count(), 2u);  // untouched, STP didn't fire either
  ev.clear();
  b.submit(lim(4, Side::Buy, 100, 5, 8, Tif::FOK), ev);
  EXPECT_EQ(fills(ev).size(), 1u);
  EXPECT_EQ(b.order_count(), 1u);
}

TEST(book_post_only) {
  OrderBook b(small());
  Events ev;
  b.submit(lim(1, Side::Sell, 100, 5), ev);
  NewOrder po = lim(2, Side::Buy, 100, 5, 2);
  po.post_only = true;
  ev.clear();
  b.submit(po, ev);
  ASSERT(ev.size() == 1);
  EXPECT(ev[0].reject == Reject::WouldCross);
  po.price = 99;
  ev.clear();
  b.submit(po, ev);
  EXPECT(ev[0].type == EventType::Accepted);
  EXPECT_EQ(b.best_bid(), std::optional<long>(99));
}

TEST(book_self_trade_prevention) {
  OrderBook b(small());
  Events ev;
  b.submit(lim(1, Side::Sell, 100, 5, 42), ev);
  b.submit(lim(2, Side::Sell, 100, 5, 1), ev);
  ev.clear();
  b.submit(lim(3, Side::Buy, 100, 5, 42), ev);
  ASSERT(ev.size() == 3);
  EXPECT(ev[1].type == EventType::Cancelled && ev[1].reason == CancelReason::SelfTrade && ev[1].order == 1);
  EXPECT(ev[2].type == EventType::Fill && ev[2].maker == 2);
  EXPECT_EQ(b.order_count(), 0u);
}

TEST(book_modify_priority) {
  OrderBook b(small());
  Events ev;
  b.submit(lim(1, Side::Buy, 100, 10, 1), ev);
  b.submit(lim(2, Side::Buy, 100, 10, 2), ev);
  // shrinking keeps place in line
  b.modify(1, 100, 4, ev);
  EXPECT(ev.back().type == EventType::Reduced);
  ev.clear();
  b.submit(lim(3, Side::Sell, 100, 4, 3), ev);
  EXPECT_EQ(fills(ev)[0].maker, 1u);
  EXPECT(!b.find(1).has_value());

  // growing sends you to the back
  b.submit(lim(4, Side::Buy, 100, 10, 4), ev);
  b.modify(2, 100, 20, ev);
  ev.clear();
  b.submit(lim(5, Side::Sell, 100, 1, 3), ev);
  EXPECT_EQ(fills(ev)[0].maker, 4u);
}

TEST(book_modify_can_trade) {
  OrderBook b(small());
  Events ev;
  b.submit(lim(1, Side::Buy, 90, 10, 1), ev);
  b.submit(lim(2, Side::Sell, 95, 3, 2), ev);
  ev.clear();
  b.modify(1, 95, 10, ev);
  // cxl(replaced), ack, fill
  ASSERT(ev.size() == 3);
  EXPECT(ev[0].reason == CancelReason::Replaced);
  EXPECT(ev[2].type == EventType::Fill);
  EXPECT_EQ(b.find(1)->qty, 7);
  EXPECT_EQ(b.find(1)->price, 95);
}

TEST(book_rejects) {
  OrderBook b(small());
  Events ev;
  b.submit(lim(1, Side::Buy, 0, 1), ev);
  b.submit(lim(2, Side::Buy, 1001, 1), ev);
  b.submit(lim(3, Side::Buy, 10, 0), ev);
  b.submit(lim(4, Side::Buy, 10, 1), ev);
  b.submit(lim(4, Side::Buy, 10, 1), ev);
  b.cancel(77, ev);
  b.modify(77, 10, 1, ev);
  b.modify(4, 10, -1, ev);
  ASSERT(ev.size() == 8);
  EXPECT(ev[0].reject == Reject::PriceOutOfBand);
  EXPECT(ev[1].reject == Reject::PriceOutOfBand);
  EXPECT(ev[2].reject == Reject::BadQty);
  EXPECT(ev[3].type == EventType::Accepted);
  EXPECT(ev[4].reject == Reject::DuplicateId);
  EXPECT(ev[5].reject == Reject::UnknownOrder);
  EXPECT(ev[6].reject == Reject::UnknownOrder);
  EXPECT(ev[7].reject == Reject::BadQty);
}

TEST(book_full) {
  BookConfig c = small();
  c.max_orders = 3;
  OrderBook b(c);
  Events ev;
  for (OrderId i = 1; i <= 4; ++i) b.submit(lim(i, Side::Buy, 10 + static_cast<Price>(i), 1), ev);
  EXPECT_EQ(b.order_count(), 3u);
  EXPECT(ev.back().reason == CancelReason::BookFull);
  // freeing a slot makes room again
  b.cancel(1, ev);
  b.submit(lim(5, Side::Buy, 10, 1), ev);
  EXPECT_EQ(b.order_count(), 3u);
  EXPECT(ev.back().type == EventType::Accepted);
}

TEST(book_best_moves_after_level_empties) {
  OrderBook b(small());
  Events ev;
  b.submit(lim(1, Side::Buy, 500, 1), ev);
  b.submit(lim(2, Side::Buy, 3, 1), ev);
  b.submit(lim(3, Side::Sell, 900, 1), ev);
  b.submit(lim(4, Side::Sell, 999, 1), ev);
  b.cancel(1, ev);
  EXPECT_EQ(b.best_bid(), std::optional<long>(3));
  b.cancel(2, ev);
  EXPECT_EQ(b.best_bid(), std::optional<long>());
  b.cancel(3, ev);
  EXPECT_EQ(b.best_ask(), std::optional<long>(999));
}
