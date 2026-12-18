#include "kestrel/engine/order_book.hpp"

#include <algorithm>

#include "kestrel/common/check.hpp"
#include "kestrel/common/hash.hpp"

namespace kestrel {

namespace {
constexpr size_t kNone = LevelBitmap::npos;
inline int s(Side side) { return static_cast<int>(side); }
}  // namespace

OrderBook::OrderBook(const BookConfig& cfg)
    : cfg_(cfg),
      bits_{LevelBitmap(static_cast<size_t>(cfg.max_price - cfg.min_price + 1)),
            LevelBitmap(static_cast<size_t>(cfg.max_price - cfg.min_price + 1))},
      ids_(std::min<uint32_t>(cfg.max_orders, 1024)) {
  KESTREL_CHECK(cfg.max_price >= cfg.min_price);
  KESTREL_CHECK(cfg.max_orders > 0 && cfg.max_orders < kNil);
  const size_t n = static_cast<size_t>(cfg.max_price - cfg.min_price + 1);
  levels_[0].assign(n, Level{});
  levels_[1].assign(n, Level{});
  pool_.resize(cfg.max_orders);
  clear();
}

void OrderBook::clear() {
  // rebuild the free list front to back so slot reuse is deterministic
  for (uint32_t i = 0; i < pool_.size(); ++i) pool_[i].next = i + 1 < pool_.size() ? i + 1 : kNil;
  free_head_ = pool_.empty() ? kNil : 0;
  live_ = 0;
  for (int side = 0; side < 2; ++side) {
    for (size_t i = bits_[side].next(0); i != kNone; i = bits_[side].next(i + 1)) {
      levels_[side][i] = Level{};
      bits_[side].clear(i);
    }
    best_[side] = kNone;
  }
  ids_.clear();
}

uint32_t OrderBook::alloc() {
  const uint32_t h = free_head_;
  KESTREL_DCHECK(h != kNil);
  free_head_ = pool_[h].next;
  ++live_;
  return h;
}

bool OrderBook::crosses(Side taker, size_t pidx) const {
  if (taker == Side::Buy) {
    const size_t a = best_[s(Side::Sell)];
    return a != kNone && a <= pidx;
  }
  const size_t b = best_[s(Side::Buy)];
  return b != kNone && b >= pidx;
}

// liquidity a FOK order could actually take. orders from the same account don't
// count: self-trade prevention would cancel them instead of filling.
Qty OrderBook::fillable(const NewOrder& o, size_t pidx) const {
  const int opp = s(opposite(o.side));
  Qty avail = 0;
  size_t i = best_[opp];
  while (i != kNone && avail < o.qty) {
    if (o.side == Side::Buy ? i > pidx : i < pidx) break;
    for (uint32_t h = levels_[opp][i].head; h != kNil && avail < o.qty; h = pool_[h].next) {
      if (pool_[h].account != o.account) avail += pool_[h].qty;
    }
    i = o.side == Side::Buy ? bits_[opp].next(i + 1) : (i == 0 ? kNone : bits_[opp].prev(i - 1));
  }
  return avail;
}

void OrderBook::submit(const NewOrder& o, Events& out) {
  auto reject = [&](Reject why) {
    Event e;
    e.type = EventType::Rejected;
    e.side = o.side;
    e.reject = why;
    e.order = o.id;
    e.price = o.price;
    e.qty = o.qty;
    out.push_back(e);
  };

  if (o.qty <= 0) return reject(Reject::BadQty);
  if (!in_band(o.price)) return reject(Reject::PriceOutOfBand);
  if (o.id == 0 || ids_.find(o.id) != IdMap::kMissing) return reject(Reject::DuplicateId);
  const size_t pidx = idx(o.price);
  if (o.post_only && crosses(o.side, pidx)) return reject(Reject::WouldCross);

  {
    Event e;
    e.type = EventType::Accepted;
    e.side = o.side;
    e.order = o.id;
    e.price = o.price;
    e.qty = o.qty;
    out.push_back(e);
  }

  auto cancel_rest = [&](Qty q, CancelReason why) {
    Event e;
    e.type = EventType::Cancelled;
    e.side = o.side;
    e.reason = why;
    e.order = o.id;
    e.price = o.price;
    e.qty = q;
    out.push_back(e);
  };

  if (o.tif == Tif::FOK && fillable(o, pidx) < o.qty) {
    return cancel_rest(o.qty, CancelReason::FokUnfillable);
  }

  Qty remaining = o.qty;
  match(o, pidx, remaining, out);
  if (remaining == 0) return;

  if (o.tif != Tif::GTC) return cancel_rest(remaining, CancelReason::IocRemainder);
  if (free_head_ == kNil) return cancel_rest(remaining, CancelReason::BookFull);
  rest(o.id, o.account, o.side, o.price, remaining);
}

void OrderBook::match(const NewOrder& o, size_t pidx, Qty& remaining, Events& out) {
  const Side maker_side = opposite(o.side);
  const int opp = s(maker_side);
  while (remaining > 0) {
    const size_t lvl = best_[opp];
    if (lvl == kNone) break;
    if (o.side == Side::Buy ? lvl > pidx : lvl < pidx) break;

    uint32_t h = levels_[opp][lvl].head;
    while (h != kNil && remaining > 0) {
      Order& m = pool_[h];
      const uint32_t nxt = m.next;
      if (m.account == o.account) {
        Event e;
        e.type = EventType::Cancelled;
        e.side = maker_side;
        e.reason = CancelReason::SelfTrade;
        e.order = m.id;
        e.price = m.price;
        e.qty = m.qty;
        out.push_back(e);
        remove(h);
        h = nxt;
        continue;
      }
      const Qty f = std::min(remaining, m.qty);
      m.qty -= f;
      levels_[opp][lvl].total -= f;
      remaining -= f;

      Event e;
      e.type = EventType::Fill;
      e.side = o.side;
      e.order = o.id;
      e.maker = m.id;
      e.price = m.price;
      e.qty = f;
      e.leaves = remaining;
      e.maker_leaves = m.qty;
      out.push_back(e);

      if (m.qty == 0) remove(h);
      h = nxt;
    }
  }
}

void OrderBook::rest(OrderId id, AccountId account, Side side, Price price, Qty qty) {
  const uint32_t h = alloc();
  const size_t i = idx(price);
  Level& L = levels_[s(side)][i];
  Order& r = pool_[h];
  r.id = id;
  r.qty = qty;
  r.price = price;
  r.account = account;
  r.side = side;
  r.next = kNil;
  r.prev = L.tail;
  if (L.tail != kNil) {
    pool_[L.tail].next = h;
  } else {
    L.head = h;
  }
  L.tail = h;
  L.total += qty;
  if (++L.count == 1) {
    bits_[s(side)].set(i);
    size_t& best = best_[s(side)];
    if (best == kNone || (side == Side::Buy ? i > best : i < best)) best = i;
  }
  const bool fresh = ids_.insert(id, h);
  KESTREL_CHECK(fresh);
}

void OrderBook::remove(uint32_t h) {
  Order& r = pool_[h];
  const int sd = s(r.side);
  const size_t i = idx(r.price);
  Level& L = levels_[sd][i];

  if (r.prev != kNil) pool_[r.prev].next = r.next; else L.head = r.next;
  if (r.next != kNil) pool_[r.next].prev = r.prev; else L.tail = r.prev;
  L.total -= r.qty;

  if (--L.count == 0) {
    KESTREL_DCHECK(L.total == 0);
    bits_[sd].clear(i);
    if (best_[sd] == i) {
      if (r.side == Side::Buy) {
        best_[sd] = i == 0 ? kNone : bits_[sd].prev(i - 1);
      } else {
        best_[sd] = bits_[sd].next(i + 1);
      }
    }
  }

  ids_.erase(r.id);
  r.next = free_head_;
  free_head_ = h;
  --live_;
}

void OrderBook::cancel(OrderId id, Events& out) {
  const uint32_t h = id ? ids_.find(id) : IdMap::kMissing;
  Event e;
  e.order = id;
  if (h == IdMap::kMissing) {
    e.type = EventType::Rejected;
    e.reject = Reject::UnknownOrder;
    out.push_back(e);
    return;
  }
  const Order& r = pool_[h];
  e.type = EventType::Cancelled;
  e.reason = CancelReason::User;
  e.side = r.side;
  e.price = r.price;
  e.qty = r.qty;
  out.push_back(e);
  remove(h);
}

void OrderBook::modify(OrderId id, Price new_price, Qty new_qty, Events& out) {
  const uint32_t h = id ? ids_.find(id) : IdMap::kMissing;
  auto reject = [&](Reject why, Side side) {
    Event e;
    e.type = EventType::Rejected;
    e.side = side;
    e.reject = why;
    e.order = id;
    e.price = new_price;
    e.qty = new_qty;
    out.push_back(e);
  };
  if (h == IdMap::kMissing) return reject(Reject::UnknownOrder, Side::Buy);
  Order& r = pool_[h];
  if (new_qty <= 0) return reject(Reject::BadQty, r.side);
  if (!in_band(new_price)) return reject(Reject::PriceOutOfBand, r.side);

  if (new_price == r.price && new_qty <= r.qty) {
    levels_[s(r.side)][idx(r.price)].total -= r.qty - new_qty;
    r.qty = new_qty;
    Event e;
    e.type = EventType::Reduced;
    e.side = r.side;
    e.order = id;
    e.price = r.price;
    e.qty = new_qty;
    out.push_back(e);
    return;
  }

  NewOrder replacement;
  replacement.id = id;
  replacement.account = r.account;
  replacement.side = r.side;
  replacement.price = new_price;
  replacement.qty = new_qty;

  Event e;
  e.type = EventType::Cancelled;
  e.reason = CancelReason::Replaced;
  e.side = r.side;
  e.order = id;
  e.price = r.price;
  e.qty = r.qty;
  out.push_back(e);
  remove(h);
  submit(replacement, out);
}

std::optional<Price> OrderBook::best_bid() const {
  const size_t b = best_[s(Side::Buy)];
  if (b == kNone) return std::nullopt;
  return cfg_.min_price + static_cast<Price>(b);
}

std::optional<Price> OrderBook::best_ask() const {
  const size_t a = best_[s(Side::Sell)];
  if (a == kNone) return std::nullopt;
  return cfg_.min_price + static_cast<Price>(a);
}

Qty OrderBook::volume_at(Side side, Price price) const {
  if (!in_band(price)) return 0;
  return levels_[s(side)][idx(price)].total;
}

uint32_t OrderBook::orders_at(Side side, Price price) const {
  if (!in_band(price)) return 0;
  return levels_[s(side)][idx(price)].count;
}

std::optional<OrderView> OrderBook::find(OrderId id) const {
  const uint32_t h = id ? ids_.find(id) : IdMap::kMissing;
  if (h == IdMap::kMissing) return std::nullopt;
  const Order& r = pool_[h];
  return OrderView{r.id, r.account, r.side, r.price, r.qty};
}

void OrderBook::for_each(const std::function<void(const OrderView&)>& fn) const {
  for (int side = 0; side < 2; ++side) {
    for (size_t i = bits_[side].next(0); i != kNone; i = bits_[side].next(i + 1)) {
      for (uint32_t h = levels_[side][i].head; h != kNil; h = pool_[h].next) {
        const Order& r = pool_[h];
        fn(OrderView{r.id, r.account, r.side, r.price, r.qty});
      }
    }
  }
}

void OrderBook::restore_resting(const OrderView& o) {
  KESTREL_CHECK(in_band(o.price) && o.qty > 0 && o.id != 0);
  KESTREL_CHECK(free_head_ != kNil);
  rest(o.id, o.account, o.side, o.price, o.qty);
}

uint64_t OrderBook::digest() const {
  Digest d;
  d.add(static_cast<uint64_t>(live_));
  for_each([&](const OrderView& o) { digest_order(d, o); });
  return d.value();
}

}  // namespace kestrel
