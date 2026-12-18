#include "kestrel/engine/reference_book.hpp"

#include <algorithm>

#include "kestrel/common/hash.hpp"

namespace kestrel {

bool ReferenceBook::crosses(Side taker, Price p) const {
  if (taker == Side::Buy) return !asks_.empty() && asks_.begin()->first <= p;
  return !bids_.empty() && bids_.rbegin()->first >= p;
}

void ReferenceBook::erase(OrderId id) {
  auto w = where_.find(id);
  Ladder& lad = ladder(w->second.side);
  auto lvl = lad.find(w->second.price);
  lvl->second.erase(w->second.it);
  if (lvl->second.empty()) lad.erase(lvl);
  where_.erase(w);
}

void ReferenceBook::submit(const NewOrder& o, Events& out) {
  Event base;
  base.side = o.side;
  base.order = o.id;
  base.price = o.price;
  base.qty = o.qty;

  auto reject = [&](Reject why) {
    Event e = base;
    e.type = EventType::Rejected;
    e.reject = why;
    out.push_back(e);
  };
  if (o.qty <= 0) return reject(Reject::BadQty);
  if (o.price < cfg_.min_price || o.price > cfg_.max_price) return reject(Reject::PriceOutOfBand);
  if (o.id == 0 || where_.count(o.id)) return reject(Reject::DuplicateId);
  if (o.post_only && crosses(o.side, o.price)) return reject(Reject::WouldCross);

  Event acc = base;
  acc.type = EventType::Accepted;
  out.push_back(acc);

  auto cancel_rest = [&](Qty q, CancelReason why) {
    Event e = base;
    e.type = EventType::Cancelled;
    e.reason = why;
    e.qty = q;
    out.push_back(e);
  };

  auto can_trade = [&](Price level) { return o.side == Side::Buy ? level <= o.price : level >= o.price; };
  Ladder& opp = ladder(opposite(o.side));

  if (o.tif == Tif::FOK) {
    Qty avail = 0;
    auto visit = [&](auto begin, auto end) {
      for (auto it = begin; it != end && can_trade(it->first); ++it)
        for (const auto& r : it->second)
          if (r.account != o.account) avail += r.qty;
    };
    if (o.side == Side::Buy) visit(opp.begin(), opp.end());
    else visit(opp.rbegin(), opp.rend());
    if (avail < o.qty) return cancel_rest(o.qty, CancelReason::FokUnfillable);
  }

  Qty remaining = o.qty;
  while (remaining > 0 && !opp.empty()) {
    auto lvl = o.side == Side::Buy ? opp.begin() : std::prev(opp.end());
    if (!can_trade(lvl->first)) break;
    const Price px = lvl->first;
    // copy ids first: erase() may delete the level we're walking
    std::vector<OrderId> queue;
    for (const auto& r : lvl->second) queue.push_back(r.id);
    for (OrderId mid : queue) {
      if (remaining == 0) break;
      Resting& m = *where_[mid].it;
      if (m.account == o.account) {
        Event e;
        e.type = EventType::Cancelled;
        e.side = opposite(o.side);
        e.reason = CancelReason::SelfTrade;
        e.order = m.id;
        e.price = px;
        e.qty = m.qty;
        out.push_back(e);
        erase(mid);
        continue;
      }
      const Qty f = std::min(remaining, m.qty);
      m.qty -= f;
      remaining -= f;
      Event e;
      e.type = EventType::Fill;
      e.side = o.side;
      e.order = o.id;
      e.maker = m.id;
      e.price = px;
      e.qty = f;
      e.leaves = remaining;
      e.maker_leaves = m.qty;
      out.push_back(e);
      if (m.qty == 0) erase(mid);
    }
  }
  if (remaining == 0) return;
  if (o.tif != Tif::GTC) return cancel_rest(remaining, CancelReason::IocRemainder);
  if (where_.size() >= cfg_.max_orders) return cancel_rest(remaining, CancelReason::BookFull);

  Queue& q = ladder(o.side)[o.price];
  q.push_back(Resting{o.id, o.account, remaining});
  where_[o.id] = Loc{o.side, o.price, std::prev(q.end())};
}

void ReferenceBook::cancel(OrderId id, Events& out) {
  Event e;
  e.order = id;
  auto w = where_.find(id);
  if (id == 0 || w == where_.end()) {
    e.type = EventType::Rejected;
    e.reject = Reject::UnknownOrder;
    out.push_back(e);
    return;
  }
  e.type = EventType::Cancelled;
  e.reason = CancelReason::User;
  e.side = w->second.side;
  e.price = w->second.price;
  e.qty = w->second.it->qty;
  out.push_back(e);
  erase(id);
}

void ReferenceBook::modify(OrderId id, Price new_price, Qty new_qty, Events& out) {
  Event e;
  e.order = id;
  e.price = new_price;
  e.qty = new_qty;
  auto w = where_.find(id);
  if (id == 0 || w == where_.end()) {
    e.type = EventType::Rejected;
    e.reject = Reject::UnknownOrder;
    out.push_back(e);
    return;
  }
  const Loc loc = w->second;
  e.side = loc.side;
  if (new_qty <= 0 || new_price < cfg_.min_price || new_price > cfg_.max_price) {
    e.type = EventType::Rejected;
    e.reject = new_qty <= 0 ? Reject::BadQty : Reject::PriceOutOfBand;
    out.push_back(e);
    return;
  }
  Resting& r = *loc.it;
  if (new_price == loc.price && new_qty <= r.qty) {
    r.qty = new_qty;
    e.type = EventType::Reduced;
    e.price = loc.price;
    out.push_back(e);
    return;
  }
  NewOrder repl{id, r.account, loc.side, new_price, new_qty, Tif::GTC, false};
  Event c;
  c.type = EventType::Cancelled;
  c.reason = CancelReason::Replaced;
  c.side = loc.side;
  c.order = id;
  c.price = loc.price;
  c.qty = r.qty;
  out.push_back(c);
  erase(id);
  submit(repl, out);
}

std::optional<Price> ReferenceBook::best_bid() const {
  if (bids_.empty()) return std::nullopt;
  return bids_.rbegin()->first;
}

std::optional<Price> ReferenceBook::best_ask() const {
  if (asks_.empty()) return std::nullopt;
  return asks_.begin()->first;
}

Qty ReferenceBook::volume_at(Side side, Price price) const {
  const Ladder& lad = side == Side::Buy ? bids_ : asks_;
  auto it = lad.find(price);
  if (it == lad.end()) return 0;
  Qty t = 0;
  for (const auto& r : it->second) t += r.qty;
  return t;
}

uint64_t ReferenceBook::digest() const {
  Digest d;
  d.add(static_cast<uint64_t>(where_.size()));
  for (Side side : {Side::Buy, Side::Sell}) {
    const Ladder& lad = side == Side::Buy ? bids_ : asks_;
    for (const auto& [px, q] : lad)
      for (const auto& r : q) digest_order(d, OrderView{r.id, r.account, side, px, r.qty});
  }
  return d.value();
}

}  // namespace kestrel
