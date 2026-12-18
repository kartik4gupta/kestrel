#pragma once

#include <algorithm>
#include <cmath>
#include <unordered_map>
#include <vector>

#include "kestrel/common/rng.hpp"
#include "kestrel/engine/order_book.hpp"
#include "kestrel/engine/types.hpp"

namespace kestrel {

enum class OpKind : uint8_t { New, Cancel, Modify };

struct Op {
  OpKind kind;
  NewOrder order;  // New
  OrderId id;      // Cancel / Modify
  Price price;     // Modify
  Qty qty;         // Modify
};

// Synthetic order flow that looks roughly like a liquid book: the mid follows a
// random walk, most new orders land a few ticks from the touch (distance is
// geometric), a minority are marketable, sizes are log-uniform, and a large
// share of traffic is cancels -- real venues see far more cancels than fills.
struct FlowParams {
  double p_new = 0.50;
  double p_cancel = 0.42;  // remainder is modify
  double p_marketable = 0.08;
  double depth_decay = 0.25;  // geometric parameter for distance from the touch
  Qty max_qty = 200;
  uint32_t accounts = 64;
  Price tick_vol = 1;  // mid step per op
  // the book is steered towards roughly this many resting orders: below it,
  // cancels are sometimes swapped for new orders
  size_t target_live = 5000;

  // thin book, everything happens within a few ticks of the touch
  static FlowParams touch() {
    FlowParams p;
    p.target_live = 2000;
    p.depth_decay = 0.25;
    return p;
  }
  // deep book spread over a wide range of levels
  static FlowParams deep() {
    FlowParams p;
    p.target_live = 200000;
    p.depth_decay = 0.02;
    return p;
  }
};

class FlowGenerator {
 public:
  FlowGenerator(uint64_t seed, const BookConfig& cfg, FlowParams p = {})
      : rng_(seed), p_(p), cfg_(cfg), mid_(cfg.min_price + (cfg.max_price - cfg.min_price) / 2) {}

  // Generates `n` ops. It runs them through a scratch OrderBook as it goes so
  // cancels and modifies mostly target orders that are actually live.
  std::vector<Op> generate(size_t n) {
    std::vector<Op> ops;
    ops.reserve(n);
    OrderBook book(cfg_);
    Events ev;
    live_.clear();
    pos_.clear();
    for (size_t i = 0; i < n; ++i) {
      ev.clear();
      Op op = next_op();
      switch (op.kind) {
        case OpKind::New: book.submit(op.order, ev); break;
        case OpKind::Cancel: book.cancel(op.id, ev); break;
        case OpKind::Modify: book.modify(op.id, op.price, op.qty, ev); break;
      }
      track(ev, book);
      ops.push_back(op);
    }
    return ops;
  }

 private:
  Op next_op() {
    if (rng_.chance(0.3)) mid_ += rng_.range(-p_.tick_vol, p_.tick_vol);
    mid_ = std::clamp<Price>(mid_, cfg_.min_price + 200, cfg_.max_price - 200);

    Op op{};
    double u = rng_.unit();
    if (u >= p_.p_new && live_.size() < p_.target_live &&
        rng_.chance(1.0 - static_cast<double>(live_.size()) / static_cast<double>(p_.target_live))) {
      u = 0;  // book is thinner than we want: make this a new order
    }
    if (u < p_.p_new || live_.empty()) {
      op.kind = OpKind::New;
      NewOrder& o = op.order;
      o.id = next_id_++;
      o.account = static_cast<AccountId>(rng_.below(p_.accounts)) + 1;
      o.side = rng_.chance(0.5) ? Side::Buy : Side::Sell;
      const bool marketable = rng_.chance(p_.p_marketable);
      Price dist = geometric();
      if (marketable) {
        // cross the spread by a few ticks
        o.price = o.side == Side::Buy ? mid_ + 1 + dist : mid_ - 1 - dist;
        o.tif = rng_.chance(0.5) ? Tif::IOC : Tif::GTC;
      } else {
        o.price = o.side == Side::Buy ? mid_ - 1 - dist : mid_ + 1 + dist;
        o.post_only = rng_.chance(0.2);
      }
      o.qty = log_uniform_qty();
    } else if (u < p_.p_new + p_.p_cancel) {
      op.kind = OpKind::Cancel;
      op.id = live_[rng_.below(live_.size())];
    } else {
      op.kind = OpKind::Modify;
      op.id = live_[rng_.below(live_.size())];
      op.qty = log_uniform_qty();
    }
    if (op.kind == OpKind::Modify) {
      // half the modifies are size-downs at the same price
      op.price = last_price_of(op.id);
      if (rng_.chance(0.5)) op.price += rng_.range(-2, 2);
      op.price = std::clamp(op.price, cfg_.min_price, cfg_.max_price);
    }
    return op;
  }

  Price last_price_of(OrderId id) const {
    auto it = price_.find(id);
    return it != price_.end() ? it->second : mid_;
  }

  // keep live_ exactly in sync with the book so cancels/modifies always hit
  // something real (cancel-of-unknown is rare in real traffic)
  void track(const Events& ev, const OrderBook& book) {
    (void)book;
    for (const Event& e : ev) {
      switch (e.type) {
        case EventType::Accepted:
          add_live(e.order);
          set_price(e.order, e.price);
          break;
        case EventType::Fill:
          if (e.maker_leaves == 0) drop_live(e.maker);
          if (e.leaves == 0) drop_live(e.order);
          break;
        case EventType::Cancelled:
          drop_live(e.order);
          break;
        default:
          break;
      }
    }
  }

  void add_live(OrderId id) {
    pos_[id] = live_.size();
    live_.push_back(id);
  }

  void drop_live(OrderId id) {
    auto it = pos_.find(id);
    if (it == pos_.end()) return;
    const size_t at = it->second;
    pos_.erase(it);
    if (at + 1 != live_.size()) {
      live_[at] = live_.back();
      pos_[live_[at]] = at;
    }
    live_.pop_back();
  }

  void set_price(OrderId id, Price px) { price_[id] = px; }

  Price geometric() {
    // P(d) ~ (1-p)^d p
    const double u = std::max(rng_.unit(), 1e-12);
    return static_cast<Price>(std::floor(std::log(u) / std::log(1.0 - p_.depth_decay)));
  }

  Qty log_uniform_qty() {
    const double lo = 0.0, hi = std::log(static_cast<double>(p_.max_qty));
    return std::max<Qty>(1, static_cast<Qty>(std::exp(lo + (hi - lo) * rng_.unit())));
  }

  Rng rng_;
  FlowParams p_;
  BookConfig cfg_;
  Price mid_;
  OrderId next_id_ = 1;
  std::vector<OrderId> live_;
  std::unordered_map<OrderId, size_t> pos_;
  std::unordered_map<OrderId, Price> price_;
};

}  // namespace kestrel
