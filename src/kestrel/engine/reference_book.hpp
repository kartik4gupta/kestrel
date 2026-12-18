#pragma once

#include <list>
#include <map>
#include <optional>
#include <unordered_map>

#include "kestrel/engine/order_book.hpp"
#include "kestrel/engine/types.hpp"

namespace kestrel {

// The obvious implementation: std::map of price -> std::list of orders. It is
// slow and allocates constantly, but it's short enough to check by eye, so it
// serves two purposes: the oracle for differential fuzzing of OrderBook, and
// the baseline in the benchmark.
//
// Semantics (including event order) must match OrderBook exactly.
class ReferenceBook {
 public:
  explicit ReferenceBook(const BookConfig& cfg = {}) : cfg_(cfg) {}

  void submit(const NewOrder& o, Events& out);
  void cancel(OrderId id, Events& out);
  void modify(OrderId id, Price new_price, Qty new_qty, Events& out);

  std::optional<Price> best_bid() const;
  std::optional<Price> best_ask() const;
  Qty volume_at(Side side, Price price) const;
  size_t order_count() const { return where_.size(); }
  uint64_t digest() const;

 private:
  struct Resting {
    OrderId id;
    AccountId account;
    Qty qty;
  };
  using Queue = std::list<Resting>;
  using Ladder = std::map<Price, Queue>;

  struct Loc {
    Side side;
    Price price;
    Queue::iterator it;
  };

  Ladder& ladder(Side s) { return s == Side::Buy ? bids_ : asks_; }
  bool crosses(Side taker, Price p) const;
  void erase(OrderId id);

  BookConfig cfg_;
  Ladder bids_;
  Ladder asks_;
  std::unordered_map<OrderId, Loc> where_;
};

}  // namespace kestrel
