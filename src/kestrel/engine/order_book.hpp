#pragma once

#include <cstdint>
#include <functional>
#include <optional>
#include <vector>

#include "kestrel/common/hash.hpp"
#include "kestrel/engine/id_map.hpp"
#include "kestrel/engine/level_bitmap.hpp"
#include "kestrel/engine/types.hpp"

namespace kestrel {

struct BookConfig {
  Price min_price = 1;
  Price max_price = (1 << 16);  // inclusive
  uint32_t max_orders = 1 << 20;
};

struct OrderView {
  OrderId id;
  AccountId account;
  Side side;
  Price price;
  Qty qty;  // remaining
};

// Single-instrument limit order book with price-time priority.
//
// Layout: every resting order lives in one preallocated pool and is linked into
// a FIFO per price level through 32-bit indices. Levels are a flat array per
// side indexed by (price - min_price) -- prices outside the band are rejected,
// which is also what real venues do with price collars. After construction
// nothing on the submit/cancel path allocates.
//
// Self-trade prevention is "cancel resting": if the aggressor would trade with
// an order from the same account, the resting order is pulled and matching
// continues.
class OrderBook {
 public:
  explicit OrderBook(const BookConfig& cfg = {});

  void submit(const NewOrder& o, Events& out);
  void cancel(OrderId id, Events& out);
  // cancel/replace. Same price with a smaller qty is an in-place reduction and
  // keeps queue position; anything else loses priority and may trade.
  void modify(OrderId id, Price new_price, Qty new_qty, Events& out);

  std::optional<Price> best_bid() const;
  std::optional<Price> best_ask() const;
  Qty volume_at(Side side, Price price) const;
  uint32_t orders_at(Side side, Price price) const;
  size_t order_count() const { return live_; }
  std::optional<OrderView> find(OrderId id) const;
  const BookConfig& config() const { return cfg_; }

  // visits resting orders side by side, price ascending, queue order within a
  // level. this order is part of the contract: snapshots rely on it.
  void for_each(const std::function<void(const OrderView&)>& fn) const;

  // puts an order straight onto the book at the back of its level without
  // matching. only for snapshot restore; the caller guarantees it doesn't cross.
  void restore_resting(const OrderView& o);

  void clear();

  uint64_t digest() const;

 private:
  static constexpr uint32_t kNil = UINT32_MAX;

  struct Order {
    OrderId id;
    Qty qty;
    Price price;
    uint32_t prev;
    uint32_t next;
    AccountId account;
    Side side;
  };

  struct Level {
    uint32_t head = kNil;
    uint32_t tail = kNil;
    uint32_t count = 0;
    Qty total = 0;
  };

  bool in_band(Price p) const { return p >= cfg_.min_price && p <= cfg_.max_price; }
  size_t idx(Price p) const { return static_cast<size_t>(p - cfg_.min_price); }
  bool crosses(Side taker, size_t pidx) const;
  Qty fillable(const NewOrder& o, size_t pidx) const;
  void match(const NewOrder& o, size_t pidx, Qty& remaining, Events& out);
  void rest(OrderId id, AccountId account, Side side, Price price, Qty qty);
  void remove(uint32_t h);
  uint32_t alloc();

  BookConfig cfg_;
  std::vector<Order> pool_;
  uint32_t free_head_ = kNil;
  size_t live_ = 0;
  std::vector<Level> levels_[2];
  LevelBitmap bits_[2];
  size_t best_[2] = {LevelBitmap::npos, LevelBitmap::npos};
  IdMap ids_;
};

// shared with the reference book so the two digests are directly comparable
inline void digest_order(Digest& d, const OrderView& o) {
  d.add(static_cast<uint64_t>(o.side)).add(o.price).add(o.id).add(o.qty).add(o.account);
}

}  // namespace kestrel
