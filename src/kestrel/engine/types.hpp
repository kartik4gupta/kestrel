#pragma once

#include <cstdint>
#include <vector>

namespace kestrel {

using Price = int64_t;  // in ticks
using Qty = int64_t;
using OrderId = uint64_t;  // 0 is reserved as "no order"
using AccountId = uint32_t;

enum class Side : uint8_t { Buy = 0, Sell = 1 };

inline Side opposite(Side s) { return s == Side::Buy ? Side::Sell : Side::Buy; }

enum class Tif : uint8_t {
  GTC = 0,  // rest whatever doesn't fill
  IOC = 1,  // fill what you can, cancel the rest
  FOK = 2,  // fill everything immediately or do nothing
};

struct NewOrder {
  OrderId id = 0;
  AccountId account = 0;
  Side side = Side::Buy;
  Price price = 0;
  Qty qty = 0;
  Tif tif = Tif::GTC;
  bool post_only = false;  // reject instead of taking liquidity
};

enum class Reject : uint8_t {
  None = 0,
  BadQty,
  PriceOutOfBand,
  DuplicateId,
  UnknownOrder,
  WouldCross,  // post-only that would have traded
};

enum class CancelReason : uint8_t {
  User = 0,
  IocRemainder,
  FokUnfillable,
  SelfTrade,  // resting order pulled by self-trade prevention
  BookFull,
  Replaced,   // old leg of a cancel/replace
};

enum class EventType : uint8_t {
  Accepted = 0,
  Rejected,
  Fill,
  Cancelled,
  Reduced,  // in-place quantity reduction, keeps queue priority
};

// One flat struct for every event kind. it's a bit wasteful but it keeps the
// hot path free of variants and makes events trivially comparable in tests.
struct Event {
  EventType type{};
  Side side{};           // side of `order`
  Reject reject{};       // Rejected
  CancelReason reason{}; // Cancelled
  OrderId order = 0;     // the order this is about (taker, for fills)
  OrderId maker = 0;     // Fill: resting order
  Price price = 0;       // Fill: execution price; Accepted: limit price
  Qty qty = 0;           // Fill: traded; Cancelled: qty removed; Reduced: new qty
  Qty leaves = 0;        // Fill: taker qty still open after this fill
  Qty maker_leaves = 0;  // Fill: maker qty left

  bool operator==(const Event&) const = default;
};

using Events = std::vector<Event>;

}  // namespace kestrel
