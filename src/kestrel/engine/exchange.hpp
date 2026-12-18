#pragma once

#include <cstdint>
#include <map>
#include <optional>
#include <string>
#include <string_view>

#include "kestrel/engine/order_book.hpp"
#include "kestrel/engine/types.hpp"

namespace kestrel {

enum class CmdType : uint8_t { New = 1, Cancel = 2, Modify = 3 };

// What goes into the Raft log. Clients tag every command with (client, seq) so
// retries can be recognised: after a leader change a client can't tell whether
// its last request made it into the log, so it resends, and without dedup that
// resend would place (and possibly fill) a second order.
struct Command {
  CmdType type = CmdType::New;
  uint64_t client = 0;
  uint64_t seq = 0;
  AccountId account = 0;
  Side side = Side::Buy;
  Tif tif = Tif::GTC;
  bool post_only = false;
  Price price = 0;
  Qty qty = 0;
  OrderId target = 0;  // Cancel / Modify

  bool operator==(const Command&) const = default;
};

std::string encode(const Command& c);
std::optional<Command> decode(std::string_view bytes);

enum class Status : uint8_t {
  Ok = 0,
  Rejected,  // the book rejected it; see `reject`
  Stale,     // seq older than the client's latest; client bug or very late duplicate
  Malformed,
};

struct Result {
  Status status = Status::Ok;
  Reject reject = Reject::None;
  uint64_t index = 0;   // log index where the command actually executed
  OrderId order = 0;    // id assigned to a new order
  Qty filled = 0;
  Qty resting = 0;      // qty left on the book afterwards
  uint32_t events = 0;
  uint64_t events_hash = 0;
  bool duplicate = false;  // served from the session table, not re-executed

  bool same_outcome(const Result& o) const {
    return status == o.status && reject == o.reject && index == o.index && order == o.order &&
           filled == o.filled && resting == o.resting && events == o.events && events_hash == o.events_hash;
  }
};

struct ExchangeOptions {
  BookConfig book;
  bool dedup = true;  // turning this off is a planted bug for the simulator
};

// The deterministic state machine replicated by Raft: one order book plus the
// client session table. Order ids are assigned here from a counter, so every
// replica hands out the same ids.
class Exchange {
 public:
  explicit Exchange(const ExchangeOptions& opts = {});

  Result apply(uint64_t index, std::string_view command);
  // raft noops still advance the applied index
  void skip(uint64_t index);

  uint64_t applied() const { return applied_; }
  uint64_t executions() const { return executions_; }
  uint64_t digest() const;
  const OrderBook& book() const { return book_; }

  std::string snapshot() const;
  void restore(std::string_view data);

 private:
  struct Session {
    uint64_t seq = 0;
    Result last;
  };

  Result execute(uint64_t index, const Command& c);

  ExchangeOptions opts_;
  OrderBook book_;
  std::map<uint64_t, Session> sessions_;  // ordered map: iteration order is part of the digest
  OrderId next_order_ = 1;
  uint64_t applied_ = 0;
  uint64_t executions_ = 0;
  uint64_t stream_hash_ = 0;  // running hash over every event ever emitted
  Events scratch_;
};

}  // namespace kestrel
