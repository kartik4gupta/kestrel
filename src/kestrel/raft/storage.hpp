#pragma once

#include <functional>
#include <vector>

#include "kestrel/common/check.hpp"
#include "kestrel/raft/types.hpp"

namespace kestrel::raft {

// What the node needs from stable storage. Writes may be buffered; only what
// was written before the last sync() is guaranteed to survive a crash. The
// node always syncs before it lets any message out, which is the whole trick:
// a vote or an append ack is never sent for state that could be lost.
class Storage {
 public:
  struct State {
    HardState hard;
    Snapshot snapshot;
    std::vector<Entry> entries;  // contiguous, starting at snapshot.index + 1
  };

  virtual ~Storage() = default;
  virtual State load() = 0;
  virtual void save_hard_state(const HardState& hs) = 0;
  virtual void append(const std::vector<Entry>& entries) = 0;
  virtual void truncate_from(Index index) = 0;  // drop entries >= index
  virtual void save_snapshot(const Snapshot& snap) = 0;  // drops entries <= snap.index
  virtual void sync() = 0;
};

// In-memory storage with crash semantics: everything since the last sync()
// lives in a pending list and disappears on crash(). Used by the simulator.
class MemStorage final : public Storage {
 public:
  State load() override { return durable_; }

  void save_hard_state(const HardState& hs) override {
    pending_.push_back([hs](State& s) { s.hard = hs; });
  }

  void append(const std::vector<Entry>& entries) override {
    pending_.push_back([entries](State& s) {
      for (const Entry& e : entries) {
        KESTREL_CHECK(e.index == s.snapshot.index + s.entries.size() + 1);
        s.entries.push_back(e);
      }
    });
  }

  void truncate_from(Index index) override {
    pending_.push_back([index](State& s) {
      if (index <= s.snapshot.index) {
        s.entries.clear();
        return;
      }
      const size_t keep = static_cast<size_t>(index - s.snapshot.index - 1);
      if (keep < s.entries.size()) s.entries.resize(keep);
    });
  }

  void save_snapshot(const Snapshot& snap) override {
    pending_.push_back([snap](State& s) {
      if (snap.index <= s.snapshot.index) return;
      const Index old_base = s.snapshot.index;
      std::vector<Entry> rest;
      for (Entry& e : s.entries)
        if (e.index > snap.index) rest.push_back(std::move(e));
      // keep the suffix only if it actually continues from the snapshot
      if (!rest.empty() && rest.front().index != snap.index + 1) rest.clear();
      if (snap.index > old_base + s.entries.size()) rest.clear();
      s.entries = std::move(rest);
      s.snapshot = snap;
    });
  }

  void sync() override {
    for (auto& op : pending_) op(durable_);
    pending_.clear();
    ++syncs_;
  }

  // power loss: unsynced writes are gone
  void crash() { pending_.clear(); }

  uint64_t syncs() const { return syncs_; }
  const State& durable() const { return durable_; }

 private:
  State durable_;
  std::vector<std::function<void(State&)>> pending_;
  uint64_t syncs_ = 0;
};

}  // namespace kestrel::raft
