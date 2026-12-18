#pragma once

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <vector>

#include "kestrel/common/check.hpp"
#include "kestrel/common/hash.hpp"

namespace kestrel {

// OrderId -> pool slot. Open addressing with linear probing and backward-shift
// deletion, so there are no tombstones and lookups never degrade after a long
// run of cancels (which is most of what an order book sees).
//
// The table grows (load factor <= 0.5) instead of being sized for the worst
// case. I originally preallocated it for max_orders, and with 1M max orders and
// ~2k live ones every probe was a cache miss -- it made the whole book slower
// than std::unordered_map. Growth is amortised and stops once the book reaches
// its working size.
class IdMap {
 public:
  static constexpr uint32_t kMissing = UINT32_MAX;

  explicit IdMap(size_t initial = 1024) {
    size_t cap = 16;
    while (cap < initial * 2) cap <<= 1;
    keys_.assign(cap, 0);
    vals_.assign(cap, 0);
    mask_ = cap - 1;
  }

  size_t size() const { return size_; }

  uint32_t find(uint64_t key) const {
    for (size_t i = slot(key);; i = (i + 1) & mask_) {
      if (keys_[i] == key) return vals_[i];
      if (keys_[i] == 0) return kMissing;
    }
  }

  // returns false if the key was already present
  bool insert(uint64_t key, uint32_t val) {
    KESTREL_DCHECK(key != 0);
    if ((size_ + 1) * 2 > keys_.size()) grow();
    for (size_t i = slot(key);; i = (i + 1) & mask_) {
      if (keys_[i] == key) return false;
      if (keys_[i] == 0) {
        keys_[i] = key;
        vals_[i] = val;
        ++size_;
        return true;
      }
    }
  }

  bool erase(uint64_t key) {
    size_t i = slot(key);
    for (;; i = (i + 1) & mask_) {
      if (keys_[i] == key) break;
      if (keys_[i] == 0) return false;
    }
    // shift later members of the cluster back into the hole if their home
    // slot is not cyclically inside (hole, j]
    size_t j = i;
    for (;;) {
      j = (j + 1) & mask_;
      if (keys_[j] == 0) break;
      const size_t home = slot(keys_[j]);
      const bool stays = (i <= j) ? (i < home && home <= j) : (i < home || home <= j);
      if (stays) continue;
      keys_[i] = keys_[j];
      vals_[i] = vals_[j];
      i = j;
    }
    keys_[i] = 0;
    --size_;
    return true;
  }

  void clear() {
    std::fill(keys_.begin(), keys_.end(), 0);
    size_ = 0;
  }

 private:
  size_t slot(uint64_t key) const { return mix64(key) & mask_; }

  void grow() {
    std::vector<uint64_t> old_keys;
    std::vector<uint32_t> old_vals;
    old_keys.swap(keys_);
    old_vals.swap(vals_);
    keys_.assign(old_keys.size() * 2, 0);
    vals_.assign(old_keys.size() * 2, 0);
    mask_ = keys_.size() - 1;
    for (size_t i = 0; i < old_keys.size(); ++i) {
      if (!old_keys[i]) continue;
      size_t j = slot(old_keys[i]);
      while (keys_[j]) j = (j + 1) & mask_;
      keys_[j] = old_keys[i];
      vals_[j] = old_vals[i];
    }
  }

  std::vector<uint64_t> keys_;
  std::vector<uint32_t> vals_;
  size_t mask_ = 0;
  size_t size_ = 0;
};

}  // namespace kestrel
