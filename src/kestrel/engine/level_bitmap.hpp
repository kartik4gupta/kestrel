#pragma once

#include <bit>
#include <cstddef>
#include <cstdint>
#include <vector>

namespace kestrel {

// Hierarchical bitmap over price levels: bit i of layer 0 is set when level i is
// non-empty, and bit j of layer k+1 is set when word j of layer k is non-zero.
// With a 2^18-tick band that's three layers, so "next non-empty level above p"
// is at most a handful of ctz instructions regardless of how sparse the book is.
// A std::map would give the same answer in O(log n) pointer chases.
class LevelBitmap {
 public:
  static constexpr size_t npos = static_cast<size_t>(-1);

  explicit LevelBitmap(size_t n) : n_(n) {
    size_t bits = n;
    do {
      size_t words = (bits + 63) / 64;
      layers_.emplace_back(words, 0);
      bits = words;
    } while (bits > 1);
  }

  size_t size() const { return n_; }

  bool test(size_t i) const { return (layers_[0][i >> 6] >> (i & 63)) & 1; }

  void set(size_t i) {
    for (auto& layer : layers_) {
      uint64_t& w = layer[i >> 6];
      const bool was_empty = (w == 0);
      w |= uint64_t{1} << (i & 63);
      if (!was_empty) return;  // parents already know about this word
      i >>= 6;
    }
  }

  void clear(size_t i) {
    for (auto& layer : layers_) {
      uint64_t& w = layer[i >> 6];
      w &= ~(uint64_t{1} << (i & 63));
      if (w != 0) return;
      i >>= 6;
    }
  }

  // smallest set index >= i, or npos
  size_t next(size_t i) const {
    if (i >= n_) return npos;
    size_t l = 0;
    for (;;) {
      const size_t wi = i >> 6;
      if (wi >= layers_[l].size()) return npos;
      const uint64_t w = layers_[l][wi] & (~uint64_t{0} << (i & 63));
      if (w) {
        i = (wi << 6) | static_cast<size_t>(std::countr_zero(w));
        break;
      }
      if (l + 1 == layers_.size()) return npos;
      i = wi + 1;  // continue from the next word, one layer up
      ++l;
    }
    while (l > 0) {
      --l;
      i = (i << 6) | static_cast<size_t>(std::countr_zero(layers_[l][i]));
    }
    return i;
  }

  // largest set index <= i, or npos
  size_t prev(size_t i) const {
    if (n_ == 0) return npos;
    if (i >= n_) i = n_ - 1;
    size_t l = 0;
    for (;;) {
      const size_t wi = i >> 6;
      const unsigned b = i & 63;
      const uint64_t mask = b == 63 ? ~uint64_t{0} : ((uint64_t{1} << (b + 1)) - 1);
      const uint64_t w = layers_[l][wi] & mask;
      if (w) {
        i = (wi << 6) | static_cast<size_t>(63 - std::countl_zero(w));
        break;
      }
      if (wi == 0 || l + 1 == layers_.size()) return npos;
      i = wi - 1;
      ++l;
    }
    while (l > 0) {
      --l;
      i = (i << 6) | static_cast<size_t>(63 - std::countl_zero(layers_[l][i]));
    }
    return i;
  }

 private:
  size_t n_;
  std::vector<std::vector<uint64_t>> layers_;
};

}  // namespace kestrel
