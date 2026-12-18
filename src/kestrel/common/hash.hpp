#pragma once

#include <cstddef>
#include <cstdint>
#include <string_view>

namespace kestrel {

// murmur3 finalizer. good enough avalanche for hash tables and for folding
// state into digests.
inline uint64_t mix64(uint64_t x) {
  x ^= x >> 33;
  x *= 0xff51afd7ed558ccdULL;
  x ^= x >> 33;
  x *= 0xc4ceb9fe1a85ec53ULL;
  x ^= x >> 33;
  return x;
}

// order-sensitive accumulator used for state digests and event-stream hashes.
// two replicas that apply the same commands must end up with the same value.
class Digest {
 public:
  Digest& add(uint64_t v) {
    h_ = mix64(h_ ^ (v + 0x9e3779b97f4a7c15ULL + (h_ << 6) + (h_ >> 2)));
    return *this;
  }
  Digest& add(int64_t v) { return add(static_cast<uint64_t>(v)); }
  Digest& add(uint32_t v) { return add(static_cast<uint64_t>(v)); }
  Digest& add(std::string_view s) {
    // fnv-1a over the bytes, then fold in
    uint64_t f = 0xcbf29ce484222325ULL;
    for (unsigned char c : s) {
      f ^= c;
      f *= 0x100000001b3ULL;
    }
    add(static_cast<uint64_t>(s.size()));
    return add(f);
  }
  uint64_t value() const { return h_; }

 private:
  uint64_t h_ = 0x243f6a8885a308d3ULL;
};

}  // namespace kestrel
