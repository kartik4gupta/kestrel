#pragma once

#include <array>
#include <bit>
#include <cstdint>

namespace kestrel {

// Log-linear histogram, HdrHistogram-style: values are bucketed by power of two
// and then into 32 linear sub-buckets, so relative error stays under ~3% from
// 1 to 2^40 with a fixed 41*32 array and an O(1) record().
class Histogram {
 public:
  static constexpr int kSub = 5;  // 2^5 sub-buckets per octave
  static constexpr int kOctaves = 41;

  void record(uint64_t v) {
    ++counts_[bucket(v)];
    ++total_;
    if (v > max_) max_ = v;
    if (v < min_) min_ = v;
    sum_ += v;
  }

  uint64_t count() const { return total_; }
  uint64_t max() const { return max_; }
  uint64_t min() const { return total_ ? min_ : 0; }
  double mean() const { return total_ ? static_cast<double>(sum_) / static_cast<double>(total_) : 0.0; }

  // upper edge of the bucket containing the q-quantile
  uint64_t quantile(double q) const {
    if (total_ == 0) return 0;
    const uint64_t target = static_cast<uint64_t>(q * static_cast<double>(total_ - 1)) + 1;
    uint64_t seen = 0;
    for (size_t i = 0; i < counts_.size(); ++i) {
      seen += counts_[i];
      if (seen >= target) {
        const uint64_t hi = upper(i);
        return hi < max_ ? hi : max_;
      }
    }
    return max_;
  }

  void merge(const Histogram& o) {
    for (size_t i = 0; i < counts_.size(); ++i) counts_[i] += o.counts_[i];
    total_ += o.total_;
    sum_ += o.sum_;
    if (o.max_ > max_) max_ = o.max_;
    if (o.total_ && o.min_ < min_) min_ = o.min_;
  }

 private:
  static size_t bucket(uint64_t v) {
    if (v < (1u << kSub)) return static_cast<size_t>(v);
    const int msb = 63 - std::countl_zero(v);
    const int shift = msb - kSub;
    const uint64_t sub = (v >> shift) & ((1u << kSub) - 1);
    size_t b = static_cast<size_t>((shift + 1) << kSub) + static_cast<size_t>(sub);
    return b < kOctaves * (1u << kSub) ? b : kOctaves * (1u << kSub) - 1;
  }

  static uint64_t upper(size_t b) {
    if (b < (1u << kSub)) return b;
    const int shift = static_cast<int>(b >> kSub) - 1;
    const uint64_t sub = b & ((1u << kSub) - 1);
    return (((uint64_t{1} << kSub) | sub) << shift) + ((uint64_t{1} << shift) - 1);
  }

  std::array<uint64_t, kOctaves * (1u << kSub)> counts_{};
  uint64_t total_ = 0;
  uint64_t sum_ = 0;
  uint64_t max_ = 0;
  uint64_t min_ = UINT64_MAX;
};

}  // namespace kestrel
