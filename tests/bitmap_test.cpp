#include <set>

#include "kestrel/common/rng.hpp"
#include "kestrel/engine/level_bitmap.hpp"
#include "test.hpp"

using kestrel::LevelBitmap;

TEST(bitmap_empty) {
  LevelBitmap b(1000);
  EXPECT_EQ(b.next(0), LevelBitmap::npos);
  EXPECT_EQ(b.prev(999), LevelBitmap::npos);
}

TEST(bitmap_edges) {
  for (size_t n : {1u, 63u, 64u, 65u, 4096u, 4097u, 262144u}) {
    LevelBitmap b(n);
    b.set(0);
    b.set(n - 1);
    EXPECT_EQ(b.next(0), 0u);
    EXPECT_EQ(b.next(1), n == 1 ? LevelBitmap::npos : n - 1);
    EXPECT_EQ(b.prev(n - 1), n - 1);
    EXPECT_EQ(b.prev(n + 100), n - 1);
    if (n > 1) EXPECT_EQ(b.prev(n - 2), 0u);
    b.clear(0);
    b.clear(n - 1);
    EXPECT_EQ(b.next(0), LevelBitmap::npos);
  }
}

// random sets/clears against std::set
TEST(bitmap_matches_std_set) {
  kestrel::Rng rng(7);
  for (size_t n : {100u, 5000u, 300000u}) {
    LevelBitmap b(n);
    std::set<size_t> ref;
    for (int step = 0; step < 20000; ++step) {
      const size_t i = rng.below(n);
      if (rng.chance(0.55)) {
        b.set(i);
        ref.insert(i);
      } else {
        b.clear(i);
        ref.erase(i);
      }
      const size_t q = rng.below(n);
      auto up = ref.lower_bound(q);
      EXPECT_EQ(b.next(q), up == ref.end() ? LevelBitmap::npos : *up);
      auto dn = ref.upper_bound(q);
      EXPECT_EQ(b.prev(q), dn == ref.begin() ? LevelBitmap::npos : *std::prev(dn));
    }
  }
}
