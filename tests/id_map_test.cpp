#include <unordered_map>

#include "kestrel/common/rng.hpp"
#include "kestrel/engine/id_map.hpp"
#include "test.hpp"

using kestrel::IdMap;

TEST(id_map_basic) {
  IdMap m(8);
  EXPECT(m.insert(5, 50));
  EXPECT(!m.insert(5, 51));
  EXPECT_EQ(m.find(5), 50u);
  EXPECT_EQ(m.find(6), IdMap::kMissing);
  EXPECT(m.erase(5));
  EXPECT(!m.erase(5));
  EXPECT_EQ(m.find(5), IdMap::kMissing);
}

// churn at high load so clusters wrap around the end of the table and the
// backward-shift delete gets exercised properly
TEST(id_map_churn) {
  kestrel::Rng rng(11);
  IdMap m(1000);
  std::unordered_map<uint64_t, uint32_t> ref;
  std::vector<uint64_t> live;
  for (int step = 0; step < 200000; ++step) {
    if (live.size() < 999 && (live.empty() || rng.chance(0.5))) {
      uint64_t k = rng.below(5000) + 1;
      uint32_t v = static_cast<uint32_t>(rng.next());
      const bool fresh = !ref.count(k);
      EXPECT_EQ(m.insert(k, v), fresh);
      if (fresh) {
        ref[k] = v;
        live.push_back(k);
      }
    } else {
      const size_t at = rng.below(live.size());
      const uint64_t k = live[at];
      live[at] = live.back();
      live.pop_back();
      EXPECT(m.erase(k));
      ref.erase(k);
    }
    const uint64_t probe = rng.below(5000) + 1;
    auto it = ref.find(probe);
    EXPECT_EQ(m.find(probe), it == ref.end() ? IdMap::kMissing : it->second);
  }
  EXPECT_EQ(m.size(), ref.size());
}
