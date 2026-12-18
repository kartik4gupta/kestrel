#include <unistd.h>

#include <cstdio>
#include <filesystem>
#include <fstream>
#include <iterator>
#include <memory>
#include <string>

#include "kestrel/common/rng.hpp"
#include "kestrel/raft/file_storage.hpp"
#include "kestrel/raft/node.hpp"
#include "kestrel/raft/storage.hpp"
#include "test.hpp"

using namespace kestrel;
using namespace kestrel::raft;
namespace fs = std::filesystem;

namespace {

struct TempDir {
  TempDir() {
    static int n = 0;
    path = (fs::temp_directory_path() / ("kestrel-test-" + std::to_string(::getpid()) + "-" + std::to_string(n++)))
               .string();
    fs::remove_all(path);
  }
  ~TempDir() { fs::remove_all(path); }
  std::string path;
};

std::string slurp(const std::string& p) {
  std::ifstream f(p, std::ios::binary);
  return std::string(std::istreambuf_iterator<char>(f), {});
}

void spit(const std::string& p, const std::string& s) {
  std::ofstream f(p, std::ios::binary | std::ios::trunc);
  f << s;
}

bool same(const Storage::State& a, const Storage::State& b) {
  return a.hard == b.hard && a.snapshot.index == b.snapshot.index && a.snapshot.term == b.snapshot.term &&
         a.snapshot.data == b.snapshot.data && a.entries == b.entries;
}

Entry make_entry(Index i, Term t, Rng& rng) {
  Entry e;
  e.index = i;
  e.term = t;
  e.kind = rng.chance(0.1) ? EntryKind::Noop : EntryKind::Normal;
  e.data = std::string(static_cast<size_t>(rng.below(40)), static_cast<char>('a' + i % 26));
  return e;
}

}  // namespace

// Same random sequence of writes into FileStorage and MemStorage (the
// reference for the crash semantics); at random points either sync or "crash"
// (drop the FileStorage without syncing) and reopen. Durable state must match.
TEST(file_storage_matches_mem_storage) {
  for (uint64_t seed = 1; seed <= 12; ++seed) {
    Rng rng(seed);
    TempDir dir;
    MemStorage mem;
    auto disk = std::make_unique<FileStorage>(dir.path);
    disk->load();

    // the writer's view of the log, like a raft node keeps in memory
    Index snap = 0;
    Index last = 0;
    Term term = 1;

    for (int step = 0; step < 400; ++step) {
      const uint64_t r = rng.below(100);
      if (r < 50) {
        std::vector<Entry> es;
        const int n = static_cast<int>(rng.range(1, 5));
        for (int k = 0; k < n; ++k) es.push_back(make_entry(++last, term, rng));
        mem.append(es);
        disk->append(es);
      } else if (r < 62 && last > snap) {
        const Index from = static_cast<Index>(rng.range(static_cast<int64_t>(snap) + 1, static_cast<int64_t>(last)));
        mem.truncate_from(from);
        disk->truncate_from(from);
        last = from - 1;
        ++term;  // a truncation means a new leader won
      } else if (r < 70) {
        HardState hs{term + rng.below(3), static_cast<NodeId>(rng.below(4))};
        term = std::max(term, hs.term);
        mem.save_hard_state(hs);
        disk->save_hard_state(hs);
      } else if (r < 76 && last > snap) {
        Snapshot s;
        // mostly local compaction; sometimes a leader snapshot past our log
        const bool ahead = rng.chance(0.3);
        s.index = ahead ? last + rng.below(5) + 1
                        : static_cast<Index>(rng.range(static_cast<int64_t>(snap) + 1, static_cast<int64_t>(last)));
        s.term = term;
        s.data = "state@" + std::to_string(s.index);
        mem.save_snapshot(s);
        disk->save_snapshot(s);
        if (ahead) {
          mem.truncate_from(s.index + 1);
          disk->truncate_from(s.index + 1);
          last = s.index;
        }
        snap = s.index;
      } else if (r < 92) {
        mem.sync();
        disk->sync();
      } else {
        // crash: unsynced writes are lost on both sides
        mem.crash();
        disk = std::make_unique<FileStorage>(dir.path);
        const Storage::State got = disk->load();
        if (!same(got, mem.durable())) {
          std::fprintf(stderr, "  seed %llu step %d: state after crash differs\n", (unsigned long long)seed, step);
          ++test::failures();
          break;
        }
        snap = got.snapshot.index;
        last = snap + got.entries.size();
      }
    }
    mem.sync();
    disk->sync();
    FileStorage reopened(dir.path);
    EXPECT(same(reopened.load(), mem.durable()));
  }
}

// cut the wal at every byte offset: load must recover a clean prefix of the
// records and drop the torn rest
TEST(file_storage_torn_tail_every_offset) {
  TempDir src;
  Rng rng(5);
  std::vector<Entry> all;
  std::vector<size_t> record_end;  // wal size after each record
  {
    FileStorage d(src.path);
    d.load();
    for (Index i = 1; i <= 30; ++i) {
      all.push_back(make_entry(i, 1, rng));
      d.append({all.back()});
      d.sync();
      record_end.push_back(fs::file_size(src.path + "/wal"));
    }
  }
  const std::string wal = slurp(src.path + "/wal");
  for (size_t cut = 0; cut <= wal.size(); ++cut) {
    TempDir t;
    fs::create_directories(t.path);
    spit(t.path + "/wal", wal.substr(0, cut));
    FileStorage d(t.path);
    const Storage::State st = d.load();
    size_t complete = 0;
    while (complete < record_end.size() && record_end[complete] <= cut) ++complete;
    if (st.entries.size() != complete ||
        !std::equal(st.entries.begin(), st.entries.end(), all.begin())) {
      std::fprintf(stderr, "  cut at %zu: got %zu entries, expected %zu\n", cut, st.entries.size(), complete);
      ++test::failures();
      return;
    }
    const size_t good = complete ? record_end[complete - 1] : 0;
    EXPECT_EQ(d.recovered_torn_bytes(), cut - good);
    EXPECT_EQ(static_cast<size_t>(fs::file_size(t.path + "/wal")), good);  // tail was cut off on disk
  }
}

TEST(file_storage_detects_corruption) {
  TempDir dir;
  Rng rng(9);
  std::vector<size_t> record_end;
  {
    FileStorage d(dir.path);
    d.load();
    for (Index i = 1; i <= 20; ++i) {
      d.append({make_entry(i, 1, rng)});
      d.sync();
      record_end.push_back(fs::file_size(dir.path + "/wal"));
    }
  }
  std::string wal = slurp(dir.path + "/wal");
  // flip one bit inside record 12's payload
  const size_t pos = record_end[10] + 12;
  wal[pos] = static_cast<char>(wal[pos] ^ 0x10);
  spit(dir.path + "/wal", wal);
  FileStorage d(dir.path);
  EXPECT_EQ(d.load().entries.size(), 11u);  // everything before the bad record
}

// crash between replacing the snapshot file and rewriting the wal: the old wal
// is still there. what survives depends on where the snapshot came from.
TEST(file_storage_snapshot_crash_window) {
  for (bool from_leader : {false, true}) {
    TempDir dir;
    Rng rng(2);
    std::string old_wal;
    {
      FileStorage d(dir.path);
      d.load();
      for (Index i = 1; i <= 10; ++i) d.append({make_entry(i, 1, rng)});
      d.sync();
      old_wal = slurp(dir.path + "/wal");
      Snapshot s;
      s.index = 5;
      s.term = from_leader ? 2 : 1;
      s.data = "S";
      d.save_snapshot(s);
      // a leader snapshot that conflicts with our entry 5 also drops the suffix
      if (from_leader) d.truncate_from(6);
      d.sync();
    }
    spit(dir.path + "/wal", old_wal);  // as if we crashed before the wal rewrite
    FileStorage d(dir.path);
    const Storage::State st = d.load();
    EXPECT_EQ(st.snapshot.index, 5u);
    if (from_leader) {
      EXPECT(st.entries.empty());
    } else {
      // local compaction: entries 6..10 were acked and must not be lost
      ASSERT(st.entries.size() == 5);
      EXPECT_EQ(st.entries.front().index, 6u);
    }
  }
}

// a real node on a real disk: write, compact, restart from the directory
TEST(file_storage_node_restart) {
  TempDir dir;
  Config c;
  c.id = 1;
  c.voters = {1};
  Index last = 0;
  Term term = 0;
  {
    FileStorage disk(dir.path);
    Node n(c, disk);
    for (int i = 0; i < 100 && n.role() != Role::Leader; ++i) n.tick();
    ASSERT(n.role() == Role::Leader);
    for (int i = 0; i < 50; ++i) n.propose("cmd" + std::to_string(i));
    auto got = n.take_committed();
    EXPECT_EQ(got.size(), 51u);  // noop + 50
    n.compact(30, "SNAPSHOT@30");
    n.propose("after");
    last = n.last_index();
    term = n.term();
  }
  FileStorage disk(dir.path);
  Node n(c, disk);
  EXPECT_EQ(n.term(), term);
  EXPECT_EQ(n.last_index(), last);
  EXPECT_EQ(n.snapshot_index(), 30u);
  auto snap = n.take_snapshot();
  ASSERT(snap.has_value());
  EXPECT_EQ(snap->data, std::string("SNAPSHOT@30"));
}

TEST(crc32c_known_value) {
  // standard check value for CRC-32C
  EXPECT_EQ(crc32c("123456789", 9), 0xe3069283u);
}
