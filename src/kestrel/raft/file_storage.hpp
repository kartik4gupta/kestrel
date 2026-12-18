#pragma once

#include <string>
#include <vector>

#include "kestrel/raft/storage.hpp"

namespace kestrel::raft {

// Durable storage on a real filesystem.
//
//   <dir>/hardstate   term + vote, replaced atomically (write tmp, fsync, rename, fsync dir)
//   <dir>/snapshot    latest snapshot, replaced the same way
//   <dir>/wal         append-only log of Append and Truncate records
//
// A snapshot replaces two files (snapshot, then wal), so a crash can land in
// between. The snapshot records whether the log suffix after it is still
// valid, and a rewritten wal starts with a Base record, which together tell
// load() what to do with an old wal. See the comment in load().
//
// Each WAL record is [u32 length][u32 crc32c(payload)][payload]. On load the
// log is replayed until the first record that is short or fails its checksum;
// everything from there on is a torn write from a crash and gets cut off. That
// is safe because nothing in that tail was ever synced, so nothing in it was
// ever acknowledged.
//
// Writes are buffered until sync(), matching the Storage contract. sync()
// persists the hard state *before* new log records, so the log can never hold
// an entry from a term newer than the persisted current term.
class FileStorage final : public Storage {
 public:
  explicit FileStorage(std::string dir);
  ~FileStorage() override;
  FileStorage(const FileStorage&) = delete;
  FileStorage& operator=(const FileStorage&) = delete;

  State load() override;
  void save_hard_state(const HardState& hs) override;
  void append(const std::vector<Entry>& entries) override;
  void truncate_from(Index index) override;
  void save_snapshot(const Snapshot& snap) override;
  void sync() override;

  // what load() had to throw away last time (for tests and logging)
  size_t recovered_torn_bytes() const { return torn_bytes_; }

 private:
  void open_wal();
  void rewrite_wal(const std::vector<Entry>& entries);

  std::string dir_;
  int wal_fd_ = -1;
  std::string wal_buf_;  // encoded records waiting for sync()
  bool hard_dirty_ = false;
  HardState hard_;
  bool snap_dirty_ = false;
  bool snap_keep_suffix_ = true;
  Snapshot snap_;
  // what the log holds once pending records are applied; needed to rewrite
  // the WAL after a snapshot
  std::vector<Entry> mirror_;
  size_t torn_bytes_ = 0;
};

uint32_t crc32c(const void* data, size_t n, uint32_t crc = 0);

}  // namespace kestrel::raft
