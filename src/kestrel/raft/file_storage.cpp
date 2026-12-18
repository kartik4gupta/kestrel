#include "kestrel/raft/file_storage.hpp"

#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>

#include <array>
#include <cerrno>
#include <cstdio>
#include <cstring>
#include <stdexcept>

#include "kestrel/common/check.hpp"

namespace kestrel::raft {

// ---- crc32c (Castagnoli), table driven ------------------------------------------

namespace {

constexpr std::array<uint32_t, 256> make_crc_table() {
  std::array<uint32_t, 256> t{};
  for (uint32_t i = 0; i < 256; ++i) {
    uint32_t c = i;
    for (int k = 0; k < 8; ++k) c = (c & 1) ? (c >> 1) ^ 0x82f63b78u : c >> 1;
    t[i] = c;
  }
  return t;
}
constexpr auto kCrcTable = make_crc_table();

}  // namespace

uint32_t crc32c(const void* data, size_t n, uint32_t crc) {
  const auto* p = static_cast<const unsigned char*>(data);
  crc = ~crc;
  for (size_t i = 0; i < n; ++i) crc = kCrcTable[(crc ^ p[i]) & 0xff] ^ (crc >> 8);
  return ~crc;
}

namespace {

// ---- little helpers ------------------------------------------------------------

[[noreturn]] void die(const std::string& what) {
  throw std::runtime_error(what + ": " + std::strerror(errno));
}

void put32(std::string& s, uint32_t v) {
  for (int i = 0; i < 4; ++i) s.push_back(static_cast<char>(v >> (8 * i)));
}
void put64(std::string& s, uint64_t v) {
  for (int i = 0; i < 8; ++i) s.push_back(static_cast<char>(v >> (8 * i)));
}
uint32_t get32(const char* p) {
  uint32_t v = 0;
  for (int i = 0; i < 4; ++i) v |= static_cast<uint32_t>(static_cast<unsigned char>(p[i])) << (8 * i);
  return v;
}
uint64_t get64(const char* p) {
  uint64_t v = 0;
  for (int i = 0; i < 8; ++i) v |= static_cast<uint64_t>(static_cast<unsigned char>(p[i])) << (8 * i);
  return v;
}

void write_all(int fd, const std::string& s) {
  size_t off = 0;
  while (off < s.size()) {
    const ssize_t n = ::write(fd, s.data() + off, s.size() - off);
    if (n < 0) {
      if (errno == EINTR) continue;
      die("write");
    }
    off += static_cast<size_t>(n);
  }
}

bool read_file(const std::string& path, std::string& out) {
  const int fd = ::open(path.c_str(), O_RDONLY | O_CLOEXEC);
  if (fd < 0) {
    if (errno == ENOENT) return false;
    die("open " + path);
  }
  out.clear();
  char buf[1 << 16];
  for (;;) {
    const ssize_t n = ::read(fd, buf, sizeof buf);
    if (n < 0) {
      if (errno == EINTR) continue;
      ::close(fd);
      die("read " + path);
    }
    if (n == 0) break;
    out.append(buf, static_cast<size_t>(n));
  }
  ::close(fd);
  return true;
}

void fsync_dir(const std::string& dir) {
  const int fd = ::open(dir.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC);
  if (fd < 0) die("open dir " + dir);
  if (::fsync(fd) != 0) die("fsync dir " + dir);
  ::close(fd);
}

// write to path.tmp, fsync, rename over path, fsync the directory. after this
// returns, either the old or the new contents survive a crash, never a mix.
void replace_file(const std::string& dir, const std::string& name, const std::string& contents) {
  const std::string path = dir + "/" + name;
  const std::string tmp = path + ".tmp";
  const int fd = ::open(tmp.c_str(), O_WRONLY | O_CREAT | O_TRUNC | O_CLOEXEC, 0644);
  if (fd < 0) die("open " + tmp);
  write_all(fd, contents);
  if (::fsync(fd) != 0) die("fsync " + tmp);
  ::close(fd);
  if (::rename(tmp.c_str(), path.c_str()) != 0) die("rename " + tmp);
  fsync_dir(dir);
}

// a framed blob: [len][crc][payload], used for every file so a torn or
// corrupted write is always detectable
std::string frame(const std::string& payload) {
  std::string r;
  put32(r, static_cast<uint32_t>(payload.size()));
  put32(r, crc32c(payload.data(), payload.size()));
  r += payload;
  return r;
}

// returns false on a short or corrupt frame
bool unframe(const std::string& buf, size_t& off, std::string& payload) {
  if (buf.size() - off < 8) return false;
  const uint32_t len = get32(buf.data() + off);
  const uint32_t crc = get32(buf.data() + off + 4);
  if (buf.size() - off - 8 < len) return false;
  if (crc32c(buf.data() + off + 8, len) != crc) return false;
  payload.assign(buf, off + 8, len);
  off += 8 + len;
  return true;
}

enum RecordType : uint8_t {
  kAppend = 1,
  kTruncate = 2,
  kBase = 3,  // first record of a rewritten wal: the snapshot index it starts after
};

std::string encode_entry(const Entry& e) {
  std::string p;
  p.push_back(static_cast<char>(kAppend));
  put64(p, e.term);
  put64(p, e.index);
  p.push_back(static_cast<char>(e.kind));
  p += e.data;
  return frame(p);
}

std::string encode_truncate(Index from) {
  std::string p;
  p.push_back(static_cast<char>(kTruncate));
  put64(p, from);
  return frame(p);
}

std::string encode_base(Index base) {
  std::string p;
  p.push_back(static_cast<char>(kBase));
  put64(p, base);
  return frame(p);
}

void apply_truncate(std::vector<Entry>& log, Index base, Index from) {
  if (from <= base + 1) {
    log.clear();
    return;
  }
  const size_t keep = static_cast<size_t>(from - base - 1);
  if (keep < log.size()) log.resize(keep);
}

}  // namespace

// ---- FileStorage --------------------------------------------------------------------

FileStorage::FileStorage(std::string dir) : dir_(std::move(dir)) {
  if (::mkdir(dir_.c_str(), 0755) != 0 && errno != EEXIST) die("mkdir " + dir_);
}

FileStorage::~FileStorage() {
  if (wal_fd_ >= 0) ::close(wal_fd_);
}

void FileStorage::open_wal() {
  if (wal_fd_ >= 0) ::close(wal_fd_);
  const std::string path = dir_ + "/wal";
  wal_fd_ = ::open(path.c_str(), O_WRONLY | O_CREAT | O_APPEND | O_CLOEXEC, 0644);
  if (wal_fd_ < 0) die("open " + path);
}

Storage::State FileStorage::load() {
  State st;
  std::string buf, payload;

  if (read_file(dir_ + "/hardstate", buf)) {
    size_t off = 0;
    // hardstate is replaced atomically, so a bad frame here is real corruption
    KESTREL_CHECK(unframe(buf, off, payload) && payload.size() == 12);
    st.hard.term = get64(payload.data());
    st.hard.vote = get32(payload.data() + 8);
  }
  bool keep_suffix = true;
  if (read_file(dir_ + "/snapshot", buf)) {
    size_t off = 0;
    KESTREL_CHECK(unframe(buf, off, payload) && payload.size() >= 17);
    st.snapshot.index = get64(payload.data());
    st.snapshot.term = get64(payload.data() + 8);
    keep_suffix = payload[16] != 0;
    st.snapshot.data.assign(payload, 17);
  }

  torn_bytes_ = 0;
  if (read_file(dir_ + "/wal", buf)) {
    size_t off = 0;
    const Index base = st.snapshot.index;
    Index wal_base = 0;
    bool first = true;
    bool ignore = false;
    while (off < buf.size()) {
      const size_t at = off;
      if (!unframe(buf, off, payload) || payload.empty()) {
        // torn tail: cut it off so new records don't land behind garbage
        torn_bytes_ = buf.size() - at;
        if (::truncate((dir_ + "/wal").c_str(), static_cast<off_t>(at)) != 0) die("truncate wal");
        break;
      }
      const uint8_t type = static_cast<uint8_t>(payload[0]);
      if (first) {
        first = false;
        if (type == kBase && payload.size() == 9) wal_base = get64(payload.data() + 1);
        // We crashed after replacing the snapshot but before rewriting the
        // wal, so this is the old wal. Its entries past the snapshot are
        // still good if the snapshot came from local compaction (they're
        // acked entries we must not lose), and garbage if the snapshot came
        // from the leader and replaced a conflicting log.
        if (wal_base < base && !keep_suffix) ignore = true;
        if (type == kBase) continue;
      }
      if (ignore) continue;
      if (type == kAppend && payload.size() >= 18) {
        Entry e;
        e.term = get64(payload.data() + 1);
        e.index = get64(payload.data() + 9);
        e.kind = static_cast<EntryKind>(payload[17]);
        e.data.assign(payload, 18);
        if (e.index <= base) continue;  // covered by the snapshot
        KESTREL_CHECK(e.index == base + st.entries.size() + 1);
        st.entries.push_back(std::move(e));
      } else if (type == kTruncate && payload.size() == 9) {
        apply_truncate(st.entries, base, get64(payload.data() + 1));
      } else {
        KESTREL_CHECK(false && "unknown wal record");
      }
    }
  }

  hard_ = st.hard;
  snap_ = st.snapshot;
  mirror_ = st.entries;
  wal_buf_.clear();
  hard_dirty_ = snap_dirty_ = false;
  open_wal();
  return st;
}

void FileStorage::save_hard_state(const HardState& hs) {
  hard_ = hs;
  hard_dirty_ = true;
}

void FileStorage::append(const std::vector<Entry>& entries) {
  for (const Entry& e : entries) {
    KESTREL_CHECK(e.index == snap_.index + mirror_.size() + 1);
    wal_buf_ += encode_entry(e);
    mirror_.push_back(e);
  }
}

void FileStorage::truncate_from(Index index) {
  // truncating right after a pending snapshot means the old suffix is dead
  if (snap_dirty_ && index <= snap_.index + 1) snap_keep_suffix_ = false;
  wal_buf_ += encode_truncate(index);
  apply_truncate(mirror_, snap_.index, index);
}

void FileStorage::save_snapshot(const Snapshot& snap) {
  if (snap.index <= snap_.index) return;
  // same rule as MemStorage: keep the suffix only if it continues the snapshot
  std::vector<Entry> rest;
  snap_keep_suffix_ = snap.index <= snap_.index + mirror_.size();
  if (snap_keep_suffix_) {
    for (Entry& e : mirror_)
      if (e.index > snap.index) rest.push_back(std::move(e));
  }
  mirror_ = std::move(rest);
  snap_ = snap;
  snap_dirty_ = true;
}

void FileStorage::sync() {
  if (hard_dirty_) {
    std::string p;
    put64(p, hard_.term);
    put32(p, hard_.vote);
    replace_file(dir_, "hardstate", frame(p));
    hard_dirty_ = false;
  }
  if (snap_dirty_) {
    std::string p;
    put64(p, snap_.index);
    put64(p, snap_.term);
    p.push_back(snap_keep_suffix_ ? 1 : 0);
    p += snap_.data;
    replace_file(dir_, "snapshot", frame(p));
    // the old wal still has entries the snapshot covers; rewrite it with just
    // the live suffix (and whatever is pending, which mirror_ already includes)
    rewrite_wal(mirror_);
    wal_buf_.clear();
    snap_dirty_ = false;
    return;
  }
  if (!wal_buf_.empty()) {
    write_all(wal_fd_, wal_buf_);
    if (::fdatasync(wal_fd_) != 0) die("fdatasync wal");
    wal_buf_.clear();
  }
}

void FileStorage::rewrite_wal(const std::vector<Entry>& entries) {
  std::string all = encode_base(snap_.index);
  for (const Entry& e : entries) all += encode_entry(e);
  replace_file(dir_, "wal", all);
  open_wal();
}

}  // namespace kestrel::raft
