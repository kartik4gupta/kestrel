#include "kestrel/net/wire.hpp"

#include <arpa/inet.h>
#include <fcntl.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <sys/socket.h>
#include <unistd.h>

#include <cerrno>
#include <cstring>
#include <stdexcept>

namespace kestrel::net {

namespace {

void put8(std::string& s, uint8_t v) { s.push_back(static_cast<char>(v)); }
void put32(std::string& s, uint32_t v) {
  for (int i = 0; i < 4; ++i) put8(s, static_cast<uint8_t>(v >> (8 * i)));
}
void put64(std::string& s, uint64_t v) {
  for (int i = 0; i < 8; ++i) put8(s, static_cast<uint8_t>(v >> (8 * i)));
}

struct Rd {
  std::string_view s;
  size_t p = 0;
  bool ok = true;
  uint8_t u8() {
    if (p >= s.size()) {
      ok = false;
      return 0;
    }
    return static_cast<uint8_t>(s[p++]);
  }
  uint32_t u32() {
    uint32_t v = 0;
    for (int i = 0; i < 4; ++i) v |= static_cast<uint32_t>(u8()) << (8 * i);
    return v;
  }
  uint64_t u64() {
    uint64_t v = 0;
    for (int i = 0; i < 8; ++i) v |= static_cast<uint64_t>(u8()) << (8 * i);
    return v;
  }
};

uint32_t get32(const char* p) {
  uint32_t v = 0;
  for (int i = 0; i < 4; ++i) v |= static_cast<uint32_t>(static_cast<unsigned char>(p[i])) << (8 * i);
  return v;
}

void set_nonblocking(int fd) {
  const int fl = ::fcntl(fd, F_GETFL, 0);
  ::fcntl(fd, F_SETFL, fl | O_NONBLOCK);
}

void set_nodelay(int fd) {
  int one = 1;
  ::setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof one);
}

sockaddr_in make_addr(const std::string& host, uint16_t port) {
  sockaddr_in a{};
  a.sin_family = AF_INET;
  a.sin_port = htons(port);
  if (::inet_pton(AF_INET, host.c_str(), &a.sin_addr) != 1) throw std::runtime_error("bad address " + host);
  return a;
}

}  // namespace

std::string frame(Kind k, std::string_view payload) {
  std::string f;
  f.reserve(payload.size() + 5);
  put32(f, static_cast<uint32_t>(payload.size() + 1));
  put8(f, static_cast<uint8_t>(k));
  f.append(payload);
  return f;
}

std::vector<Frame> take_frames(std::string& buf, bool& bad) {
  std::vector<Frame> out;
  size_t off = 0;
  bad = false;
  while (buf.size() - off >= 4) {
    const uint32_t len = get32(buf.data() + off);
    if (len == 0 || len > kMaxFrame) {
      bad = true;
      break;
    }
    if (buf.size() - off - 4 < len) break;
    Frame f;
    f.kind = static_cast<Kind>(static_cast<uint8_t>(buf[off + 4]));
    f.payload.assign(buf, off + 5, len - 1);
    out.push_back(std::move(f));
    off += 4 + len;
  }
  buf.erase(0, off);
  return out;
}

std::string encode_reply(const Reply& r) {
  std::string s;
  put64(s, r.client);
  put64(s, r.seq);
  put8(s, r.not_leader);
  put32(s, r.leader_hint);
  const Result& x = r.result;
  put8(s, static_cast<uint8_t>(x.status));
  put8(s, static_cast<uint8_t>(x.reject));
  put64(s, x.index);
  put64(s, x.order);
  put64(s, static_cast<uint64_t>(x.filled));
  put64(s, static_cast<uint64_t>(x.resting));
  put32(s, x.events);
  put64(s, x.events_hash);
  put8(s, x.duplicate);
  return s;
}

std::optional<Reply> decode_reply(std::string_view s) {
  Rd r{s};
  Reply y;
  y.client = r.u64();
  y.seq = r.u64();
  y.not_leader = r.u8() != 0;
  y.leader_hint = r.u32();
  Result& x = y.result;
  x.status = static_cast<Status>(r.u8());
  x.reject = static_cast<Reject>(r.u8());
  x.index = r.u64();
  x.order = r.u64();
  x.filled = static_cast<Qty>(r.u64());
  x.resting = static_cast<Qty>(r.u64());
  x.events = r.u32();
  x.events_hash = r.u64();
  x.duplicate = r.u8() != 0;
  if (!r.ok || r.p != s.size()) return std::nullopt;
  return y;
}

std::string encode_status(const StatusInfo& st) {
  std::string s;
  put32(s, st.id);
  put8(s, st.role);
  put64(s, st.term);
  put32(s, st.leader);
  put64(s, st.commit);
  put64(s, st.applied);
  put64(s, st.snapshot);
  put64(s, st.digest);
  return s;
}

std::optional<StatusInfo> decode_status(std::string_view s) {
  Rd r{s};
  StatusInfo st;
  st.id = r.u32();
  st.role = r.u8();
  st.term = r.u64();
  st.leader = r.u32();
  st.commit = r.u64();
  st.applied = r.u64();
  st.snapshot = r.u64();
  st.digest = r.u64();
  if (!r.ok || r.p != s.size()) return std::nullopt;
  return st;
}

std::optional<std::vector<Addr>> parse_cluster(std::string_view spec) try {
  std::vector<Addr> out;
  while (!spec.empty()) {
    const size_t comma = spec.find(',');
    std::string_view item = spec.substr(0, comma);
    spec = comma == std::string_view::npos ? std::string_view{} : spec.substr(comma + 1);
    const size_t eq = item.find('=');
    const size_t colon = item.rfind(':');
    if (eq == std::string_view::npos || colon == std::string_view::npos || colon < eq) return std::nullopt;
    Addr a;
    a.id = static_cast<raft::NodeId>(std::stoul(std::string(item.substr(0, eq))));
    a.host = std::string(item.substr(eq + 1, colon - eq - 1));
    a.port = static_cast<uint16_t>(std::stoul(std::string(item.substr(colon + 1))));
    if (a.id == raft::kNobody) return std::nullopt;
    out.push_back(a);
  }
  if (out.empty()) return std::nullopt;
  return out;
} catch (const std::exception&) {
  return std::nullopt;  // stoul on a non-number
}

// ---- sockets ----------------------------------------------------------------------

int listen_tcp(const std::string& host, uint16_t port) {
  const int fd = ::socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0);
  if (fd < 0) throw std::runtime_error("socket");
  int one = 1;
  ::setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof one);
  sockaddr_in a = make_addr(host, port);
  if (::bind(fd, reinterpret_cast<sockaddr*>(&a), sizeof a) != 0)
    throw std::runtime_error("bind " + host + ":" + std::to_string(port) + ": " + std::strerror(errno));
  if (::listen(fd, 128) != 0) throw std::runtime_error("listen");
  set_nonblocking(fd);
  return fd;
}

int connect_tcp(const std::string& host, uint16_t port, bool& in_progress) {
  const int fd = ::socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0);
  if (fd < 0) return -1;
  set_nonblocking(fd);
  set_nodelay(fd);
  sockaddr_in a = make_addr(host, port);
  in_progress = false;
  if (::connect(fd, reinterpret_cast<sockaddr*>(&a), sizeof a) != 0) {
    if (errno != EINPROGRESS) {
      ::close(fd);
      return -1;
    }
    in_progress = true;
  }
  return fd;
}

int accept_tcp(int listen_fd) {
  const int fd = ::accept4(listen_fd, nullptr, nullptr, SOCK_NONBLOCK | SOCK_CLOEXEC);
  if (fd >= 0) set_nodelay(fd);
  return fd;
}

bool read_some(Conn& c) {
  char buf[1 << 16];
  for (;;) {
    const ssize_t n = ::read(c.fd, buf, sizeof buf);
    if (n > 0) {
      c.in.append(buf, static_cast<size_t>(n));
      if (static_cast<size_t>(n) < sizeof buf) return true;
      continue;
    }
    if (n == 0) return false;
    if (errno == EAGAIN || errno == EWOULDBLOCK) return true;
    if (errno == EINTR) continue;
    return false;
  }
}

bool write_some(Conn& c) {
  while (!c.out.empty()) {
    const ssize_t n = ::send(c.fd, c.out.data(), c.out.size(), MSG_NOSIGNAL);
    if (n > 0) {
      c.out.erase(0, static_cast<size_t>(n));
      continue;
    }
    if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) return true;
    if (n < 0 && errno == EINTR) continue;
    return false;
  }
  return true;
}

bool finish_connect(Conn& c) {
  int err = 0;
  socklen_t len = sizeof err;
  if (::getsockopt(c.fd, SOL_SOCKET, SO_ERROR, &err, &len) != 0 || err != 0) return false;
  c.connecting = false;
  return true;
}

void close_conn(Conn& c) {
  if (c.fd >= 0) ::close(c.fd);
  c.fd = -1;
  c.in.clear();
  c.out.clear();
  c.connecting = false;
}

}  // namespace kestrel::net
