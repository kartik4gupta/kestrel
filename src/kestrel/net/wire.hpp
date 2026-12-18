#pragma once

// Framing and the tiny client protocol used by kestreld and kestrel-load.
//
//   frame := u32 len | u8 kind | payload[len - 1]
//
// One TCP port per node serves both peers (kind Raft) and clients (Request,
// Status). Everything is little-endian.

#include <cstdint>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include "kestrel/engine/exchange.hpp"
#include "kestrel/raft/types.hpp"

namespace kestrel::net {

enum class Kind : uint8_t {
  Raft = 1,
  Request = 2,   // payload: encode(Command)
  Response = 3,  // payload: Reply
  Status = 4,    // payload: empty
  StatusReply = 5,
};

constexpr uint32_t kMaxFrame = 64u << 20;

std::string frame(Kind k, std::string_view payload);

struct Frame {
  Kind kind;
  std::string payload;
};

// pulls complete frames off the front of `buf`; sets `bad` on a malformed
// length so the caller can drop the connection
std::vector<Frame> take_frames(std::string& buf, bool& bad);

struct Reply {
  uint64_t client = 0;
  uint64_t seq = 0;
  bool not_leader = false;
  raft::NodeId leader_hint = raft::kNobody;
  Result result;
};

std::string encode_reply(const Reply& r);
std::optional<Reply> decode_reply(std::string_view s);

struct StatusInfo {
  raft::NodeId id = 0;
  uint8_t role = 0;  // raft::Role
  raft::Term term = 0;
  raft::NodeId leader = 0;
  raft::Index commit = 0;
  raft::Index applied = 0;
  raft::Index snapshot = 0;
  uint64_t digest = 0;
};

std::string encode_status(const StatusInfo& s);
std::optional<StatusInfo> decode_status(std::string_view s);

// "1=127.0.0.1:7001,2=127.0.0.1:7002" -> addresses by node id
struct Addr {
  raft::NodeId id;
  std::string host;
  uint16_t port;
};
std::optional<std::vector<Addr>> parse_cluster(std::string_view spec);

// ---- sockets ----------------------------------------------------------------------

struct Conn {
  int fd = -1;
  std::string in;
  std::string out;
  bool connecting = false;
};

int listen_tcp(const std::string& host, uint16_t port);
int connect_tcp(const std::string& host, uint16_t port, bool& in_progress);  // non-blocking
int accept_tcp(int listen_fd);
// read whatever is available; false means the peer closed or errored
bool read_some(Conn& c);
// write as much as the socket takes; false on error
bool write_some(Conn& c);
// finish a non-blocking connect; false if it failed
bool finish_connect(Conn& c);
void close_conn(Conn& c);

}  // namespace kestrel::net
