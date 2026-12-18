#pragma once

#include <cstdint>
#include <memory>
#include <string>
#include <vector>

namespace kestrel::raft {

using NodeId = uint32_t;  // 0 means "nobody"
using Term = uint64_t;
using Index = uint64_t;

constexpr NodeId kNobody = 0;

enum class EntryKind : uint8_t {
  Normal = 0,
  Noop = 1,  // appended by every new leader so it can commit entries from older terms
};

struct Entry {
  Term term = 0;
  Index index = 0;
  EntryKind kind = EntryKind::Normal;
  std::string data;

  bool operator==(const Entry&) const = default;
};

struct Snapshot {
  Index index = 0;  // last log index covered
  Term term = 0;    // term of that entry
  std::string data;
};

struct HardState {
  Term term = 0;
  NodeId vote = kNobody;
  bool operator==(const HardState&) const = default;
};

enum class MsgType : uint8_t {
  PreVote,
  PreVoteResp,
  Vote,
  VoteResp,
  Append,
  AppendResp,
  InstallSnapshot,
};

// One message struct for everything; unused fields stay zero. The sim passes
// these around by value, a real transport would serialize them.
struct Message {
  MsgType type{};
  NodeId from = kNobody;
  NodeId to = kNobody;
  Term term = 0;

  // Vote/PreVote: candidate's last log entry. Append: entry preceding `entries`.
  Index log_index = 0;
  Term log_term = 0;

  bool reject = false;

  // Append
  std::vector<Entry> entries;
  Index commit = 0;

  // AppendResp: on success the follower's match index, on reject the
  // log_index that was refused. hints let the leader skip a whole term at once.
  Index index = 0;
  Index hint_index = 0;
  Term hint_term = 0;

  // InstallSnapshot (shared so fan-out doesn't copy the payload)
  std::shared_ptr<const Snapshot> snapshot;
};

inline const char* to_string(MsgType t) {
  switch (t) {
    case MsgType::PreVote: return "PreVote";
    case MsgType::PreVoteResp: return "PreVoteResp";
    case MsgType::Vote: return "Vote";
    case MsgType::VoteResp: return "VoteResp";
    case MsgType::Append: return "Append";
    case MsgType::AppendResp: return "AppendResp";
    case MsgType::InstallSnapshot: return "InstallSnapshot";
  }
  return "?";
}

}  // namespace kestrel::raft
