#pragma once

#include <map>
#include <optional>
#include <vector>

#include "kestrel/common/rng.hpp"
#include "kestrel/raft/storage.hpp"
#include "kestrel/raft/types.hpp"

namespace kestrel::raft {

// Deliberately broken behaviour, used to show that the simulator catches real
// Raft mistakes. All off in normal operation.
struct Bugs {
  // count replicas to commit entries from earlier terms (the Figure 8 problem
  // in the Raft paper, section 5.4.2)
  bool commit_old_terms = false;
  // never write votedFor to disk, so a node that crashes and restarts can vote
  // twice in the same term
  bool forget_vote = false;
  // skip the noop a new leader appends; combined with commit_old_terms this
  // makes the Figure 8 window much wider
  bool skip_leader_noop = false;
};

struct Config {
  NodeId id = kNobody;
  std::vector<NodeId> voters;  // full membership, including id
  int election_min = 10;       // ticks; actual timeout is uniform in [min, max)
  int election_max = 20;
  int heartbeat = 2;
  size_t max_batch = 64;  // entries per Append
  bool pre_vote = true;
  bool check_quorum = true;
  uint64_t seed = 1;  // for the randomized election timeout
  // a node that is told to overwrite a committed entry has proof that Raft's
  // safety argument broke. in production that should kill the process; the
  // simulator turns this off and reports it instead.
  bool abort_on_violation = true;
  Bugs bugs;
};

enum class Role : uint8_t { Follower, PreCandidate, Candidate, Leader };

inline const char* to_string(Role r) {
  switch (r) {
    case Role::Follower: return "follower";
    case Role::PreCandidate: return "pre-candidate";
    case Role::Candidate: return "candidate";
    case Role::Leader: return "leader";
  }
  return "?";
}

// A Raft node as a pure state machine. No threads, sockets or clocks: the
// caller feeds it ticks and messages and drains outgoing messages, committed
// entries and snapshots to install. That is what makes it possible to run it
// inside a deterministic simulator, and the same object is meant to sit behind
// a real network loop.
//
// Includes PreVote and CheckQuorum (Ongaro's thesis, 9.6), the leader noop,
// conflict-term hints for fast log backtracking, optimistic pipelining for
// healthy followers, and snapshot-based log compaction.
class Node {
 public:
  Node(const Config& cfg, Storage& storage);

  void tick();
  void step(const Message& m);

  // Appends a command if this node is leader. Returns its index, or 0.
  Index propose(std::string data);
  // Group commit: append several commands with one sync and one round of
  // Append messages. Returns the index of the first, or 0 if not leader.
  Index propose_batch(std::vector<std::string> data);

  // If a snapshot arrived from the leader (or was loaded at startup) the state
  // machine must be reset to it before applying anything else.
  std::optional<Snapshot> take_snapshot();
  std::vector<Entry> take_committed(size_t max = SIZE_MAX);
  std::vector<Message> take_messages();

  // The application captured its state as of `index` (<= applied()). Entries
  // up to there can be dropped.
  void compact(Index index, std::string data);

  NodeId id() const { return cfg_.id; }
  Role role() const { return role_; }
  Term term() const { return term_; }
  NodeId leader() const { return leader_; }
  Index commit_index() const { return commit_; }
  Index applied() const { return applied_; }
  Index last_index() const { return snap_->index + log_.size(); }
  Index snapshot_index() const { return snap_->index; }
  std::optional<Term> term_at(Index i) const;
  // for invariant checks in the simulator
  const std::vector<Entry>& log_entries() const { return log_; }
  const std::string& violation() const { return violation_; }

 private:
  struct Progress {
    Index match = 0;
    Index next = 1;
    bool probing = true;  // send one batch and wait, until we find the match point
    bool active = false;  // heard from it since the last check-quorum round
    int snapshot_wait = 0;  // ticks before we may resend a snapshot that's in flight
  };

  Term last_term() const { return log_.empty() ? snap_->term : log_.back().term; }
  size_t quorum() const { return cfg_.voters.size() / 2 + 1; }
  const Entry& entry(Index i) const { return log_[static_cast<size_t>(i - snap_->index - 1)]; }

  void become_follower(Term term, NodeId leader);
  void become_leader();
  void campaign(bool pre);
  void reset_election_timer();

  void handle_vote(const Message& m);
  void handle_vote_resp(const Message& m);
  void handle_append(const Message& m);
  void handle_append_resp(const Message& m);
  void handle_snapshot(const Message& m);

  void send(Message m);
  void send_append(NodeId to, bool heartbeat = false);
  void broadcast_append();
  void maybe_commit();
  void append_local(Entry e);
  void truncate_local(Index from);
  void persist_hard_state();
  void flush();

  Config cfg_;
  Storage& storage_;
  Rng rng_;

  Role role_ = Role::Follower;
  Term term_ = 0;
  NodeId vote_ = kNobody;
  NodeId leader_ = kNobody;

  std::shared_ptr<const Snapshot> snap_;
  std::vector<Entry> log_;  // entries after snap_->index
  Index commit_ = 0;
  Index applied_ = 0;
  std::optional<Snapshot> pending_snapshot_;

  int election_elapsed_ = 0;
  int heartbeat_elapsed_ = 0;
  int election_timeout_ = 0;

  std::map<NodeId, bool> votes_;
  std::map<NodeId, Progress> progress_;
  std::vector<Message> outbox_;
  bool dirty_ = false;
  std::string violation_;
};

}  // namespace kestrel::raft
