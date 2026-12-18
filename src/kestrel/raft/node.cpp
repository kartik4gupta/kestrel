#include "kestrel/raft/node.hpp"

#include <algorithm>
#include <string>

#include "kestrel/common/check.hpp"

namespace kestrel::raft {

Node::Node(const Config& cfg, Storage& storage)
    : cfg_(cfg), storage_(storage), rng_(cfg.seed * 0x9e3779b97f4a7c15ULL + cfg.id) {
  KESTREL_CHECK(cfg_.id != kNobody);
  KESTREL_CHECK(std::find(cfg_.voters.begin(), cfg_.voters.end(), cfg_.id) != cfg_.voters.end());
  KESTREL_CHECK(cfg_.election_min > cfg_.heartbeat && cfg_.election_max > cfg_.election_min);

  Storage::State st = storage_.load();
  term_ = st.hard.term;
  vote_ = st.hard.vote;
  snap_ = std::make_shared<const Snapshot>(st.snapshot);
  log_ = std::move(st.entries);
  for (size_t i = 0; i < log_.size(); ++i) KESTREL_CHECK(log_[i].index == snap_->index + i + 1);

  // only the snapshot is known to be committed after a restart; the rest of
  // the commit index is relearned from the leader
  commit_ = snap_->index;
  applied_ = snap_->index;
  if (snap_->index > 0) {
    pending_snapshot_ = *snap_;
    applied_ = 0;
  }
  reset_election_timer();
}

std::optional<Term> Node::term_at(Index i) const {
  if (i == snap_->index) return snap_->term;
  if (i < snap_->index || i > last_index()) return std::nullopt;
  return entry(i).term;
}

void Node::reset_election_timer() {
  election_elapsed_ = 0;
  election_timeout_ = static_cast<int>(rng_.range(cfg_.election_min, cfg_.election_max - 1));
}

void Node::persist_hard_state() {
  HardState hs{term_, cfg_.bugs.forget_vote ? kNobody : vote_};
  storage_.save_hard_state(hs);
  dirty_ = true;
}

void Node::flush() {
  if (dirty_) {
    storage_.sync();
    dirty_ = false;
  }
}

void Node::send(Message m) {
  m.from = cfg_.id;
  if (m.term == 0) m.term = term_;
  outbox_.push_back(std::move(m));
}

std::vector<Message> Node::take_messages() {
  std::vector<Message> out;
  out.swap(outbox_);
  return out;
}

// ---- roles ------------------------------------------------------------------

void Node::become_follower(Term term, NodeId leader) {
  if (term > term_) {
    term_ = term;
    vote_ = kNobody;
    persist_hard_state();
  }
  const bool was_leader = role_ == Role::Leader;
  role_ = Role::Follower;
  leader_ = leader;
  votes_.clear();
  // Only reset the election timer when we actually heard from a leader (or
  // stopped being one). Figure 2 in the paper is precise about this and I
  // wasn't: resetting on *any* higher term let a node with a stale log and a
  // fast clock livelock the cluster -- it kept starting elections it could
  // never win, and every vote request pushed everyone else's timer back so
  // the nodes that could win never got to try. (simulator, seed 1003)
  if (leader != kNobody || was_leader) reset_election_timer();
}

void Node::become_leader() {
  role_ = Role::Leader;
  leader_ = cfg_.id;
  votes_.clear();
  heartbeat_elapsed_ = 0;
  election_elapsed_ = 0;
  progress_.clear();
  for (NodeId p : cfg_.voters) {
    Progress pr;
    pr.next = last_index() + 1;
    pr.match = p == cfg_.id ? last_index() : 0;
    pr.active = true;
    progress_[p] = pr;
  }
  if (!cfg_.bugs.skip_leader_noop) {
    Entry noop;
    noop.term = term_;
    noop.index = last_index() + 1;
    noop.kind = EntryKind::Noop;
    append_local(std::move(noop));
    progress_[cfg_.id].match = last_index();
  }
  if (cfg_.voters.size() == 1) maybe_commit();
  broadcast_append();
}

void Node::campaign(bool pre) {
  Term vote_term;
  if (pre) {
    role_ = Role::PreCandidate;
    vote_term = term_ + 1;  // the term we'd use, not yet adopted
  } else {
    role_ = Role::Candidate;
    ++term_;
    vote_ = cfg_.id;
    persist_hard_state();
    vote_term = term_;
  }
  leader_ = kNobody;
  votes_.clear();
  votes_[cfg_.id] = true;
  reset_election_timer();

  if (votes_.size() >= quorum()) {
    if (pre) campaign(false);
    else become_leader();
    return;
  }
  for (NodeId p : cfg_.voters) {
    if (p == cfg_.id) continue;
    Message m;
    m.type = pre ? MsgType::PreVote : MsgType::Vote;
    m.to = p;
    m.term = vote_term;
    m.log_index = last_index();
    m.log_term = last_term();
    send(std::move(m));
  }
}

// ---- driving ------------------------------------------------------------------

void Node::tick() {
  if (role_ == Role::Leader) {
    ++heartbeat_elapsed_;
    ++election_elapsed_;
    if (election_elapsed_ >= cfg_.election_min) {
      election_elapsed_ = 0;
      if (cfg_.check_quorum) {
        size_t active = 0;
        for (auto& [id, pr] : progress_) {
          if (id == cfg_.id || pr.active) ++active;
          pr.active = false;
        }
        if (active < quorum()) {
          // we can't reach a majority, so someone else may be leading by now.
          // stepping down stops us from accepting writes that can't commit.
          become_follower(term_, kNobody);
          flush();
          return;
        }
      }
    }
    for (auto& [id, pr] : progress_)
      if (pr.snapshot_wait > 0) --pr.snapshot_wait;
    if (heartbeat_elapsed_ >= cfg_.heartbeat) {
      heartbeat_elapsed_ = 0;
      broadcast_append();
    }
  } else {
    if (++election_elapsed_ >= election_timeout_) campaign(cfg_.pre_vote);
  }
  flush();
}

void Node::step(const Message& m) {
  if (m.term > term_) {
    const bool vote_req = m.type == MsgType::Vote || m.type == MsgType::PreVote;
    if (vote_req && cfg_.check_quorum && leader_ != kNobody && election_elapsed_ < cfg_.election_min) {
      // we heard from a live leader recently; don't let a partitioned node
      // that just came back disrupt the cluster
      return;
    }
    if (m.type == MsgType::PreVote) {
      // pre-votes never change our term
    } else if (m.type == MsgType::PreVoteResp && !m.reject) {
      // a granted pre-vote carries the term the candidate *will* use
    } else {
      const bool from_leader = m.type == MsgType::Append || m.type == MsgType::InstallSnapshot;
      become_follower(m.term, from_leader ? m.from : kNobody);
    }
  } else if (m.term < term_) {
    if ((cfg_.check_quorum || cfg_.pre_vote) &&
        (m.type == MsgType::Append || m.type == MsgType::InstallSnapshot)) {
      // tell a stale leader about the newer term so it steps down. with
      // check-quorum the rest of the cluster ignores our vote requests while
      // that leader is alive, so this reply is the only way out.
      //
      // InstallSnapshot has to be covered too: a leader that is probing us
      // sends nothing else, so if we only answered Append we'd sit at a higher
      // term forever while it kept resending the snapshot. (found by the
      // simulator, seed 349)
      Message r;
      r.type = MsgType::AppendResp;
      r.to = m.from;
      r.reject = true;
      r.index = m.log_index;
      send(std::move(r));
    } else if (m.type == MsgType::PreVote) {
      Message r;
      r.type = MsgType::PreVoteResp;
      r.to = m.from;
      r.reject = true;
      send(std::move(r));
    }
    flush();
    return;
  }

  switch (m.type) {
    case MsgType::PreVote:
    case MsgType::Vote: handle_vote(m); break;
    case MsgType::PreVoteResp:
    case MsgType::VoteResp: handle_vote_resp(m); break;
    case MsgType::Append:
      if (role_ != Role::Leader) handle_append(m);
      break;
    case MsgType::AppendResp:
      if (role_ == Role::Leader) handle_append_resp(m);
      break;
    case MsgType::InstallSnapshot:
      if (role_ != Role::Leader) handle_snapshot(m);
      break;
  }
  flush();
}

// ---- elections ------------------------------------------------------------------

void Node::handle_vote(const Message& m) {
  const bool pre = m.type == MsgType::PreVote;
  const bool can_vote = vote_ == m.from || (vote_ == kNobody && leader_ == kNobody) || (pre && m.term > term_);
  const bool up_to_date =
      m.log_term > last_term() || (m.log_term == last_term() && m.log_index >= last_index());

  Message r;
  r.type = pre ? MsgType::PreVoteResp : MsgType::VoteResp;
  r.to = m.from;
  if (can_vote && up_to_date) {
    r.term = m.term;
    r.reject = false;
    if (!pre) {
      vote_ = m.from;
      persist_hard_state();
      reset_election_timer();
    }
  } else {
    r.term = term_;
    r.reject = true;
  }
  send(std::move(r));
}

void Node::handle_vote_resp(const Message& m) {
  const bool pre = m.type == MsgType::PreVoteResp;
  if (pre && role_ != Role::PreCandidate) return;
  if (!pre && role_ != Role::Candidate) return;
  votes_[m.from] = !m.reject;
  size_t granted = 0, rejected = 0;
  for (auto& [id, ok] : votes_) (ok ? granted : rejected)++;
  if (granted >= quorum()) {
    if (pre) campaign(false);
    else become_leader();
  } else if (rejected >= quorum()) {
    become_follower(term_, kNobody);
  }
}

// ---- replication: follower side ---------------------------------------------------

void Node::append_local(Entry e) {
  KESTREL_CHECK(e.index == last_index() + 1);
  storage_.append({e});
  log_.push_back(std::move(e));
  dirty_ = true;
}

void Node::truncate_local(Index from) {
  if (from <= commit_) {
    // never throw away committed entries
    if (cfg_.abort_on_violation) KESTREL_CHECK(from > commit_);
    if (violation_.empty())
      violation_ = "asked to truncate committed entry " + std::to_string(from) + " (commit " +
                   std::to_string(commit_) + ")";
    if (from <= snap_->index) return;
  }
  KESTREL_CHECK(from > snap_->index);
  log_.resize(static_cast<size_t>(from - snap_->index - 1));
  storage_.truncate_from(from);
  dirty_ = true;
}

void Node::handle_append(const Message& m) {
  if (role_ != Role::Follower) become_follower(term_, m.from);
  leader_ = m.from;
  election_elapsed_ = 0;

  Message r;
  r.type = MsgType::AppendResp;
  r.to = m.from;

  if (m.log_index < commit_) {
    // everything up to commit_ is already settled here
    r.index = commit_;
    send(std::move(r));
    return;
  }

  const auto t = term_at(m.log_index);
  if (!t || *t != m.log_term) {
    r.reject = true;
    r.index = m.log_index;
    if (m.log_index > last_index()) {
      r.hint_index = last_index() + 1;
      r.hint_term = 0;
    } else {
      // point the leader at the first entry of the conflicting term so it can
      // skip back a whole term per round trip instead of one entry
      const Term ct = *t;
      Index i = m.log_index;
      while (i - 1 > snap_->index && term_at(i - 1) == ct) --i;
      r.hint_index = i;
      r.hint_term = ct;
    }
    send(std::move(r));
    return;
  }

  for (const Entry& e : m.entries) {
    if (e.index <= last_index()) {
      if (term_at(e.index) == e.term) continue;  // already have it
      truncate_local(e.index);
    }
    append_local(e);
  }
  const Index last_new = m.log_index + m.entries.size();
  // min() matters: anything past last_new hasn't been checked against the
  // leader's log yet and may be garbage from an older term
  const Index c = std::min(m.commit, last_new);
  if (c > commit_) commit_ = c;
  r.index = last_new;
  send(std::move(r));
}

void Node::handle_snapshot(const Message& m) {
  if (role_ != Role::Follower) become_follower(term_, m.from);
  leader_ = m.from;
  election_elapsed_ = 0;

  const Snapshot& s = *m.snapshot;
  Message r;
  r.type = MsgType::AppendResp;
  r.to = m.from;

  if (s.index <= commit_) {
    r.index = commit_;
    send(std::move(r));
    return;
  }
  if (term_at(s.index) == s.term) {
    // our log already contains the snapshot point; just move commit forward
    commit_ = s.index;
    r.index = s.index;
    send(std::move(r));
    return;
  }
  // replace everything
  snap_ = m.snapshot;
  log_.clear();
  storage_.save_snapshot(s);
  storage_.truncate_from(s.index + 1);
  dirty_ = true;
  commit_ = s.index;
  pending_snapshot_ = s;
  r.index = s.index;
  send(std::move(r));
}

// ---- replication: leader side -----------------------------------------------------

void Node::send_append(NodeId to, bool heartbeat) {
  Progress& pr = progress_[to];
  const Index prev = pr.next - 1;
  const auto prev_term = term_at(prev);
  if (!prev_term) {
    // the entries this follower needs have been compacted away. Send one
    // snapshot and wait for it: a big snapshot takes a while to ship, and
    // resending on every heartbeat (which this used to do) buries the
    // follower in stale copies it keeps re-installing, so it never catches
    // up. Retransmit only if no answer comes back for a few election timeouts.
    if (pr.snapshot_wait > 0) {
      // still a heartbeat, so the follower doesn't time out and start
      // elections while the snapshot is on its way. It will reject this
      // (it doesn't have prev yet), which is fine -- but only on the
      // heartbeat timer: answering each of those rejects with another
      // heartbeat is an endless ping-pong (kestrel-sim caught it, seed 58).
      if (!heartbeat) return;
      Message hb;
      hb.type = MsgType::Append;
      hb.to = to;
      hb.log_index = snap_->index;
      hb.log_term = snap_->term;
      hb.commit = commit_;
      send(std::move(hb));
      return;
    }
    Message m;
    m.type = MsgType::InstallSnapshot;
    m.to = to;
    m.snapshot = snap_;
    pr.probing = true;
    pr.snapshot_wait = cfg_.election_max * 4;
    send(std::move(m));
    return;
  }

  Message m;
  m.type = MsgType::Append;
  m.to = to;
  m.log_index = prev;
  m.log_term = *prev_term;
  m.commit = commit_;
  const Index last = std::min(last_index(), prev + cfg_.max_batch);
  for (Index i = prev + 1; i <= last; ++i) m.entries.push_back(entry(i));
  // healthy followers get pipelined batches; probing ones get one at a time
  if (!pr.probing && !m.entries.empty()) pr.next = last + 1;
  send(std::move(m));
}

void Node::broadcast_append() {
  for (NodeId p : cfg_.voters)
    if (p != cfg_.id) send_append(p, /*heartbeat=*/true);
}

void Node::handle_append_resp(const Message& m) {
  auto it = progress_.find(m.from);
  if (it == progress_.end()) return;
  Progress& pr = it->second;
  pr.active = true;
  if (!m.reject) pr.snapshot_wait = 0;  // the snapshot (if one was in flight) landed

  if (m.reject) {
    if (m.index <= pr.match) return;  // stale: we already know it has that index
    Index next = m.hint_index;
    if (m.hint_term != 0) {
      // if we have entries from the conflicting term, resume just after our
      // last one; otherwise skip the follower's whole term
      for (Index i = std::min(m.index, last_index()); i > snap_->index; --i) {
        const Term t = entry(i).term;
        if (t == m.hint_term) {
          next = i + 1;
          break;
        }
        if (t < m.hint_term) break;
      }
    }
    next = std::min(next, m.index);
    pr.next = std::max(next, pr.match + 1);
    pr.probing = true;
    send_append(m.from);
    return;
  }

  if (m.index < pr.match) return;  // stale ack, a newer one already arrived
  // any fresh success means the logs agree up to m.index, so probing is over
  // even if match didn't move. I used to leave probing only when match grew
  // and also resend on every ack while probing: with an empty log (match
  // stays 0) that's an endless append/ack loop per follower, and every
  // duplicated packet started another one. (simulator, --bug skip-noop seed 58)
  pr.probing = false;
  if (m.index > pr.match) {
    pr.match = m.index;
    maybe_commit();
  }
  if (pr.next <= m.index) pr.next = m.index + 1;
  if (pr.next <= last_index()) send_append(m.from);
}

void Node::maybe_commit() {
  std::vector<Index> matches;
  matches.reserve(cfg_.voters.size());
  for (NodeId p : cfg_.voters) matches.push_back(p == cfg_.id ? last_index() : progress_[p].match);
  std::sort(matches.begin(), matches.end(), std::greater<>());
  const Index n = matches[quorum() - 1];
  if (n <= commit_) return;
  // Raft only commits entries from the leader's own term by counting replicas;
  // older entries get committed indirectly. See Figure 8 in the paper.
  if (!cfg_.bugs.commit_old_terms && term_at(n) != term_) return;
  commit_ = n;
}

Index Node::propose(std::string data) {
  std::vector<std::string> one;
  one.push_back(std::move(data));
  return propose_batch(std::move(one));
}

Index Node::propose_batch(std::vector<std::string> data) {
  if (role_ != Role::Leader || data.empty()) return 0;
  const Index first = last_index() + 1;
  for (std::string& d : data) {
    Entry e;
    e.term = term_;
    e.index = last_index() + 1;
    e.kind = EntryKind::Normal;
    e.data = std::move(d);
    append_local(std::move(e));
  }
  progress_[cfg_.id].match = last_index();
  if (cfg_.voters.size() == 1) {
    maybe_commit();
  } else {
    for (NodeId p : cfg_.voters) {
      if (p == cfg_.id) continue;
      const Progress& pr = progress_[p];
      if (!pr.probing && pr.next == first) send_append(p);
    }
  }
  flush();
  return first;
}

// ---- application interface ----------------------------------------------------

std::optional<Snapshot> Node::take_snapshot() {
  if (!pending_snapshot_) return std::nullopt;
  std::optional<Snapshot> s = std::move(pending_snapshot_);
  pending_snapshot_.reset();
  applied_ = s->index;
  return s;
}

std::vector<Entry> Node::take_committed(size_t max) {
  std::vector<Entry> out;
  if (pending_snapshot_) return out;
  while (applied_ < commit_ && out.size() < max) {
    ++applied_;
    out.push_back(entry(applied_));
  }
  return out;
}

void Node::compact(Index index, std::string data) {
  KESTREL_CHECK(index <= applied_);
  if (index <= snap_->index) return;
  auto t = term_at(index);
  KESTREL_CHECK(t.has_value());
  auto s = std::make_shared<Snapshot>();
  s->index = index;
  s->term = *t;
  s->data = std::move(data);
  log_.erase(log_.begin(), log_.begin() + static_cast<long>(index - snap_->index));
  storage_.save_snapshot(*s);
  snap_ = std::move(s);
  dirty_ = true;
  flush();
}

}  // namespace kestrel::raft
