// Hand-driven Raft scenarios. The simulator does the heavy lifting; these pin
// down specific behaviours so a regression points at something obvious.

#include <functional>
#include <map>
#include <memory>
#include <set>

#include "kestrel/raft/node.hpp"
#include "test.hpp"

using namespace kestrel::raft;

namespace {

struct Cluster {
  explicit Cluster(int n, std::function<void(Config&)> tweak = {}) {
    for (int i = 1; i <= n; ++i) ids.push_back(static_cast<NodeId>(i));
    for (NodeId id : ids) {
      storage[id] = std::make_unique<MemStorage>();
      Config c = config(id);
      if (tweak) tweak(c);
      configs[id] = c;
      nodes[id] = std::make_unique<Node>(c, *storage[id]);
    }
  }

  Config config(NodeId id) {
    Config c;
    c.id = id;
    c.voters = ids;
    c.election_min = 10;
    c.election_max = 20;
    c.heartbeat = 2;
    c.seed = 17;
    return c;
  }

  // deliver until no node has anything left to say
  void settle() {
    for (int round = 0; round < 1000; ++round) {
      bool any = false;
      for (NodeId id : ids) {
        if (down.count(id)) continue;
        for (Message& m : nodes[id]->take_messages()) {
          any = true;
          if (down.count(m.to) || cut.count({m.from, m.to})) continue;
          nodes[m.to]->step(m);
        }
      }
      if (!any) return;
    }
  }

  void tick(int n = 1) {
    for (int i = 0; i < n; ++i) {
      for (NodeId id : ids)
        if (!down.count(id)) nodes[id]->tick();
      settle();
    }
  }

  NodeId leader() {
    NodeId l = kNobody;
    Term best = 0;
    for (NodeId id : ids) {
      if (down.count(id)) continue;
      if (nodes[id]->role() == Role::Leader && nodes[id]->term() >= best) {
        best = nodes[id]->term();
        l = id;
      }
    }
    return l;
  }

  NodeId elect() {
    for (int i = 0; i < 200 && leader() == kNobody; ++i) tick();
    return leader();
  }

  void crash(NodeId id) {
    storage[id]->crash();
    down.insert(id);
  }

  void restart(NodeId id) {
    down.erase(id);
    nodes[id] = std::make_unique<Node>(configs[id], *storage[id]);
  }

  void isolate(NodeId id) {
    for (NodeId o : ids) {
      cut.insert({id, o});
      cut.insert({o, id});
    }
  }

  void heal() { cut.clear(); }

  std::vector<NodeId> ids;
  std::map<NodeId, std::unique_ptr<MemStorage>> storage;
  std::map<NodeId, Config> configs;
  std::map<NodeId, std::unique_ptr<Node>> nodes;
  std::set<NodeId> down;
  std::set<std::pair<NodeId, NodeId>> cut;
};

std::vector<std::string> applied_data(Node& n) {
  std::vector<std::string> out;
  for (Entry& e : n.take_committed())
    if (e.kind == EntryKind::Normal) out.push_back(e.data);
  return out;
}

}  // namespace

TEST(raft_single_node_commits_alone) {
  Cluster c(1);
  ASSERT(c.elect() == 1);
  Node& n = *c.nodes[1];
  EXPECT(n.propose("a") > 0);
  EXPECT_EQ(n.commit_index(), n.last_index());
  auto data = applied_data(n);
  ASSERT(data.size() == 1);
  EXPECT_EQ(data[0], std::string("a"));
}

TEST(raft_elects_one_leader) {
  Cluster c(5);
  const NodeId l = c.elect();
  ASSERT(l != kNobody);
  int leaders = 0;
  for (NodeId id : c.ids) leaders += c.nodes[id]->role() == Role::Leader;
  EXPECT_EQ(leaders, 1);
  for (NodeId id : c.ids) EXPECT_EQ(c.nodes[id]->leader(), l);
}

TEST(raft_replicates_and_commits) {
  Cluster c(3);
  const NodeId l = c.elect();
  ASSERT(l != kNobody);
  for (int i = 0; i < 10; ++i) c.nodes[l]->propose("x" + std::to_string(i));
  c.settle();
  c.tick(3);  // followers learn the commit index from the next heartbeat
  for (NodeId id : c.ids) {
    auto data = applied_data(*c.nodes[id]);
    ASSERT(data.size() == 10);
    EXPECT_EQ(data[9], std::string("x9"));
  }
}

TEST(raft_minority_cannot_commit) {
  Cluster c(5);
  const NodeId l = c.elect();
  ASSERT(l != kNobody);
  // cut the leader and one follower off from the other three
  NodeId f = l == 1 ? 2 : 1;
  for (NodeId o : c.ids) {
    if (o == l || o == f) continue;
    c.cut.insert({l, o});
    c.cut.insert({o, l});
    c.cut.insert({f, o});
    c.cut.insert({o, f});
  }
  const Index before = c.nodes[l]->commit_index();
  c.nodes[l]->propose("lost");
  c.tick(5);
  EXPECT_EQ(c.nodes[l]->commit_index(), before);
}

TEST(raft_new_leader_overwrites_uncommitted) {
  Cluster c(3);
  const NodeId l = c.elect();
  ASSERT(l != kNobody);
  c.isolate(l);
  c.nodes[l]->propose("orphan");  // only the old leader has this
  c.tick(60);                     // the others elect someone new
  const NodeId l2 = c.leader();
  ASSERT(l2 != kNobody && l2 != l);
  c.nodes[l2]->propose("winner");
  c.settle();
  c.heal();
  c.tick(40);
  for (NodeId id : c.ids) {
    auto data = applied_data(*c.nodes[id]);
    bool orphan = false, winner = false;
    for (auto& d : data) {
      orphan |= d == "orphan";
      winner |= d == "winner";
    }
    EXPECT(!orphan);
    EXPECT(winner);
  }
}

TEST(raft_check_quorum_steps_down) {
  Cluster c(3);
  const NodeId l = c.elect();
  ASSERT(l != kNobody);
  c.isolate(l);
  c.tick(25);
  EXPECT(c.nodes[l]->role() != Role::Leader);
}

TEST(raft_prevote_isolated_node_does_not_inflate_term) {
  Cluster c(3);
  const NodeId l = c.elect();
  ASSERT(l != kNobody);
  const NodeId f = l == 1 ? 2 : 1;
  const Term t = c.nodes[l]->term();
  c.isolate(f);
  c.tick(200);  // f would have started ~10 elections without pre-vote
  EXPECT_EQ(c.nodes[f]->term(), t);
  c.heal();
  c.tick(5);
  EXPECT_EQ(c.leader(), l);  // and coming back doesn't disrupt anything
}

TEST(raft_vote_survives_restart) {
  Cluster c(3);
  c.elect();
  Node& n = *c.nodes[3];
  const Term t = n.term();
  c.crash(3);
  c.restart(3);
  EXPECT_EQ(c.nodes[3]->term(), t);
}

TEST(raft_snapshot_catches_up_lagging_follower) {
  Cluster c(3);
  const NodeId l = c.elect();
  ASSERT(l != kNobody);
  const NodeId lag = l == 3 ? 2 : 3;
  c.crash(lag);
  for (int i = 0; i < 50; ++i) c.nodes[l]->propose("e" + std::to_string(i));
  c.tick(3);
  auto got = c.nodes[l]->take_committed();
  ASSERT(!got.empty());
  // pretend the state machine snapshotted everything, so the log is gone
  c.nodes[l]->compact(c.nodes[l]->applied(), "SNAP");
  EXPECT(c.nodes[l]->snapshot_index() == c.nodes[l]->applied());
  c.restart(lag);
  c.tick(10);
  auto snap = c.nodes[lag]->take_snapshot();
  ASSERT(snap.has_value());
  EXPECT_EQ(snap->data, std::string("SNAP"));
  EXPECT_EQ(c.nodes[lag]->commit_index(), c.nodes[l]->commit_index());
}

// Raft paper, Figure 8: a leader must not commit an entry from an earlier
// term just because a majority stores it. Build the situation by hand:
// s1 leads term 2 and gets entry (2,2) onto s1+s2 only; s5 leads term 3 with a
// conflicting (3,2) that nobody else has; s1 comes back as leader of term 4
// and replicates (2,2) to s3 -- now a majority has it, but it is still not
// safe, and with the noop disabled s1 must not commit it.
TEST(raft_figure8_no_commit_by_counting_old_terms) {
  for (bool buggy : {false, true}) {
    Cluster c(5, [&](Config& cfg) {
      cfg.bugs.skip_leader_noop = true;
      cfg.bugs.commit_old_terms = buggy;
      cfg.pre_vote = false;
      cfg.check_quorum = false;
    });
    auto only = [&](std::set<NodeId> up) {
      c.cut.clear();
      for (NodeId a : c.ids)
        for (NodeId b : c.ids)
          if (!up.count(a) || !up.count(b)) c.cut.insert({a, b});
    };
    auto campaign = [&](NodeId id) {
      // tick just that node until it starts an election. bounded so a broken
      // scenario fails instead of hanging
      const Term t = c.nodes[id]->term();
      for (int i = 0; i < 1000 && c.nodes[id]->term() == t; ++i) {
        c.nodes[id]->tick();
        c.settle();
      }
      ASSERT(c.nodes[id]->term() != t);
    };
    auto win = [&](NodeId id, Term at_least) {
      for (int i = 0; i < 20; ++i) {
        if (c.nodes[id]->term() >= at_least && c.nodes[id]->role() == Role::Leader) return;
        campaign(id);
      }
      ASSERT(false);
    };

    // term 1: s1 leader, (1,1) everywhere
    only({1, 2, 3, 4, 5});
    campaign(1);
    ASSERT(c.nodes[1]->role() == Role::Leader);
    c.nodes[1]->propose("a");
    c.settle();

    // term 2: s1 restarts and leads again (s1..s3), (2,2) reaches only s2.
    // (a leader's own ticks never start an election, hence the restart)
    only({1, 2, 3});
    c.crash(1);
    c.restart(1);
    win(1, 2);
    only({1, 2});
    c.nodes[1]->propose("b-term2");
    c.settle();

    // term 3: s5 wins with votes from s3, s4; writes (3,2) locally only
    only({3, 4, 5});
    win(5, 3);
    only({5});
    c.nodes[5]->propose("c-term3");
    c.settle();

    // term 4: s1 wins (s1,s2,s3) and copies (2,2) onto s3 -> majority
    only({1, 2, 3});
    c.crash(1);
    c.restart(1);
    win(1, 4);
    for (int i = 0; i < 5; ++i) {
      c.nodes[1]->tick();
      c.settle();
    }
    // the setup really is Figure 8: a majority holds (2,2)...
    int holders = 0;
    for (NodeId id : c.ids) holders += c.nodes[id]->term_at(2) == Term{2};
    EXPECT(holders >= 3);
    // ...and only the buggy rule commits it
    const bool committed = c.nodes[1]->commit_index() >= 2;
    EXPECT_EQ(committed, buggy);
  }
}
