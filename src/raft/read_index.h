#pragma once

#include <cstddef>
#include <cstdint>
#include <map>

#include "raft/rpc.h"

namespace raft {

// ReadIndex bookkeeping for a leader (flag B fix). Pure: no locks, no I/O,
// no clock, so every rule here is unit-testable on its own. RaftNode owns
// one instance and calls it under node_mutex_.
//
// The problem it solves. A leader that has been cut off from the majority
// does not know it has been replaced. Without this check it keeps answering
// GET from its own state machine, which can be missing writes that a newer
// leader has already acknowledged.
//
// The rule. Before serving a read, the leader proves it was still THE
// leader at some moment after the read arrived. It does that by getting an
// AppendEntries reply in its own term from a majority (itself included) to
// a request that was sent after the read arrived. A follower that replies
// in term T has not voted in any later term (it would have answered with
// the later term instead). If a majority were all still in term T after the
// read arrived, no leader of a later term could have been elected before
// that moment, because any later election needs a majority of votes and two
// majorities always share a node.
//
// Correlation. A reply does not say which request it answers (match_index
// is not enough: two heartbeats can produce the same value). So every
// AppendEntriesRequest a leader sends carries `read_round`, a counter that
// only ever grows during this process's life. Followers echo it back
// unchanged. A read that arrives when the counter is R waits for round
// R + 1 or later: any request carrying a round >= R + 1 was built after the
// read arrived.
//
// Batching. Reads that arrive while a round is already on the wire do not
// each start a broadcast. They all wait for the NEXT round, which is
// broadcast once, either when the current round is confirmed or by the
// leader's periodic tick.
class ReadRounds {
public:
    // Called when this node becomes leader of a new term. Acks from earlier
    // terms must not count, so they are forgotten. The round counter is NOT
    // reset: it keeps growing, so a late reply carrying an old round can
    // never be mistaken for a reply to a new one.
    void ResetAcks();

    // A read arrives. Returns the round it must wait for (one past the last
    // round broadcast so far) and remembers that such a round is wanted.
    std::uint64_t RequestRound();

    // True if some waiting read needs a round that has not been broadcast
    // yet, AND nothing is in flight that it could wait on instead (the last
    // broadcast round is already confirmed). `force` skips the second
    // condition: the periodic tick uses it so a round whose replies were
    // lost cannot block reads forever.
    bool ShouldBroadcast(std::size_t cluster_size, bool force) const;

    // Marks the wanted round as broadcast and returns its number. The
    // caller then sends one AppendEntries to every peer carrying it.
    std::uint64_t StartBroadcast();

    // The round to stamp on any AppendEntriesRequest sent right now
    // (heartbeat or replication). Always the last broadcast round, so
    // ordinary traffic also confirms it.
    std::uint64_t current_round() const { return sent_; }

    // An AppendEntriesResponse in the leader's CURRENT term arrived from
    // `peer`, echoing `round`. Success or failure does not matter: a log
    // mismatch reply still proves the follower is in our term.
    void OnAck(NodeId peer, std::uint64_t round);

    // The highest round acknowledged by a majority of a cluster of
    // `cluster_size` nodes, counting this leader itself. With one node that
    // is every broadcast round.
    std::uint64_t Confirmed(std::size_t cluster_size) const;

private:
    std::uint64_t sent_ = 0;    // last round broadcast (stamped on requests)
    std::uint64_t wanted_ = 0;  // highest round some read is waiting for
    // Last round broadcast in the CURRENT term (0 right after ResetAcks).
    // Only used to decide when to batch; never to decide whether a read is
    // safe. Without it, a new term would see the previous term's last round
    // as "still unconfirmed" and make its first read wait for a tick.
    std::uint64_t outstanding_ = 0;
    std::map<NodeId, std::uint64_t> acked_;  // peer -> highest round echoed this term
};

}  // namespace raft
