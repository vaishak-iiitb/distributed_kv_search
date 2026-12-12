#include "raft/read_index.h"

#include <algorithm>
#include <functional>
#include <vector>

namespace raft {

void ReadRounds::ResetAcks() {
    acked_.clear();
    outstanding_ = 0;
}

std::uint64_t ReadRounds::RequestRound() {
    const std::uint64_t target = sent_ + 1;
    wanted_ = std::max(wanted_, target);
    return target;
}

bool ReadRounds::ShouldBroadcast(std::size_t cluster_size, bool force) const {
    if (wanted_ <= sent_) return false;  // nobody waits for an unsent round
    if (force) return true;
    // Batch: while this term's last round is still unconfirmed, new readers
    // wait for it to finish and are then served by ONE broadcast of the next.
    return Confirmed(cluster_size) >= outstanding_;
}

std::uint64_t ReadRounds::StartBroadcast() {
    sent_ = std::max(sent_, wanted_);
    outstanding_ = sent_;
    return sent_;
}

void ReadRounds::OnAck(NodeId peer, std::uint64_t round) {
    // Replies can arrive late or out of order; keep the highest.
    std::uint64_t& acked = acked_[peer];
    acked = std::max(acked, round);
}

std::uint64_t ReadRounds::Confirmed(std::size_t cluster_size) const {
    const std::size_t majority = cluster_size / 2 + 1;
    const std::size_t peers_needed = majority - 1;  // the leader counts itself
    if (peers_needed == 0) return sent_;

    std::vector<std::uint64_t> rounds;
    rounds.reserve(acked_.size());
    for (const auto& [peer, round] : acked_) rounds.push_back(round);
    if (rounds.size() < peers_needed) return 0;
    // The peers_needed-th highest ack: that many peers acked at least it.
    std::nth_element(rounds.begin(), rounds.begin() + (peers_needed - 1), rounds.end(),
                     std::greater<std::uint64_t>());
    return rounds[peers_needed - 1];
}

}  // namespace raft
