#pragma once

// Records a client-observed history for the linearizability checker
// (test/chaos/linearizability.h). Thread-safe. Times come from
// steady_clock, taken immediately before a request is sent and immediately
// after its answer arrives, so the recorded interval always CONTAINS the
// real one: the checker can only be more permissive, never wrongly strict.
//
// Outcome mapping for RaftGroupClient results:
//   PUT/DELETE kOk              -> ok
//   PUT/DELETE anything else    -> ambiguous (the write may have committed
//                                   before the timeout or connection loss)
//   GET kOk / kNotFound         -> ok with the value / not_found
//   GET anything else           -> ambiguous (dropped by the checker)

#include <chrono>
#include <cstdint>
#include <fstream>
#include <mutex>
#include <string>
#include <vector>

#include "linearizability.h"
#include "sharding/raft_group_client.h"

namespace chaos {

inline std::int64_t NowNs() {
    return std::chrono::duration_cast<std::chrono::nanoseconds>(
               std::chrono::steady_clock::now().time_since_epoch())
        .count();
}

// A history in which few operations have a definite outcome proves little:
// a run where every operation timed out is trivially linearizable. That is
// how Bug G hid (docs/phase3/transport-starvation.md): two chaos seeds
// reported "linearizable" with 160/160 and 164/164 ambiguous operations.
// Such a run is reported INCONCLUSIVE (exit 3), never as a pass. A
// violation is still a violation however few operations there are.
inline bool TooFewDefinite(std::size_t ops, std::size_t ambiguous) {
    const std::size_t definite = ops - ambiguous;
    return definite < 100 || definite * 4 < ops;
}

class History {
public:
    using Status = sharding::RaftGroupClient::Status;

    void Put(sharding::RaftGroupClient& c, int client, const std::string& key, const std::string& value) {
        const std::int64_t t0 = NowNs();
        const auto r = c.Put(key, value);
        Add({client, lin::OpKind::kPut, key, value, t0, NowNs(),
             r.status == Status::kOk ? lin::Outcome::kOk : lin::Outcome::kAmbiguous});
    }

    void Delete(sharding::RaftGroupClient& c, int client, const std::string& key) {
        const std::int64_t t0 = NowNs();
        const auto r = c.Delete(key);
        Add({client, lin::OpKind::kDelete, key, "", t0, NowNs(),
             r.status == Status::kOk ? lin::Outcome::kOk : lin::Outcome::kAmbiguous});
    }

    // Returns the result so callers can also count outcomes.
    sharding::RaftGroupClient::Result Get(sharding::RaftGroupClient& c, int client, const std::string& key) {
        const std::int64_t t0 = NowNs();
        const auto r = c.Get(key);
        const std::int64_t t1 = NowNs();
        if (r.status == Status::kOk) {
            Add({client, lin::OpKind::kGet, key, r.value, t0, t1, lin::Outcome::kOk});
        } else if (r.status == Status::kNotFound) {
            Add({client, lin::OpKind::kGet, key, "", t0, t1, lin::Outcome::kNotFound});
        } else {
            Add({client, lin::OpKind::kGet, key, "", t0, t1, lin::Outcome::kAmbiguous});
        }
        return r;
    }

    // For raw wire reads ("GET k" sent to one chosen node).
    void AddRaw(const lin::Op& op) { Add(op); }

    std::vector<lin::Op> Ops() const {
        std::lock_guard<std::mutex> lock(mu_);
        return ops_;
    }

    bool WriteTo(const std::string& path, const std::string& header) const {
        std::ofstream out(path);
        if (!out) return false;
        out << header;
        for (const auto& op : Ops()) out << lin::FormatOp(op) << "\n";
        return static_cast<bool>(out);
    }

private:
    void Add(const lin::Op& op) {
        std::lock_guard<std::mutex> lock(mu_);
        ops_.push_back(op);
    }

    mutable std::mutex mu_;
    std::vector<lin::Op> ops_;
};

}  // namespace chaos
