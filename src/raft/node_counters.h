#pragma once

#include <atomic>
#include <cstdint>
#include <string>

namespace raft {

// Phase 5 (M3a): per-node counters, read by the STATS client command and by
// kv_bench to compute "fsyncs per commit" and "entries per AppendEntries".
// Every counter only grows. Increments are relaxed atomics: the counters are
// for measurement, never for correctness, and they are read without a lock
// (so a STATS line is not one consistent snapshot; each value is exact).
struct NodeCounters {
    std::atomic<std::uint64_t> fsyncs{0};          // fsync() calls on Raft state, log, snapshots
    std::atomic<std::uint64_t> log_records_written{0};  // log entries appended to disk
    std::atomic<std::uint64_t> log_writes{0};      // disk append operations (a batch counts once)
    std::atomic<std::uint64_t> proposals{0};       // entries this node appended as leader
    std::atomic<std::uint64_t> entries_applied{0}; // entries handed to the state machine (incl. no-ops)
    std::atomic<std::uint64_t> append_entries_sent{0};    // AppendEntries requests sent, heartbeats included
    std::atomic<std::uint64_t> append_entries_empty{0};   // ...of which carried no entries
    std::atomic<std::uint64_t> entries_sent{0};    // log entries carried by those requests
    std::atomic<std::uint64_t> append_entries_rejected{0};  // failed AppendEntries replies received (log mismatch)
    std::atomic<std::uint64_t> read_rounds{0};     // ReadIndex rounds broadcast
    std::atomic<std::uint64_t> client_requests{0}; // lines handled by ClientServer
    std::atomic<std::uint64_t> client_connections{0};  // connections accepted by ClientServer
    std::atomic<std::uint64_t> snapshots_taken{0};  // M5: snapshots this node made of its own state
    std::atomic<std::uint64_t> snapshots_installed{0};       // M5: snapshots installed from a leader
    std::atomic<std::uint64_t> snapshot_chunks_sent{0};      // M5: InstallSnapshot chunks sent (resends too)
    std::atomic<std::uint64_t> snapshot_chunks_received{0};  // M5: InstallSnapshot chunks stored

    static void Add(std::atomic<std::uint64_t>& c, std::uint64_t n = 1) {
        c.fetch_add(n, std::memory_order_relaxed);
    }

    // "fsyncs=12 log_records_written=40 ..." in a fixed order.
    std::string Format() const {
        const auto v = [](const std::atomic<std::uint64_t>& c) {
            return std::to_string(c.load(std::memory_order_relaxed));
        };
        return "fsyncs=" + v(fsyncs) + " log_records_written=" + v(log_records_written) +
               " log_writes=" + v(log_writes) + " proposals=" + v(proposals) +
               " entries_applied=" + v(entries_applied) + " append_entries_sent=" + v(append_entries_sent) +
               " append_entries_empty=" + v(append_entries_empty) + " entries_sent=" + v(entries_sent) +
               " append_entries_rejected=" + v(append_entries_rejected) +
               " read_rounds=" + v(read_rounds) + " client_requests=" + v(client_requests) +
               " client_connections=" + v(client_connections) + " snapshots_taken=" + v(snapshots_taken) +
               " snapshots_installed=" + v(snapshots_installed) +
               " snapshot_chunks_sent=" + v(snapshot_chunks_sent) +
               " snapshot_chunks_received=" + v(snapshot_chunks_received);
    }
};

}  // namespace raft
