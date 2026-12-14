// Writes the fuzz seed corpus: valid inputs for every target, built with
// the real encoders, so the fuzzers start from inputs that get past the
// first checks.  Usage: gen_seeds <out_dir>   (writes <out_dir>/<target>/*)
#include <sys/stat.h>

#include <cstdio>
#include <string>
#include <vector>

#include "fuzz_util.h"
#include "raft/client_line.h"
#include "raft/command.h"
#include "raft/log.h"
#include "raft/persistence.h"
#include "raft/rpc.h"
#include "raft/snapshot.h"
#include "sharding/shard_map.h"
#include "sharding/topology_text.h"
#include "storage/sstable.h"
#include "storage/wal.h"

static std::string g_out;

static void Seed(const std::string& target, const std::string& name, const std::string& bytes) {
    const std::string dir = g_out + "/" + target;
    ::mkdir(g_out.c_str(), 0755);
    ::mkdir(dir.c_str(), 0755);
    fuzz::WriteFile(dir + "/seed-" + name, bytes);
}

static std::string Frame(const raft::Message& m) { return raft::encode_frame(m); }

int main(int argc, char** argv) {
    if (argc != 2) {
        std::fprintf(stderr, "usage: gen_seeds <out_dir>\n");
        return 2;
    }
    g_out = argv[1];

    // ---- fuzz_rpc_frame
    Seed("fuzz_rpc_frame", "rv", Frame(raft::RequestVoteRequest{3, 1, 10, 2}));
    Seed("fuzz_rpc_frame", "rvr", Frame(raft::RequestVoteResponse{3, true}));
    {
        raft::AppendEntriesRequest ae;
        ae.term = 4;
        ae.leader_id = 0;
        ae.prev_log_index = 7;
        ae.prev_log_term = 3;
        ae.entries = {raft::LogEntry{4, "a"}, raft::LogEntry{4, "NOOP"}};
        ae.leader_commit = 6;
        Seed("fuzz_rpc_frame", "ae", Frame(ae));
        ae.entries.clear();
        Seed("fuzz_rpc_frame", "heartbeat", Frame(ae));
    }
    {
        raft::AppendEntriesResponse r;
        r.term = 4;
        r.success = true;
        r.match_index = 9;
        Seed("fuzz_rpc_frame", "aer", Frame(r));
    }
    {
        raft::InstallSnapshotRequest is;
        is.term = 5;
        is.leader_id = 1;
        is.last_included_index = 100;
        is.last_included_term = 4;
        is.seq = 2;
        is.file_name = "sst_3.sst";
        is.data = std::string(64, 'x');
        is.file_done = true;
        Seed("fuzz_rpc_frame", "is", Frame(is));
        raft::InstallSnapshotResponse isr;
        isr.term = 5;
        isr.last_included_index = 100;
        isr.seq = 2;
        isr.next_seq = 3;
        Seed("fuzz_rpc_frame", "isr", Frame(isr));
        // Two frames back to back: decode takes the first.
        Seed("fuzz_rpc_frame", "two", Frame(isr) + Frame(raft::RequestVoteResponse{1, false}));
    }

    // ---- fuzz_command
    {
        raft::Command c;
        c.client_id = 42;
        c.sequence_num = 7;
        c.key = "user:1";
        c.value = "alice";
        Seed("fuzz_command", "put", raft::encode_command(c));
        c.type = raft::CommandType::kDelete;
        c.value.clear();
        Seed("fuzz_command", "delete", raft::encode_command(c));
        c.type = raft::CommandType::kPutIfNewer;
        c.key = "shard_map";
        c.value = "v3";
        c.version = 3;
        Seed("fuzz_command", "putv", raft::encode_command(c));
        Seed("fuzz_command", "noop", raft::kNoopCommand);
    }

    // ---- fuzz_shard_map
    {
        sharding::ShardMap m;
        m.version = 3;
        m.vnodes = 16;
        for (sharding::ShardId id = 0; id < 2; ++id) {
            sharding::ShardInfo s;
            s.id = id;
            for (int n = 0; n < 3; ++n) {
                const int port = 7000 + static_cast<int>(id) * 10 + n;
                s.nodes.push_back({"127.0.0.1:" + std::to_string(port),
                                   "127.0.0.1:" + std::to_string(port + 100)});
            }
            m.shards.push_back(s);
        }
        Seed("fuzz_shard_map", "encoded", m.Encode());
        Seed("fuzz_shard_map", "mapfile", sharding::FormatMapFile(m));
        Seed("fuzz_shard_map", "mapfile-comments",
             "# a map\nversion 1\nvnodes 8\n# shard node raft client\n0 0 h:1 h:2\n");
    }

    // ---- fuzz_client_line
    {
        const char* lines[] = {"GET user:1", "PUT 42 7 user:1 alice smith",
                               "PUTV 42 8 shard_map 3 v3", "DELETE 42 9 user:1",
                               "LEADER", "STATS", "PUT 1 1 k", "GET"};
        int i = 0;
        for (const char* l : lines) Seed("fuzz_client_line", std::to_string(i++), l);
    }

    // ---- fuzz_snapshot_manifest (first byte 1: the target appends the crc)
    {
        raft::SnapshotMeta meta;
        meta.last_included_index = 10000;
        meta.last_included_term = 3;
        meta.dedup = {{1, 5}, {42, 9}};
        meta.files = {{"sst_1.sst", 4096}, {"sst_2.sst", 100}};
        const std::string enc = raft::EncodeManifest(meta);
        Seed("fuzz_snapshot_manifest", "with-crc", std::string(1, '\0') + enc);
        const std::string body = enc.substr(0, enc.rfind("crc "));
        Seed("fuzz_snapshot_manifest", "body", std::string(1, '\1') + body);
    }

    // ---- fuzz_log_replay
    {
        const std::string p = fuzz::ScratchPath("seed-raft.log");
        std::remove(p.c_str());
        {
            raft::PersistedLogStore store(p);
            store.Append(1, "NOOP");
            raft::Command c;
            c.client_id = 1;
            c.sequence_num = 1;
            c.key = "k";
            c.value = "v";
            store.Append(1, raft::encode_command(c));
            store.Append(2, "NOOP");
        }
        const std::string plain = fuzz::ReadFile(p);
        Seed("fuzz_log_replay", "plain", plain);
        Seed("fuzz_log_replay", "torn", plain.substr(0, plain.size() - 3));
        {
            raft::Log log;
            for (int i = 0; i < 5; ++i) log.append(1 + i / 3, "e" + std::to_string(i));
            log.compact_through(3);
            raft::PersistedLogStore store(p);
            store.Rewrite(log);
        }
        Seed("fuzz_log_replay", "with-base", fuzz::ReadFile(p));
        std::remove(p.c_str());
    }

    // ---- fuzz_wal_recover
    {
        const std::string p = fuzz::ScratchPath("seed-wal.log");
        std::remove(p.c_str());
        {
            Wal wal(p);
            wal.Append("a", "1", OpType::kPut);
            wal.Append("b", "", OpType::kDelete);
            wal.Append("c", std::string(40, 'z'), OpType::kPut);
        }
        const std::string w = fuzz::ReadFile(p);
        Seed("fuzz_wal_recover", "plain", w);
        Seed("fuzz_wal_recover", "torn", w.substr(0, w.size() - 5));
        std::remove(p.c_str());
    }

    // ---- fuzz_sstable_read
    {
        const std::string p = fuzz::ScratchPath("seed.sst");
        std::vector<MemtableEntry> entries;
        for (int i = 0; i < 40; ++i) {
            char key[16];
            std::snprintf(key, sizeof(key), "key%03d", i);
            entries.push_back({key, i % 7 == 0 ? "" : "v" + std::to_string(i),
                               i % 7 == 0 ? OpType::kDelete : OpType::kPut});
        }
        SSTable::WriteFromEntries(p, entries);
        Seed("fuzz_sstable_read", "forty", fuzz::ReadFile(p));
        SSTable::WriteFromEntries(p, {});
        Seed("fuzz_sstable_read", "empty", fuzz::ReadFile(p));
        std::remove(p.c_str());
    }
    return 0;
}
