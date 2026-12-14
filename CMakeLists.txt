cmake_minimum_required(VERSION 3.16)
project(distributed_kv_store CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_FLAGS "${CMAKE_CXX_FLAGS} -Wall -Wextra -g")

# Phase 5 (M6). -DKV_FUZZ=ON (clang with libFuzzer, e.g. fuzz/Dockerfile):
# everything is built with coverage + ASan/UBSan and the fuzz/* targets
# link libFuzzer's main. Without it the same targets link
# fuzz/replay_main.cpp and ctest runs the committed corpus through them.
option(KV_FUZZ "Build the fuzz/ targets with libFuzzer" OFF)
if(KV_FUZZ)
  set(CMAKE_CXX_FLAGS "${CMAKE_CXX_FLAGS} -O1 -fno-omit-frame-pointer -fsanitize=fuzzer-no-link,address,undefined -fno-sanitize-recover=all")
  set(CMAKE_EXE_LINKER_FLAGS "${CMAKE_EXE_LINKER_FLAGS} -fsanitize=address,undefined")
endif()

find_package(Threads REQUIRED)
enable_testing()

add_library(storage
src/storage/skiplist.cpp
src/storage/wal.cpp
src/storage/memtable.cpp
src/storage/bloom_filter.cpp
src/storage/sstable.cpp
src/storage/compaction.cpp
src/storage/kv_engine.cpp
src/storage/file_sync.cpp
)
target_include_directories(storage PUBLIC src)
target_link_libraries(storage PUBLIC Threads::Threads)

add_library(net
src/net/thread_pool.cpp
src/net/tcp_server.cpp
src/net/line_client.cpp
src/net/stoppable_accept.cpp

)
target_include_directories(net PUBLIC src)
target_link_libraries(net PUBLIC storage Threads::Threads)

add_library(raft
src/raft/rpc.cpp
src/raft/log.cpp
src/raft/state_machine.cpp
src/raft/fake_cluster.cpp
src/raft/election_timer.cpp
src/raft/persistence.cpp
src/raft/persistent_node.cpp
src/raft/command.cpp
src/raft/raft_transport.cpp
src/raft/raft_node.cpp
src/raft/client_server.cpp
src/raft/client_line.cpp
src/raft/read_index.cpp
src/raft/snapshot.cpp
)
target_include_directories(raft PUBLIC src)
target_link_libraries(raft PUBLIC net storage Threads::Threads)

# --- storage unit tests ---
add_executable(test_skiplist test/unit/storage/test_skiplist.cpp)
target_link_libraries(test_skiplist PRIVATE storage)
add_test(NAME test_skiplist COMMAND test_skiplist)

add_executable(test_wal test/unit/storage/test_wal.cpp)
target_link_libraries(test_wal PRIVATE storage)
add_test(NAME test_wal COMMAND test_wal)
add_executable(test_durability test/unit/storage/test_durability.cpp)
target_link_libraries(test_durability PRIVATE storage)
add_test(NAME test_durability COMMAND test_durability)
add_executable(test_wal_stdio test/unit/storage/test_wal_stdio.cpp)
target_link_libraries(test_wal_stdio PRIVATE storage)
add_test(NAME test_wal_stdio COMMAND test_wal_stdio)
add_executable(test_memtable test/unit/storage/test_memtable.cpp)
target_link_libraries(test_memtable PRIVATE storage)
add_test(NAME test_memtable COMMAND test_memtable)

add_executable(test_bloom_filter test/unit/storage/test_bloom_filter.cpp)
target_link_libraries(test_bloom_filter PRIVATE storage)
add_test(NAME test_bloom_filter COMMAND test_bloom_filter)

add_executable(test_sstable test/unit/storage/test_sstable.cpp)
target_link_libraries(test_sstable PRIVATE storage)
add_test(NAME test_sstable COMMAND test_sstable)

add_executable(test_compaction test/unit/storage/test_compaction.cpp)
target_link_libraries(test_compaction PRIVATE storage)
add_test(NAME test_compaction COMMAND test_compaction)

# --- raft unit tests ---
add_executable(rpc_test test/unit/raft/rpc_test.cpp)
target_link_libraries(rpc_test PRIVATE raft)
add_test(NAME rpc_test COMMAND rpc_test)

add_executable(test_state_machine test/unit/raft/test_state_machine.cpp)
target_link_libraries(test_state_machine PRIVATE raft)
add_test(NAME test_state_machine COMMAND test_state_machine)

add_executable(single_node_test test/unit/raft/single_node_test.cpp)
target_link_libraries(single_node_test PRIVATE raft)
add_test(NAME single_node_test COMMAND single_node_test)

add_executable(durable_commit_test test/unit/raft/durable_commit_test.cpp)
target_link_libraries(durable_commit_test PRIVATE raft)
add_test(NAME durable_commit_test COMMAND durable_commit_test)
add_executable(batching_test test/unit/raft/batching_test.cpp)
target_link_libraries(batching_test PRIVATE raft)
add_test(NAME batching_test COMMAND batching_test)

add_executable(fake_cluster_test test/unit/raft/fake_cluster_test.cpp)
target_link_libraries(fake_cluster_test PRIVATE raft)
add_test(NAME fake_cluster_test COMMAND fake_cluster_test)

add_executable(election_timer_test test/unit/raft/election_timer_test.cpp)
target_link_libraries(election_timer_test PRIVATE raft)
add_test(NAME election_timer_test COMMAND election_timer_test)

add_executable(log_test test/unit/raft/log_test.cpp)
target_link_libraries(log_test PRIVATE raft)
add_test(NAME log_test COMMAND log_test)

add_executable(replication_test test/unit/raft/replication_test.cpp)
target_link_libraries(replication_test PRIVATE raft)
add_test(NAME replication_test COMMAND replication_test)

add_executable(persistence_test test/unit/raft/persistence_test.cpp)
target_link_libraries(persistence_test PRIVATE raft)
add_test(NAME persistence_test COMMAND persistence_test)

add_executable(persistent_node_test test/unit/raft/persistent_node_test.cpp)
target_link_libraries(persistent_node_test PRIVATE raft)
add_test(NAME persistent_node_test COMMAND persistent_node_test)

add_executable(backtrack_test test/unit/raft/backtrack_test.cpp)
target_link_libraries(backtrack_test PRIVATE raft)
add_test(NAME backtrack_test COMMAND backtrack_test)

add_executable(commit_test test/unit/raft/commit_test.cpp)
target_link_libraries(commit_test PRIVATE raft)
add_test(NAME commit_test COMMAND commit_test)

add_executable(command_test test/unit/raft/command_test.cpp)
target_link_libraries(command_test PRIVATE raft)
add_test(NAME command_test COMMAND command_test)

add_executable(apply_test test/unit/raft/apply_test.cpp)
target_link_libraries(apply_test PRIVATE raft)
add_test(NAME apply_test COMMAND apply_test)

add_executable(raft_transport_test test/unit/raft/raft_transport_test.cpp)
target_link_libraries(raft_transport_test PRIVATE raft)
add_test(NAME raft_transport_test COMMAND raft_transport_test)

# --- integration tests (real sockets, real disk) ---
add_executable(test_tcp_server test/integration/tcp_server_test.cpp)
target_link_libraries(test_tcp_server PRIVATE net storage)
add_test(NAME test_tcp_server COMMAND test_tcp_server)

add_executable(raft_node_cluster_test test/integration/raft_node_cluster_test.cpp)
target_link_libraries(raft_node_cluster_test PRIVATE raft)
add_test(NAME raft_node_cluster_test COMMAND raft_node_cluster_test)

add_executable(timer_reset_test test/integration/timer_reset_test.cpp)
target_link_libraries(timer_reset_test PRIVATE raft)
add_test(NAME timer_reset_test COMMAND timer_reset_test)

add_executable(group_commit_test test/integration/group_commit_test.cpp)
target_link_libraries(group_commit_test PRIVATE raft)
add_test(NAME group_commit_test COMMAND group_commit_test)

add_executable(snapshot_test test/unit/raft/snapshot_test.cpp)
target_link_libraries(snapshot_test PRIVATE raft)
add_test(NAME snapshot_test COMMAND snapshot_test)

add_executable(snapshot_install_test test/integration/snapshot_install_test.cpp)
target_link_libraries(snapshot_install_test PRIVATE raft)
add_test(NAME snapshot_install_test COMMAND snapshot_install_test)

add_executable(log_growth_test test/integration/log_growth_test.cpp)
target_link_libraries(log_growth_test PRIVATE raft)
add_test(NAME log_growth_test COMMAND log_growth_test)

add_executable(client_server_test test/integration/client_server_test.cpp)
target_link_libraries(client_server_test PRIVATE raft)
add_test(NAME client_server_test COMMAND client_server_test)
add_executable(client_server_idle_test test/integration/client_server_idle_test.cpp)
target_link_libraries(client_server_idle_test PRIVATE raft net sharding)
add_test(NAME client_server_idle_test COMMAND client_server_idle_test)

# --- server binary + manual CLI client ---
add_executable(kv_server src/server_main.cpp)
target_link_libraries(kv_server PRIVATE net storage)

add_executable(cli tools/cli.cpp)

# ---- Phase 3: sharding ----
add_library(sharding
  src/sharding/hash_ring.cpp
  src/sharding/shard_map.cpp
  src/sharding/raft_group_client.cpp
  src/sharding/metadata_client.cpp
  src/sharding/client_router.cpp
  src/sharding/topology_text.cpp)
target_include_directories(sharding PUBLIC src)
target_link_libraries(sharding PUBLIC net Threads::Threads)

add_executable(test_hash_ring test/unit/sharding/test_hash_ring.cpp)
target_link_libraries(test_hash_ring sharding)
add_test(NAME test_hash_ring COMMAND test_hash_ring)

add_executable(test_shard_map test/unit/sharding/test_shard_map.cpp)
target_link_libraries(test_shard_map sharding)
add_test(NAME test_shard_map COMMAND test_shard_map)

add_executable(test_line_client test/unit/net/test_line_client.cpp)
target_link_libraries(test_line_client net)
add_test(NAME test_line_client COMMAND test_line_client)
# Measurement program, not a test: docs/phase3/line-client-linger.md.
add_executable(time_wait_burst test/repro/time_wait_burst.cpp)
target_link_libraries(time_wait_burst net)

add_executable(test_raft_group_client test/unit/sharding/test_raft_group_client.cpp)
target_link_libraries(test_raft_group_client sharding)
add_test(NAME test_raft_group_client COMMAND test_raft_group_client)

add_executable(test_metadata_client test/unit/sharding/test_metadata_client.cpp)
target_link_libraries(test_metadata_client sharding)
add_test(NAME test_metadata_client COMMAND test_metadata_client)

add_executable(test_client_router test/unit/sharding/test_client_router.cpp)
target_link_libraries(test_client_router sharding)
add_test(NAME test_client_router COMMAND test_client_router)

add_executable(test_topology_text test/unit/sharding/test_topology_text.cpp)
target_link_libraries(test_topology_text sharding)
add_test(NAME test_topology_text COMMAND test_topology_text)

add_executable(metadata_group_test test/integration/metadata_group_test.cpp)
target_link_libraries(metadata_group_test PRIVATE raft sharding)
add_test(NAME metadata_group_test COMMAND metadata_group_test)

# ---- Phase 3 Step 4: shard node ----
add_library(shard_node src/sharding/shard_node.cpp)
target_include_directories(shard_node PUBLIC src)
target_link_libraries(shard_node PUBLIC raft sharding)

add_executable(kv_shard_server src/shard_server_main.cpp)
target_link_libraries(kv_shard_server PRIVATE shard_node)

add_executable(shard_node_test test/integration/shard_node_test.cpp)
target_link_libraries(shard_node_test PRIVATE shard_node)
add_test(NAME shard_node_test COMMAND shard_node_test)

# ---- Phase 3 Step 6: process tooling ----
add_executable(kv_metadata_server src/metadata_server_main.cpp)
target_link_libraries(kv_metadata_server PRIVATE raft sharding)

add_executable(kv_admin tools/kv_admin.cpp)
target_link_libraries(kv_admin PRIVATE sharding)

# ---- Phase 3 Step 7: 12-process integration test (real binaries) ----
add_executable(multi_shard_test test/integration/multi_shard_test.cpp)
target_link_libraries(multi_shard_test PRIVATE sharding)
add_dependencies(multi_shard_test kv_metadata_server kv_shard_server)
add_test(NAME multi_shard_test COMMAND multi_shard_test)

add_executable(process_harness_test test/integration/process_harness_test.cpp)
add_test(NAME process_harness_test COMMAND process_harness_test)

# ---- Flag #2 fix (leader no-op + read barrier) ----
add_executable(noop_command_test test/unit/raft/noop_command_test.cpp)
target_link_libraries(noop_command_test PRIVATE raft)
add_test(NAME noop_command_test COMMAND noop_command_test)

add_executable(read_after_failover_test test/integration/read_after_failover_test.cpp)
target_link_libraries(read_after_failover_test PRIVATE raft sharding)
add_test(NAME read_after_failover_test COMMAND read_after_failover_test)

# ---- Bug D fix (match_index carried in AppendEntriesResponse) ----
# See docs/phase3/read-consistency.md, section D.
add_executable(stale_ack_commit_test test/unit/raft/stale_ack_commit_test.cpp)
target_link_libraries(stale_ack_commit_test PRIVATE raft)
add_test(NAME stale_ack_commit_test COMMAND stale_ack_commit_test)

add_executable(ack_match_index_test test/unit/raft/ack_match_index_test.cpp)
target_link_libraries(ack_match_index_test PRIVATE raft)
add_test(NAME ack_match_index_test COMMAND ack_match_index_test)
add_executable(ack_resend_test test/unit/raft/ack_resend_test.cpp)
target_link_libraries(ack_resend_test PRIVATE raft)
add_test(NAME ack_resend_test COMMAND ack_resend_test)
# Measurement program, not a test: docs/phase3/append-storm.md.
add_executable(append_storm test/repro/append_storm.cpp)
target_link_libraries(append_storm PRIVATE raft)
# ---- Read barrier, deterministic (flag #2 barrier on its own) ----
# Uses RaftNode::SetDropFilter to build the one state where only the barrier
# prevents a stale read. See docs/phase3/read-consistency.md.
add_executable(read_barrier_test test/integration/read_barrier_test.cpp)
target_link_libraries(read_barrier_test PRIVATE raft sharding)
add_test(NAME read_barrier_test COMMAND read_barrier_test)

# ---- Step 3: ReadIndex (flag B: deposed leaders must not serve reads) ----
# See docs/phase3/read-consistency.md, section B.
add_executable(read_index_test test/unit/raft/read_index_test.cpp)
target_link_libraries(read_index_test PRIVATE raft)
add_test(NAME read_index_test COMMAND read_index_test)

add_executable(deposed_leader_read_test test/integration/deposed_leader_read_test.cpp)
target_link_libraries(deposed_leader_read_test PRIVATE raft sharding)
add_test(NAME deposed_leader_read_test COMMAND deposed_leader_read_test)

add_executable(deposed_leader_process_test test/integration/deposed_leader_process_test.cpp)
target_link_libraries(deposed_leader_process_test PRIVATE sharding)
add_dependencies(deposed_leader_process_test kv_metadata_server)
add_test(NAME deposed_leader_process_test COMMAND deposed_leader_process_test)

# ---- Step 4: live shard-map refresh ----
# See docs/phase3/live-map-refresh.md.
add_executable(test_map_update test/unit/sharding/test_map_update.cpp)
target_link_libraries(test_map_update PRIVATE shard_node)
add_test(NAME test_map_update COMMAND test_map_update)

# Step 8: linearizability checker (no project dependencies), its validation
# test, and the command-line tool that checks recorded chaos histories.
add_library(linearizability test/chaos/linearizability.cpp)
target_include_directories(linearizability PUBLIC test/chaos)
add_executable(linearizability_test test/chaos/linearizability_test.cpp)
target_link_libraries(linearizability_test PRIVATE linearizability)
add_test(NAME linearizability_test COMMAND linearizability_test)
add_executable(linearizability_checker test/chaos/linearizability_checker.cpp)
target_link_libraries(linearizability_checker PRIVATE linearizability)
add_executable(linearizability_cluster_test test/chaos/linearizability_cluster_test.cpp)
target_link_libraries(linearizability_cluster_test PRIVATE linearizability sharding raft)
add_test(NAME linearizability_cluster_test COMMAND linearizability_cluster_test)

add_executable(clock_skew_test test/integration/clock_skew_test.cpp)
target_link_libraries(clock_skew_test PRIVATE raft)
add_test(NAME clock_skew_test COMMAND clock_skew_test)

# Step 7: chaos tests. Not in ctest (they run for a chosen duration);
# scripts/run_chaos.sh runs them with a seed and records the results.
add_executable(network_partition test/chaos/network_partition.cpp)
target_link_libraries(network_partition PRIVATE linearizability sharding raft)
add_executable(node_kill test/chaos/node_kill.cpp)
target_include_directories(node_kill PRIVATE test/integration)
target_link_libraries(node_kill PRIVATE linearizability sharding raft)
add_dependencies(node_kill kv_metadata_server)

# Step 9: closed-loop benchmark. Not in ctest; scripts/run_bench.sh runs the
# matrix and docs/benchmarks.md is generated from its CSV.
# Phase 5 (M5): restart cost and write latency, run by scripts/bench_restart.sh.
add_executable(restart_bench bench/restart_bench.cpp)
target_link_libraries(restart_bench PRIVATE raft)

add_executable(kv_bench bench/benchmark_main.cpp)
target_include_directories(kv_bench PRIVATE test/integration)
target_link_libraries(kv_bench PRIVATE sharding raft storage)
add_dependencies(kv_bench kv_metadata_server kv_shard_server)

add_executable(client_line_test test/unit/raft/client_line_test.cpp)
target_link_libraries(client_line_test PRIVATE raft)
add_test(NAME client_line_test COMMAND client_line_test)

# --- Phase 5 (M6): fuzz targets (see docs/fuzzing.md) ---
set(KV_FUZZ_TARGETS fuzz_rpc_frame fuzz_command fuzz_shard_map fuzz_client_line
    fuzz_snapshot_manifest fuzz_log_replay fuzz_wal_recover fuzz_sstable_read)
add_executable(gen_seeds fuzz/gen_seeds.cpp)
target_link_libraries(gen_seeds PRIVATE raft sharding)
foreach(t ${KV_FUZZ_TARGETS})
  if(KV_FUZZ)
    add_executable(${t} fuzz/${t}.cpp)
    target_link_options(${t} PRIVATE -fsanitize=fuzzer)
  else()
    add_executable(${t} fuzz/${t}.cpp fuzz/replay_main.cpp)
    # The committed corpus and every crash reproducer, as a regression test.
    add_test(NAME ${t}_corpus COMMAND ${t} ${CMAKE_SOURCE_DIR}/fuzz/corpus/${t}
             ${CMAKE_SOURCE_DIR}/test/unit/fuzz_regressions/${t})
  endif()
  target_link_libraries(${t} PRIVATE raft sharding)
endforeach()
