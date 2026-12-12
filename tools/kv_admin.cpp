// kv_admin — operate on the cluster's shard map in the metadata group.
//
//   kv_admin check   --map-file <path>
//   kv_admin publish --metadata host:port[,host:port...] --map-file <path>
//   kv_admin show    --metadata host:port[,host:port...]
//
// --metadata lists the CLIENT-facing addresses of the metadata group's nodes
// (the same value kv_shard_server takes).
//
// check    parses + validates the map file and prints a summary. Touches no
//          network: use it before publishing.
// publish  encodes the map and stores it, but only if its version is strictly
//          greater than the one already stored. The version check runs in the
//          metadata group's state machine, so racing publishers cannot
//          overwrite a newer map (flag #3); a read-back decides success.
//          Refuses a map that would move keys between shards or change a
//          shard's node list, because shard nodes refuse such maps too
//          (no data migration, no membership change; live-map-refresh.md).
// show     fetches the stored map and prints it in map-file format (so the
//          output can be edited and published again).
//
// Exit codes: 0 ok | 1 bad input or corrupt data | 2 usage | 3 conflict
//             (stale version: the same or a newer version is stored, possibly
//             by a racing publisher; or nothing published) | 4 metadata group
//             unavailable (after a publish was sent: outcome unknown, run
//             show) | 5 refused: the map is unsafe relative to the stored one.

#include <cstdint>
#include <fstream>
#include <iostream>
#include <sstream>
#include <string>
#include <vector>

#include "sharding/metadata_client.h"
#include "sharding/raft_group_client.h"
#include "sharding/shard_map.h"
#include "sharding/topology_text.h"

namespace {

using sharding::Endpoint;
using sharding::MetadataClient;
using sharding::ShardMap;

void PrintUsage() {
    std::cerr << "usage:\n"
                 "  kv_admin check   --map-file <path>\n"
                 "  kv_admin publish --metadata host:port[,host:port...] --map-file <path>\n"
                 "  kv_admin show    --metadata host:port[,host:port...]\n";
}

bool ParseEndpointList(const std::string& text, std::vector<Endpoint>* out) {
    std::size_t start = 0;
    while (start <= text.size()) {
        std::size_t comma = text.find(',', start);
        if (comma == std::string::npos) comma = text.size();
        Endpoint endpoint;
        if (!sharding::ParseEndpoint(text.substr(start, comma - start), &endpoint)) return false;
        out->push_back(endpoint);
        start = comma + 1;
    }
    return !out->empty();
}

bool ReadFile(const std::string& path, std::string* out) {
    std::ifstream in(path);
    if (!in) return false;
    std::ostringstream buffer;
    buffer << in.rdbuf();
    *out = buffer.str();
    return true;
}

std::size_t CountNodes(const ShardMap& map) {
    std::size_t n = 0;
    for (const auto& shard : map.shards) n += shard.nodes.size();
    return n;
}

// Map file -> parsed + validated ShardMap + its encoding. 0 on success.
int LoadMapFile(const std::string& path, ShardMap* map, std::string* encoded) {
    std::string text;
    if (!ReadFile(path, &text)) {
        std::cerr << "cannot read map file '" << path << "'\n";
        return 1;
    }
    std::string err;
    if (!sharding::ParseMapFile(text, map, &err)) {
        std::cerr << path << ": " << err << "\n";
        return 1;
    }
    if (!map->Validate(&err)) {
        std::cerr << path << ": map is not valid: " << err << "\n";
        return 1;
    }
    *encoded = map->Encode();
    return 0;
}

int RunCheck(const std::string& map_file) {
    ShardMap map;
    std::string encoded;
    if (const int rc = LoadMapFile(map_file, &map, &encoded)) return rc;
    std::cout << "ok: map v" << map.version << ", " << map.shards.size() << " shard(s), "
              << CountNodes(map) << " node(s), " << map.vnodes << " vnodes/shard\n";
    return 0;
}

int RunPublish(const std::vector<Endpoint>& metadata, const std::string& map_file) {
    ShardMap map;
    std::string encoded;
    if (const int rc = LoadMapFile(map_file, &map, &encoded)) return rc;

    MetadataClient client(metadata);

    // Refuse maps every shard node would refuse (EvaluateMapUpdate). This is
    // advisory: the stored map can change between this read and the publish,
    // and the nodes still refuse on their own.
    const MetadataClient::FetchResult stored = client.Fetch();
    if (stored.status == MetadataClient::FetchStatus::kOk) {
        ShardMap current;
        if (ShardMap::Decode(stored.encoded_map, &current) == sharding::DecodeStatus::kOk &&
            map.version > current.version) {
            const std::string unsafe = sharding::UnsafeMapChange(current, map);
            if (!unsafe.empty()) {
                std::cerr << "refused: v" << map.version << " " << unsafe
                          << "; shard nodes would refuse it\n";
                return 5;
            }
        }
    }

    const MetadataClient::PublishResult result = client.Publish(encoded);
    switch (result.status) {
        case MetadataClient::PublishStatus::kOk:
            break;
        case MetadataClient::PublishStatus::kStaleVersion:
            std::cerr << "refused: the metadata group holds map v" << result.current_version
                      << " (possibly written by a concurrent publisher); this file is v" << map.version
                      << ". Run 'kv_admin show', raise 'version' above " << result.current_version
                      << " and retry.\n";
            return 3;
        case MetadataClient::PublishStatus::kMalformed:
            std::cerr << "refused: the map being published has no parsable version\n";
            return 1;
        case MetadataClient::PublishStatus::kCorruptStored:
            std::cerr << "refused: the map currently stored is corrupt (no parsable version): "
                      << result.detail << "\n";
            return 1;
        case MetadataClient::PublishStatus::kUnavailable:
            std::cerr << "metadata group unavailable: " << result.detail << "\n";
            return 4;
    }

    std::cout << "published map v" << map.version << " (" << map.shards.size() << " shard(s), "
              << CountNodes(map) << " node(s)); verified by read-back\n";
    return 0;
}

int RunShow(const std::vector<Endpoint>& metadata) {
    MetadataClient client(metadata);
    const MetadataClient::FetchResult fetched = client.Fetch();
    switch (fetched.status) {
        case MetadataClient::FetchStatus::kOk:
            break;
        case MetadataClient::FetchStatus::kEmpty:
            std::cerr << "nothing has been published yet\n";
            return 3;
        case MetadataClient::FetchStatus::kCorrupt:
            std::cerr << "the stored map is corrupt: " << fetched.detail << "\n";
            return 1;
        case MetadataClient::FetchStatus::kUnavailable:
            std::cerr << "metadata group unavailable: " << fetched.detail << "\n";
            return 4;
    }
    ShardMap map;
    if (ShardMap::Decode(fetched.encoded_map, &map) != sharding::DecodeStatus::kOk) {
        std::cerr << "the stored map failed to decode (corrupt or non-canonical)\n";
        return 1;
    }
    std::cout << sharding::FormatMapFile(map);
    return 0;
}

}  // namespace

int main(int argc, char** argv) {
    if (argc < 2) {
        PrintUsage();
        return 2;
    }
    const std::string command = argv[1];
    if (command != "check" && command != "publish" && command != "show") {
        std::cerr << "unknown command " << command << "\n";
        PrintUsage();
        return 2;
    }

    std::vector<Endpoint> metadata;
    std::string map_file;
    for (int i = 2; i < argc; ++i) {
        const std::string flag = argv[i];
        if (i + 1 >= argc) {
            std::cerr << "missing value for " << flag << "\n";
            PrintUsage();
            return 2;
        }
        const std::string value = argv[++i];
        if (flag == "--metadata") {
            if (!ParseEndpointList(value, &metadata)) {
                std::cerr << "bad --metadata (expected host:port[,host:port...])\n";
                return 2;
            }
        } else if (flag == "--map-file") {
            map_file = value;
        } else {
            std::cerr << "unknown flag " << flag << "\n";
            PrintUsage();
            return 2;
        }
    }

    if (command == "check") {
        if (map_file.empty()) {
            PrintUsage();
            return 2;
        }
        return RunCheck(map_file);
    }
    if (metadata.empty()) {
        PrintUsage();
        return 2;
    }
    if (command == "publish") {
        if (map_file.empty()) {
            PrintUsage();
            return 2;
        }
        return RunPublish(metadata, map_file);
    }
    return RunShow(metadata);
}