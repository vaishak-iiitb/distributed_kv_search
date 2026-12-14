// Phase 5 (M6): ParseClientLine, extracted from ClientServer::HandleLine so
// it can be fuzzed. These cases pin the behaviour HandleLine had before.
#include <cstdio>
#include <string>

#include "raft/client_line.h"

using raft::ClientRequest;
using raft::ParseClientLine;
using Verb = ClientRequest::Verb;

static int g_failures = 0;
#define CHECK(cond)                                                                       \
    do {                                                                                  \
        if (!(cond)) {                                                                    \
            std::fprintf(stderr, "%s:%d: CHECK failed: %s\n", __FILE__, __LINE__, #cond); \
            ++g_failures;                                                                 \
        }                                                                                 \
    } while (0)

static void test_valid_requests() {
    ClientRequest r = ParseClientLine("GET user:1");
    CHECK(r.verb == Verb::kGet && r.key == "user:1");
    r = ParseClientLine("PUT 42 7 user:1 alice  smith ");
    CHECK(r.verb == Verb::kPut && r.client_id == 42 && r.sequence_num == 7 && r.key == "user:1");
    CHECK(r.value == "alice  smith ");  // rest of line, one separator removed
    r = ParseClientLine("PUT 42 7 k");
    CHECK(r.verb == Verb::kPut && r.value.empty());
    r = ParseClientLine("PUT 42 7 k  two");
    CHECK(r.value == " two");
    r = ParseClientLine("PUTV 1 2 map 9 v9");
    CHECK(r.verb == Verb::kPutV && r.version == 9 && r.value == "v9");
    r = ParseClientLine("DELETE 1 3 k");
    CHECK(r.verb == Verb::kDelete && r.key == "k" && r.sequence_num == 3);
    CHECK(ParseClientLine("LEADER").verb == Verb::kLeader);
    CHECK(ParseClientLine("STATS").verb == Verb::kStats);
    CHECK(ParseClientLine("  GET   k  ").key == "k");
}

static void test_errors() {
    CHECK(ParseClientLine("GET").error == "ERROR missing key\n");
    CHECK(ParseClientLine("PUT 1 k").error == "ERROR malformed PUT\n");
    CHECK(ParseClientLine("PUT x 1 k v").error == "ERROR malformed PUT\n");
    CHECK(ParseClientLine("PUTV 1 2 k v").error == "ERROR malformed PUTV\n");
    CHECK(ParseClientLine("DELETE 1 2").error == "ERROR malformed DELETE\n");
    CHECK(ParseClientLine("").error == "ERROR unknown command\n");
    CHECK(ParseClientLine("get k").error == "ERROR unknown command\n");
    CHECK(ParseClientLine("GET k").error.empty());
}

static void test_format_round_trip() {
    const char* lines[] = {"GET a", "PUT 1 2 k v w", "PUT 1 2 k", "PUT 1 2 k  lead",
                           "PUTV 5 6 m 7 x", "DELETE 1 2 k", "LEADER", "STATS"};
    for (const char* line : lines) {
        const ClientRequest r = ParseClientLine(line);
        const ClientRequest again = ParseClientLine(raft::FormatClientLine(r));
        CHECK(r.verb == again.verb && r.key == again.key && r.value == again.value &&
              r.client_id == again.client_id && r.sequence_num == again.sequence_num &&
              r.version == again.version);
    }
}

int main() {
    test_valid_requests();
    test_errors();
    test_format_round_trip();
    if (g_failures == 0) {
        std::printf("client_line_test: all checks passed\n");
        return 0;
    }
    return 1;
}
