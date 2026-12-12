#pragma once

// A linearizability checker for histories of GET / PUT / DELETE on
// independent keys (Step 8). No dependency on the rest of the project.
//
// Model: each key is a register holding a value or "absent". A history is
// linearizable iff the operations of EVERY key can be put in one order that
// (1) respects real time (if A completed before B was invoked, A comes
// first), and (2) is a legal sequential run of the register (every GET sees
// the latest PUT/DELETE before it). Keys are independent, so they are
// checked one at a time (P-compositionality).
//
// Search: Wing & Gong, with Lowe's memoization. Depth-first: repeatedly pick
// an operation that may go next (no other pending op completed before it
// was invoked), apply it to the register if legal, and backtrack on a dead
// end. Visited (set of linearized ops, register value) pairs are cached.
//
// Ambiguous operations. A write whose outcome the client does not know (it
// timed out, or the connection broke after sending) may or may not have
// taken effect, and if it did, at any time after its invocation. It is
// modelled as an op with no completion time that the search MAY linearize
// or leave out. An ambiguous PUT whose value no read ever returned is
// dropped up front (leaving it out is always allowed, and it can explain
// nothing; this assumes every PUT writes a unique value). A read with no
// answer tells us nothing and is dropped too.
//
// What a "linearizable" verdict does NOT prove: only that THIS history has a
// valid order. Bugs that the workload did not trigger are not found.

#include <cstdint>
#include <optional>
#include <string>
#include <vector>

namespace lin {

enum class OpKind { kGet, kPut, kDelete };

enum class Outcome {
    kOk,         // PUT/DELETE acknowledged; GET returned `value`
    kNotFound,   // GET returned NOT_FOUND (register absent)
    kAmbiguous,  // no definite answer (timeout, connection lost, unavailable)
};

struct Op {
    int client = 0;
    OpKind kind = OpKind::kGet;
    std::string key;
    std::string value;            // PUT: value written; GET kOk: value read
    std::int64_t invoke_ns = 0;   // monotonic clock, before the request is sent
    std::int64_t complete_ns = 0; // monotonic clock, after the answer; ignored if kAmbiguous
    Outcome outcome = Outcome::kOk;
};

struct KeyVerdict {
    std::string key;
    bool linearizable = true;
    bool gave_up = false;          // search budget exhausted: no verdict
    std::size_t ops = 0;           // ops checked for this key (after dropping ambiguous reads)
    std::size_t states_explored = 0;
};

struct Verdict {
    bool linearizable = true;      // every key linearizable (and none gave up)
    bool unknown = false;          // some key exhausted the search budget
    std::vector<KeyVerdict> keys;
    std::string explanation;       // for a violation: the key and its ops
};

// `max_states_per_key` bounds the search (0 = unbounded).
Verdict Check(const std::vector<Op>& history, std::size_t max_states_per_key = 5'000'000);

// One op per line, whitespace-separated:
//   <client> <get|put|delete> <key> <value|-> <invoke_ns> <complete_ns|-> <ok|not_found|ambiguous>
// Values and keys may not contain whitespace. Returns nullopt (and sets
// `error`) on a malformed line.
std::optional<std::vector<Op>> ParseHistory(const std::string& text, std::string* error);
std::string FormatOp(const Op& op);

}  // namespace lin
