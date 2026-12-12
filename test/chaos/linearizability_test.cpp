// Validates the linearizability checker BEFORE it is trusted on real
// histories (Step 8): hand-built histories with a known answer, random
// histories that are linearizable by construction, and corrupted copies of
// them that are not.

#include <algorithm>
#include <cstdio>
#include <map>
#include <random>
#include <string>
#include <vector>

#include "linearizability.h"

namespace {

int g_failures = 0;
#define CHECK(cond)                                                                       \
    do {                                                                                  \
        if (!(cond)) {                                                                    \
            std::fprintf(stderr, "%s:%d: CHECK failed: %s\n", __FILE__, __LINE__, #cond); \
            ++g_failures;                                                                 \
        }                                                                                 \
    } while (0)

using lin::Op;
using lin::OpKind;
using lin::Outcome;

Op Put(int c, std::string v, std::int64_t a, std::int64_t b, std::string key = "k") {
    return Op{c, OpKind::kPut, std::move(key), std::move(v), a, b, Outcome::kOk};
}
Op AmbiguousPut(int c, std::string v, std::int64_t a, std::string key = "k") {
    return Op{c, OpKind::kPut, std::move(key), std::move(v), a, 0, Outcome::kAmbiguous};
}
Op Del(int c, std::int64_t a, std::int64_t b, std::string key = "k") {
    return Op{c, OpKind::kDelete, std::move(key), "", a, b, Outcome::kOk};
}
Op Get(int c, std::string v, std::int64_t a, std::int64_t b, std::string key = "k") {
    return Op{c, OpKind::kGet, std::move(key), std::move(v), a, b, Outcome::kOk};
}
Op GetNone(int c, std::int64_t a, std::int64_t b, std::string key = "k") {
    return Op{c, OpKind::kGet, std::move(key), "", a, b, Outcome::kNotFound};
}

bool Lin(const std::vector<Op>& h) {
    const auto v = lin::Check(h);
    CHECK(!v.unknown);
    return v.linearizable;
}

void test_hand_built_histories() {
    CHECK(Lin({}));
    CHECK(Lin({GetNone(1, 0, 1)}));                    // nothing written yet
    CHECK(!Lin({Get(1, "x", 0, 1)}));                   // read of a value never written
    CHECK(Lin({Put(1, "a", 0, 10), Get(2, "a", 20, 30)}));
    CHECK(!Lin({Put(1, "a", 0, 10), GetNone(2, 20, 30)}));  // acknowledged write lost

    // THE stale read: b acknowledged, then a later read returns a.
    CHECK(!Lin({Put(1, "a", 0, 10), Put(1, "b", 20, 30), Get(2, "a", 40, 50)}));
    // The same read overlapping the write of b may see either value.
    CHECK(Lin({Put(1, "a", 0, 10), Put(1, "b", 20, 30), Get(2, "a", 25, 50)}));
    CHECK(Lin({Put(1, "a", 0, 10), Put(1, "b", 20, 30), Get(2, "b", 25, 50)}));

    // Delete.
    CHECK(Lin({Put(1, "a", 0, 10), Del(1, 20, 30), GetNone(2, 40, 50)}));
    CHECK(!Lin({Put(1, "a", 0, 10), Del(1, 20, 30), Get(2, "a", 40, 50)}));

    // Two concurrent writes may land in either order, but every reader must
    // see the SAME order: a then b, then a again is impossible.
    CHECK(Lin({Put(1, "a", 0, 100), Put(2, "b", 0, 100), Get(3, "a", 110, 120), Get(3, "a", 130, 140)}));
    CHECK(!Lin({Put(1, "a", 0, 100), Put(2, "b", 0, 100), Get(3, "a", 110, 120), Get(3, "b", 130, 140),
                Get(3, "a", 150, 160)}));
    // Reads inside the write window can observe both orders only if they overlap each other.
    CHECK(Lin({Put(1, "a", 0, 100), Put(2, "b", 0, 100), Get(3, "a", 10, 90), Get(4, "b", 10, 90)}));

    // Keys are independent: a history on k plus a violation on another key.
    CHECK(!Lin({Put(1, "a", 0, 10, "k"), Get(2, "a", 20, 30, "k"), Put(1, "z", 0, 10, "j"),
                GetNone(2, 20, 30, "j")}));
}

void test_ambiguous_writes() {
    // An unacknowledged write may have taken effect...
    CHECK(Lin({AmbiguousPut(1, "a", 0), Get(2, "a", 50, 60)}));
    // ...or not.
    CHECK(Lin({AmbiguousPut(1, "a", 0), GetNone(2, 50, 60)}));
    // ...and it may take effect LATE (after reads that did not see it).
    CHECK(Lin({AmbiguousPut(1, "a", 0), GetNone(2, 50, 60), Get(2, "a", 70, 80)}));
    // But once seen, it cannot un-happen.
    CHECK(!Lin({AmbiguousPut(1, "a", 0), Get(2, "a", 50, 60), GetNone(2, 70, 80)}));
    // It cannot take effect before it was invoked.
    CHECK(!Lin({Get(2, "a", 0, 10), AmbiguousPut(1, "a", 20)}));
    // Many unobserved ambiguous writes (dropped up front) do not blow up the
    // search, and one that WAS observed is still honoured.
    {
        std::vector<Op> h;
        for (int i = 0; i < 200; ++i) h.push_back(AmbiguousPut(i, "lost" + std::to_string(i), i));
        h.push_back(AmbiguousPut(500, "seen", 0));
        h.push_back(Get(501, "seen", 1000, 1010));
        h.push_back(GetNone(501, 1020, 1030));  // seen, then gone: impossible without a delete
        const auto v = lin::Check(h);
        CHECK(!v.unknown);
        CHECK(!v.linearizable);
        h.pop_back();
        CHECK(Lin(h));
    }
    // An ambiguous read is dropped: it constrains nothing.
    CHECK(Lin({Put(1, "a", 0, 10), Op{2, OpKind::kGet, "k", "zzz", 20, 0, Outcome::kAmbiguous}}));
}

// A random history that is linearizable BY CONSTRUCTION: every op gets a
// linearization point inside its [invoke, complete] interval, results come
// from applying ops in point order. Some writes are then made ambiguous
// (their effect really happened, so the history stays linearizable).
std::vector<Op> RandomLinearizable(std::mt19937& rng, int n_ops, int n_keys, int* writes_seen) {
    struct Planned {
        Op op;
        std::int64_t point;
    };
    std::vector<Planned> plan;
    std::uniform_int_distribution<int> kind(0, 9), keyd(0, n_keys - 1), len(1, 60), start(0, 400);
    std::bernoulli_distribution ambiguous(0.1);
    int unique = 0;
    for (int i = 0; i < n_ops; ++i) {
        Op op;
        op.client = i % 5;
        op.key = "k" + std::to_string(keyd(rng));
        const int k = kind(rng);
        op.kind = k < 5 ? OpKind::kGet : (k < 9 ? OpKind::kPut : OpKind::kDelete);
        if (op.kind == OpKind::kPut) op.value = "v" + std::to_string(++unique);
        op.invoke_ns = start(rng);
        op.complete_ns = op.invoke_ns + len(rng);
        std::uniform_int_distribution<std::int64_t> pt(op.invoke_ns, op.complete_ns);
        plan.push_back({op, pt(rng)});
    }
    std::sort(plan.begin(), plan.end(), [](const Planned& a, const Planned& b) { return a.point < b.point; });
    std::map<std::string, std::string> state;
    for (auto& p : plan) {
        Op& op = p.op;
        if (op.kind == OpKind::kPut) {
            state[op.key] = op.value;
            op.outcome = ambiguous(rng) ? Outcome::kAmbiguous : Outcome::kOk;
        } else if (op.kind == OpKind::kDelete) {
            state.erase(op.key);
            op.outcome = Outcome::kOk;
        } else {
            const auto it = state.find(op.key);
            if (it == state.end()) {
                op.outcome = Outcome::kNotFound;
            } else {
                op.outcome = Outcome::kOk;
                op.value = it->second;
                ++*writes_seen;
            }
        }
    }
    std::vector<Op> out;
    for (auto& p : plan) out.push_back(p.op);
    return out;
}

void test_random_linearizable_histories_are_accepted() {
    std::mt19937 rng(20261212);
    int seen = 0;
    for (int i = 0; i < 400; ++i) {
        const auto h = RandomLinearizable(rng, 60, 3, &seen);
        const auto v = lin::Check(h);
        CHECK(!v.unknown);
        if (!v.linearizable) {
            std::fprintf(stderr, "history %d wrongly rejected:\n%s", i, v.explanation.c_str());
            CHECK(v.linearizable);
            return;
        }
    }
    CHECK(seen > 1000);  // the reads really observed writes
}

// Sequential (non-overlapping) histories leave exactly one legal order, so
// changing any read's answer must be caught.
void test_corrupted_sequential_histories_are_rejected() {
    std::mt19937 rng(7);
    int caught = 0;
    int corrupted = 0;
    for (int i = 0; i < 300; ++i) {
        std::vector<Op> h;
        std::string current;  // empty = absent
        int unique = 0;
        std::int64_t t = 0;
        std::vector<std::size_t> reads;
        for (int j = 0; j < 30; ++j) {
            const int k = static_cast<int>(rng() % 3);
            if (k == 0) {
                current = "v" + std::to_string(++unique);
                h.push_back(Put(1, current, t, t + 5));
            } else if (k == 1 && !current.empty()) {
                h.push_back(Del(1, t, t + 5));
                current.clear();
            } else {
                reads.push_back(h.size());
                h.push_back(current.empty() ? GetNone(2, t, t + 5) : Get(2, current, t, t + 5));
            }
            t += 10;
        }
        CHECK(Lin(h));
        if (reads.empty() || unique < 2) continue;
        Op& r = h[reads[rng() % reads.size()]];
        // Swap in a different value that WAS written at some point (a stale
        // or future read, not just garbage), or absent.
        const std::string other = "v" + std::to_string(1 + rng() % unique);
        if (r.outcome == Outcome::kOk && r.value == other) continue;
        r.outcome = Outcome::kOk;
        r.value = other;
        ++corrupted;
        caught += Lin(h) ? 0 : 1;
    }
    CHECK(corrupted > 100);
    CHECK(caught == corrupted);
}

void test_budget_reports_unknown_not_a_verdict() {
    // 14 fully concurrent writes and a read: many orders to try.
    std::vector<Op> h;
    for (int i = 0; i < 14; ++i) h.push_back(Put(i, "v" + std::to_string(i), 0, 100));
    h.push_back(Get(99, "nope", 200, 210));
    const auto v = lin::Check(h, /*max_states_per_key=*/100);
    CHECK(v.unknown);
    CHECK(!v.linearizable);
    const auto full = lin::Check(h);
    CHECK(!full.unknown);
    CHECK(!full.linearizable);
}

void test_parse_and_format_round_trip() {
    const std::vector<Op> h = {Put(1, "a", 5, 10), AmbiguousPut(2, "b", 7), GetNone(3, 11, 12),
                               Del(1, 13, 14), Get(3, "a", 20, 30)};
    std::string text = "# comment\n";
    for (const auto& op : h) text += lin::FormatOp(op) + "\n";
    std::string err;
    const auto parsed = lin::ParseHistory(text, &err);
    CHECK(parsed.has_value());
    if (!parsed) return;
    CHECK(parsed->size() == h.size());
    for (std::size_t i = 0; i < h.size() && i < parsed->size(); ++i) {
        CHECK(lin::FormatOp((*parsed)[i]) == lin::FormatOp(h[i]));
    }
    CHECK(!lin::ParseHistory("1 put k v 10 5 ok\n", &err).has_value());   // completes before invoke
    CHECK(!lin::ParseHistory("1 put k v 10 - ok\n", &err).has_value());   // non-ambiguous without completion
    CHECK(!lin::ParseHistory("1 cas k v 1 2 ok\n", &err).has_value());
}

}  // namespace

int main() {
    test_hand_built_histories();
    test_ambiguous_writes();
    test_random_linearizable_histories_are_accepted();
    test_corrupted_sequential_histories_are_rejected();
    test_budget_reports_unknown_not_a_verdict();
    test_parse_and_format_round_trip();
    if (g_failures == 0) {
        std::printf("linearizability_test: all checks passed\n");
        return 0;
    }
    std::fprintf(stderr, "linearizability_test: %d check(s) failed\n", g_failures);
    return 1;
}
