#include "linearizability.h"

#include <algorithm>
#include <limits>
#include <map>
#include <set>
#include <sstream>
#include <unordered_set>

namespace lin {
namespace {

constexpr std::int64_t kNever = std::numeric_limits<std::int64_t>::max();

struct KeyOp {
    OpKind kind;
    Outcome outcome;
    std::string value;
    std::int64_t invoke;
    std::int64_t complete;  // kNever for ambiguous writes
    bool required;          // false: ambiguous write, may be left out
    std::size_t original;   // index into the caller's history, for reports
};

// Register state: absent, or a value.
struct Reg {
    bool present = false;
    std::string value;
};

// Applies `op` to `reg` if that is a legal sequential step. Writes always
// succeed; a read succeeds only if it saw the current state.
bool Step(const KeyOp& op, Reg* reg) {
    switch (op.kind) {
        case OpKind::kPut:
            reg->present = true;
            reg->value = op.value;
            return true;
        case OpKind::kDelete:
            reg->present = false;
            reg->value.clear();
            return true;
        case OpKind::kGet:
            if (op.outcome == Outcome::kNotFound) return !reg->present;
            return reg->present && reg->value == op.value;
    }
    return false;
}

class KeySearch {
public:
    KeySearch(std::vector<KeyOp> ops, std::size_t max_states)
        : ops_(std::move(ops)), max_states_(max_states), done_(ops_.size(), false) {
        for (const auto& op : ops_) required_left_ += op.required ? 1 : 0;
    }

    // true = linearizable, false = not; gave_up() tells if budget ran out.
    bool Run() { return Dfs(Reg{}); }
    bool gave_up() const { return gave_up_; }
    std::size_t explored() const { return explored_; }

private:
    std::string MemoKey(const Reg& reg) const {
        std::string k;
        k.reserve(ops_.size() + reg.value.size() + 2);
        for (bool d : done_) k.push_back(d ? '1' : '0');
        k.push_back(reg.present ? '+' : '-');
        k += reg.value;
        return k;
    }

    bool Dfs(const Reg& reg) {
        if (required_left_ == 0) return true;  // leftover ambiguous writes may never have happened
        if (max_states_ != 0 && explored_ >= max_states_) {
            gave_up_ = true;
            return false;
        }
        if (!seen_.insert(MemoKey(reg)).second) return false;
        ++explored_;

        // An op may go next iff no other pending op completed before it was
        // invoked. Ambiguous writes never complete, so they never block.
        std::int64_t earliest_complete = kNever;
        for (std::size_t i = 0; i < ops_.size(); ++i) {
            if (!done_[i]) earliest_complete = std::min(earliest_complete, ops_[i].complete);
        }
        for (std::size_t i = 0; i < ops_.size(); ++i) {
            if (done_[i] || ops_[i].invoke > earliest_complete) continue;
            Reg next = reg;
            if (!Step(ops_[i], &next)) continue;
            done_[i] = true;
            required_left_ -= ops_[i].required ? 1 : 0;
            const bool ok = Dfs(next);
            done_[i] = false;
            required_left_ += ops_[i].required ? 1 : 0;
            if (ok) return true;
            if (gave_up_) return false;
        }
        return false;
    }

    std::vector<KeyOp> ops_;
    std::size_t max_states_;
    std::vector<bool> done_;
    std::size_t required_left_ = 0;
    std::unordered_set<std::string> seen_;
    std::size_t explored_ = 0;
    bool gave_up_ = false;
};

const char* KindName(OpKind k) {
    switch (k) {
        case OpKind::kGet: return "get";
        case OpKind::kPut: return "put";
        case OpKind::kDelete: return "delete";
    }
    return "?";
}

const char* OutcomeName(Outcome o) {
    switch (o) {
        case Outcome::kOk: return "ok";
        case Outcome::kNotFound: return "not_found";
        case Outcome::kAmbiguous: return "ambiguous";
    }
    return "?";
}

}  // namespace

std::string FormatOp(const Op& op) {
    std::ostringstream out;
    out << op.client << ' ' << KindName(op.kind) << ' ' << op.key << ' '
        << (op.value.empty() ? "-" : op.value) << ' ' << op.invoke_ns << ' ';
    if (op.outcome == Outcome::kAmbiguous) {
        out << '-';
    } else {
        out << op.complete_ns;
    }
    out << ' ' << OutcomeName(op.outcome);
    return out.str();
}

Verdict Check(const std::vector<Op>& history, std::size_t max_states_per_key) {
    // Values some read returned, per key. An ambiguous PUT whose value
    // nobody ever read can be assumed not to have happened: leaving it out
    // is always one of the checker's options, and including it can only
    // add constraints (its value is unique, so it explains no read). Dropping
    // it up front keeps histories with many timeouts tractable.
    std::map<std::string, std::set<std::string>> read_values;
    for (const Op& op : history) {
        if (op.kind == OpKind::kGet && op.outcome == Outcome::kOk) read_values[op.key].insert(op.value);
    }

    std::map<std::string, std::vector<KeyOp>> by_key;
    for (std::size_t i = 0; i < history.size(); ++i) {
        const Op& op = history[i];
        const bool ambiguous = op.outcome == Outcome::kAmbiguous;
        if (op.kind == OpKind::kGet && ambiguous) continue;  // a read with no answer says nothing
        if (op.kind == OpKind::kPut && ambiguous && read_values[op.key].count(op.value) == 0) continue;
        KeyOp k;
        k.kind = op.kind;
        k.outcome = op.outcome;
        k.value = op.value;
        k.invoke = op.invoke_ns;
        k.complete = ambiguous ? kNever : op.complete_ns;
        k.required = !ambiguous;
        k.original = i;
        by_key[op.key].push_back(std::move(k));
    }

    Verdict verdict;
    for (auto& [key, ops] : by_key) {
        std::sort(ops.begin(), ops.end(),
                  [](const KeyOp& a, const KeyOp& b) { return a.invoke < b.invoke; });
        KeyVerdict kv;
        kv.key = key;
        kv.ops = ops.size();
        const std::vector<KeyOp> copy = ops;
        KeySearch search(std::move(ops), max_states_per_key);
        kv.linearizable = search.Run();
        kv.gave_up = search.gave_up();
        kv.states_explored = search.explored();
        if (kv.gave_up) {
            verdict.unknown = true;
            verdict.linearizable = false;
        } else if (!kv.linearizable) {
            verdict.linearizable = false;
            if (verdict.explanation.empty()) {
                std::ostringstream out;
                out << "key " << key << " has no valid linearization. Its " << copy.size()
                    << " ops, by invocation time:\n";
                for (const KeyOp& k : copy) out << "  " << FormatOp(history[k.original]) << "\n";
                verdict.explanation = out.str();
            }
        }
        verdict.keys.push_back(kv);
    }
    return verdict;
}

std::optional<std::vector<Op>> ParseHistory(const std::string& text, std::string* error) {
    std::vector<Op> ops;
    std::istringstream in(text);
    std::string line;
    int line_no = 0;
    while (std::getline(in, line)) {
        ++line_no;
        if (line.empty() || line[0] == '#') continue;
        std::istringstream ls(line);
        Op op;
        std::string kind, value, complete, outcome;
        if (!(ls >> op.client >> kind >> op.key >> value >> op.invoke_ns >> complete >> outcome)) {
            if (error) *error = "line " + std::to_string(line_no) + ": expected 7 fields";
            return std::nullopt;
        }
        if (kind == "get") op.kind = OpKind::kGet;
        else if (kind == "put") op.kind = OpKind::kPut;
        else if (kind == "delete") op.kind = OpKind::kDelete;
        else {
            if (error) *error = "line " + std::to_string(line_no) + ": unknown op " + kind;
            return std::nullopt;
        }
        if (outcome == "ok") op.outcome = Outcome::kOk;
        else if (outcome == "not_found") op.outcome = Outcome::kNotFound;
        else if (outcome == "ambiguous") op.outcome = Outcome::kAmbiguous;
        else {
            if (error) *error = "line " + std::to_string(line_no) + ": unknown outcome " + outcome;
            return std::nullopt;
        }
        op.value = value == "-" ? "" : value;
        if (complete == "-") {
            if (op.outcome != Outcome::kAmbiguous) {
                if (error) *error = "line " + std::to_string(line_no) + ": only ambiguous ops may lack a completion";
                return std::nullopt;
            }
        } else {
            op.complete_ns = std::stoll(complete);
            if (op.complete_ns < op.invoke_ns) {
                if (error) *error = "line " + std::to_string(line_no) + ": completes before it is invoked";
                return std::nullopt;
            }
        }
        ops.push_back(std::move(op));
    }
    return ops;
}

}  // namespace lin
