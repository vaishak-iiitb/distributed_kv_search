#pragma once

#include <cstddef>
#include <optional>
#include <string>
#include <vector>

#include "raft/rpc.h"

namespace raft {

// The Raft log. Phase 5 (M5): it may start after a snapshot. Entries
// [1, base_index()] are not held (a snapshot covers them); base_term() is
// the term of entry base_index(). A log that was never compacted has base 0.
class Log {
public:
    LogIndex append(Term term, std::string command);
    // nullopt for index 0, an index at or below base_index(), or past the end.
    std::optional<LogEntry> at(LogIndex index) const;
    // The term of `index`; base_term() at base_index(); 0 below the base or
    // past the end (the term is not known there).
    Term term_at(LogIndex index) const;
    LogIndex last_index() const { return base_index_ + entries_.size(); }
    Term last_term() const;
    // Entries held, after the base.
    std::size_t size() const { return entries_.size(); }

    LogIndex base_index() const { return base_index_; }
    Term base_term() const { return base_term_; }

    // Step 6: removes every entry from `index` onward (inclusive),
    // keeping only [1, index-1]. index == 0 or index > last_index() is a
    // no-op — see design notes §2.2 for the safety argument that this
    // can only ever discard uncommitted entries. M5: entries at or below the
    // base are committed and never truncated; an index at or below the base
    // removes every entry after it.
    void truncate_from(LogIndex index);

    // M5: drops entries [base_index()+1, index]; `index` becomes the base.
    // Only for an index this node has applied (and so snapshotted).
    // No-op unless base_index() < index <= last_index().
    void compact_through(LogIndex index);

    // M5: drops every entry; the log now starts after (index, term). For a
    // snapshot that replaces the log (restart, InstallSnapshot).
    void reset(LogIndex index, Term term);

private:
    std::vector<LogEntry> entries_;
    LogIndex base_index_ = 0;
    Term base_term_ = 0;
};

}  // namespace raft
