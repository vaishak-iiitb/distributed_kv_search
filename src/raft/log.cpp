#include "raft/log.h"

namespace raft {

LogIndex Log::append(Term term, std::string command) {
    entries_.push_back(LogEntry{term, std::move(command)});
    return last_index();
}

std::optional<LogEntry> Log::at(LogIndex index) const {
    if (index <= base_index_ || index > last_index()) return std::nullopt;
    return entries_[index - base_index_ - 1];
}

Term Log::term_at(LogIndex index) const {
    if (index == base_index_) return base_term_;
    const auto entry = at(index);
    return entry ? entry->term : 0;
}

Term Log::last_term() const {
    return entries_.empty() ? base_term_ : entries_.back().term;
}

void Log::truncate_from(LogIndex index) {
    if (index == 0 || index > last_index()) return;
    if (index <= base_index_) {
        entries_.clear();
        return;
    }
    entries_.resize(index - base_index_ - 1);
}

void Log::compact_through(LogIndex index) {
    if (index <= base_index_ || index > last_index()) return;
    const Term term = term_at(index);
    entries_.erase(entries_.begin(), entries_.begin() + static_cast<std::ptrdiff_t>(index - base_index_));
    base_index_ = index;
    base_term_ = term;
}

void Log::reset(LogIndex index, Term term) {
    entries_.clear();
    base_index_ = index;
    base_term_ = term;
}

}  // namespace raft
