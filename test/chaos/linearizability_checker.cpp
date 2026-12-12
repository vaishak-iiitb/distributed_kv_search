// linearizability_checker <history-file>...
//
// Checks one or more recorded histories (format: test/chaos/linearizability.h)
// and prints one line per file. Exit: 0 every history linearizable,
// 1 some history is NOT linearizable (the offending key's ops are printed),
// 2 bad input, 3 no verdict (search budget exhausted).

#include <algorithm>
#include <cstdio>
#include <fstream>
#include <iostream>
#include <sstream>
#include <string>

#include "linearizability.h"

int main(int argc, char** argv) {
    if (argc < 2) {
        std::cerr << "usage: linearizability_checker <history-file>...\n";
        return 2;
    }
    int rc = 0;
    for (int i = 1; i < argc; ++i) {
        std::ifstream in(argv[i]);
        if (!in) {
            std::cerr << argv[i] << ": cannot open\n";
            return 2;
        }
        std::stringstream text;
        text << in.rdbuf();
        std::string error;
        const auto history = lin::ParseHistory(text.str(), &error);
        if (!history) {
            std::cerr << argv[i] << ": " << error << "\n";
            return 2;
        }
        const lin::Verdict v = lin::Check(*history);
        std::size_t ambiguous = 0, max_ops = 0, states = 0;
        for (const auto& op : *history) ambiguous += op.outcome == lin::Outcome::kAmbiguous ? 1 : 0;
        for (const auto& k : v.keys) {
            max_ops = std::max(max_ops, k.ops);
            states += k.states_explored;
        }
        std::printf("%s: %s (%zu ops, %zu ambiguous, %zu keys, largest key %zu ops, %zu states)\n", argv[i],
                    v.unknown ? "UNKNOWN (search budget exhausted)"
                              : (v.linearizable ? "linearizable" : "NOT LINEARIZABLE"),
                    history->size(), ambiguous, v.keys.size(), max_ops, states);
        if (!v.linearizable && !v.unknown) {
            std::printf("%s", v.explanation.c_str());
            rc = 1;
        } else if (v.unknown && rc == 0) {
            rc = 3;
        }
    }
    return rc;
}
