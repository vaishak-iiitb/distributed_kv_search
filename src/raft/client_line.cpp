#include "raft/client_line.h"

#include <sstream>

namespace raft {

namespace {

ClientRequest Invalid(const char* reply) {
    ClientRequest r;
    r.error = reply;
    return r;
}

// The value: the rest of the line, minus one separating space.
std::string RestOfLine(std::istringstream& iss) {
    std::string value;
    std::getline(iss, value);
    if (!value.empty() && value.front() == ' ') value.erase(0, 1);
    return value;
}

}  // namespace

ClientRequest ParseClientLine(const std::string& line) {
    std::istringstream iss(line);
    std::string verb;
    iss >> verb;
    ClientRequest r;

    if (verb == "STATS") {
        r.verb = ClientRequest::Verb::kStats;
        return r;
    }
    if (verb == "LEADER") {
        r.verb = ClientRequest::Verb::kLeader;
        return r;
    }
    if (verb == "GET") {
        iss >> r.key;
        if (r.key.empty()) return Invalid("ERROR missing key\n");
        r.verb = ClientRequest::Verb::kGet;
        return r;
    }
    if (verb == "PUTV") {
        if (!(iss >> r.client_id >> r.sequence_num >> r.key >> r.version)) {
            return Invalid("ERROR malformed PUTV\n");
        }
        r.value = RestOfLine(iss);
        r.verb = ClientRequest::Verb::kPutV;
        return r;
    }
    if (verb == "PUT") {
        if (!(iss >> r.client_id >> r.sequence_num >> r.key)) {
            return Invalid("ERROR malformed PUT\n");
        }
        r.value = RestOfLine(iss);
        r.verb = ClientRequest::Verb::kPut;
        return r;
    }
    if (verb == "DELETE") {
        if (!(iss >> r.client_id >> r.sequence_num >> r.key)) {
            return Invalid("ERROR malformed DELETE\n");
        }
        r.verb = ClientRequest::Verb::kDelete;
        return r;
    }
    return Invalid("ERROR unknown command\n");
}

std::string FormatClientLine(const ClientRequest& req) {
    const std::string ids = std::to_string(req.client_id) + " " + std::to_string(req.sequence_num);
    switch (req.verb) {
        case ClientRequest::Verb::kStats:
            return "STATS";
        case ClientRequest::Verb::kLeader:
            return "LEADER";
        case ClientRequest::Verb::kGet:
            return "GET " + req.key;
        case ClientRequest::Verb::kPut:
            return "PUT " + ids + " " + req.key + " " + req.value;
        case ClientRequest::Verb::kPutV:
            return "PUTV " + ids + " " + req.key + " " + std::to_string(req.version) + " " + req.value;
        case ClientRequest::Verb::kDelete:
            return "DELETE " + ids + " " + req.key;
        case ClientRequest::Verb::kInvalid:
            break;
    }
    return "";
}

}  // namespace raft
