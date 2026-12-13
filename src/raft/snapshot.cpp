#include "raft/snapshot.h"

#include <algorithm>
#include <cstdio>
#include <filesystem>
#include <fstream>
#include <sstream>

#include "storage/file_sync.h"

namespace fs = std::filesystem;

namespace raft {

namespace {

constexpr const char* kManifest = "MANIFEST";
constexpr const char* kPrefix = "snap-";
constexpr const char* kTmpSuffix = ".tmp";

// "snap-00000000000000000042" -> 42; nullopt for anything else.
std::optional<LogIndex> ParseDirName(const std::string& name) {
    const std::string prefix = kPrefix;
    if (name.size() != prefix.size() + 20 || name.compare(0, prefix.size(), prefix) != 0) return std::nullopt;
    LogIndex v = 0;
    for (std::size_t i = prefix.size(); i < name.size(); ++i) {
        if (name[i] < '0' || name[i] > '9') return std::nullopt;
        v = v * 10 + static_cast<LogIndex>(name[i] - '0');
    }
    return v;
}

bool WriteFileSynced(const std::string& path, const std::string& bytes, bool sync) {
    {
        std::ofstream out(path, std::ios::binary | std::ios::trunc);
        if (!out) return false;
        out.write(bytes.data(), static_cast<std::streamsize>(bytes.size()));
        out.flush();
        if (!out) return false;
    }
    return !sync || filesync::SyncFile(path);
}

}  // namespace

std::uint32_t Crc32(const void* data, std::size_t size, std::uint32_t crc) {
    static const auto table = [] {
        std::uint32_t t[256];
        for (std::uint32_t i = 0; i < 256; ++i) {
            std::uint32_t c = i;
            for (int k = 0; k < 8; ++k) c = (c & 1) ? 0xEDB88320u ^ (c >> 1) : c >> 1;
            t[i] = c;
        }
        std::vector<std::uint32_t> v(t, t + 256);
        return v;
    }();
    const auto* p = static_cast<const unsigned char*>(data);
    crc = ~crc;
    for (std::size_t i = 0; i < size; ++i) crc = table[(crc ^ p[i]) & 0xFFu] ^ (crc >> 8);
    return ~crc;
}

std::string EncodeManifest(const SnapshotMeta& meta) {
    std::ostringstream out;
    out << "KVSNAP 1\n";
    out << "last_included_index " << meta.last_included_index << "\n";
    out << "last_included_term " << meta.last_included_term << "\n";
    out << "dedup " << meta.dedup.size() << "\n";
    for (const auto& [client, seq] : meta.dedup) out << client << " " << seq << "\n";
    out << "files " << meta.files.size() << "\n";
    for (const SnapshotFile& f : meta.files) out << f.name << " " << f.size << "\n";
    std::string body = out.str();
    body += "crc " + std::to_string(Crc32(body.data(), body.size())) + "\n";
    return body;
}

std::optional<SnapshotMeta> DecodeManifest(const std::string& text) {
    const std::size_t crc_at = text.rfind("crc ");
    if (crc_at == std::string::npos || (crc_at != 0 && text[crc_at - 1] != '\n')) return std::nullopt;
    {
        std::istringstream crc_line(text.substr(crc_at));
        std::string word;
        std::uint64_t crc = 0;
        std::string rest;
        if (!(crc_line >> word >> crc) || (crc_line >> rest)) return std::nullopt;
        if (crc != Crc32(text.data(), crc_at)) return std::nullopt;
    }

    std::istringstream in(text.substr(0, crc_at));
    SnapshotMeta meta;
    std::string word;
    int version = 0;
    if (!(in >> word >> version) || word != "KVSNAP" || version != 1) return std::nullopt;
    if (!(in >> word >> meta.last_included_index) || word != "last_included_index") return std::nullopt;
    if (!(in >> word >> meta.last_included_term) || word != "last_included_term") return std::nullopt;
    std::size_t n = 0;
    if (!(in >> word >> n) || word != "dedup") return std::nullopt;
    for (std::size_t i = 0; i < n; ++i) {
        ClientId client = 0;
        SequenceNum seq = 0;
        if (!(in >> client >> seq)) return std::nullopt;
        meta.dedup[client] = seq;
    }
    if (!(in >> word >> n) || word != "files") return std::nullopt;
    for (std::size_t i = 0; i < n; ++i) {
        SnapshotFile f;
        if (!(in >> f.name >> f.size)) return std::nullopt;
        if (f.name.empty() || f.name.find('/') != std::string::npos || f.name == "." || f.name == "..") {
            return std::nullopt;
        }
        meta.files.push_back(std::move(f));
    }
    if (in >> word) return std::nullopt;  // trailing junk
    return meta;
}

SnapshotStore::SnapshotStore(std::string root, bool sync) : root_(std::move(root)), sync_(sync) {}

std::string SnapshotStore::DirName(LogIndex index) {
    char buf[32];
    std::snprintf(buf, sizeof(buf), "%s%020llu", kPrefix, static_cast<unsigned long long>(index));
    return buf;
}

bool SnapshotStore::Create(
    SnapshotMeta meta,
    const std::function<bool(const std::string& dir, std::vector<std::string>* names)>& fill) {
    std::error_code ec;
    fs::create_directories(root_, ec);
    if (ec) return false;
    const std::string final_dir = root_ + "/" + DirName(meta.last_included_index);
    const std::string tmp_dir = final_dir + kTmpSuffix;
    fs::remove_all(tmp_dir, ec);
    if (fs::exists(final_dir, ec)) return false;  // one snapshot per index

    std::vector<std::string> names;
    if (!fill(tmp_dir, &names)) {
        fs::remove_all(tmp_dir, ec);
        return false;
    }
    fs::create_directories(tmp_dir, ec);  // in case fill() had nothing to put there
    if (ec) return false;

    meta.files.clear();
    for (const std::string& name : names) {
        const auto size = fs::file_size(tmp_dir + "/" + name, ec);
        if (ec) {
            fs::remove_all(tmp_dir, ec);
            return false;
        }
        meta.files.push_back(SnapshotFile{name, static_cast<std::uint64_t>(size)});
    }

    const std::string manifest = tmp_dir + "/" + kManifest;
    const std::string manifest_tmp = manifest + kTmpSuffix;
    if (!WriteFileSynced(manifest_tmp, EncodeManifest(meta), sync_) ||
        std::rename(manifest_tmp.c_str(), manifest.c_str()) != 0 ||
        (sync_ && !filesync::SyncDir(tmp_dir))) {
        fs::remove_all(tmp_dir, ec);
        return false;
    }
    if (std::rename(tmp_dir.c_str(), final_dir.c_str()) != 0) {
        fs::remove_all(tmp_dir, ec);
        return false;
    }
    // The rename is what makes the snapshot visible; it must survive a
    // power loss before the caller drops the log it replaces.
    if (sync_ && !(filesync::SyncDir(root_) && filesync::SyncDir(filesync::ParentDir(root_)))) return false;
    return true;
}

std::optional<LoadedSnapshot> SnapshotStore::LoadLatest() const {
    std::error_code ec;
    if (!fs::exists(root_, ec)) return std::nullopt;
    std::vector<std::pair<LogIndex, std::string>> dirs;
    for (const auto& e : fs::directory_iterator(root_, ec)) {
        const std::string name = e.path().filename().string();
        if (const auto index = ParseDirName(name)) dirs.emplace_back(*index, e.path().string());
    }
    std::sort(dirs.rbegin(), dirs.rend());
    for (const auto& [index, dir] : dirs) {
        std::ifstream in(dir + "/" + kManifest, std::ios::binary);
        if (!in) continue;
        std::ostringstream text;
        text << in.rdbuf();
        auto meta = DecodeManifest(text.str());
        if (!meta || meta->last_included_index != index) continue;
        bool files_ok = true;
        for (const SnapshotFile& f : meta->files) {
            const auto size = fs::file_size(dir + "/" + f.name, ec);
            if (ec || size != f.size) {
                files_ok = false;
                break;
            }
        }
        if (!files_ok) {
            std::fprintf(stderr, "snapshot %s: a file is missing or the wrong size; skipped\n", dir.c_str());
            continue;
        }
        return LoadedSnapshot{dir, std::move(*meta)};
    }
    return std::nullopt;
}

void SnapshotStore::Prune(std::size_t keep) const {
    std::error_code ec;
    if (!fs::exists(root_, ec)) return;
    std::vector<std::pair<LogIndex, fs::path>> dirs;
    for (const auto& e : fs::directory_iterator(root_, ec)) {
        const std::string name = e.path().filename().string();
        if (const auto index = ParseDirName(name)) {
            dirs.emplace_back(*index, e.path());
        } else if (name.size() > 4 && name.compare(name.size() - 4, 4, kTmpSuffix) == 0 &&
                   ParseDirName(name.substr(0, name.size() - 4))) {
            fs::remove_all(e.path(), ec);  // a snapshot a crash left unfinished
        }
    }
    std::sort(dirs.rbegin(), dirs.rend());
    for (std::size_t i = keep; i < dirs.size(); ++i) fs::remove_all(dirs[i].second, ec);
}

}  // namespace raft
