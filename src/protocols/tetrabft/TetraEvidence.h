#pragma once

#include "transport/wire.h"
#include <array>
#include <map>
#include <set>
#include <vector>

// TetraBFT sections 3.2 and 6.2. A vote for a descendant also records
// a later phase for each of its three immediate ancestors.
namespace consensus::tetra
{
struct Block
{
    std::string hash, parent, data;
};
struct Vote
{
    uint64_t view = 0;
    std::string hash; // an empty hash means no vote, including in view zero
};
struct Report
{
    std::array<Vote, 4> last;
    std::array<Vote, 2> previous;
    Block block; // bytes of the last vote-1 for a replacement leader

    void record(unsigned phase, uint64_t view, Block const& value)
    {
        auto& vote = last.at(phase);
        if (phase < 2 && value.hash != vote.hash)
            previous[phase] = vote;
        vote = {view, value.hash};
        if (!phase)
            block = value;
    }

    bool claims(unsigned phase, uint64_t v, std::string const& hash) const
    {
        auto const& vote = last[phase];
        return !v || (vote.view >= v && vote.hash == hash) || previous[phase].view >= v;
    }

    void encode(Writer& w) const
    {
        auto write = [&](Vote const& vote) { w.u64(vote.view); w.string(vote.hash); };
        for (auto const& vote : last)
            write(vote);
        for (auto const& vote : previous)
            write(vote);
        w.string(block.parent);
        w.string(block.data);
    }

    static Report decode(Reader& in, uint64_t view)
    {
        Report report;
        auto read = [&](Vote& vote) {
            vote = {in.u64(), in.string()};
            if (vote.view >= view ||
                (vote.hash.empty() ? vote.view != 0 : vote.hash.size() != SHA256_DIGEST_LENGTH))
                throw FrameError("Invalid TetraBFT view evidence");
        };
        for (auto& vote : report.last)
            read(vote);
        for (auto& vote : report.previous)
            read(vote);
        report.block = {report.last[0].hash, in.string(), in.string()};
        in.finish();
        return report;
    }
};

using Reports = std::map<unsigned, Report>;

// Rule 1 (suggest) and Rule 3 (proof). Count a suitable quorum, not just
// the first q arrivals. The admissible set only grows at a lock view and
// immediately after it. Claims only get weaker as the tested view rises.
inline bool safe(Reports const& reports, uint64_t target, unsigned q, unsigned f,
                 std::string const& value, bool suggest)
{
    if (!target)
        return true;
    if (reports.size() < q)
        return false;
    unsigned lock = suggest ? 2 : 3, claim = suggest ? 1 : 0;
    std::set<uint64_t> candidates{0};
    for (auto const& [id, r] : reports)
    {
        auto const& vote = r.last[lock];
        if (!vote.hash.empty())
        {
            candidates.insert(vote.view);
            if (vote.view + 1 < target)
                candidates.insert(vote.view + 1);
        }
    }
    for (auto v : candidates)
    {
        std::vector<Report const*> eligible;
        for (auto const& [id, r] : reports)
        {
            auto const& vote = r.last[lock];
            if (vote.hash.empty() || vote.view < v || (vote.view == v && vote.hash == value))
                eligible.push_back(&r);
        }
        if (eligible.size() < q)
            continue;
        auto blocking = [&](uint64_t at, std::string const& hash) {
            size_t count = 0;
            for (auto r : eligible)
                count += r->claims(claim, at, hash);
            return count > f;
        };
        if (blocking(v, value))
            return true;
        // Rule 3.2(b)iiiB. Monotonicity permits testing the first two
        // distinct views. The extra sentinel represents any fresh value.
        if (!suggest && v + 1 < target)
        {
            std::set<std::string> values{value, ""};
            for (auto r : eligible)
                values.insert(r->last[0].hash);
            for (auto const& a : values)
                if (blocking(v, a))
                    for (auto const& b : values)
                        if (a != b && blocking(v + 1, b))
                            return true;
        }
    }
    return false;
}
} // namespace consensus::tetra
