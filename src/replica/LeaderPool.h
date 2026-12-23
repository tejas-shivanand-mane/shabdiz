#pragma once

#include "config.h"
#include "transport/wire.h"
#include <algorithm>
#include <map>
#include <set>
#include <vector>

// A transport observation can expedite a protocol timeout. Only the ordered
// log changes the eligible proposers. Neither operation changes the voters.
class LeaderPool
{
    unsigned const n, quorum;
    std::map<unsigned, std::set<unsigned>> reports;
    std::set<unsigned> retired;
    std::vector<unsigned> pending;

    void refresh()
    {
        pending.clear();
        for (unsigned id = 1; id <= n && retired.size() + pending.size() < n - quorum; ++id)
        {
            if (retired.count(id))
                continue;
            unsigned count = 0;
            for (auto const& [from, missing] : reports)
                count += missing.count(id);
            if (count >= quorum)
                pending.push_back(id);
        }
    }

  public:
    explicit LeaderPool(Config const& c) : n(c.count()), quorum(c.quorum()) {}

    // Each authenticated peer has just one current report. A reconnect can
    // withdraw a suspicion, but cannot undo a decision already in the log.
    void observe(unsigned from, std::set<unsigned> missing)
    {
        if (!from || from > n || missing.size() > n - quorum || missing.count(from) ||
            (!missing.empty() && (!*missing.begin() || *missing.rbegin() > n)))
            throw FrameError("Invalid proposer suspicion report");
        if (missing.empty())
            reports.erase(from);
        else
            reports[from] = std::move(missing);
        refresh();
    }

    auto const& proposal() const { return pending; }
    auto const& excluded() const { return retired; }

    bool valid(std::vector<unsigned> const& ids, bool historical = false) const
    {
        if (ids.size() > n - quorum)
            return false;
        unsigned previous = 0;
        size_t count = retired.size();
        for (auto id : ids)
        {
            if (id <= previous || id > n || (!historical && retired.count(id)))
                return false;
            count += !retired.count(id);
            previous = id;
        }
        return count <= n - quorum;
    }

    // A locally observed disconnect cannot activate a schedule. Even peers
    // that heard reports in different orders install the same committed delta.
    void install(std::vector<unsigned> const& ids, Config& c, uint64_t seq)
    {
        if (ids.empty() || !valid(ids) || seq <= c.leaderEpoch)
            throw std::logic_error("Invalid committed proposer change");
        retired.insert(ids.begin(), ids.end());
        c.leaderEpoch = seq;
        c.proposers.clear();
        for (unsigned id = 1; id <= n; ++id)
            if (!retired.count(id))
                c.proposers.push_back(id);
        refresh();
    }
};
