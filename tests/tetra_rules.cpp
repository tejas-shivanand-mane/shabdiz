// Independent small-system oracle for TetraBFT Rules 1-4 (section 3.2).
// Enumerate qualifying subsets and every prior view, without relying on
// the production search's lock-view candidates or its claims() helper.
#include "protocols/tetrabft/TetraEvidence.h"
#include <bit>
#include <cassert>
#include <iostream>
#include <random>

using namespace consensus::tetra;
using namespace std;
using Values = array<string, 4>;
const Values values{"A", "B", "C", "fresh"};

bool reference(Reports const& reports, unsigned target, unsigned q, unsigned f,
               string const& x, bool suggest)
{
    if (!target)
        return true;
    unsigned lock = suggest ? 2 : 3, claim = suggest ? 1 : 0;
    for (unsigned mask = 1; mask < (1u << reports.size()); ++mask)
    {
        if (unsigned(popcount(mask)) < q)
            continue;
        vector<Report const*> chosen;
        for (auto const& [i, r] : reports)
            if (mask & (1u << i))
                chosen.push_back(&r);
        auto blocking = [&](unsigned v, string const& y) {
            unsigned support = 0;
            for (auto r : chosen)
            {
                auto const& last = r->last[claim];
                if (!v || (last.hash == y && last.view >= v) ||
                    (!r->previous[claim].hash.empty() && r->previous[claim].view >= v))
                    ++support;
            }
            return support >= f + 1;
        };
        for (unsigned v = 0; v < target; ++v)
        {
            bool eligible = true;
            for (auto r : chosen)
            {
                auto const& high = r->last[lock];
                if (!high.hash.empty() && (high.view > v || (high.view == v && high.hash != x)))
                    eligible = false;
            }
            if (!eligible)
                continue;
            if (blocking(v, x))
                return true;
            if (!suggest)
                for (unsigned i = v; i < target; ++i)
                    for (unsigned j = i + 1; j < target; ++j)
                        for (auto const& a : values)
                            for (auto const& b : values)
                                if (a != b && blocking(i, a) && blocking(j, b))
                                    return true;
        }
    }
    return false;
}

int main()
{
    mt19937 random(4289);
    unsigned checks = 0;
    for (unsigned n : {4, 7})
    {
        auto f = (n - 1) / 3;
        for (unsigned trial = 0; trial < 5000; ++trial)
        {
            Reports reports;
            auto target = 1 + random() % 6;
            auto count = n - random() % (f + 2); // includes insufficient evidence
            for (unsigned id = 0; id < count; ++id)
                for (unsigned phase = 0; phase < 4; ++phase)
                {
                    auto& r = reports[id];
                    for (unsigned v = 0; v < target; ++v)
                        if (random() % 3 == 0)
                        {
                            auto& high = r.last[phase];
                            auto x = values[random() % 3];
                            if (phase < 2 && high.hash != x)
                                r.previous[phase] = high;
                            high = {v, x};
                        }
                }
            for (bool suggest : {false, true})
                for (auto const& x : values)
                {
                    assert(safe(reports, target, n - f, f, x, suggest) ==
                           reference(reports, target, n - f, f, x, suggest));
                    ++checks;
                }
        }
    }
    cout << "TetraBFT Rule 1 and Rule 3 matched " << checks << " enumerated comparisons\n";
}
