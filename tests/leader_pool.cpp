#include "replica/LeaderPool.h"
#include "protocols/forget_it/ForgetITConsensus.h"
#include "protocols/iths/ITHSBlogConsensus.h"
#include "protocols/shabdiz/ShabdizConsensus.h"
#include <cassert>

int main()
{
    Config cfg;
    cfg.replicas.resize(7);
    LeaderPool pool(cfg);
    for (auto id : {1, 2, 3, 4, 4, 4})
        pool.observe(id, {5});
    assert(pool.proposal().empty());
    pool.observe(6, {5, 7});
    assert(pool.proposal() == std::vector<unsigned>{5});
    pool.observe(2, {});
    assert(pool.proposal().empty());
    pool.observe(2, {5, 7});
    assert(cfg.proposer(4) == 5 && pool.excluded().empty());
    assert(!pool.valid({0}) && !pool.valid({8}) && !pool.valid({5, 5}));
    assert(!pool.valid({7, 5}) && !pool.valid({1, 2, 3}));
    for (auto ids : {std::set<unsigned>{1}, {8}, {2, 3, 4}})
    {
        try
        {
            pool.observe(1, ids);
            assert(false);
        }
        catch (FrameError const&) {}
    }

    // A lagging peer must adopt the very same committed schedule before
    // processing the next instance, independently of report arrival order.
    Config other = cfg;
    LeaderPool lagging(other);
    auto first = pool.proposal();
    pool.install(first, cfg, 13);
    lagging.install(first, other, 13);
    assert(cfg.leaderEpoch == 13 && cfg.proposers == other.proposers);
    assert(cfg.proposer(4) == 6 && cfg.proposer(5) == 7 && cfg.proposer(6) == 1);
    assert(!pool.valid({3, 7}));
    assert(!pool.valid({5}) && pool.valid({5}, true));
    for (auto id : {1, 3, 4})
        pool.observe(id, {5, 7});
    assert(pool.proposal() == std::vector<unsigned>{7});
    pool.install({7}, cfg, 42);
    for (auto id : {1, 2, 3, 4, 6})
        pool.observe(id, {});
    assert(pool.proposal().empty() && cfg.count() == 7 && cfg.quorum() == 5);
    assert((cfg.proposers == std::vector<unsigned>{1, 2, 3, 4, 6}));

    std::vector<unsigned> voters{1, 2, 3, 4, 5, 6, 7};
    consensus::ForgetITConsensus<unsigned> forget(1, voters, "input", 100, 10, cfg.proposers);
    consensus::ITHSBlogConsensus<unsigned> iths(1, voters, "input", 100, 100, 10, cfg.proposers);
    consensus::ShabdizConsensus<unsigned, std::string> shabdiz(
        1, voters, "genesis", {}, {}, {}, {}, {}, false, false, true, true, {}, cfg.proposers);
    assert(shabdiz.quorum() == 5);
    for (unsigned view = 1; view <= 50; ++view)
    {
        auto leader = cfg.proposer(view - 1);
        assert(!pool.excluded().count(leader));
        assert(forget.leader(view) == leader && iths.leader(view) == leader);
        assert(shabdiz.leader(view) == leader);
    }
}
