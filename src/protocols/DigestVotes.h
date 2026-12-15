// Adapted for this benchmark. See NOTICE for attribution and changes.
#pragma once

#include <cstddef>
#include <map>
#include <set>

namespace consensus
{
// One sender counts once for a given digest. Messages for another
// digest are never combined with the first digest's quorum.
template <typename Node, typename Digest> class DigestVotes
{
    std::map<Digest, std::set<Node>> mVotes;

  public:
    void record(Node const& sender, Digest const& digest)
    {
        mVotes[digest].insert(sender);
    }
    size_t count(Digest const& digest) const
    {
        auto it = mVotes.find(digest);
        return it == mVotes.end() ? 0 : it->second.size();
    }
    size_t countWithout(Digest const& digest, Node const& excluded) const
    {
        auto it = mVotes.find(digest);
        return it == mVotes.end() ? 0 : it->second.size() - it->second.count(excluded);
    }
};
}
