#pragma once

#include <algorithm>
#include <set>
#include <stdexcept>
#include <vector>

namespace consensus
{
// The order is protocol-specific. Validate it independently of the fixed
// membership used for sender checks, votes and quorum calculations.
template <class Node>
void checkProposers(std::vector<Node> const& voters, std::vector<Node> const& eligible,
                    size_t quorum)
{
    if (eligible.empty())
        return; // original rotation
    std::set<Node> remaining(voters.begin(), voters.end());
    if (eligible.size() < quorum ||
        !std::all_of(eligible.begin(), eligible.end(),
                     [&](Node const& id) { return remaining.erase(id) == 1; }))
        throw std::invalid_argument("Invalid proposer rotation");
}
}
