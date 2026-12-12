// Adapted from stellar-core 431cf4f. See NOTICE for changes and license.
#pragma once

#include <array>
#include <cstddef>
#include <map>
#include <optional>
#include <set>
#include <stdexcept>
#include <vector>

namespace consensus
{
// Keep the first vote from each member, including votes preceding a proposal.
template <typename Node, typename Digest> class DigestVotes
{
    std::map<Node, Digest> mFirst;
    std::map<Digest, size_t> mCounts;

  public:
    void record(Node const& sender, Digest const& digest)
    {
        if (mFirst.emplace(sender, digest).second)
            ++mCounts[digest];
    }
    size_t count(Digest const& digest) const
    {
        auto it = mCounts.find(digest);
        return it == mCounts.end() ? 0 : it->second;
    }
    size_t countWithout(Digest const& digest, Node const& excluded) const
    {
        auto it = mFirst.find(excluded);
        return count(digest) - (it != mFirst.end() && it->second == digest);
    }
};

// Simple-IT Fig. 2, with parent and timeout eligibility supplied by the caller.
// Bracha RBC: proposal/echo/ready followed by consensus commit.
// Opt-RBC: Fig. 1 of arXiv:2505.02761v4; only nonleader votes count
// toward echo/vote/ack thresholds. The caller handles reliable notification.
template <typename Node, typename Digest> class SimpleITNormal
{
    std::optional<Digest> mProposal;
    std::array<DigestVotes<Node, Digest>, 4> mVotes;
    std::set<Node> mCommits;
    std::array<bool, 5> mSent{};
    bool mDelivered = false;
    bool mDecided = false;

    size_t count(unsigned phase, Node const& leader, bool excludeLeader) const
    {
        auto const& votes = mVotes[phase - 1];
        return excludeLeader ? votes.countWithout(*mProposal, leader)
                             : votes.count(*mProposal);
    }

  public:
    enum Phase : unsigned { Echo = 1, Vote = 2, Ack = 3, Ready = 4, Commit = 5 };
    bool propose(Digest const& digest)
    {
        if (mProposal)
            return *mProposal == digest;
        mProposal = digest;
        return true;
    }
    void vote(unsigned phase, Node const& sender, Digest const& digest)
    {
        if (phase < 1 || phase > 5)
            throw std::invalid_argument("Invalid Simple-IT phase");
        if (phase == Commit)
        {
            commit(sender);
            return;
        }
        mVotes[phase - 1].record(sender, digest);
    }
    // Simple-IT Figure 2: <commit, round>. The caller selects this round's
    // state; no value is attached. Early commits wait for local RBC delivery.
    void commit(Node const& sender)
    {
        mCommits.insert(sender);
    }
    std::vector<unsigned> advance(Node const& self, Node const& leader,
                                  size_t n, bool optimistic, bool canCommit, bool direct = true)
    {
        std::vector<unsigned> result;
        if (!mProposal)
            return result;
        size_t f = (n - 1) / 3;
        size_t q = n - f;
        auto send = [&](unsigned phase) {
            if (!mSent[phase - 1])
            {
                mSent[phase - 1] = true;
                vote(phase, self, *mProposal);
                result.push_back(phase);
            }
        };
        if (direct)
            send(Echo);
        if (optimistic)
        {
            // ceil(n/2), ceil((n+f-1)/2), ceil((n+2f-2)/2).
            size_t echo = count(Echo, leader, true);
            if (echo >= (n + 1) / 2)
                send(Vote);
            if (echo >= (n + f) / 2 || count(Vote, leader, true) >= (n + f) / 2)
                send(Ack);
            if (count(Ack, leader, true) >= (n + f) / 2 ||
                count(Ready, leader, false) >= f + 1)
                send(Ready);
            if (echo >= (n + 2 * f - 1) / 2)
                mDelivered = true;
        }
        else if (count(Echo, leader, false) >= q ||
                 count(Ready, leader, false) >= f + 1)
            send(Ready);
        if (count(Ready, leader, false) >= q)
            mDelivered = true;
        if (mDelivered && canCommit)
            send(Commit);
        return result;
    }
    bool delivered() const { return mDelivered; }
    bool supported(Digest const& value, size_t threshold) const
    {
        return mVotes[Echo - 1].count(value) >= threshold ||
               mVotes[Ready - 1].count(value) >= threshold;
    }
    bool decide(size_t quorum, Node const& /*leader*/, bool safeParent)
    {
        if (mDecided || !mDelivered || !safeParent ||
            mCommits.size() < quorum)
            return false;
        mDecided = true;
        return true;
    }
    bool
    commitSent() const
    {
        return mSent[Commit - 1];
    }
    Digest const& digest() const { return mProposal.value(); }
};
}
