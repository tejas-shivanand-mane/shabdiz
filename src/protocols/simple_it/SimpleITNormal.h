// Adapted for this benchmark. See NOTICE for attribution and changes.
#pragma once

#include "protocols/DigestVotes.h"
#include <array>
#include <optional>
#include <stdexcept>
#include <vector>

namespace consensus
{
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
    std::optional<Digest> mDelivered;
    bool mDecided = false;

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
                                  size_t n, bool optimistic, bool canCommit)
    {
        if (!mProposal)
            return {};
        return advanceDigest(self, leader, n, optimistic, *mProposal, canCommit);
    }

    // The first direct proposal controls ECHO only. A faulty leader can
    // send us B while a quorum establishes A. Count evidence for each
    // digest independently, including before the bytes are available.
    std::vector<unsigned> advanceDigest(Node const& self, Node const& leader,
        size_t n, bool optimistic, Digest const& value, bool canCommit)
    {
        std::vector<unsigned> result;
        auto count = [&](unsigned phase, bool excludeLeader) {
            auto const& votes = mVotes[phase - 1];
            return excludeLeader ? votes.countWithout(value, leader) : votes.count(value);
        };
        size_t f = (n - 1) / 3;
        auto send = [&](unsigned phase) {
            if (!mSent[phase - 1])
            {
                mSent[phase - 1] = true;
                vote(phase, self, value);
                result.push_back(phase);
            }
        };
        if (mProposal == value)
            send(Echo);
        if (optimistic)
        {
            // ceil(n/2), ceil((n+f-1)/2), ceil((n+2f-2)/2).
            size_t echo = count(Echo, true);
            if (echo >= (n + 1) / 2)
                send(Vote);
            if (echo >= (n + f) / 2 || count(Vote, true) >= (n + f) / 2)
                send(Ack);
            if (count(Ack, true) >= (n + f) / 2 ||
                count(Ready, false) >= f + 1)
                send(Ready);
            if (!mDelivered && echo >= (n + 2 * f - 1) / 2)
                mDelivered = value;
        }
        else if (count(Echo, false) > (n + f) / 2 ||
                 count(Ready, false) >= f + 1)
            send(Ready);
        if (!mDelivered && count(Ready, false) >= 2 * f + 1)
            mDelivered = value;
        if (mDelivered == value && canCommit)
            send(Commit);
        return result;
    }
    bool delivered() const { return mDelivered.has_value(); }
    Digest const& digest() const { return mDelivered.value(); }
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
};
}
