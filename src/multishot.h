// Adapted from stellar-core 431cf4f NormalPathProtocol.cpp, TetraBFT.cpp and
// SimpleIT.cpp. See NOTICE. These are the fork's fault-free multi-shot paths.
#pragma once

#include "consensus/NormalPathConsensus.h"
#include "replica.h"

namespace consensus
{
// The same code runs with a real Replica or a simulated node in the tests.
template <class Node> class MultiShot final : public Protocol
{
    using Simple = SimpleITNormal<unsigned, std::string>;
    static constexpr unsigned Proposal = 0, TetraVote = 6;
    static constexpr uint64_t Window = 64;
    struct Slot
    {
        std::string hash, parent, data;
        DigestVotes<unsigned, std::string> votes;
        bool voted = false, notarized = false;
        Simple simple;
    };

    Node& node;
    unsigned const n, quorum;
    bool const tetra, optimistic;
    std::map<uint64_t, Slot> slots;

    // TetraBFT can insert empty descendants, so block numbers and client
    // batch numbers are independent. All counters except nextBatch start at 0.
    uint64_t ready = 0, notarized = 0, finalized = 0, lastReal = 0;
    uint64_t nextBatch = 1;

    unsigned leader(uint64_t round) const { return (round - 1) % n + 1; }

    std::string blockHash(uint64_t round, std::string const& parent,
                          std::string const& data) const
    {
        if (!tetra)
            return digest("simple:" + std::to_string(round) + ":" +
                          std::to_string(round - 1) + ":" + data);
        constexpr char hex[] = "0123456789abcdef";
        std::string encoded;
        for (unsigned char c : parent)
        {
            encoded += hex[c >> 4];
            encoded += hex[c & 15];
        }
        return digest("tetra:" + std::to_string(round) + ":" + encoded + ":" + data);
    }

    void send(unsigned kind, uint64_t round, Slot const& slot)
    {
        Writer out(Tag::Consensus);
        out.u8(kind);
        out.u64(round);
        // Simple-IT COMMIT is round-only. All other votes identify a digest.
        if (kind != Simple::Commit)
        {
            out.string(slot.hash);
            if (kind == Proposal)
            {
                if (tetra)
                    out.string(slot.parent);
                else
                    out.u64(round - 1);
                out.string(slot.data);
            }
        }
        node.network.broadcast(out.bytes);
    }

    // Section 6.1. Voting enables the next proposal. Notarization enables
    // the next vote. Four linked notarizations finalize the oldest block.
    void advanceTetra(uint64_t round, Slot& slot)
    {
        if (slot.notarized || round != notarized + 1)
            return;
        if (!slot.voted)
        {
            if (round > 1 && slot.parent != slots.at(round - 1).hash)
                return;
            if (slot.data.empty())
            {
                if (!lastReal || round - lastReal > 3)
                    return;
            }
            else
            {
                if (node.sequence(slot.data) != nextBatch)
                    return;
                ++nextBatch;
                lastReal = round;
            }
            slot.voted = true;
            slot.votes.record(node.self, slot.hash);
            send(TetraVote, round, slot);
            ready = round;
        }
        if (slot.votes.count(slot.hash) >= quorum)
        {
            slot.notarized = true;
            notarized = round;
            if (round >= 4)
                finalize(round - 3);
        }
    }

    // Figure 2. A locally delivered parent with COMMIT sent is safe.
    // The next reliable broadcast can overlap collection of its commits.
    void advanceSimple(uint64_t round, Slot& slot)
    {
        bool safe = round - 1 <= ready;
        for (auto phase : slot.simple.advance(node.self, leader(round), n, optimistic, safe))
            send(phase, round, slot);
        if (round == ready + 1 && slot.simple.commitSent())
        {
            ready = round;
            ++nextBatch;
        }
        if (slot.simple.decide(quorum, leader(round), safe))
            finalize(round);
    }

    void finalize(uint64_t through)
    {
        // A decided Simple-IT child also delivers its safe ancestors.
        while (finalized < through)
        {
            auto const& data = slots.at(++finalized).data;
            if (!data.empty())
                node.commit(data);
        }
        // Retain recent rounds for late Simple-IT auxiliary messages.
        while (finalized > Window && slots.begin()->first < finalized - Window)
            slots.erase(slots.begin());
    }

    void advance(uint64_t round)
    {
        // A new quorum may unblock an already buffered child.
        for (;; ++round)
        {
            auto it = slots.find(round);
            if (it == slots.end() || it->second.hash.empty())
                return;
            auto before = tetra ? notarized : ready;
            if (tetra)
                advanceTetra(round, it->second);
            else
                advanceSimple(round, it->second);
            if (before == (tetra ? notarized : ready))
                return;
        }
    }

    void propose()
    {
        auto round = ready + 1;
        if (leader(round) != node.self)
            return;
        auto& slot = slots[round];
        if (!slot.hash.empty())
            return;
        auto data = node.input(nextBatch);
        if (!data && !(tetra && lastReal > finalized && round - lastReal <= 3))
            return;
        if (data)
            slot.data = std::move(*data);
        if (tetra)
            slot.parent = round == 1 ? std::string(SHA256_DIGEST_LENGTH, '\0')
                                     : slots.at(round - 1).hash;
        slot.hash = blockHash(round, slot.parent, slot.data);
        if (!tetra)
            slot.simple.propose(slot.hash);
        ++node.proposals;
        send(Proposal, round, slot);
        advance(round);
    }

  public:
    explicit MultiShot(Node& replica)
        : node(replica), n(node.config.count()), quorum(n - (n - 1) / 3),
          tetra(node.config.protocol == "tetrabft"),
          optimistic(node.config.protocol == "simple_it") {}

    void inputAvailable() override { propose(); }
    void tick() override {}

    void receive(unsigned from, Reader& in) override
    {
        auto kind = in.u8();
        auto round = in.u64();
        if (!from || from > n || from == node.self || !round ||
            (round <= finalized && (tetra || !slots.count(round))) ||
            (round > finalized && round - finalized > Window))
        {
            in.rest();
            return;
        }
        if (kind == Proposal)
        {
            auto hash = in.string();
            std::string parent;
            if (tetra)
                parent = in.string();
            else if (in.u64() != round - 1)
            {
                in.rest();
                return;
            }
            auto data = in.string();
            in.finish();
            if (from != leader(round) ||
                (tetra && (parent.size() != SHA256_DIGEST_LENGTH ||
                           (round == 1 && parent != std::string(SHA256_DIGEST_LENGTH, '\0')))) ||
                hash != blockHash(round, parent, data) ||
                (!(tetra && data.empty()) && !node.valid(data)) ||
                (!tetra && node.sequence(data) != round))
                return;
            auto& slot = slots[round];
            if (!slot.hash.empty())
                return;
            slot.hash = std::move(hash);
            slot.parent = std::move(parent);
            slot.data = std::move(data);
            if (!tetra)
                slot.simple.propose(slot.hash);
        }
        else if (!tetra && kind == Simple::Commit)
        {
            in.finish();
            slots[round].simple.commit(from);
        }
        else
        {
            auto hash = in.string();
            in.finish();
            if (hash.size() != SHA256_DIGEST_LENGTH)
                return;
            if (tetra && kind == TetraVote)
                slots[round].votes.record(from, hash);
            else if (!tetra && kind >= Simple::Echo && kind <= Simple::Ready &&
                     (optimistic || kind == Simple::Echo || kind == Simple::Ready))
                slots[round].simple.vote(kind, from, hash);
            else
                return;
        }
        advance(round);
        propose();
    }
};
} // namespace consensus
