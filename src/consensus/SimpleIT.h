#pragma once

#include "NormalPathConsensus.h"
#include "replica.h"

namespace consensus
{
// Non-speculative Simple-IT, Figures 2 and 4. Rounds can be disabled,
// so client sequence numbers follow parent links rather than round IDs.
template <class Node, class Timer = Clock> class SimpleIT final : public Protocol
{
    using RBC = SimpleITNormal<unsigned, std::string>;
    static constexpr unsigned Proposal = 0, Timeout = 7, Accept = 8, Relay = 9;
    static constexpr uint64_t Window = 64;
    struct Slot
    {
        RBC rbc;
        std::string hash, data;
        uint64_t parent = 0, batches = 0;
        bool direct = false, relayed = false, safe = false;
        bool timedOut = false, disabled = false;
        std::set<unsigned> timeouts, accepts;
    };

    Node& node;
    unsigned const n, q, f;
    bool const optimistic;
    std::map<uint64_t, Slot> slots;
    std::set<unsigned> missing;
    uint64_t current = 1, finalized = 0;
    typename Timer::time_point entered = Timer::now();

    unsigned leader(uint64_t r) const { return (r - 1) % n + 1; }

    static std::string hash(uint64_t r, uint64_t parent, std::string const& data)
    {
        return digest("simple:" + std::to_string(r) + ":" + std::to_string(parent) + ":" + data);
    }

    void send(unsigned kind, uint64_t r, Slot const& s)
    {
        Writer out(Tag::Consensus);
        out.u8(kind);
        out.u64(r);
        if (kind != RBC::Commit && kind != Timeout && kind != Accept)
        {
            out.string(s.hash);
            if (kind == Proposal || kind == Relay)
            {
                out.u64(s.parent);
                out.string(s.data);
            }
        }
        node.network.broadcast(out.bytes);
    }

    void notify(uint64_t r, Slot& s)
    {
        // A timeout vote and a COMMIT are mutually exclusive. An ACCEPT is
        // a relay of evidence, not another timeout vote.
        if ((s.timeouts.size() >= q || s.accepts.size() >= f + 1) &&
            s.accepts.insert(node.self).second)
            send(Accept, r, s);
        s.disabled = s.accepts.size() >= 2 * f + 1;

        // A leader may crash partway through its broadcast. Restore missing
        // bytes on timeout. A relay alone cannot cause an ECHO or delivery.
        if (!s.timeouts.empty() && s.direct && !s.relayed)
        {
            s.relayed = true;
            send(Relay, r, s);
        }
    }

    bool safeParent(uint64_t r, uint64_t parent) const
    {
        if (parent < finalized || parent >= r || !slots.at(parent).safe)
            return false;
        for (auto i = parent + 1; i < r; ++i)
            if (!slots.at(i).disabled)
                return false;
        return true;
    }

    void deliver(uint64_t r)
    {
        std::vector<uint64_t> chain;
        for (auto i = r; i > finalized; i = slots.at(i).parent)
            chain.push_back(i);
        for (auto it = chain.rbegin(); it != chain.rend(); ++it)
        {
            auto const& data = slots.at(*it).data;
            if (!data.empty())
                node.commit(data);
        }
        finalized = r;
        while (slots.begin()->first + Window < finalized)
            slots.erase(slots.begin());
    }

    void advance(uint64_t r, Slot& s)
    {
        if (s.hash.empty() || (!s.direct && !s.rbc.supported(s.hash, f + 1)))
            return;
        s.rbc.propose(s.hash);
        bool eligible = safeParent(r, s.parent);
        if (eligible)
        {
            auto previous = slots.at(s.parent).batches;
            if (!s.data.empty() && node.sequence(s.data) != previous + 1)
                return;
            s.batches = previous + !s.data.empty();
        }
        for (auto phase : s.rbc.advance(node.self, leader(r), n, optimistic,
                                        eligible && current == r && !s.timedOut, s.direct))
            send(phase, r, s);
        if (eligible && s.rbc.delivered())
            s.safe = true;
        if (s.rbc.decide(q, leader(r), s.safe))
            deliver(r);
    }

    void drive(uint64_t changed, bool checkTimer = false)
    {
        // Late RBC/notification evidence may unlock already buffered children.
        for (auto r = changed; r < current; ++r)
            if (r > finalized)
                advance(r, slots.at(r));
        for (;;)
        {
            auto& s = slots[current];
            auto owner = leader(current);
            auto timeout = std::chrono::milliseconds((optimistic ? 8ull : 5ull) * node.config.deltaMs);
            bool expired = checkTimer && Timer::now() - entered >= timeout;
            if (s.hash.empty() && (owner == node.self || expired || missing.count(owner)))
            {
                auto parent = current - 1;
                while (parent > finalized && !slots.at(parent).safe)
                    --parent;
                auto batches = slots.at(parent).batches;
                auto data = node.input(batches + 1);
                // An empty child can finish a safe parent that did not get
                // enough commits. Avoid generating empty blocks while idle.
                auto const& tip = slots.at(parent);
                bool finishParent = batches > node.executed &&
                    (Timer::now() - entered >= timeout / 2 ||
                     (!tip.data.empty() && (missing.count(leader(parent)) || !tip.timeouts.empty())));
                if (owner == node.self && (data || finishParent))
                {
                    s.direct = true;
                    s.parent = parent;
                    if (data)
                        s.data = std::move(*data);
                    s.hash = hash(current, parent, s.data);
                    ++node.proposals;
                    send(Proposal, current, s);
                    notify(current, s);
                }
                else if (!data && batches == node.executed && s.timeouts.empty())
                    expired = false;
            }
            advance(current, s);
            if (!s.rbc.commitSent() && !s.timedOut && !s.disabled &&
                (expired || missing.count(owner)))
            {
                s.timedOut = true;
                s.timeouts.insert(node.self);
                send(Timeout, current, s);
                notify(current, s);
            }
            if (!s.disabled && !(s.safe && (s.rbc.commitSent() || s.timedOut)))
                return;
            ++current;
            entered = Timer::now();
            checkTimer = false;
        }
    }

  public:
    explicit SimpleIT(Node& replica)
        : node(replica), n(node.config.count()), q(node.config.quorum()), f(n - q),
          optimistic(node.config.protocol == "simple_it")
    {
        slots[0].safe = true;
    }
    void tick() override { drive(current, true); }
    void inputAvailable() override { drive(current); }
    void unavailable(std::set<unsigned> const& suspects) override
    {
        missing = suspects;
        drive(current);
    }
    void receive(unsigned from, Reader& in) override
    {
        auto kind = in.u8();
        auto r = in.u64();
        if (!from || from > n || from == node.self || !r ||
            (r <= finalized && !slots.count(r)) ||
            (r > current && r - current > Window))
        {
            in.rest();
            return;
        }
        auto& s = slots[r];
        if (kind == Timeout || kind == Accept)
        {
            in.finish();
            (kind == Timeout ? s.timeouts : s.accepts).insert(from);
            notify(r, s);
        }
        else if (kind == RBC::Commit)
        {
            in.finish();
            s.rbc.commit(from);
        }
        else
        {
            auto h = in.string();
            if (h.size() != SHA256_DIGEST_LENGTH)
                throw FrameError("Invalid Simple-IT digest");
            if (kind == Proposal || kind == Relay)
            {
                auto parent = in.u64();
                auto data = in.string();
                in.finish();
                if ((kind == Proposal && leader(r) != from) || parent >= r ||
                    parent < finalized || s.direct || h != hash(r, parent, data) ||
                    (!data.empty() && !node.valid(data)) ||
                    (!s.hash.empty() && s.hash != h && s.rbc.supported(s.hash, f + 1)))
                    return;
                s.hash = std::move(h);
                s.data = std::move(data);
                s.parent = parent;
                s.direct = kind == Proposal;
                notify(r, s);
            }
            else
            {
                in.finish();
                if (kind < RBC::Echo || kind > RBC::Ready ||
                    (!optimistic && kind != RBC::Echo && kind != RBC::Ready))
                    return;
                s.rbc.vote(kind, from, h);
            }
        }
        // Buffer future rounds until all intervening parents are known.
        if (r <= finalized)
        {
            if (s.rbc.delivered())
                for (auto phase : s.rbc.advance(node.self, leader(r), n, optimistic, false, s.direct))
                    send(phase, r, s);
        }
        else if (r <= current)
            drive(r);
    }
};
} // namespace consensus
