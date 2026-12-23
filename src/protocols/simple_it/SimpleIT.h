#pragma once

#include "SimpleITNormal.h"
#include "protocols/protocol.h"
#include "clock.h"
#include "transport/wire.h"
#include <utility>

namespace consensus
{
// Non-speculative Simple-IT, Figures 2 and 4. Rounds can be disabled,
// so client sequence numbers follow parent links rather than round IDs.
template <class Node, class Timer = Clock> class SimpleIT final : public Protocol
{
    using RBC = SimpleITNormal<unsigned, std::string>;

  public:
    static constexpr unsigned Proposal = 0, Timeout = 7, Accept = 8, Relay = 9, Fetch = 10;

  private:
    static constexpr uint64_t Window = 64;
    struct Slot
    {
        RBC rbc;
        std::string hash, data;
        uint64_t parent = 0, batches = 0, lastReal = 0;
        bool direct = false, fetched = false, safe = false;
        std::set<unsigned> replied;
        bool timedOut = false, disabled = false;
        std::set<unsigned> timeouts, accepts;
    };

    Node& node;
    unsigned const n, q, f;
    std::vector<unsigned> const proposers = node.config.proposers;
    bool const optimistic;
    std::map<uint64_t, Slot> slots;
    std::set<unsigned> missing;
    uint64_t current = 1, finalized = 0;
    typename Timer::time_point entered = Timer::now();

    unsigned leader(uint64_t r) const
    {
        return proposers.empty() ? (r - 1) % n + 1 : proposers[(r - 1) % proposers.size()];
    }

    static std::string hash(uint64_t r, uint64_t parent, std::string const& data)
    {
        return digest("simple:" + std::to_string(r) + ":" + std::to_string(parent) + ":" + data);
    }

    void send(unsigned kind, uint64_t r, Slot const& s, unsigned to = 0,
              std::string const& voteHash = {})
    {
        Writer out(Tag::Consensus);
        out.u8(kind);
        out.u64(r);
        if (kind != RBC::Commit && kind != Timeout && kind != Accept)
        {
            out.string(voteHash.empty() ? s.hash : voteHash);
            if (kind == Proposal || kind == Relay)
            {
                out.u64(s.parent);
                out.string(s.data);
            }
        }
        if (to)
            node.network.send(to, out.bytes);
        else
            node.network.broadcast(out.bytes);
    }

    void progressRBC(uint64_t r, Slot& s, std::string const& h, bool canCommit)
    {
        for (auto phase : s.rbc.advanceDigest(node.self, leader(r), n, optimistic, h, canCommit))
            send(phase, r, s, 0, h);
        if (s.rbc.delivered() && s.rbc.digest() != s.hash && !s.fetched)
        {
            s.fetched = true;
            send(Fetch, r, s, 0, s.rbc.digest());
        }
    }

    void notify(uint64_t r, Slot& s)
    {
        // A timeout vote and a COMMIT are mutually exclusive. An ACCEPT is
        // a relay of evidence, not another timeout vote.
        if ((s.timeouts.size() >= q || s.accepts.size() >= f + 1) &&
            s.accepts.insert(node.self).second)
            send(Accept, r, s);
        s.disabled = s.accepts.size() >= 2 * f + 1;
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

    std::string const& priorData(uint64_t parent) const
    {
        auto last = slots.at(parent).lastReal;
        static const std::string empty;
        return last > finalized ? slots.at(last).data : empty;
    }

    void advance(uint64_t r, Slot& s)
    {
        if (s.hash.empty() || (s.rbc.delivered() && s.hash != s.rbc.digest()))
            return;
        if (s.direct)
            s.rbc.propose(s.hash);
        bool eligible = safeParent(r, s.parent);
        if (eligible)
        {
            auto previous = slots.at(s.parent).batches;
            if (!s.data.empty() && (node.sequence(s.data) != previous + 1 ||
                                    !node.follows(s.data, priorData(s.parent))))
                return;
            s.batches = previous + !s.data.empty();
            s.lastReal = s.data.empty() ? slots.at(s.parent).lastReal : r;
        }
        progressRBC(r, s, s.hash, eligible && current == r && !s.timedOut);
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
                auto data = node.input(batches + 1, priorData(parent));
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
                    node.emptyProposals += s.data.empty();
#ifdef ENABLE_CRASH_INJECTION
                    node.checkCrash(true, current, current, owner);
#endif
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
    std::unique_ptr<Protocol> nextEpoch() override
    {
        return std::make_unique<SimpleIT>(node);
    }

    explicit SimpleIT(Node& replica)
        : node(replica), n(node.config.count()), q(node.config.quorum()), f(n - q),
          optimistic(node.config.protocol == "simple_it")
    {
        slots[0].batches = node.executed;
        slots[0].safe = true;
    }
    // Connection setup is outside the first round's time budget.
    void start() override { entered = Timer::now(); }
    void tick() override { drive(current, true); }
#ifdef ENABLE_CRASH_INJECTION
    void checkFollower() const override
    {
        node.checkCrash(false, current, current, leader(current));
    }
#endif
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
            if (kind == Fetch)
            {
                in.finish();
                if (h == s.hash && s.replied.insert(from).second)
                    send(Relay, r, s, from);
                return;
            }
            if (kind == Proposal || kind == Relay)
            {
                auto parent = in.u64();
                auto data = in.string();
                in.finish();
                // A reply can supply missing bytes only for the locally
                // certified digest. Never re-ECHO a replacement.
                if (kind == Proposal ? (leader(r) != from || s.direct)
                                     : (!s.fetched || h == s.hash))
                    return;
                if (parent >= r || parent < finalized || h != hash(r, parent, data) ||
                    (s.rbc.delivered() && h != s.rbc.digest()) ||
                    (!data.empty() && !node.valid(data)))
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
                if (h != s.hash || r > current || r <= finalized)
                    progressRBC(r, s, h, false);
            }
        }
        // Buffer future rounds until all intervening parents are known.
        if (r > finalized && r <= current)
            drive(r);
    }
};
} // namespace consensus
