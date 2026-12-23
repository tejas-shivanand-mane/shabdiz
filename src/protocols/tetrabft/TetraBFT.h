#pragma once

#include "protocols/DigestVotes.h"
#include "TetraEvidence.h"
#include "protocols/protocol.h"
#include "clock.h"
#include <algorithm>
#include <optional>

namespace consensus
{
// Multi-shot TetraBFT (section 6). A notarization unlocks the next
// vote. Only finalization makes the corresponding application state
// irreversible. A view change can therefore rewind the notarization tip.
template <class Node, class Timer = Clock> class TetraBFT final : public Protocol
{
    using Block = tetra::Block;

  public:
    enum Kind : unsigned { Proposal = 0, Vote = 6, Change, Evidence, Retry, Revote };

  private:
    static constexpr uint64_t Window = 64;
    static constexpr uint64_t Finality = 4;
    struct Round
    {
        Block proposal;
        DigestVotes<unsigned, std::string> votes;
        tetra::Reports reports;
        bool voted = false;
        bool superseded = false;
    };
    struct Slot
    {
        uint64_t view = 0, requested = 0, batches = 0, lastReal = 0;
        Block notarizedBlock;
        tetra::Report history;
        // Keep distinct requests per view until installation. A peer
        // can request the next view while the last quorum is in flight.
        std::map<uint64_t, std::map<unsigned, uint64_t>> wishes;
        std::map<uint64_t, Round> rounds;
        std::optional<typename Timer::time_point> entered;
        typename Timer::time_point lastRequest{};
        uint64_t installedEnd = 0;
    };
    Node& node;
    unsigned const n, q, f;
    std::vector<unsigned> const proposers = node.config.proposers;
    std::set<unsigned> missing;
    std::map<uint64_t, Slot> slots;
    uint64_t notarized = 0, finalized = 0;
    uint64_t changes = 0, maxRewind = 0;

    unsigned leader(uint64_t r, uint64_t view) const
    {
        // Normal slots rotate. Give a recovery view one deterministic
        // coordinator across its suffix, rotating on further failures.
        // With n=4 a four-slot retry must not require all four leaders.
        auto index = view ? view : r - 1;
        return proposers.empty() ? index % n + 1 : proposers[index % proposers.size()];
    }

    static std::string hash(uint64_t r, std::string const& parent, std::string const& data)
    {
        constexpr char hex[] = "0123456789abcdef";
        std::string encoded;
        for (unsigned char c : parent)
        {
            encoded += hex[c >> 4];
            encoded += hex[c & 15];
        }
        return digest("tetra:" + std::to_string(r) + ":" + encoded + ":" + data);
    }

    bool valid(uint64_t r, Block const& b)
    {
        return b.parent.size() == SHA256_DIGEST_LENGTH &&
               b.hash == hash(r, b.parent, b.data) && (b.data.empty() || node.valid(b.data));
    }

    void send(Kind kind, uint64_t r, uint64_t view, Block const& b = {})
    {
        Writer out(Tag::Consensus);
        out.u8(kind);
        out.u64(r);
        if (kind != Proposal && kind != Vote)
            out.u64(view);
        if (kind == Evidence)
            slots.at(r).history.encode(out);
        else if (kind == Change)
            out.u64(slots.at(r).wishes.at(view).at(node.self));
        else
        {
            out.string(b.hash);
            if (kind == Proposal || kind == Retry)
            {
                out.string(b.parent);
                out.string(b.data);
            }
        }
        node.network.broadcast(out.bytes);
    }

    // Three unfinalized notarizations, the current slot and at most
    // one pipelined child. A far-future packet cannot extend this window.
    uint64_t activeEnd(uint64_t first) const
    {
        // A laggard may request an already finalized slot. Include
        // those immutable replies separately from the five open slots.
        auto limit = std::max(first, finalized + 1) + Finality;
        auto end = std::max(first, notarized + 1);
        for (auto it = slots.upper_bound(end); it != slots.end() && it->first <= limit; ++it)
        {
            auto const& s = it->second;
            auto round = s.rounds.find(s.view);
            if (s.view || (round != s.rounds.end() && !round->second.proposal.hash.empty()))
                end = it->first;
        }
        return end;
    }

    void request(uint64_t first, uint64_t target)
    {
        auto& s = slots.at(first);
        if (target <= s.requested || target <= s.view)
            return;
        s.requested = target;
        // Bound pending requests even during a prolonged loss of quorum.
        if (target > 2 * n)
            s.wishes.erase(s.wishes.begin(), s.wishes.lower_bound(target - 2 * n));
        s.wishes[target][node.self] = activeEnd(first);
        s.lastRequest = Timer::now();
        send(Change, first, target);
    }

    // Algorithm 2. Keep all four phases of prior votes, including the
    // previous distinct votes used by the safety predicates. Discard old
    // candidates, votes and timers, retaining buffered *new* view traffic.
    void install(uint64_t first, uint64_t end, uint64_t view)
    {
        auto& root = slots.at(first);
        bool extension = root.view == view;
        if (extension)
        {
            // A delayed peer may have observed one more child. Never
            // invalidate a second time on duplicates of the same change.
            if (end <= root.installedEnd)
                return;
            first = root.installedEnd + 1;
        }
        else
        {
            // The pipeline can advance while requests are in flight.
            // Tell peers about any newly opened slots before replay.
            auto localEnd = activeEnd(first);
            if (localEnd > end)
            {
                root.wishes[view][node.self] = localEnd;
                send(Change, first, view);
                end = localEnd;
            }
            ++changes;
        }
        auto rewindTo = std::max(first - 1, finalized);
        if (rewindTo < notarized)
        {
            maxRewind = std::max(maxRewind, notarized - rewindTo);
            notarized = rewindTo;
        }
        for (auto r = first; r <= end; ++r)
        {
            auto& s = slots[r];
            if (s.view >= view)
            {
                // An overlapping recovery has already advanced this slot.
                // A vote made before its ancestor changed cannot supply
                // a phase in the new chain, even if the hashes coincide.
                if (r > finalized && s.rounds.at(s.view).voted)
                    s.rounds.at(s.view).superseded = true;
                continue;
            }
            s.view = view;
            s.requested = std::max(s.requested, view);
            s.installedEnd = end;
            s.wishes.erase(s.wishes.begin(), s.wishes.lower_bound(view));
            s.entered.reset();
            if (r > finalized)
            {
                s.notarizedBlock = {};
                s.batches = s.lastReal = 0;
            }
            s.rounds.erase(s.rounds.begin(), s.rounds.lower_bound(view));
            s.rounds[view].reports.emplace(node.self, s.history);
            send(Evidence, r, view);
            if (r <= finalized)
                supportFinalized(r, s);
        }
        root.installedEnd = end;
        // Descendant timers restart as their parents are proposed again.
        if (!extension && end > finalized)
            slots.at(std::max(first, finalized + 1)).entered = Timer::now();
    }

    void change(uint64_t first, uint64_t target)
    {
        auto& s = slots.at(first);
        if (target < s.view)
            return;
        auto& votes = s.wishes[target];
        if (votes.size() > f && target > s.requested)
            request(first, target);
        if (votes.size() < q)
            return;
        uint64_t end = first;
        for (auto const& [id, through] : votes)
            end = std::max(end, through);
        install(first, end, target);
    }

    void nextView(uint64_t first)
    {
        auto end = activeEnd(first);
        uint64_t target = 0;
        for (auto r = first; r <= end; ++r)
        {
            auto& s = slots[r];
            target = std::max({target, s.view, s.requested});
        }
        do { ++target; } while (missing.count(leader(first, target)));
        request(first, target);
        change(first, target);
    }

    // The immediate parent may only have been voted for. Across an empty
    // descendant the last data block has already been notarized.
    std::string const& priorData(Block const& parent, Slot const& prev) const
    {
        if (!parent.data.empty() || !prev.lastReal)
            return parent.data;
        return slots.at(prev.lastReal).notarizedBlock.data;
    }

    bool extends(Block const& b, Block const& parent, Slot const& prev, uint64_t r)
    {
        if (b.parent != parent.hash)
            return false;
        return b.data.empty() ? prev.lastReal && r - prev.lastReal <= 3
                              : node.sequence(b.data) == prev.batches + 1 &&
                                    node.follows(b.data, priorData(parent, prev));
    }

    void propose(uint64_t r, Slot& s, Round& round, Block const& parent)
    {
        if (node.self != leader(r, s.view) || !round.proposal.hash.empty() ||
            (s.view && round.reports.size() < q))
            return;
        auto safe = [&](Block const& b) {
            return tetra::safe(round.reports, s.view, q, f, b.hash, true);
        };
        Block b;
        if (r <= finalized)
        {
            b = s.notarizedBlock;
            if (!safe(b))
                return;
        }
        else
        {
            auto const& prev = slots.at(r - 1);
            // A prior vote is a candidate, not a lock. Check Rule 1 and
            // the rebuilt parent, including the client sequence number.
            tetra::Report const* best = nullptr;
            for (auto const& [id, report] : round.reports)
                if (!report.block.hash.empty() &&
                    (!best || report.last[0].view > best->last[0].view) &&
                    extends(report.block, parent, prev, r) && safe(report.block))
                    best = &report;
            if (best)
                b = best->block;
            else
            {
                auto data = node.input(prev.batches + 1, priorData(parent, prev));
                if (!data && (!prev.lastReal || r - prev.lastReal > 3))
                    return;
                b.parent = parent.hash;
                if (data)
                    b.data = std::move(*data);
                b.hash = hash(r, b.parent, b.data);
                if (!safe(b))
                    return;
            }
        }
        round.proposal = std::move(b);
        ++node.proposals;
        node.emptyProposals += round.proposal.data.empty();
#ifdef ENABLE_CRASH_INJECTION
        if (r > finalized)
            node.checkCrash(true, r, s.view, leader(r, s.view));
#endif
        send(s.view ? Retry : Proposal, r, s.view, round.proposal);
    }

    bool vote(uint64_t r, Slot& s, Round& round)
    {
        auto const& b = round.proposal;
        if (round.voted)
            return !round.superseded;
        if (b.hash.empty() || (!s.notarizedBlock.hash.empty() && s.notarizedBlock.hash != b.hash) ||
            !tetra::safe(round.reports, s.view, q, f, b.hash, false))
            return false;
        if (r > finalized)
        {
            auto const& prev = slots.at(r - 1);
            if (!extends(b, prev.notarizedBlock, prev, r))
                return false;
            s.batches = prev.batches + !b.data.empty();
            s.lastReal = b.data.empty() ? prev.lastReal : r;
            for (unsigned phase = 1; phase < Finality && r - phase > finalized; ++phase)
            {
                auto& ancestor = slots.at(r - phase);
                ancestor.history.record(phase, ancestor.view, ancestor.notarizedBlock);
            }
        }
        round.voted = true;
        s.history.record(0, s.view, b);
        round.votes.record(node.self, b.hash);
        send(s.view ? Revote : Vote, r, s.view, b);
        return true;
    }

    // The retry leader and the proof quorum may have arrived before
    // the change certificate. Only ever assist with the decided value.
    void supportFinalized(uint64_t r, Slot& s)
    {
        auto& round = s.rounds.at(s.view);
        propose(r, s, round, {});
        vote(r, s, round);
    }

    void drive(bool timer = false)
    {
        for (;;)
        {
            auto r = notarized + 1;
            auto& s = slots[r];
            auto const& prev = slots.at(notarized);
            auto& round = s.rounds[s.view];
            propose(r, s, round, prev.notarizedBlock);
            if (!round.proposal.hash.empty())
            {
                if (!s.entered)
                    s.entered = Timer::now();
                auto& child = slots[r + 1];
                if (!child.entered)
                    child.entered = Timer::now();
                if (vote(r, s, round))
                {
                    propose(r + 1, child, child.rounds[child.view], round.proposal);
                    if (round.votes.count(round.proposal.hash) >= q)
                    {
                        s.notarizedBlock = round.proposal;
                        ++notarized;
                        if (r - finalized >= Finality)
                        {
                            ++finalized;
                            auto& decided = slots.at(finalized);
                            decided.entered.reset();
                            if (!decided.notarizedBlock.data.empty())
                                node.commit(decided.notarizedBlock.data);
                            if (finalized > Window)
                                slots.erase(finalized - Window - 1);
                        }
                        continue;
                    }
                }
            }
            // A slot timer runs through notarization, until its fourth
            // linked quorum. Empty drain descendants alone need no work.
            auto first = finalized + 1;
            auto& root = slots.at(first);
            bool failed = missing.count(leader(r, s.view));
            if (!timer && !failed)
                return;

            auto now = Timer::now();
            if (!root.entered)
                root.entered = now;
            auto timeout = std::chrono::milliseconds(9ull * node.config.deltaMs);
            // A peer may have missed the leader's last proposal and
            // still need a slot that we just finalized. Only after our
            // own timeout, coordinate on the oldest outstanding request.
            // Finalized blocks are immutable even on a certified retry.
            if (now - *root.entered >= timeout)
            {
                for (auto i = first > Finality ? first - Finality : 1; i < first; ++i)
                {
                    auto& lag = slots.at(i);
                    if (!lag.wishes.empty() && lag.wishes.rbegin()->first > lag.view)
                    {
                        if (lag.requested <= lag.view || now - lag.lastRequest >= timeout)
                            nextView(i);
                        return;
                    }
                }
            }
            if (round.proposal.hash.empty() && prev.lastReal <= finalized &&
                !node.input(prev.batches + 1))
                return;
            if (root.requested > root.view)
            {
                if (missing.count(leader(first, root.requested)) ||
                    now - root.lastRequest >= timeout)
                    nextView(first);
            }
            else if (failed || now - *root.entered >= timeout)
                nextView(first);
            return;
        }
    }

  public:
    std::unique_ptr<Protocol> nextEpoch() override
    {
        return std::make_unique<TetraBFT>(node);
    }

    explicit TetraBFT(Node& replica)
        : node(replica), n(node.config.count()), q(node.config.quorum()), f(n - q)
    {
        slots[0].batches = node.executed;
        slots[0].notarizedBlock.hash.assign(SHA256_DIGEST_LENGTH, '\0');
        slots[1].entered = Timer::now();
    }

    uint64_t viewChanges() const { return changes; }
    uint64_t largestRewind() const { return maxRewind; }
    uint64_t finalizedSlot() const { return finalized; }
    uint64_t notarizedSlot() const { return notarized; }
    std::string const& finalizedHash() const { return slots.at(finalized).notarizedBlock.hash; }

    // Connection setup is outside the first round's time budget.
    void start() override { slots.at(1).entered = Timer::now(); }
    void tick() override { drive(true); }
#ifdef ENABLE_CRASH_INJECTION
    void checkFollower() const override
    {
        auto r = notarized + 1;
        auto slot = slots.find(r);
        if (slot == slots.end())
            return;
        // The pipelined child can already be active before notarization.
        auto child = slots.find(r + 1);
        if (child != slots.end() && child->second.entered &&
            leader(r + 1, child->second.view) == node.self)
            return;
        auto v = slot->second.view;
        node.checkCrash(false, r, v, leader(r, v));
    }
#endif
    void inputAvailable() override { drive(); }
    void unavailable(std::set<unsigned> const& suspects) override
    {
        missing = suspects;
        drive();
    }

    void receive(unsigned from, Reader& in) override
    {
        auto kind = in.u8();
        auto r = in.u64();
        if (!from || from > n || from == node.self || !r || kind > Revote ||
            (r <= notarized && !slots.count(r)) || (r > notarized && r - notarized > Window) ||
            (kind != Proposal && kind < Vote))
        {
            in.rest();
            return;
        }
        auto& s = slots[r];
        auto view = kind > Vote ? in.u64() : 0;
        auto horizon = kind == Change ? s.requested : s.view;
        if (view < s.view || view > horizon + 2 * n || (kind > Vote && !view) ||
            (r <= notarized && !view))
        {
            in.rest();
            return;
        }
        if (kind == Change)
        {
            auto end = in.u64();
            in.finish();
            // At most one finality interval of immutable replies can
            // precede the active pipeline when a peer is behind.
            if (end < r || end - r > 2 * Finality || r > notarized + 1 ||
                r + Finality < finalized + 1 || view + 2 * n < s.requested)
                return;
            auto& through = s.wishes[view][from];
            through = std::max(end, through);
            change(r, view);
        }
        else
        {
            auto& round = s.rounds[view];
            if (kind == Evidence)
            {
                auto report = tetra::Report::decode(in, view);
                if (!report.block.hash.empty() && !valid(r, report.block))
                    return;
                round.reports.emplace(from, std::move(report));
            }
            else if (kind == Proposal || kind == Retry)
            {
                Block b{in.string(), in.string(), in.string()};
                in.finish();
                if (from != leader(r, view) || !round.proposal.hash.empty() || !valid(r, b))
                    return;
                round.proposal = std::move(b);
            }
            else
            {
                auto h = in.string();
                in.finish();
                if (h.size() != SHA256_DIGEST_LENGTH)
                    return;
                round.votes.record(from, h);
            }
        }
        // A peer can be one quorum behind at a disconnect. Support
        // recovery of a finalized slot only for the identical block.
        if (r <= finalized && view == s.view && view)
            supportFinalized(r, s);
        drive();
    }
};
} // namespace consensus
