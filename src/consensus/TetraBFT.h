#pragma once

#include "NormalPathConsensus.h"
#include "TetraEvidence.h"
#include "replica.h"
#include <algorithm>

namespace consensus
{
// Section 6, specialized to the benchmark's crash-stop workload. Keep a
// notarized prefix and repair its first unresolved slot. Recovery uses a
// separate vote bucket per (slot, view), even for an identical proposal.
template <class Node, class Timer = Clock> class TetraBFT final : public Protocol
{
    using Block = tetra::Block;
    enum Kind : unsigned { Proposal = 0, Vote = 6, Change, Evidence, Retry, Revote };
    static constexpr uint64_t Window = 64;
    struct Round
    {
        Block proposal;
        DigestVotes<unsigned, std::string> votes;
        tetra::Reports reports;
        bool voted = false;
    };
    struct Slot
    {
        uint64_t view = 0, requested = 0, batches = 0, lastReal = 0;
        Block fixed;
        tetra::Report history;
        std::map<unsigned, uint64_t> wishes;
        std::map<uint64_t, Round> rounds;
        typename Timer::time_point entered = Timer::now();
    };
    Node& node;
    unsigned const n, q, f;
    std::set<unsigned> missing;
    std::map<uint64_t, Slot> slots;
    uint64_t notarized = 0;

    unsigned leader(uint64_t r, uint64_t view) const { return ((r - 1) % n + view % n) % n + 1; }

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
        else if (kind != Change)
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

    void request(uint64_t r, Slot& s, uint64_t target)
    {
        if (target <= s.requested || target <= s.view)
            return;
        s.requested = target;
        s.wishes[node.self] = target;
        s.entered = Timer::now();
        send(Change, r, target);
    }

    void nextView(uint64_t r, Slot& s)
    {
        auto v = std::max(s.requested, s.view) + 1;
        while (missing.count(leader(r, v)))
            ++v;
        request(r, s, v);
    }

    void change(uint64_t r, Slot& s)
    {
        // A single peer cannot install a view. Higher wishes also count
        // toward lower targets, so differing disconnect hints can converge.
        std::vector<uint64_t> ahead;
        for (auto const& [id, v] : s.wishes)
            if (v > s.view)
                ahead.push_back(v);
        if (ahead.size() <= f)
            return;
        std::sort(ahead.begin(), ahead.end(), std::greater<uint64_t>());
        auto target = ahead[f];
        if (target > s.requested)
            request(r, s, target);
        // The f+1-th highest target may have replaced our own smaller
        // request. Count the updated wishes, one per authenticated peer.
        ahead.clear();
        for (auto const& [id, v] : s.wishes)
            if (v > s.view)
                ahead.push_back(v);
        if (ahead.size() < q)
            return;
        std::sort(ahead.begin(), ahead.end(), std::greater<uint64_t>());
        uint64_t confirmed = ahead[q - 1];
        if (confirmed < s.requested)
            return;
        s.view = confirmed;
        s.entered = Timer::now();
        s.rounds.erase(s.rounds.begin(), s.rounds.lower_bound(confirmed));
        s.rounds[confirmed].reports.emplace(node.self, s.history);
        send(Evidence, r, confirmed);
    }

    // Prefer the latest voted value when it extends this prefix. This
    // preserves a partially broadcast batch, including empty descendants.
    void propose(uint64_t r, Slot& s, Round& round, Block const& parent)
    {
        if (node.self != leader(r, s.view) || !round.proposal.hash.empty() ||
            (s.view && round.reports.size() < q))
            return;
        Block b = s.fixed;
        if (b.hash.empty())
        {
            auto& prev = slots.at(r - 1);
            tetra::Report const* best = nullptr;
            for (auto const& [id, report] : round.reports)
                if (report.block.parent == parent.hash &&
                    (!best || report.last[0].view > best->last[0].view))
                    best = &report;
            if (best)
                b = best->block;
            else
            {
                auto data = node.input(prev.batches + 1);
                if (!data && (!prev.lastReal || r - prev.lastReal > 3))
                    return;
                b.parent = parent.hash;
                if (data)
                    b.data = std::move(*data);
                b.hash = hash(r, b.parent, b.data);
            }
        }
        if (!tetra::safe(round.reports, s.view, q, f, b.hash, true))
            return;
        round.proposal = std::move(b);
        ++node.proposals;
        send(s.view ? Retry : Proposal, r, s.view, round.proposal);
    }

    bool vote(uint64_t r, Slot& s, Round& round)
    {
        if (round.voted)
            return true;
        auto const& b = round.proposal;
        if (b.hash.empty() || (!s.fixed.hash.empty() && s.fixed.hash != b.hash) ||
            !tetra::safe(round.reports, s.view, q, f, b.hash, false))
            return false;
        if (s.fixed.hash.empty())
        {
            auto const& prev = slots.at(r - 1);
            if (b.parent != prev.fixed.hash ||
                (b.data.empty() ? (!prev.lastReal || r - prev.lastReal > 3)
                                : node.sequence(b.data) != prev.batches + 1))
                return false;
            s.batches = prev.batches + !b.data.empty();
            s.lastReal = b.data.empty() ? prev.lastReal : r;
            for (unsigned phase = 1; phase < 4 && phase < r; ++phase)
            {
                auto& ancestor = slots.at(r - phase);
                ancestor.history.record(phase, ancestor.history.last[0].view, ancestor.fixed);
            }
        }
        round.voted = true;
        s.history.record(0, s.view, b);
        round.votes.record(node.self, b.hash);
        send(s.view ? Revote : Vote, r, s.view, b);
        return true;
    }

    void drive(bool timer = false)
    {
        for (;;)
        {
            auto r = notarized + 1;
            auto& s = slots[r];
            auto const& prev = slots.at(notarized);
            auto& round = s.rounds[s.view];
            if (s.requested <= s.view)
            {
                propose(r, s, round, prev.fixed);
                if (vote(r, s, round))
                {
                    // Voting enables the next proposal. A quorum enables
                    // the next vote, and four notarizations finalize a block.
                    auto& child = slots[r + 1];
                    if (child.requested <= child.view)
                        propose(r + 1, child, child.rounds[child.view], round.proposal);
                    if (round.votes.count(round.proposal.hash) >= q)
                    {
                        s.fixed = round.proposal;
                        ++notarized;
                        if (r >= 4)
                        {
                            auto const& data = slots.at(r - 3).fixed.data;
                            if (!data.empty())
                                node.commit(data);
                        }
                        if (r > Window + 4)
                            slots.erase(r - Window - 5);
                        child.entered = Timer::now();
                        continue;
                    }
                }
            }
            auto target = std::max(s.view, s.requested);
            bool expired = timer && Timer::now() - s.entered >=
                           std::chrono::milliseconds(9ull * node.config.deltaMs);
            if ((missing.count(leader(r, target)) || expired) &&
                (!round.proposal.hash.empty() || (prev.lastReal && r - prev.lastReal <= 3) ||
                 node.input(prev.batches + 1)))
            {
                nextView(r, s);
                change(r, s);
                if (target != s.view && s.requested == s.view)
                    continue;
            }
            return;
        }
    }

  public:
    explicit TetraBFT(Node& replica)
        : node(replica), n(node.config.count()), q(node.config.quorum()), f(n - q)
    {
        slots[0].fixed.hash.assign(SHA256_DIGEST_LENGTH, '\0');
    }

    void tick() override
    {
        // Help a laggard that lost the last vote before a crash. A fixed
        // block may only be re-voted with exactly the same digest.
        for (auto& [r, s] : slots)
            if (r && r <= notarized && !s.wishes.empty() && s.requested <= s.view &&
                Timer::now() - s.entered >= std::chrono::milliseconds(9ull * node.config.deltaMs))
                for (auto const& [id, v] : s.wishes)
                    if (v > s.view)
                    {
                        request(r, s, v);
                        change(r, s);
                        break;
                    }
        drive(true);
    }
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
        if (view < s.view || view - s.view > 2 * n || (kind > Vote && !view) ||
            (r <= notarized && !view))
        {
            in.rest();
            return;
        }
        if (kind == Change)
        {
            in.finish();
            s.wishes[from] = std::max(s.wishes[from], view);
            if (r <= notarized && missing.count(leader(r, s.view)))
                request(r, s, view);
            change(r, s);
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
        if (r <= notarized && s.view && s.requested <= s.view)
        {
            auto& round = s.rounds[s.view];
            propose(r, s, round, {});
            vote(r, s, round);
        }
        else
            drive();
    }
};
} // namespace consensus
