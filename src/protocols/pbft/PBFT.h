// SPDX-License-Identifier: Apache-2.0
// Adapted for this benchmark. See NOTICE for attribution and changes.
#pragma once

#include "PBFTKeys.h"
#include <algorithm>
#include <chrono>
#include <functional>
#include <map>
#include <optional>
#include <set>
#include <utility>

namespace consensus::pbft
{
using Votes = std::map<uint32_t, Vote>;

// Keep evicted decisions while a peer still needs them. A TLS peer can
// advance only its own cursor. Silence cannot hold unlimited memory.
class ReplayBuffer
{
    std::vector<uint64_t> next;
    std::map<uint64_t, std::string> frames;
    size_t const budget;
    size_t bytes = 0;
    uint64_t oldestNeeded = 1;

    void pop()
    {
        bytes -= frames.begin()->second.size();
        frames.erase(frames.begin());
    }

  public:
    uint64_t evicted = 0;

    ReplayBuffer(unsigned n, unsigned self, size_t limit = 64 * 1024 * 1024)
        : next(n, 1), budget(limit)
    {
        next.at(self - 1) = UINT64_MAX;
    }

    void progress(unsigned sender, uint64_t s)
    {
        auto& cursor = next.at(sender - 1);
        if (s <= cursor)
            return;
        auto previous = std::exchange(cursor, s);
        if (previous != oldestNeeded)
            return;
        oldestNeeded = *std::min_element(next.begin(), next.end());
        while (!frames.empty() && frames.begin()->first < oldestNeeded)
            pop();
    }

    void retain(uint64_t s, Packet const& decision)
    {
        if (s < oldestNeeded)
            return;
        auto [it, inserted] = frames.emplace(s, encode(s, decision));
        if (!inserted)
            return;
        bytes += it->second.size();
        while (bytes > budget)
        {
            ++evicted;
            pop();
        }
    }

    std::string const* find(uint64_t s) const
    {
        auto it = frames.find(s);
        return it == frames.end() ? nullptr : &it->second;
    }
};

// A replica votes only on its next unexecuted sequence number. Its previous
// decision is an implicit low watermark. This makes a view-change report
// contain at most one prepared certificate. Peers behind the watermark can
// request the ordered decisions, each accompanied by a commit certificate.
template <class Node, class Clock = std::chrono::steady_clock> struct Engine
{
    using TimePoint = typename Clock::time_point;
    Node& owner;
    Keys keys;
    unsigned const self, n, quorum;
    bool const rotating;
    Hash const domain;
    static constexpr size_t History = 1000;

    uint64_t seq = 1, base = 1, view = 1;
    bool changing = false;
    TimePoint deadline{}, lastFetch{}, lastRepeat{}, lastStatus{};
    uint64_t highestSeen = 1, lastFetchedSeq = 0;
    std::string candidate;
    std::optional<Packet> proposal, prepared, required, ownChange;
    Votes prepares, commits;
    std::map<uint32_t, std::pair<Hash, Vote>> earlyPrepares, earlyCommits;
    std::map<uint32_t, uint64_t> requested;
    std::map<uint32_t, Packet> changes;
    std::map<uint64_t, Packet> history;
    ReplayBuffer replay;
    uint32_t fetchPeer = 0;
    uint64_t replayHits = 0, fetchMisses = 0;
    std::map<uint32_t, std::vector<Packet>> nextPackets;
    bool sentNewView = false;
    std::set<unsigned> suspected;
    uint64_t installedViews = 0, recoveredDecisions = 0;

    Engine(Node& replica, Keys signingKeys)
        : owner(replica), keys(std::move(signingKeys)), self(replica.self),
          n(replica.config.count()), quorum(n - (n - 1) / 3),
          rotating(replica.config.protocol == "pbft_rotating"),
          domain(keys.domain(replica.config.fingerprint, rotating)), replay(n, self) {}

    uint32_t leader(uint64_t v) const { return (v - 1) % n + 1; }

    bool excluded(uint64_t v) const
    {
        auto const& ids = owner.config.proposers;
        return !ids.empty() && !std::binary_search(ids.begin(), ids.end(), leader(v));
    }

    // Skip view numbers, never renumber leaders. Different local suspicions
    // can start different requests. Only a verified NEW-VIEW installs one.
    uint64_t nextLive(uint64_t target) const
    {
        while (excluded(target) || suspected.count(leader(target)))
            ++target;
        return target;
    }

    void suspect(std::set<unsigned> const& missing)
    {
        suspected = missing;
        if (excluded(view) || suspected.count(leader(view)))
            change(nextLive(view + 1));
    }

    // A primary proposal and Q-1 distinct backup prepares form a
    // transferable certificate. Every signature binds the exact slot.
    std::string statement(uint32_t kind, uint64_t v, Hash const& hash,
                          uint64_t preparedView) const
    {
        Writer out;
        out.bytes = domain;
        out.u32(kind);
        out.u64(seq);
        out.u64(v);
        out.bytes += hash;
        out.u64(preparedView);
        return std::move(out.bytes);
    }

    Vote sign(uint32_t kind, uint64_t v, Hash const& hash, uint64_t pv = 0) const
    {
        return {self, keys.sign(statement(kind, v, hash, pv))};
    }

    bool verify(Vote const& a, uint32_t kind, uint64_t v, Hash const& hash,
                uint64_t pv = 0) const
    {
        return keys.verify(a, statement(kind, v, hash, pv));
    }

    void send(Packet const& p, std::optional<unsigned> recipient = {},
              std::optional<uint64_t> sequence = {})
    {
        auto bytes = encode(sequence.value_or(seq), p);
        if (recipient)
            owner.network.send(*recipient, bytes);
        else
            owner.network.broadcast(bytes);
    }

    Packet
    packet(Kind k) const
    {
        Packet p{};
        p.kind = k;
        p.view = view;
        return p;
    }

    void
    arm()
    {
        if (deadline == TimePoint{})
        {
            auto planned = rotating && seq > 1 ? 1u : 0u;
            auto shifts = std::min<uint64_t>(view > base + planned ? view - base - planned : 0, 10);
            deadline = Clock::now() +
                       std::chrono::milliseconds(uint64_t(owner.config.pbftTimeoutMs) << shifts);
        }
    }

    bool
    validValue(Packet const& p, uint64_t atView)
    {
        return p.valueView >= base && p.valueView <= atView &&
               owner.valid(p.value) && owner.sequence(p.value) == seq &&
               valueDigest(p.valueView, p.value) == p.digest;
    }

    bool
    certificate(Packet const& p, uint64_t atView, bool decision)
    {
        if (p.proof.size() != quorum || !validValue(p, atView))
            return false;
        std::set<uint32_t> seen;
        for (auto const& a : p.proof)
        {
            uint32_t k =
                decision ? Commit
                         : (a.signer == leader(atView) ? Proposal : Prepare);
            if (!seen.insert(a.signer).second ||
                !verify(a, k, atView, p.digest))
                return false;
        }
        return decision || seen.count(leader(atView));
    }

    void
    input()
    {
        if (candidate.empty())
        {
            auto data = owner.input(seq);
            if (!data)
                return;
            if (!owner.valid(*data) || owner.sequence(*data) != seq)
                throw std::invalid_argument("Invalid PBFT client batch");
            candidate = std::move(*data);
            arm();
        }
        propose();
    }

    void
    propose()
    {
        if (changing || self != leader(view) || proposal ||
            (!required && candidate.empty()))
            return;
        auto p = packet(Proposal);
        p.valueView = required ? required->valueView : view;
        p.value = required ? required->value : candidate;
        p.digest = valueDigest(p.valueView, p.value);
        p.proof.push_back(sign(Proposal, view, p.digest));
#ifdef ENABLE_CRASH_INJECTION
        owner.checkCrash(true, seq, view, leader(view));
#endif
        ++owner.proposals;
        send(p);
        normal(self, p);
    }

    void
    advance()
    {
        if (changing || !proposal)
            return;
        if (prepares.size() >= quorum && (!prepared || prepared->view != view))
        {
            prepared = proposal;
            prepared->proof.clear();
            // Always include the primary, even if its index is last.
            prepared->proof.push_back(proposal->proof.front());
            for (auto const& [id, a] : prepares)
                if (id != leader(view) && prepared->proof.size() < quorum)
                    prepared->proof.push_back(a);
            auto c = packet(Commit);
            c.digest = proposal->digest;
            c.proof.push_back(sign(Commit, view, c.digest));
            commits.emplace(self, c.proof.front());
            send(c);
        }
        if (prepared && prepared->view == view && commits.size() >= quorum)
        {
            auto d = *proposal;
            d.kind = Decision;
            d.proof.clear();
            for (auto const& [id, a] : commits)
                if (d.proof.size() < quorum)
                    d.proof.push_back(a);
            execute(d);
        }
    }

    void
    normal(uint32_t sender, Packet const& p)
    {
        if (p.view != view || p.proof.size() != 1 || !p.reports.empty() ||
            p.proof.front().signer != sender)
            return;
        if (p.kind == Proposal)
        {
            if (sender != leader(view) || proposal || !validValue(p, view) ||
                (!changing && !allowedProposal(p)) ||
                !verify(p.proof.front(), Proposal, view, p.digest))
                return;
            proposal = p;
            if (changing)
                return; // NEW-VIEW may be delivered after PRE-PREPARE
            acceptProposal();
        }
        else
        {
            if ((p.kind == Prepare && sender == leader(view)) ||
                !p.value.empty() || p.valueView != 0 ||
                !verify(p.proof.front(), p.kind, view, p.digest))
                return;
            if (changing || !proposal)
            {
                auto& early = p.kind == Prepare ? earlyPrepares : earlyCommits;
                early.emplace(sender,
                              std::make_pair(p.digest, p.proof.front()));
                return;
            }
            if (proposal->digest != p.digest)
                return;
            (p.kind == Prepare ? prepares : commits)
                .emplace(sender, p.proof.front());
            advance();
        }
    }

    bool
    allowedProposal(Packet const& p) const
    {
        return required ? p.digest == required->digest : p.valueView == view;
    }

    void
    acceptProposal()
    {
        auto const& p = *proposal;
        arm();
        prepares.emplace(leader(view), p.proof.front());
        for (auto const& [id, vote] : earlyPrepares)
            if (vote.first == p.digest)
                prepares.emplace(id, vote.second);
        for (auto const& [id, vote] : earlyCommits)
            if (vote.first == p.digest)
                commits.emplace(id, vote.second);
        earlyPrepares.clear();
        earlyCommits.clear();
        if (leader(view) != self)
        {
            auto m = packet(Prepare);
            m.digest = p.digest;
            m.proof.push_back(sign(Prepare, view, m.digest));
            prepares.emplace(self, m.proof.front());
            send(m);
        }
        advance();
    }

    void
    clearRound()
    {
        proposal.reset();
        required.reset();
        ownChange.reset();
        prepares.clear();
        commits.clear();
        earlyPrepares.clear();
        earlyCommits.clear();
        changes.clear();
        sentNewView = false;
        deadline = {};
    }

    void
    change(uint64_t target)
    {
        if (target <= view)
            return;
        clearRound(); // keep the highest prepared certificate across views
        view = target;
        changing = true;
        arm();
        auto p = packet(ViewChange);
        Report r{};
        if (prepared)
        {
            r.preparedView = prepared->view;
            r.digest = p.digest = prepared->digest;
            p.valueView = prepared->valueView;
            p.value = prepared->value;
            p.proof = prepared->proof;
        }
        r.author = sign(ViewChange, view, r.digest, r.preparedView);
        p.reports.push_back(r);
        ownChange = p;
        send(p);
        recordChange(self, p);
    }

    bool
    validReport(Report const& r, uint64_t target) const
    {
        return (r.preparedView
                    ? (r.preparedView >= base && r.preparedView < target)
                    : r.digest == zeroHash) &&
               verify(r.author, ViewChange, target, r.digest, r.preparedView);
    }

    // Validate the individual reports at the new primary. NEW-VIEW carries
    // all Q signed summaries and only the highest prepared certificate. Every
    // backup recomputes that choice and verifies the same transferable proof.
    void
    recordChange(uint32_t sender, Packet const& p)
    {
        if (p.view <= base || p.view < view || p.reports.size() != 1)
            return;
        auto const& r = p.reports.front();
        if (r.author.signer != sender || r.digest != p.digest ||
            !validReport(r, p.view))
            return;
        if (r.preparedView
                ? !certificate(p, r.preparedView, false)
                : (!p.proof.empty() || !p.value.empty() || p.valueView))
            return;
        auto& wanted = requested[sender];
        wanted = std::max(wanted, p.view);
        // Refuse a view jump based on a single replica's request.
        if (p.view > view)
        {
            std::vector<uint64_t> ahead;
            for (auto const& [id, v] : requested)
                if (v > view)
                    ahead.push_back(v);
            auto faults = n - quorum;
            if (ahead.size() > faults)
            {
                // At least f+1 distinct members requested this view or later.
                std::sort(ahead.begin(), ahead.end(), std::greater<uint64_t>());
                change(nextLive(ahead[faults]));
            }
        }
        if (!changing || view != p.view || leader(view) != self || sentNewView)
            return;
        changes.emplace(sender, p);
        if (changes.size() < quorum)
            return;
        auto nv = packet(NewView);
        uint64_t high = 0;
        for (auto const& [id, vc] : changes)
        {
            auto const& report = vc.reports.front();
            nv.reports.push_back(report);
            if (report.preparedView > high)
            {
                high = report.preparedView;
                nv.digest = vc.digest;
                nv.valueView = vc.valueView;
                nv.value = vc.value;
                nv.proof = vc.proof;
            }
        }
        changes.clear();
        sentNewView = true;
        send(nv);
        install(self, nv);
    }

    void
    install(uint32_t sender, Packet const& p)
    {
        if (p.view <= base || p.view < view || (p.view == view && !changing) ||
            excluded(p.view) || leader(p.view) != sender || p.reports.size() != quorum)
            return;
        std::set<uint32_t> seen;
        uint64_t high = 0;
        Hash selected = zeroHash;
        for (auto const& r : p.reports)
        {
            if (!seen.insert(r.author.signer).second || !validReport(r, p.view))
                return;
            if (r.preparedView > high)
            {
                selected = r.digest;
                high = r.preparedView;
            }
            else if (r.preparedView == high && r.digest != selected)
                return;
        }
        if (p.digest != selected ||
            (high ? !certificate(p, high, false)
                  : (!p.proof.empty() || !p.value.empty() || p.valueView)))
            return;
        if (view != p.view)
            clearRound();
        view = p.view;
        changing = false;
        ownChange.reset();
        if (high)
            required = p;
        ++installedViews;
        deadline = {};
        if (required || !candidate.empty())
            arm();
        if (proposal && !allowedProposal(*proposal))
            proposal.reset();
        if (proposal)
            acceptProposal();
        else
            propose();
    }

    void
    execute(Packet const& d)
    {
        owner.commit(d.value);
        history.emplace(seq, d);
        if (history.size() > History)
        {
            replay.retain(history.begin()->first, history.begin()->second);
            history.erase(history.begin());
        }
        // Bind the next sequence's initial primary to the decided value.
        // Replicas can learn the same value in different commit views.
        auto lastView = std::max(view, d.view);
        base = d.valueView;
        ++seq;
        view = base;
        clearRound();
        prepared.reset();
        requested.clear();
        candidate.clear();
        changing = false;
        auto early = std::move(nextPackets);
        nextPackets.clear();
        auto replaySeq = seq;
        // A carried-over value may have originated under a failed primary.
        // Keep the installed view (rotate from it in the scheduled policy).
        // Reconcile different commit views through the same certified handoff.
        auto target = nextLive(lastView + (rotating ? 1 : 0));
        if (target > base)
            change(target);
        for (auto const& [id, packets] : early)
            for (auto const& p : packets)
                if (seq == replaySeq)
                    receive(id, replaySeq, p);
        // A lagging replica may be needed for the next quorum. Continue
        // a known gap as soon as the preceding decision has been verified.
        if (highestSeen > seq)
            fetch();
        input();
    }

    void
    fetch()
    {
        auto now = Clock::now();
        // Throttle retries for one sequence, not the entire history.
        if (lastFetchedSeq != seq || now - lastFetch >= std::chrono::milliseconds(250))
        {
            // Avoid n-1 copies of each signed batch during a long replay.
            // A silent or dishonest source cannot prevent a broadcast retry.
            bool retry = lastFetchedSeq == seq;
            lastFetchedSeq = seq;
            lastFetch = now;
            if (!retry && fetchPeer && highestSeen > seq)
                send(packet(Fetch), fetchPeer);
            else
                send(packet(Fetch));
        }
    }

    void
    workloadFinished(uint64_t batches)
    {
        // Peers that reported results stop sending status updates. The
        // client's count can trigger retrieval, never authorize execution.
        if (seq <= batches && batches < UINT64_MAX)
        {
            highestSeen = std::max(highestSeen, batches + 1);
            fetch();
        }
    }

    void
    receive(uint32_t sender, uint64_t s, Packet const& p)
    {
        if (!sender || sender > n || sender == self || !s || !p.view ||
            p.kind < Proposal || p.kind > Status)
            return;
        if (p.kind == Status)
        {
            replay.progress(sender, s);
            if (s > seq)
            {
                if (s > highestSeen)
                    fetchPeer = sender;
                highestSeen = std::max(highestSeen, s);
                fetch();
            }
            return;
        }
        if (p.kind == Fetch)
        {
            replay.progress(sender, s);
            auto i = history.find(s);
            if (i != history.end())
                send(i->second, sender, s);
            else if (auto frame = replay.find(s))
            {
                ++replayHits;
                owner.network.send(sender, *frame);
            }
            else if (s < seq)
                ++fetchMisses;
            return;
        }
        if (s < seq)
            return;
        if (s > seq)
        {
            if (s > highestSeen)
                fetchPeer = sender;
            highestSeen = std::max(highestSeen, s);
            // Peers can execute a batch a few messages apart. Replay bounded
            // next-slot traffic immediately after execution, in arrival order
            // per sender. Request a certified decision for longer gaps.
            if (s == seq + 1 && nextPackets[sender].size() < 8)
                nextPackets[sender].push_back(p);
            if (s > seq + 1)
                fetch();
            return;
        }
        switch (p.kind)
        {
        case Proposal:
        case Prepare:
        case Commit:
            normal(sender, p);
            break;
        case ViewChange:
            recordChange(sender, p);
            break;
        case NewView:
            install(sender, p);
            break;
        case Decision:
            if (p.reports.empty() && p.view >= base &&
                certificate(p, p.view, true))
            {
                ++recoveredDecisions;
                fetchPeer = sender;
                execute(p);
            }
            break;
        case Fetch:
        case Status:
            break; // handled before the sequence check
        }
    }

    void
    tick()
    {
        auto now = Clock::now();
        // A reconnecting replica can miss the last decision of an idle run.
        // Advertise just the next sequence number. Payloads are sent on demand.
        if (now - lastStatus >= std::chrono::seconds(1))
        {
            lastStatus = now;
            send(packet(Status));
        }
        if (highestSeen > seq)
            fetch();
        if (excluded(view) || suspected.count(leader(view)))
            change(nextLive(view + 1));
        else if (deadline != TimePoint{} && now >= deadline)
        {
            fetch();
            change(nextLive(view + 1));
        }
        else if (changing && now - lastRepeat >= std::chrono::milliseconds(250))
        {
            // An early request may have arrived before its target entered the
            // view. Repeat our own signed report so a live primary can finish.
            lastRepeat = now;
            if (ownChange)
                send(*ownChange);
        }
        input();
    }
};
} // namespace consensus::pbft
