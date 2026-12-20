#pragma once

#include "clock.h"
#include <array>
#include <chrono>
#include <cstdint>

namespace consensus
{
// Passive, event-loop-local timestamps. No payloads or per-packet logs.
// Keep adjacent views for pipelining. Old catch-up blocks may lack a trace.
template <class Node> struct ShabdizTiming
{
    using Time = Clock::time_point;
    static constexpr auto threshold = std::chrono::milliseconds(50);

    struct Quorums
    {
        Time prepare{}, commit{};
    };

    struct Votes
    {
        Quorums reached;
        int64_t prepares = -1, commits = -1;
    };

    struct View
    {
        uint64_t id = 0;
        Node leader{};
        Time entered{}, proposed{}, voted{}, prepared{}, decided{};
        Time firstMiss{}, inputReady{};
        unsigned misses = 0;
        char const* lastMiss = "none";
        char const* enterTrigger = "none";
        char const* voteTrigger = "none";
        char const* proposalTrigger = "none";
        char const* prepareTrigger = "none";
        char const* decisionTrigger = "none";
        Votes votes;
        bool slowPath = false, sampled = false;
    };

    std::array<View, 8> history{};
    char const* trigger = "start";

    View* find(uint64_t id)
    {
        auto& v = history[id % history.size()];
        return id && v.id == id ? &v : nullptr;
    }

    void enter(uint64_t id, Node leader)
    {
        auto& v = history[id % history.size()];
        v = {};
        v.id = id;
        v.leader = leader;
        v.entered = Clock::now();
        v.enterTrigger = trigger;
    }

    template <class Kind>
    void sent(uint64_t id, Kind kind)
    {
        auto v = find(id);
        if (!v)
            return;
        if (kind == Kind::FastProposal || kind == Kind::SlowProposal)
        {
            v->proposed = Clock::now();
            v->proposalTrigger = trigger;
            v->slowPath = kind == Kind::SlowProposal;
        }
        if (kind == Kind::Prepare)
        {
            v->voted = Clock::now();
            v->voteTrigger = trigger;
        }
        if (kind == Kind::Commit)
        {
            v->prepared = Clock::now();
            v->prepareTrigger = trigger;
        }
    }

    void decide(uint64_t id, Votes votes)
    {
        if (auto v = find(id))
        {
            v->decided = Clock::now();
            v->decisionTrigger = trigger;
            v->votes = votes;
        }
    }

    void input(uint64_t id, char const* miss)
    {
        if (auto v = find(id))
        {
            if (!miss)
                v->inputReady = Clock::now();
            else
            {
                if (v->misses++ == 0)
                    v->firstMiss = Clock::now();
                v->lastMiss = miss;
            }
        }
    }

    // Missing phases (including a pending parent commit) are not zero waits.
    static int64_t ms(Time from, Time to)
    {
        if (from == Time{} || to == Time{})
            return -1;
        return std::chrono::duration_cast<std::chrono::milliseconds>(
            to > from ? to - from : Clock::duration::zero()).count();
    }

    static bool slow(Time from, Time to)
    {
        return from != Time{} && to > from && to - from > threshold;
    }
};
}
