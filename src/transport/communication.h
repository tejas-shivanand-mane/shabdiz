#pragma once

#include "config.h"
#include "wire.h"
#include <ostream>

// Application frames completed on replica-to-replica TLS streams. The event
// loop owns these counters. No new bytes, timers or callbacks on the wire.
struct Communication
{
    enum class Kind { Proposal, Vote, Recovery, Control };
    using Classifier = Kind (*)(Reader&);
    Classifier classify = nullptr;
    uint64_t messages = 0, bytes = 0, proposal = 0, voting = 0, recovery = 0, control = 0;

    explicit Communication(Config const& config);
    void completed(std::string_view frame);
    void report(std::ostream& out, unsigned replica) const;
};
