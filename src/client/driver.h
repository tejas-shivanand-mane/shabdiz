#pragma once
#include "config.h"
#include <set>
#include <functional>

struct Trial
{
    uint64_t sent = 0, acked = 0, measured = 0;
    uint64_t reads = 0, latencyUs = 0, startMs = 0, skewMs = 0;
    uint64_t writesApplied() const { return acked - reads; }
    double meanMs() const { return double(latencyUs) / measured / 1000.0; }
};

// After all senders stop, poll the global count of complete batches and READs.
using Drained = std::function<bool(uint64_t sent, uint64_t reads, uint64_t acked)>;
Trial runWorkload(Config const&, std::set<unsigned> const&, unsigned index,
                  uint64_t startMs, Drained const&);
Trial runClients(Config const&, std::set<unsigned> const&, std::string const& keys);
void serveLoad(Config const&, unsigned index, std::string const& keys);
