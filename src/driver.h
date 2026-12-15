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

// Callback returns this client's share of writes in complete global batches.
using DrainTarget = std::function<uint64_t(uint64_t)>;
Trial runWorkload(Config const&, std::set<unsigned> const&, unsigned index,
                  uint64_t startMs, DrainTarget const&);
Trial runClients(Config const&, std::set<unsigned> const&, std::string const& keys);
void serveLoad(Config const&, unsigned index, std::string const& keys);
uint64_t unixMs();
