#pragma once
#include "config.h"
#include <set>

struct Trial
{
    uint64_t sent = 0, acked = 0, measured = 0;
    double meanMs = 0;
};

Trial runWorkload(Config const& config, std::set<unsigned> const& ready);
