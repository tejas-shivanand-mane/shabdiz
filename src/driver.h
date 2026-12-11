#pragma once
#include "config.h"

struct Trial
{
    uint64_t sent = 0, acked = 0, measured = 0;
    double meanMs = 0;
};

Trial runWorkload(Config const& config);
