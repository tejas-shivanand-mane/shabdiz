#pragma once

#include <chrono>
#include <cstdint>

// Use the monotonic clock for durations and Unix time for cross-host events.
using Clock = std::chrono::steady_clock;

inline uint64_t unixMs()
{
    using namespace std::chrono;
    return duration_cast<milliseconds>(system_clock::now().time_since_epoch()).count();
}
