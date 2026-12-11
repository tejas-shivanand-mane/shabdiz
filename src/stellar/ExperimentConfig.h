// Adapted from stellar-core 431cf4f. See NOTICE for changes and license.
#pragma once
#include <cstdint>

namespace stellar::experiment
{
enum YCSBWorkload
{
    WORKLOAD_A,
    WORKLOAD_B,
    WORKLOAD_F,
    WORKLOAD_W,

    // New explicit read-ratio workloads
    WORKLOAD_R0,
    WORKLOAD_R10,
    WORKLOAD_R20,
    WORKLOAD_R25,
    WORKLOAD_R40,
    WORKLOAD_R50,
    WORKLOAD_R60,
    WORKLOAD_R75,
    WORKLOAD_R80,
    WORKLOAD_R100
};

// The local protocol comparison uses the fork's write-only workload.
inline constexpr YCSBWorkload currentWorkload = WORKLOAD_W;
inline constexpr double zipfian_alpha = 0.99;
inline constexpr uint64_t zipfian_n = 1000000;
}
