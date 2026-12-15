// Adapted for this benchmark. See NOTICE for attribution and changes.
#pragma once
#include <cstdint>

namespace workload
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

// Use writes by default. The configured read percentage overrides this mix.
inline constexpr YCSBWorkload currentWorkload = WORKLOAD_W;
inline constexpr double zipfian_alpha = 0.99;
inline constexpr uint64_t zipfian_n = 1000000;
}
