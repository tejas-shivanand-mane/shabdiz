// Adapted for this benchmark. See NOTICE for attribution and changes.
#pragma once

#include "WorkloadConfig.h"
#include <algorithm>
#include <cmath>
#include <random>
#include <string>
#include <vector>

namespace workload
{
// Each load process owns one stream. Construct it before the workload clock
// starts and serialize draws with write ID assignment across local workers.
class YCSBGenerator
{
    std::mt19937_64 random;
    std::vector<double> cdf;

    double uniform()
    {
        // The upper 53 bits give a reproducible double in [0, 1).
        return static_cast<double>(random() >> 11) * 0x1.0p-53;
    }

    static constexpr unsigned defaultReads()
    {
        switch (currentWorkload)
        {
        case WORKLOAD_W:
        case WORKLOAD_R0: return 0;
        case WORKLOAD_R10: return 10;
        case WORKLOAD_R20: return 20;
        case WORKLOAD_R25: return 25;
        case WORKLOAD_R40: return 40;
        case WORKLOAD_A:
        case WORKLOAD_F:
        case WORKLOAD_R50: return 50;
        case WORKLOAD_R60: return 60;
        case WORKLOAD_R75: return 75;
        case WORKLOAD_R80: return 80;
        case WORKLOAD_B: return 95;
        case WORKLOAD_R100: return 100;
        }
        return 0;
    }

  public:
    YCSBGenerator(uint32_t seed, uint32_t clientIndex)
        : random((uint64_t{seed} << 32) | clientIndex), cdf(zipfian_n)
    {
        // Finite discrete Zipf. Rank k has mass k^(-alpha) / sum_j j^(-alpha).
        double total = 0;
        for (size_t i = 0; i < cdf.size(); ++i)
        {
            total += std::pow(static_cast<double>(i + 1), -zipfian_alpha);
            cdf[i] = total;
        }
        for (double& probability : cdf)
            probability /= total;
    }

    uint64_t zipfianNext()
    {
        auto it = std::upper_bound(cdf.begin(), cdf.end(), uniform());
        return 1 + (it - cdf.begin());
    }

    std::string generateYCSBOp(unsigned readPercent = 0)
    {
        // Always consume three draws so changing the read mix preserves the
        // key and candidate value at every position in this client's stream.
        auto key = "user" + std::to_string(zipfianNext());
        auto reads = readPercent ? readPercent : defaultReads();
        bool read = uniform() < reads / 100.0;
        auto value = random() >> 33; // Preserve the original 31-bit value range.
        if (read)
            return "READ " + key;
        auto op = !readPercent && currentWorkload == WORKLOAD_F ? "RMW " : "UPDATE ";
        return op + key + " val" + std::to_string(value);
    }
};
} // namespace workload
