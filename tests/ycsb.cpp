#include "workload/YCSB.h"
#include <array>
#include <cassert>
#include <iostream>

using namespace workload;

namespace
{
void checkCount(unsigned observed, unsigned samples, double probability)
{
    double expected = samples * probability;
    double sigma = std::sqrt(expected * (1 - probability));
    assert(std::abs(observed - expected) <= 6 * sigma + 1);
}

void checkKeys()
{
    YCSBGenerator generator(1, 0);
    constexpr unsigned samples = 1000000;
    constexpr std::array<unsigned, 7> edges{1, 2, 10, 100, 10000, 500000, 1000000};
    std::array<unsigned, edges.size()> counts{};
    std::array<double, edges.size()> mass{};
    std::vector<bool> seen(zipfian_n + 1);
    unsigned distinct = 0;
    for (unsigned i = 0; i < samples; ++i)
    {
        auto op = generator.generateYCSBOp();
        assert(op.starts_with("UPDATE user") && op.find(" val") != op.npos);
        auto rank = std::stoul(op.substr(11));
        assert(rank >= 1 && rank <= zipfian_n);
        if (!seen[rank])
            ++distinct;
        seen[rank] = true;
        ++counts[std::lower_bound(edges.begin(), edges.end(), rank) - edges.begin()];
    }
    // Test disjoint head and tail ranges against the discrete probability law.
    double total = 0;
    for (unsigned rank = 1; rank <= zipfian_n; ++rank)
    {
        double weight = 1.0 / std::pow(rank, zipfian_alpha);
        mass[std::lower_bound(edges.begin(), edges.end(), rank) - edges.begin()] += weight;
        total += weight;
    }
    for (size_t i = 0; i < edges.size(); ++i)
        checkCount(counts[i], samples, mass[i] / total);
    assert(distinct > 200000);
    std::cout << "Zipf writes " << samples << ", distinct keys " << distinct
              << ", rank 1 " << counts[0] << ", rank 2 " << counts[1]
              << ", upper half " << counts.back() << '\n';
}

void checkStreams()
{
    YCSBGenerator first(1, 0), replay(1, 0), peer(1, 1), repeat(2, 0);
    YCSBGenerator reads(1, 0), mixed(1, 0);
    constexpr unsigned samples = 100000;
    unsigned readCount = 0, samePeer = 0, sameRepeat = 0;
    for (unsigned i = 0; i < samples; ++i)
    {
        auto update = first.generateYCSBOp(0);
        assert(update == replay.generateYCSBOp(0));
        samePeer += update == peer.generateYCSBOp(0);
        sameRepeat += update == repeat.generateYCSBOp(0);
        auto read = reads.generateYCSBOp(100);
        assert(read == "READ " + update.substr(7, update.find(" val") - 7));
        auto operation = mixed.generateYCSBOp(40);
        assert(operation == update || operation == read);
        readCount += operation == read;
    }
    assert(samePeer < 10 && sameRepeat < 10);
    checkCount(readCount, samples, 0.4);
    std::cout << "Reproducible streams, " << readCount << " reads in " << samples << " mixed operations\n";
}
}

int main()
{
    checkKeys();
    checkStreams();
}
