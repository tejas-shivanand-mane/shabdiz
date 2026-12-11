#pragma once

#include "wire.h"
#include <random>
#include <vector>

// Client and replicas share one batch format. 'W' distinguishes writes
// from the roster blocks reserved by Shabdiz.
namespace workload
{
constexpr unsigned keyCount = 1'000'000;
constexpr unsigned headerBytes = 9;
constexpr unsigned writeBytes = 12;

inline std::string
makeBatch(uint64_t seq, unsigned size, std::mt19937_64& random)
{
    Writer batch;
    batch.bytes.reserve(headerBytes + writeBytes * size);
    batch.u8('W');
    batch.u64(seq);
    for (unsigned i = 0; i < size; ++i)
    {
        batch.u32(random() % keyCount);
        batch.u64(random());
    }
    return std::move(batch.bytes);
}

inline uint64_t
sequence(std::string_view batch, unsigned size)
{
    Reader input(batch);
    if (batch.size() != headerBytes + writeBytes * size || input.u8() != 'W')
        throw std::runtime_error("Malformed batch");
    auto seq = input.u64();
    if (!seq)
        throw std::runtime_error("Invalid batch number");
    return seq;
}

inline void
apply(std::string_view batch, std::vector<uint64_t>& values)
{
    Reader operations(batch.substr(headerBytes));
    for (size_t i = headerBytes; i < batch.size(); i += writeBytes)
    {
        auto key = operations.u32();
        values.at(key) = operations.u64();
    }
}
}
