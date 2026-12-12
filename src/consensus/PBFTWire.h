// Adapted from the Stellar Core research fork at 431cf4f. See NOTICE.
#pragma once

#include "wire.h"
#include <utility>
#include <vector>

namespace consensus::pbft
{
enum Kind : uint32_t
{
    Proposal = 1, Prepare, Commit, ViewChange, NewView, Fetch, Decision, Status
};

using Hash = std::string;
inline Hash const zeroHash(SHA256_DIGEST_LENGTH, '\0');

struct Vote
{
    uint32_t signer = 0;
    std::string signature;
};
struct Report
{
    uint64_t preparedView = 0;
    Hash digest = zeroHash;
    Vote author;
};
struct Packet
{
    Kind kind{};
    uint64_t view = 0, valueView = 0;
    Hash digest = zeroHash;
    std::string value;
    std::vector<Vote> proof;
    std::vector<Report> reports;
};

// Preserve the fork's XDR value digest (big-endian origin view, length,
// payload, zero padding). The enclosing frame uses the standalone codec.
inline Hash
valueDigest(uint64_t originView, std::string const& value)
{
    Writer out;
    out.u64(originView);
    out.string(value);
    while (out.bytes.size() % 4)
        out.u8(0);
    return digest(out.bytes);
}

inline std::string
encode(uint64_t sequence, Packet const& p)
{
    Writer out(Tag::Consensus);
    auto vote = [&](Vote const& a) {
        out.u32(a.signer);
        out.bytes += a.signature;
    };
    out.u64(sequence);
    out.u32(p.kind);
    out.u64(p.view);
    out.u64(p.valueView);
    out.bytes += p.digest;
    out.string(p.value);
    out.u32(p.proof.size());
    for (auto const& a : p.proof)
        vote(a);
    out.u32(p.reports.size());
    for (auto const& r : p.reports)
    {
        out.u64(r.preparedView);
        out.bytes += r.digest;
        vote(r.author);
    }
    return std::move(out.bytes);
}

inline Packet
decode(Reader& in, unsigned members)
{
    Packet p;
    auto count = [&] {
        auto size = in.u32();
        if (size > members)
            throw FrameError("Oversized PBFT certificate");
        return size;
    };
    auto vote = [&] {
        auto id = in.u32();
        if (!id || id > members)
            throw FrameError("Invalid PBFT signer");
        return Vote{id, std::string(in.take(64))};
    };
    auto kind = in.u32();
    if (kind < Proposal || kind > Status)
        throw FrameError("Unknown PBFT message");
    p.kind = static_cast<Kind>(kind);
    p.view = in.u64();
    p.valueView = in.u64();
    p.digest = in.take(SHA256_DIGEST_LENGTH);
    auto size = in.u32();
    if (size > 90000)
        throw FrameError("Oversized PBFT value");
    p.value = in.take(size);
    for (auto i = count(); i; --i)
        p.proof.push_back(vote());
    for (auto i = count(); i; --i)
    {
        Report r;
        r.preparedView = in.u64();
        r.digest = in.take(SHA256_DIGEST_LENGTH);
        r.author = vote();
        p.reports.push_back(std::move(r));
    }
    in.finish();
    return p;
}
} // namespace consensus::pbft
