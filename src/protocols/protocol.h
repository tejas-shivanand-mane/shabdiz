#pragma once

#include <cstdint>
#include <memory>
#include <set>
#include <string>

class Reader;
struct Replica;

// Protocols take complete server-side batches and return ordered decisions.
struct Protocol
{
    virtual ~Protocol() = default;
    // Multi-shot protocols start an isolated instance from the committed
    // boundary. Single-shot protocols already use distinct batch numbers.
    virtual std::unique_ptr<Protocol> nextEpoch() { return {}; }
    virtual void start() {}
    virtual void inputAvailable() = 0;
    virtual void workloadFinished(uint64_t) {}
    virtual void receive(unsigned from, Reader& message) = 0;
    virtual void unavailable(std::set<unsigned> const&) {}
#ifdef ENABLE_CRASH_INJECTION
    // Inspect the local active instance on the consensus event loop.
    virtual void checkFollower() const = 0;
#endif
    virtual void tick() = 0;
};

std::unique_ptr<Protocol> makeProtocol(Replica& node, std::string const& keyDir);

// Adapters implemented in the individual protocol directories.
std::unique_ptr<Protocol> makeShabdiz(Replica& node);
std::unique_ptr<Protocol> makeForgetIT(Replica& node);
std::unique_ptr<Protocol> makeITHS(Replica& node);
std::unique_ptr<Protocol> makePBFT(Replica& node, std::string const& keyDir);
