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
    virtual void start() {}
    virtual void inputAvailable() = 0;
    virtual void workloadFinished(uint64_t) {}
    virtual void receive(unsigned from, Reader& message) = 0;
    virtual void unavailable(std::set<unsigned> const&) {}
    virtual void tick() = 0;
};

std::unique_ptr<Protocol> makeProtocol(Replica& node, std::string const& keyDir);

// Adapters implemented in the individual protocol directories.
std::unique_ptr<Protocol> makeShabdiz(Replica& node);
std::unique_ptr<Protocol> makeForgetIT(Replica& node);
std::unique_ptr<Protocol> makeITHS(Replica& node);
std::unique_ptr<Protocol> makePBFT(Replica& node, std::string const& keyDir);
