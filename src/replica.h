#pragma once

#include "network.h"
#include <map>
#include <optional>

// A protocol obtains complete client inputs and reports ordered decisions.
// Only the application owns the key/value state and sends client replies.
struct Protocol
{
    virtual ~Protocol() = default;
    virtual void inputAvailable() = 0;
    virtual void receive(unsigned from, Reader& message) = 0;
    virtual void tick() = 0;
};

struct Replica : Network::Handler
{
    Config const& config;
    unsigned const self;
    Network& network;
    uint64_t executed = 0;
    uint64_t proposals = 0;
    uint64_t early = 0;

    Replica(Config const& config, unsigned id, Network& network);
    void ready() override;
    void receive(unsigned from, Tag tag, Reader& frame) override;
    void tick() override;

    std::optional<std::string> input(uint64_t seq) const;
    void commit(std::string const& batch);
    uint64_t sequence(std::string const& batch) const;

  private:
    std::unique_ptr<Protocol> protocol;
    std::map<uint64_t, std::string> pending;
    std::vector<uint64_t> values;
    std::string history;
    uint64_t received = 0;
    std::optional<uint64_t> finalSequence;
    bool resultSent = false;

    void reportIfFinished();
};

std::unique_ptr<Protocol> makeShabdiz(Replica& node);
std::unique_ptr<Protocol> makeForgetIT(Replica& node);
