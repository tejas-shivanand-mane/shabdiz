#pragma once

#include "ingress.h"
#include "stellar/ExperimentBatch.h"
#include <unordered_map>

// Protocols take complete server-side batches and return ordered decisions.
struct Protocol
{
    virtual ~Protocol() = default;
    virtual void start() {}
    virtual void inputAvailable() = 0;
    virtual void receive(unsigned from, Reader& message) = 0;
    virtual void unavailable(std::set<unsigned> const&) {}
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

    Replica(Config const& config, unsigned id, Network& network, std::string const& keyDir);
    void ready() override;
    void receive(unsigned from, Tag tag, Reader& frame) override;
    void unavailable(std::set<unsigned> const& missing) override
    {
        // A disconnect is a local suspicion, never a membership change.
        if (!resultSent && config.skipFailedLeaders)
            protocol->unavailable(missing.size() <= config.count() - config.quorum()
                                      ? missing : std::set<unsigned>{});
    }
    void tick() override;

    std::optional<std::string> input(uint64_t seq);
    void commit(std::string const& batch);
    uint64_t sequence(std::string const& batch) const;
    bool valid(std::string const& batch);

  private:
    std::unique_ptr<Protocol> protocol;
    std::map<uint64_t, std::string> pending;
    std::unordered_map<std::string, std::string> values;
    stellar::ExperimentBatchCache cache;
    std::string history;
    uint64_t applied = 0;
    std::optional<uint64_t> sent;
    bool resultSent = false;
    Ingress ingress;

    void stage();
    void reportIfFinished();
};

std::unique_ptr<Protocol> makeShabdiz(Replica& node);
std::unique_ptr<Protocol> makeForgetIT(Replica& node);
std::unique_ptr<Protocol> makeITHS(Replica& node);
std::unique_ptr<Protocol> makePBFT(Replica& node, std::string const& keyDir);
