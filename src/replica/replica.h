#pragma once

#include "ingress.h"
#include "protocols/protocol.h"
#include "workload/Batch.h"
#include <unordered_map>

struct Replica : Network::Handler
{
    Config const& config;
    unsigned const self;
    Network& network;
    uint64_t executed = 0;
    uint64_t proposals = 0;
    uint64_t emptyProposals = 0;
    uint64_t early = 0;

    Replica(Config const& config, unsigned id, Network& network, std::string const& keyDir);
#ifdef ENABLE_CRASH_INJECTION
    void scheduleCrash(std::string const& role, unsigned second, unsigned cutoff);
    void checkCrash(bool proposing, uint64_t slot, uint64_t view, unsigned leader) const;
#endif
    void ready() override;
    void receive(unsigned from, Tag tag, Reader& frame) override;
    void unavailable(std::set<unsigned> const& missing) override
    {
        // A disconnect is a local suspicion, never a membership change.
        if (!resultSent && config.skipFailedLeaders)
            protocol->unavailable(missing.size() <= config.count() - config.quorum()
                                      ? missing : std::set<unsigned>{});
#ifdef ENABLE_CRASH_INJECTION
        checkRole();
#endif
    }
    void tick() override;

    std::optional<std::string> input(uint64_t seq, std::string const& parent = {});
    bool follows(std::string const& child, std::string const& parent);
    void commit(std::string const& batch);
    uint64_t sequence(std::string const& batch) const;
    bool valid(std::string const& batch);

  private:
#ifdef ENABLE_CRASH_INJECTION
    bool targetLeader = false, waitingForFollower = false;
    unsigned crashSecond = 0;
    Clock::time_point due{}, expires{};
    void checkRole() const
    {
        if (waitingForFollower)
            protocol->checkFollower();
    }
#endif
    std::unique_ptr<Protocol> protocol;
    workload::Frontier committed;
    std::unordered_map<std::string, std::string> values;
    workload::BatchCache cache;
    std::string history;
    uint64_t applied = 0;
    std::optional<uint64_t> sent;
    bool resultSent = false;
    Ingress ingress;

    void reportIfFinished();
};
