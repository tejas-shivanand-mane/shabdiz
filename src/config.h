#pragma once

#include <cstdint>
#include <string>
#include <vector>

struct Endpoint
{
    std::string ip;
    uint16_t port, clientPort;
};

struct Config
{
    std::string protocol;
    bool pipeline = true;
    bool catchUp = true;
    bool communicationCounters = false;
    bool shabdizDiagnostics = false;
    unsigned replicaDelayUs = 0;
    bool skipFailedLeaders = true;
    unsigned deltaMs = 1000;
    unsigned pbftTimeoutMs = 2000;
    unsigned batchSize = 100;
    unsigned inputWindowBatches = 8;
    uint32_t workloadSeed = 1;
    unsigned inFlight = 400;
    unsigned clientThreads = 2;
    unsigned warmup = 2;
    unsigned seconds = 10;
    unsigned cooldown = 0, readPercent = 0, clientLead = 0;
    uint64_t startMs = 0;
    bool rotateITHS = false;
    // Only the secondary load generators need a rendezvous endpoint.
    std::vector<Endpoint> extraClients;
    unsigned clients() const { return 1 + extraClients.size(); }
    unsigned collectAfter = 0, collectRounds = 0;
    std::string memory = "none";
    unsigned measuredReplica = 2;
    uint64_t windowStart = 30000, windowPeriod = 10000, windowLength = 3000;
    std::vector<Endpoint> replicas;
    std::string fingerprint;

    // Runtime state derived solely from committed batches. The original
    // replicas, members(), quorum() and TLS identities stay fixed.
    uint64_t leaderEpoch = 0;
    std::vector<unsigned> proposers;
    unsigned proposer(uint64_t index) const
    {
        return proposers.empty() ? 1 + index % count() : proposers[index % proposers.size()];
    }
    unsigned count() const { return replicas.size(); }
    bool pbft() const { return protocol == "pbft_fixed" || protocol == "pbft_rotating"; }
    unsigned quorum() const
    {
        return count() - (count() - 1) / 3;
    }
    std::vector<unsigned> members() const;
    static Config load(std::string const& path);
};
