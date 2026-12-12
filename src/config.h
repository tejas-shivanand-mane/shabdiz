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
    unsigned replicaDelayUs = 0;
    unsigned pbftTimeoutMs = 2000;
    unsigned batchSize = 100;
    unsigned inFlight = 400;
    unsigned clientThreads = 2;
    unsigned warmup = 2;
    unsigned seconds = 10;
    std::vector<Endpoint> replicas;
    std::string fingerprint;

    unsigned count() const { return replicas.size(); }
    bool pbft() const { return protocol == "pbft_fixed" || protocol == "pbft_rotating"; }
    bool toleratesCrashes() const { return protocol == "shabdiz" || pbft(); }
    unsigned quorum() const
    {
        return toleratesCrashes() ? count() - (count() - 1) / 3 : count();
    }
    std::vector<unsigned> members() const;
    static Config load(std::string const& path);
};
