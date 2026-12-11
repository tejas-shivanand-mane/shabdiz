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
    unsigned batchSize = 100;
    unsigned inFlight = 400;
    unsigned clientThreads = 2;
    unsigned warmup = 2;
    unsigned seconds = 10;
    std::vector<Endpoint> replicas;
    std::string fingerprint;

    unsigned count() const { return replicas.size(); }
    std::vector<unsigned> members() const;
    static Config load(std::string const& path);
};
