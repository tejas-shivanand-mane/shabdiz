#pragma once

#include "driver.h"
#include "transport/network.h"
#include <set>

// TLS is used for setup and verification. Each workload process opens
// one full-duplex TCP connection per replica for requests and replies.
class Client final : public Network::Handler
{
    Config const& config;
    Network& network;
    std::set<unsigned> readyNodes, results;
    Trial trial;
    std::string history, keys;
    Clock::time_point progress = Clock::now(), quorumSince{};
    bool finished = false;
    void startIfReady();
    void finishIfVerified();
    Network::DelayStats delay;
    uint64_t proposals = 0, emptyProposals = 0, early = 0;
    void report() const;

  public:
    Client(Config const& config, Network& network, std::string keys);
    void ready() override;
    void receive(unsigned from, Tag tag, Reader& frame) override;
    void unavailable(std::set<unsigned> const& missing) override;
    void tick() override;
};
