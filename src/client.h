#pragma once

#include "network.h"
#include <deque>
#include <random>
#include <set>

// A closed-loop client. One timestamp covers all the writes in a batch.
class Client final : public Network::Handler
{
    Config const& config;
    Network& network;
    std::mt19937_64 random{1};
    std::set<unsigned> readyNodes, results;
    std::deque<Clock::time_point> outstanding;
    std::string history;
    Clock::time_point start, end, progress;
    uint64_t sent = 0, acked = 0, measured = 0;
    uint64_t proposals = 0, early = 0;
    std::chrono::duration<double, std::milli> latency{};
    bool draining = false;

    void refill();
    void acknowledge(uint64_t seq);
    void report() const;

  public:
    Client(Config const& config, Network& network);
    void ready() override;
    void receive(unsigned from, Tag tag, Reader& frame) override;
    void tick() override;
};
