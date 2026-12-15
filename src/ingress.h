#pragma once

#include "network.h"
#include "stellar/ClientOpWindow.h"
#include <atomic>
#include <thread>

// The experiment uses one TCP connection per worker per replica. Each
// reader fills the original thread-safe two-group window and wakes consensus.
class Ingress
{
    using Stream = stellar::experiment::ClientAckStream;
    Network& network;
    bool initialReply, allowReads;
    unsigned maxPending;
    std::function<void()> onReady;
    int listener = -1;
    std::atomic<bool> stopping{false}, posted{false};
    std::mutex mutex;
    std::vector<std::weak_ptr<Stream>> connections;
    std::vector<std::thread> readers;
    void readWorker();

  public:
    stellar::experiment::ClientOpWindow window;
    uint64_t received = 0;
    unsigned closed = 0;
    Ingress(Config const& config, unsigned id, Network& network, std::function<void()> onReady);
    ~Ingress();
    void start(Endpoint const& endpoint, unsigned threads);
};
