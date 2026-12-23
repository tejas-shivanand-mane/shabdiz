#pragma once

#include "transport/network.h"
#include "workload/ClientOpWindow.h"
#include <atomic>
#include <condition_variable>
#include <deque>
#include <thread>

// The experiment uses one TCP connection per client process per replica. Each
// reader fills the shared write window and wakes consensus.
class Ingress
{
    using Stream = workload::ClientAckStream;
    Network& network;
    bool allowReads;
    unsigned const replyLimit;
    std::mutex replyMutex;
    std::condition_variable replyReady, replySpace;
    std::deque<std::vector<workload::ClientAck>> responses;
    size_t queued = 0;
    std::thread responder;
    void sendReplies();
    std::function<void()> onReady;
    int listener = -1;
    std::atomic<bool> stopping{false}, posted{false};
    std::mutex mutex;
    std::vector<std::weak_ptr<Stream>> connections;
    std::vector<std::thread> readers;
    void readWorker();

  public:
#ifdef ENABLE_CRASH_INJECTION
    std::function<void(uint64_t, Clock::time_point)> firstRequest;
#endif
    workload::ClientOpWindow window;
    uint64_t received = 0;
    unsigned closed = 0;
    Ingress(Config const& config, Network& network, std::function<void()> onReady);
    ~Ingress();
    void start(Endpoint const& endpoint, unsigned clients);
    void reply(std::vector<workload::ClientAck> acks);
};
