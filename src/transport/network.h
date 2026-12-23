#pragma once

#include "clock.h"
#include "config.h"
#include "wire.h"
#include <functional>
#include <memory>
#include <set>

// Process 0 is the workload client. Replica IDs start at 1.
// A single event loop serializes protocol callbacks and socket completions.
class Network
{
    struct Impl;
    std::unique_ptr<Impl> impl;

  public:
    struct Handler
    {
        virtual ~Handler() = default;
        virtual void ready() = 0;
        virtual void receive(unsigned from, Tag tag, Reader& frame) = 0;
        virtual void unavailable(std::set<unsigned> const& missing) = 0;
        virtual void tick() = 0;
    };

    Network(Config const& config, unsigned self, std::string const& keyDir);
    ~Network();
    void run(Handler& handler);
    void send(unsigned to, std::string const& data);
    void beginEpoch(uint64_t sequence);
    void broadcast(std::string const& data);
    void post(std::function<void()> callback);
#ifdef ENABLE_CRASH_INJECTION
    void at(Clock::time_point when, std::function<void()> callback);
#endif
    // Local timing of the delay injected before consensus delivery.
    struct DelayStats
    {
        uint64_t frames = 0, totalNs = 0;
    };
    DelayStats delayStats() const;
    // Sample only on the event loop. Includes writes in progress, excludes client 0.
    struct PeerQueues
    {
        uint64_t frames = 0, bytes = 0, maxBytes = 0;
        unsigned maxPeer = 0;
    };
    PeerQueues peerQueues() const;
    void allowPeerShutdown();
    void finish();
};
