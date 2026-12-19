#pragma once

#include <bitset>
#include <cstdint>
#include <stdexcept>
#include <unordered_map>
#include "clock.h"

namespace client
{
// One pending entry per request, shared by all reply sockets of a client.
// The identity comes from the replica connection, never from a reply field.
// The caller serializes access with admission of new requests.
class Confirmations
{
    struct Pending
    {
        Clock::time_point sent;
        std::bitset<256> seen{};
        unsigned replies = 0;
    };
    unsigned replicas, required;
    std::unordered_map<uint64_t, Pending> waiting;

  public:
    explicit Confirmations(unsigned n) : replicas(n), required((n - 1) / 3 + 1) {}
    unsigned threshold() const { return required; }
    size_t size() const { return waiting.size(); }

    void submit(uint64_t id, Clock::time_point sent)
    {
        if (!waiting.try_emplace(id, Pending{sent}).second)
            throw std::logic_error("Duplicate outstanding request");
    }

    template <class Callback>
    void reply(unsigned replica, uint64_t id, Callback complete)
    {
        auto it = waiting.find(id);
        if (it == waiting.end() || !replica || replica > replicas)
            return;
        auto& request = it->second;
        if (request.seen.test(replica - 1))
            return;
        request.seen.set(replica - 1);
        if (++request.replies != required)
            return;
        auto sent = request.sent;
        waiting.erase(it);
        complete(sent);
    }
};
}
