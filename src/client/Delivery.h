#pragma once

#include <algorithm>
#include <array>
#include <cerrno>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <functional>
#include <mutex>
#include <poll.h>
#include <string>
#include <sys/socket.h>
#include <thread>
#include <utility>
#include <vector>

namespace client
{
// One ordered stream per replica. Store the encoded frames once, with an
// independent FIFO cursor per socket. A slot can be reused only after both
// writers have advanced past it on every surviving socket they own.
class Delivery
{
    using Clock = std::chrono::steady_clock;
    struct Cursor
    {
        unsigned id;
        int fd;
        uint64_t next = 0;
        size_t offset = 0;
        Clock::time_point blocked{};
    };
    static constexpr unsigned lanes = 2;
    std::array<std::thread, lanes> writers;
    std::array<uint64_t, lanes> consumed{};
    std::vector<std::string> ring;
    uint64_t published = 0;
    std::mutex mutex;
    std::condition_variable work, space;
    bool stopped = false;
    unsigned sleeping = 0;
    std::chrono::milliseconds timeout;
    std::function<void(unsigned)> lost;

    uint64_t oldest() const { return *std::min_element(consumed.begin(), consumed.end()); }

    // A partial send resumes at exactly the unsent byte.
    bool advance(Cursor& peer, std::string const& data)
    {
        ssize_t n;
        do
        {
            n = send(peer.fd, data.data() + peer.offset, data.size() - peer.offset,
                     MSG_NOSIGNAL | MSG_DONTWAIT);
        } while (n < 0 && errno == EINTR);
        if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK))
        {
            auto now = Clock::now();
            if (peer.blocked == Clock::time_point{})
                peer.blocked = now;
            if (now - peer.blocked < timeout)
                return false;
        }
        if (n <= 0)
        {
            lost(peer.id);
            peer.fd = -1;
            return false;
        }
        peer.blocked = {};
        peer.offset += n;
        if (peer.offset == data.size())
        {
            ++peer.next;
            peer.offset = 0;
        }
        return true;
    }

    void run(unsigned lane, std::vector<Cursor> peers)
    {
        std::vector<pollfd> blocked;
        std::unique_lock lock(mutex);
        while (!stopped)
        {
            if (consumed[lane] == published)
            {
                ++sleeping;
                work.wait(lock, [&] { return stopped || consumed[lane] < published; });
                --sleeping;
                continue;
            }
            // The producer cannot overwrite any of these slots until we
            // publish the slowest cursor below. No lock is held across I/O.
            auto begin = consumed[lane];
            auto end = published;
            lock.unlock();
            blocked.clear();
            auto first = end;
            // Visit every ready socket for this frame before starting the
            // next. A stalled socket keeps its own cursor for the next pass.
            for (auto seq = begin; seq < end; ++seq)
            {
                auto const& frame = ring[seq % ring.size()];
                for (auto& p : peers)
                {
                    if (p.fd < 0 || p.next != seq)
                        continue;
                    while (p.next == seq && advance(p, frame))
                    {
                    }
                    if (p.fd >= 0 && p.next == seq)
                    {
                        first = std::min(first, seq);
                        blocked.push_back({p.fd, POLLOUT, 0});
                    }
                }
            }
            lock.lock();
            if (first != consumed[lane])
            {
                consumed[lane] = first;
                space.notify_all();
            }
            if (!blocked.empty() && end == published)
            {
                // Recheck new work and shutdown promptly even on a silent link.
                lock.unlock();
                poll(blocked.data(), blocked.size(), 1);
                lock.lock();
            }
        }
    }

  public:
    void start(std::vector<int> const& sockets, unsigned window,
               std::function<void(unsigned)> onFailure,
               std::chrono::milliseconds sendTimeout = std::chrono::seconds(6))
    {
        // Bound memory even for very large client windows. No fill target:
        // both writers are eligible to send as soon as one frame arrives.
        ring.resize(std::min(window, 256u));
        timeout = sendTimeout;
        lost = std::move(onFailure);
        std::array<std::vector<Cursor>, lanes> groups;
        unsigned next = 0;
        for (unsigned id = 1; id < sockets.size(); ++id)
            if (sockets[id] >= 0)
                groups[next++ % lanes].push_back({id, sockets[id]});
        for (unsigned i = 0; i < lanes; ++i)
            writers[i] = std::thread(&Delivery::run, this, i, std::move(groups[i]));
    }

    bool enqueue(std::string bytes)
    {
        std::unique_lock lock(mutex);
        space.wait(lock, [&] { return stopped || published - oldest() < ring.size(); });
        if (stopped)
            return false;
        ring[published % ring.size()] = std::move(bytes);
        ++published;
        if (sleeping)
            work.notify_all();
        return true;
    }

    bool drain()
    {
        std::unique_lock lock(mutex);
        auto end = published;
        space.wait(lock, [&] { return stopped || oldest() >= end; });
        return oldest() >= end;
    }

    void stop()
    {
        std::lock_guard lock(mutex);
        stopped = true;
        work.notify_all();
        space.notify_all();
    }

    void join()
    {
        stop();
        for (auto& writer : writers)
            if (writer.joinable())
                writer.join();
    }

    ~Delivery() { join(); }
};
}
