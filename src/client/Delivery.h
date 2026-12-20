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
#include <sys/uio.h>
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
  public:
    struct Stats
    {
        uint64_t calls = 0, frames = 0, wouldBlock = 0, queueWaits = 0;
    };

  private:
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
    static constexpr unsigned maxFrames = 32;
    std::array<std::thread, lanes> writers;
    std::array<Stats, lanes> completed{};
    uint64_t queueWaits = 0;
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

    // Gather only frames already published. A single request goes out
    // immediately, and TCP framing is unchanged even across ring wrap.
    bool advance(Cursor& peer, uint64_t end, Stats& stats)
    {
        iovec parts[maxFrames];
        auto count = end - peer.next;
        for (uint64_t i = 0; i < count; ++i)
        {
            auto& frame = ring[(peer.next + i) % ring.size()];
            parts[i] = {frame.data(), frame.size()};
        }
        parts[0].iov_base = static_cast<char*>(parts[0].iov_base) + peer.offset;
        parts[0].iov_len -= peer.offset;
        msghdr msg{};
        msg.msg_iov = parts;
        msg.msg_iovlen = count;
        ssize_t n;
        do
        {
            ++stats.calls;
            n = sendmsg(peer.fd, &msg, MSG_NOSIGNAL | MSG_DONTWAIT);
        } while (n < 0 && errno == EINTR);
        if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK))
        {
            ++stats.wouldBlock;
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
        // A short write can end inside any frame in this group.
        size_t bytes = n;
        for (uint64_t i = 0; i < count; ++i)
        {
            if (bytes < parts[i].iov_len)
            {
                peer.offset += bytes;
                break;
            }
            bytes -= parts[i].iov_len;
            ++peer.next;
            ++stats.frames;
            peer.offset = 0;
        }
        return true;
    }

    void run(unsigned lane, std::vector<Cursor> peers)
    {
        Stats stats;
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
            // Give each ready socket the same bounded group before
            // moving on. A blocked peer retries from its own cursor.
            for (auto seq = begin; seq < end; seq += maxFrames)
            {
                auto limit = std::min(seq + maxFrames, end);
                for (auto& p : peers)
                {
                    if (p.fd < 0 || p.next < seq || p.next >= limit)
                        continue;
                    while (p.next < limit && advance(p, limit, stats))
                    {
                    }
                    if (p.fd >= 0 && p.next < limit)
                    {
                        first = std::min(first, p.next);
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
        completed[lane] = stats;
    }

  public:
    // Read only after joining both writers and all producers.
    Stats stats() const
    {
        Stats total;
        total.queueWaits = queueWaits;
        for (auto const& lane : completed)
        {
            total.calls += lane.calls;
            total.frames += lane.frames;
            total.wouldBlock += lane.wouldBlock;
        }
        return total;
    }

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
        if (!stopped && published - oldest() == ring.size())
            ++queueWaits;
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
