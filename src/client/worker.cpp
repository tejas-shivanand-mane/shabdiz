// Adapted for this benchmark. See NOTICE for attribution and changes.
#include "clock.h"
#include "driver.h"
#include "Confirmations.h"
#include "Delivery.h"
#include "workload/YCSB.h"
#include "workload/Transaction.h"

#include <algorithm>
#include <array>
#include <atomic>
#include <cerrno>
#include <condition_variable>
#include <cstdio>
#include <cstring>
#include <ctime>
#include <mutex>
#include <numeric>
#include <thread>
#include <arpa/inet.h>
#include <endian.h>
#include <netinet/tcp.h>
#include <poll.h>
#include <sys/socket.h>
#include <unistd.h>

namespace
{
// ---- Stats ----
struct Stats
{
    unsigned clientIndex;
    struct Sample
    {
        std::chrono::steady_clock::time_point ackTime;
        int64_t latUs;
    };

    std::mutex mu;
    std::vector<Sample> samples;
    uint64_t measured = 0, latencyUs = 0;
    std::chrono::steady_clock::time_point measureFrom, measureUntil;

    void record(int64_t latencyUs)
    {
        std::lock_guard<std::mutex> lock(mu);
        auto now = std::chrono::steady_clock::now();
        if (now >= measureFrom && now < measureUntil)
        {
            ++measured;
            this->latencyUs += latencyUs;
        }
        samples.push_back({now, latencyUs});
    }

    void reportSecondWindow(
        std::chrono::steady_clock::time_point runStart,
        int secIndex)
    {
        auto windowEnd   = runStart + std::chrono::seconds(secIndex);

        std::vector<int64_t> windowLatUs;

        {
            std::lock_guard<std::mutex> lock(mu);

            // ACKs are timestamped under this lock in chronological order.
            // Retain only the current bucket, even in long cloud experiments.
            auto stop = std::lower_bound(samples.begin(), samples.end(), windowEnd,
                [](Sample const& s, auto t) { return s.ackTime < t; });
            for (auto it = samples.begin(); it != stop; ++it)
                windowLatUs.push_back(it->latUs);
            samples.erase(samples.begin(), stop);
        }

        if (windowLatUs.empty())
        {
            fprintf(stderr, "[CLIENT_SEC] sec=%d requests=0 throughput=0 "
                   "avg_latency_ms=nan p50_latency_ms=nan "
                   "p99_latency_ms=nan p999_latency_ms=nan latency_sum_us=0 index=%llu\n",
                   secIndex, (unsigned long long)clientIndex);
            fflush(stderr);
            return;
        }

        std::sort(windowLatUs.begin(), windowLatUs.end());

        int n = (int)windowLatUs.size();

        double meanMs =
            std::accumulate(windowLatUs.begin(), windowLatUs.end(), 0LL)
            / (double)n / 1000.0;

        double p50Ms =
            windowLatUs[n / 2] / 1000.0;

        double p99Ms =
            windowLatUs[std::min((int)(n * 0.99), n - 1)] / 1000.0;

        double p999Ms =
            windowLatUs[std::min((int)(n * 0.999), n - 1)] / 1000.0;

        double throughput = (double)n; // one-second window

        fprintf(stderr, "[CLIENT_SEC] sec=%d requests=%d throughput=%.0f "
               "avg_latency_ms=%.3f p50_latency_ms=%.3f "
               "p99_latency_ms=%.3f p999_latency_ms=%.3f latency_sum_us=%lld index=%llu\n",
               secIndex,
               n,
               throughput,
               meanMs,
               p50Ms,
               p99Ms,
               p999Ms, std::accumulate(windowLatUs.begin(), windowLatUs.end(), 0LL),
               (unsigned long long)clientIndex);

        fflush(stderr);
    }
};

// Connect once per replica and client process, before the scheduled start.
// All local YCSB workers share these full-duplex connections.
int connectToReplica(Endpoint const& endpoint)
{
    int fd = socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0)
        return -1;
    sockaddr_in address{};
    address.sin_family = AF_INET;
    address.sin_port = htons(endpoint.clientPort);
    int one = 1;
    timeval timeout{6, 0};
    if (setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one)) ||
        setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &timeout, sizeof(timeout)) ||
        inet_pton(AF_INET, endpoint.ip.c_str(), &address.sin_addr) != 1 ||
        connect(fd, reinterpret_cast<sockaddr*>(&address), sizeof(address)))
    {
        close(fd);
        return -1;
    }
    return fd;
}

struct Session
{
    Config const& config;
    unsigned index;
    workload::YCSBGenerator generator;
    std::mutex generatorMutex;
    bool collectionMarked = false; // protected by generatorMutex
    Stats stats;
    Clock::time_point startTime, end;
#ifdef ENABLE_CRASH_INJECTION
    // Workload socket observations use the same clock as the ACK buckets.
    // The control connection can report a disconnect only at drain time.
    std::vector<std::pair<unsigned, Clock::time_point>> disconnects;
#endif
    std::atomic<uint64_t> totalSent{0}, reads{0}, totalAcked{0};
    std::atomic<unsigned> sendersDone{0};
    std::atomic<bool> failed{false}, closing{false};

    std::vector<int> sockets;
    std::set<unsigned> live;
    client::Delivery delivery;
    std::mutex mutex;
    std::condition_variable space;
    bool stopped = false;
    unsigned reserved = 0;
    client::Confirmations pending;
    unsigned const maxAsync;

    Session(Config const& c, unsigned clientIndex, std::set<unsigned> const& ready)
        : config(c), index(clientIndex), generator(c.workloadSeed, index),
          sockets(c.count() + 1, -1), pending(c.count()), maxAsync(c.inFlight / c.clients())
    {
        stats.clientIndex = index;
#ifdef ENABLE_CRASH_INJECTION
        if (!index)
            disconnects.reserve(c.count());
#endif
        for (unsigned id : ready)
        {
            sockets[id] = connectToReplica(c.replicas[id - 1]);
            if (sockets[id] >= 0)
                live.insert(id);
        }
    }

    ~Session()
    {
        delivery.join();
        for (int fd : sockets)
            if (fd >= 0)
                close(fd);
    }

    void stop()
    {
        delivery.stop();
        std::lock_guard lock(mutex);
        stopped = true;
        space.notify_all();
    }

    void disconnect(unsigned id)
    {
        {
            std::lock_guard lock(mutex);
            if (closing || !live.erase(id))
                return;
#ifdef ENABLE_CRASH_INJECTION
            if (!index)
                disconnects.emplace_back(id, Clock::now());
#endif
            shutdown(sockets[id], SHUT_RDWR);
            if (live.size() >= config.quorum())
                return;
            failed = true;
        }
        stop();
    }

    // max-async is shared across this client's workers. A slot stays occupied
    // through transmission and until f+1 distinct replicas confirm this ID.
    void generate(unsigned worker)
    {
        uint64_t nextRequest = 0, nextWrite = 0;
        for (;;)
        {
            uint64_t requestId = nextRequest * config.clientThreads + worker;
            {
                std::unique_lock lock(mutex);
                space.wait_until(lock, end, [&] { return stopped || pending.size() + reserved < maxAsync; });
                if (stopped || Clock::now() >= end)
                    break;
                ++reserved;
            }
            ++nextRequest;
            workload::Transaction txn;
            txn.timestamp = std::chrono::duration_cast<std::chrono::microseconds>(
                std::chrono::system_clock::now().time_since_epoch()).count();
            txn.sender = "client-" + std::to_string(worker);
            {
                std::lock_guard lock(generatorMutex);
                txn.payload = generator.generateYCSBOp(config.readPercent);
                if (config.collectRounds && !index && !collectionMarked && txn.payload.starts_with("UPDATE "))
                {
                    auto elapsed = Clock::now() - startTime;
                    if (elapsed >= std::chrono::seconds(config.collectAfter))
                    {
                        collectionMarked = true;
                        txn.sender += workload::collectionMarker;
                        auto us = std::chrono::duration_cast<std::chrono::microseconds>(elapsed).count();
                        fprintf(stderr, "[COLLECTION_TRIGGER] elapsed_us=%lld\n", (long long)us);
                    }
                }
            }
            bool read = txn.payload.starts_with("READ ");
            txn.txnId = read ? requestId : nextWrite++ * config.clientThreads + worker;
            auto data = std::to_string(requestId) + "|" + txn.serialize();
            uint32_t length = htonl(data.size());
            data.insert(0, reinterpret_cast<char const*>(&length), sizeof(length));
            {
                std::lock_guard lock(mutex);
                --reserved;
                pending.submit(requestId, Clock::now());
            }
            if (!delivery.enqueue(std::move(data)))
                break;
            ++totalSent;
            if (read)
                ++reads;
        }
        ++sendersDone;
    }

    // Drain every reply stream, including late responses to completed IDs.
    // TCP may split a 64-bit reply or deliver many replies in a single read.
    void receive()
    {
        std::vector<pollfd> peers(sockets.size());
        for (size_t i = 0; i < sockets.size(); ++i)
            peers[i] = {sockets[i], POLLIN, 0};
        std::vector<std::array<char, 8192>> buffers(sockets.size());
        std::vector<size_t> used(sockets.size());
        size_t open = 0;
        for (auto const& peer : peers)
            open += peer.fd >= 0;
        auto deadline = Clock::time_point::max();
        while (open && !failed)
        {
            if (closing && deadline == Clock::time_point::max())
                deadline = Clock::now() + std::chrono::seconds(2);
            if (Clock::now() >= deadline)
                break;
            if (poll(peers.data(), peers.size(), 10) < 0)
            {
                if (errno == EINTR)
                    continue;
                failed = true;
                stop();
                break;
            }
            for (unsigned id = 1; id < peers.size(); ++id)
            {
                auto& peer = peers[id];
                if (!peer.revents)
                    continue;
                auto& buf = buffers[id];
                auto& count = used[id];
                auto n = recv(peer.fd, buf.data() + count, buf.size() - count, MSG_DONTWAIT);
                if (n < 0 && (errno == EINTR || errno == EAGAIN || errno == EWOULDBLOCK))
                    continue;
                if (n <= 0)
                {
                    disconnect(id);
                    peer.fd = -1;
                    --open;
                    continue;
                }
                count += n;
                size_t pos = 0;
                bool freed = false;
                {
                    std::lock_guard lock(mutex);
                    while (pos + sizeof(uint64_t) <= count)
                    {
                        uint64_t wire;
                        std::memcpy(&wire, buf.data() + pos, sizeof(wire));
                        pos += sizeof(wire);
                        pending.reply(id, be64toh(wire), [&](auto sent) {
                            stats.record(std::chrono::duration_cast<std::chrono::microseconds>(
                                Clock::now() - sent).count());
                            ++totalAcked;
                            freed = true;
                        });
                    }
                }
                if (freed)
                    space.notify_all();
                count -= pos;
                std::memmove(buf.data(), buf.data() + pos, count);
            }
        }
    }
};
}

// One persistent network session per client process. The workload generator
// and measurement clock are shared by all protocols.
Trial
runWorkload(Config const& config, std::set<unsigned> const& ready, unsigned index,
            uint64_t startMs, Drained const& drained)
{
    using namespace std::chrono_literals;
    Session shared(config, index, ready);
    if (shared.live.size() < config.quorum())
        throw std::runtime_error("Not enough replica connections");
    auto senders = config.clientThreads / config.clients();
    if (startMs)
        std::this_thread::sleep_until(std::chrono::system_clock::time_point{std::chrono::milliseconds(startMs)});
    auto actualStart = unixMs();
    if (startMs && actualStart > startMs + 1000)
        throw std::runtime_error("Missed scheduled start by over one second");
    fprintf(stderr, "[CLIENT_START] index=%u unix_ms=%llu\n", index, (unsigned long long)actualStart);
    auto cpuStart = std::clock();
    shared.startTime = std::chrono::steady_clock::now();
    auto start = shared.startTime + std::chrono::seconds(config.warmup);
    shared.stats.measureFrom = start;
    shared.stats.measureUntil = start + std::chrono::seconds(config.seconds);
    int duration = config.warmup + config.seconds + config.cooldown;
    auto end = shared.end = shared.startTime + std::chrono::seconds(duration);
    shared.delivery.start(shared.sockets, shared.maxAsync,
                          [&](unsigned id) { shared.disconnect(id); });
    std::thread reader(&Session::receive, &shared);
    std::vector<std::thread> threads;
    for (unsigned i = 0; i < senders; ++i)
        threads.emplace_back(&Session::generate, &shared, index * senders + i);

    // A timed run can end mid-group. Wait for every complete group, without
    // padding the last one or waiting for ACKs it cannot receive.
    int second = 1;
    bool complete = false;
    std::exception_ptr failure;
    // A silent IT-HS leader can cost a full 10-Delta view per group.
    // Draining does not extend the measurement interval.
    auto drain = 15s;
    if (config.protocol == "iths")
    {
        uint64_t groups = 1 + config.inFlight / config.batchSize;
        auto views = 1 + (config.count() - 1) / 3;
        auto budget = groups * (10 * views + 2) * config.deltaMs / 1000 + 2;
        drain = std::min(180s, std::max(15s, std::chrono::seconds(budget)));
    }
    bool flushed = false;
    while (!shared.failed && std::chrono::steady_clock::now() < end + drain)
    {
        if (second <= duration &&
            std::chrono::steady_clock::now() >= shared.startTime + std::chrono::seconds(second))
            shared.stats.reportSecondWindow(shared.startTime, second++);
        if (shared.sendersDone == senders)
        {
            // Completion at f+1 can precede delivery to slow replicas.
            if (!flushed)
                flushed = shared.delivery.drain();
            if (!flushed || shared.failed)
                break;
            try
            {
                complete = drained(shared.totalSent, shared.reads, shared.totalAcked);
                if (complete)
                    break;
            }
            catch (...)
            {
                failure = std::current_exception();
                break;
            }
        }
        std::this_thread::sleep_for(5ms);
    }
    shared.closing = true;
    shared.stop();
    for (auto& t : threads)
        t.join();
    shared.delivery.join();
    auto io = shared.delivery.stats();
    auto cpuSeconds = double(std::clock() - cpuStart) / CLOCKS_PER_SEC;
    auto wallSeconds = std::chrono::duration<double>(Clock::now() - shared.startTime).count();
    fprintf(stderr, "[CLIENT_DELIVERY] index=%u frames=%llu send_calls=%llu "
            "would_block=%llu queue_waits=%llu cpu_seconds=%.3f wall_seconds=%.3f\n", index,
            (unsigned long long)io.frames, (unsigned long long)io.calls,
            (unsigned long long)io.wouldBlock, (unsigned long long)io.queueWaits,
            cpuSeconds, wallSeconds);
    // End requests on every stream. Allow late replies to drain without
    // extending the measurement or waiting for all replicas to commit.
    for (int fd : shared.sockets)
        if (fd >= 0)
            shutdown(fd, SHUT_WR);
    reader.join();
#ifdef ENABLE_CRASH_INJECTION
    // Defer log I/O until both the reader and the writers have stopped.
    for (auto const& [id, when] : shared.disconnects)
    {
        auto elapsed = std::chrono::duration_cast<std::chrono::microseconds>(when - shared.startTime);
        fprintf(stderr, "[CLIENT_DISCONNECT] replica=%u elapsed_us=%lld\n", id, (long long)elapsed.count());
    }
#endif

    if (failure)
        std::rethrow_exception(failure);
    if (shared.failed || !complete)
        throw std::runtime_error("Client failed or complete groups did not drain");
    while (second <= duration)
        shared.stats.reportSecondWindow(shared.startTime, second++);
    return {shared.totalSent, shared.totalAcked, shared.stats.measured, shared.reads,
            shared.stats.latencyUs, actualStart};
}
