// Adapted for this benchmark. See NOTICE for attribution and changes.
#include <iostream>
#include <string>
#include <thread>
#include <mutex>
#include <condition_variable>
#include <chrono>
#include <map>
#include <set>
#include <vector>
#include <algorithm>
#include <numeric>
#include <cstring>
#include <cerrno>
#include <charconv>
#include <atomic>
#include <optional>
#include <memory>
#include <sys/socket.h>
#include <arpa/inet.h>
#include <netinet/tcp.h>
#include <endian.h>
#include <unistd.h>

#include "workload/YCSB.h"
#include "workload/Transaction.h"

#include "clock.h"
#include "driver.h"

namespace
{
// The original client has one process-wide write sequence. One trial runs per process.
static int MAX_IN_FLIGHT;
static int DURATION_SEC;
static int SEND_INTERVAL_US = 0;
static constexpr int TOTAL_REQUESTS = 0; // duration mode

// Keep payloads and write IDs in the same order regardless of worker scheduling.
static std::mutex g_workloadMutex;
// Each process owns one residue class of write IDs. READs do not create
// gaps in the deterministic server-side batches. ACK IDs stay socket-local.
static uint64_t g_nextWrite = 0;
static uint64_t g_clientIndex = 0;
static uint64_t g_clientCount = 1;
static unsigned g_readPercent = 0;

// ---- Serialization ----
static std::string
serializeRequest(workload::YCSBGenerator& generator, uint64_t requestId, int workerId,
                 uint64_t& writeId)
{
    uint64_t ts =
        std::chrono::duration_cast<std::chrono::microseconds>(
            std::chrono::system_clock::now().time_since_epoch()).count();

    workload::Transaction txn;

    {
        std::lock_guard<std::mutex> lock(g_workloadMutex);
        txn.payload = generator.generateYCSBOp(g_readPercent);
        txn.txnId = txn.payload.compare(0, 5, "READ ") == 0
                        ? requestId
                        : g_nextWrite++ * g_clientCount + g_clientIndex;
    }

    // Reserved only in the subscription metadata, never as a write ID.
    writeId = txn.payload.starts_with("READ ") ? UINT64_MAX : txn.txnId;
    txn.timestamp = ts;
    txn.sender = "client-" + std::to_string(workerId);

    return std::to_string(requestId) + "|" + txn.serialize();
}

static void
sleepBetweenRequests()
{
    if (SEND_INTERVAL_US > 0)
    {
        std::this_thread::sleep_for(
            std::chrono::microseconds(SEND_INTERVAL_US));
    }
}

static bool
sendAll(int fd, const void* data, size_t len)
{
    const char* p = static_cast<const char*>(data);
    size_t sent = 0;

    while (sent < len)
    {
        ssize_t n = send(fd, p + sent, len - sent, MSG_NOSIGNAL);

        if (n < 0 && errno == EINTR)
            continue;
        if (n <= 0)
        {
            return false;
        }

        sent += (size_t)n;
    }

    return true;
}

// ---- Stats ----
struct Stats
{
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
                   secIndex, (unsigned long long)g_clientIndex);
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
               (unsigned long long)g_clientIndex);

        fflush(stderr);
    }
};

struct SharedState
{
    explicit SharedState(unsigned seed, unsigned index) : generator(seed, index) {}
    workload::YCSBGenerator generator;
    std::vector<Endpoint> replicas;
    std::set<unsigned> ready;
    unsigned quorum = 0;
    bool timedViews = false;
    std::atomic<bool> failed{false};

    std::chrono::steady_clock::time_point startTime;

    Stats stats;

    std::atomic<uint64_t> nextRequestId{0};
    std::atomic<uint64_t> totalSent{0}, reads{0};
    std::atomic<uint64_t> totalAcked{0};

    std::atomic<bool> stopRequested{false};
    std::atomic<unsigned> sendersDone{0};
    // Registered before worker threads start. Wake workers on sibling socket failure.
    std::vector<std::pair<std::mutex*, std::condition_variable*>> waiters;
    void fail()
    {
        failed = true;
        stop();
    }
    void stop()
    {
        stopRequested = true;
        for (auto const& [mutex, waiter] : waiters)
        {
            std::lock_guard<std::mutex> lock(*mutex);
            waiter->notify_all();
        }
    }
};

struct ClientWorker
{
    int workerId;
    // Only the ACK reader switches the response socket. Keep descriptors
    // open until it joins, even if the writer observes a disconnect first.
    std::vector<int> sockets;
    std::set<unsigned> live;
    std::mutex sending;
    SharedState* shared = nullptr;

    std::mutex mu;
    std::condition_variable cv;
    struct Pending
    {
        std::chrono::steady_clock::time_point sent;
        uint64_t writeId;
    };
    std::map<uint64_t, Pending> inFlight;

    std::atomic<bool> done{false};

    int connectToReplica(std::string const& ip, int port)
    {
        int socketFd = socket(AF_INET, SOCK_STREAM, 0);

        if (socketFd < 0)
        {
            perror("socket");
            return -1;
        }

        int noDelay = 1;
        if (setsockopt(socketFd, IPPROTO_TCP, TCP_NODELAY,
                       &noDelay, sizeof(noDelay)) < 0)
        {
            perror("setsockopt TCP_NODELAY");
            close(socketFd);
            return -1;
        }

        // A stopped VM may leave TCP open. Bound individual worker waits so
        // a silent endpoint cannot block all the surviving connections.
        timeval limit{6, 0};
        if (shared->quorum < shared->replicas.size() &&
            (setsockopt(socketFd, SOL_SOCKET, SO_SNDTIMEO, &limit, sizeof(limit)) ||
             setsockopt(socketFd, SOL_SOCKET, SO_RCVTIMEO, &limit, sizeof(limit))))
        {
            close(socketFd);
            return -1;
        }

        sockaddr_in addr{};
        addr.sin_family = AF_INET;
        addr.sin_port   = htons(port);

        if (inet_pton(AF_INET, ip.c_str(), &addr.sin_addr) != 1)
        {
            fprintf(stderr, "Worker %d: invalid IP address: %s\n",
                    workerId, ip.c_str());
            close(socketFd);
            return -1;
        }

        if (connect(socketFd, (sockaddr*)&addr, sizeof(addr)) < 0)
        {
            fprintf(stderr, "Worker %d: failed to connect to %s:%d\n",
                    workerId, ip.c_str(), port);
            close(socketFd);
            return -1;
        }

        return socketFd;
    }

    bool reserveRequest(uint64_t& requestId)
    {
        if (DURATION_SEC > 0)
        {
            auto elapsed =
                std::chrono::duration_cast<std::chrono::seconds>(
                    std::chrono::steady_clock::now() - shared->startTime).count();

            if (elapsed >= DURATION_SEC)
            {
                return false;
            }

            requestId = shared->nextRequestId.fetch_add(1);
            return true;
        }

        requestId = shared->nextRequestId.fetch_add(1);

        if (requestId >= (uint64_t)TOTAL_REQUESTS)
        {
            return false;
        }

        return true;
    }

    bool sendRequest(uint64_t requestId)
    {
        uint64_t writeId;
        auto data = serializeRequest(shared->generator, requestId, workerId, writeId);
        uint32_t lenNet = htonl(data.size());
        data.insert(0, reinterpret_cast<char const*>(&lenNet), sizeof(lenNet));

        // A subscription must follow every write it names on the same socket.
        std::lock_guard writer(sending);
        {
            std::lock_guard lock(mu);
            inFlight.emplace(requestId, Pending{std::chrono::steady_clock::now(), writeId});
        }
        for (auto it = live.begin(); it != live.end();)
        {
            int fd = sockets[*it];
            if (sendAll(fd, data.data(), data.size()))
                ++it;
            else
            {
                shutdown(fd, SHUT_RDWR);
                it = live.erase(it);
            }
        }
        if (live.size() < shared->quorum)
        {
            shared->fail();
            return false;
        }
        ++shared->totalSent;
        if (writeId == UINT64_MAX)
            ++shared->reads;
        return true;
    }

    unsigned nextAckStream(unsigned previous)
    {
        std::lock_guard writer(sending);
        if (previous)
        {
            shutdown(sockets[previous], SHUT_RDWR);
            live.erase(previous);
        }
        while (live.size() >= shared->quorum)
        {
            unsigned id = *live.begin();
            if (id == 1)
                return id;
            // Re-register only outstanding request IDs. Writes have already
            // reached this replica on its individual request stream.
            uint32_t header[2] = {};
            std::vector<uint64_t> ids;
            {
                std::lock_guard lock(mu);
                header[1] = htonl(inFlight.size());
                for (auto const& [request, pending] : inFlight)
                {
                    ids.push_back(htobe64(request));
                    ids.push_back(htobe64(pending.writeId));
                }
            }
            if (sendAll(sockets[id], header, sizeof(header)) &&
                sendAll(sockets[id], ids.data(), ids.size() * sizeof(uint64_t)))
            {
                fprintf(stderr, "Worker %d switched ACKs to replica %u\n", workerId, id);
                return id;
            }
            live.erase(id);
        }
        shared->fail();
        return 0;
    }

    void onAck(uint64_t requestId)
    {
        auto now = std::chrono::steady_clock::now();

        {
            std::lock_guard<std::mutex> lock(mu);

            auto it = inFlight.find(requestId);

            if (it != inFlight.end())
            {
                int64_t latUs =
                    std::chrono::duration_cast<std::chrono::microseconds>(
                        now - it->second.sent).count();

                shared->stats.record(latUs);
                shared->totalAcked.fetch_add(1);

                inFlight.erase(it);
            }
        }

        cv.notify_one();
    }

    void run()
    {
        sockets.resize(shared->replicas.size() + 1, -1);
        for (unsigned id : shared->ready)
        {
            auto const& endpoint = shared->replicas[id - 1];
            sockets[id] = connectToReplica(endpoint.ip, endpoint.clientPort);
            if (sockets[id] >= 0)
                live.insert(id);
        }
        unsigned source = nextAckStream(0);
        std::thread ackThread([this, source]() mutable {
            while (source && !done.load())
            {
                uint64_t ackNet;
                size_t received = 0;
                while (received < sizeof(ackNet) && !done.load())
                {
                    auto bytes = reinterpret_cast<char*>(&ackNet);
                    auto n = recv(sockets[source], bytes + received, sizeof(ackNet) - received,
                                  MSG_WAITALL);
                    if (n < 0 && errno == EINTR)
                        continue;
                    if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK))
                    {
                        // A view change can also delay all ACKs. Never remove
                        // a required voter based on a read timeout alone.
                        std::lock_guard writer(sending);
                        if (shared->timedViews || live.size() <= shared->quorum)
                            continue;
                    }
                    if (n <= 0)
                        break;
                    received += n;
                }
                if (received == sizeof(ackNet))
                    onAck(be64toh(ackNet));
                else if (!done.load())
                    source = nextAckStream(source);
            }
        });

        while (!shared->stopRequested.load())
        {
            uint64_t requestId = 0;

            {
                std::unique_lock<std::mutex> lock(mu);

                // A full worker window can contain the final incomplete
                // group. Wake at the send deadline even if no ACK is due.
                auto deadline = shared->startTime + std::chrono::seconds(DURATION_SEC);
                if (!cv.wait_until(lock, deadline, [this]() {
                    return shared->stopRequested.load() ||
                           (int)inFlight.size() < MAX_IN_FLIGHT;
                }))
                    break;

                if (shared->stopRequested.load())
                {
                    break;
                }
            }

            if (!reserveRequest(requestId))
                break;

            if (!sendRequest(requestId))
            {
                break;
            }

            sleepBetweenRequests();
        }

        ++shared->sendersDone;
        // Wait for all ACKs for this worker.
        {
            std::unique_lock<std::mutex> lock(mu);

            cv.wait(lock, [this]() {
                return inFlight.empty() || shared->stopRequested.load();
            });
        }

        done.store(true);

        for (int fd : sockets)
            if (fd >= 0)
                shutdown(fd, SHUT_RDWR);
        ackThread.join();
        for (int fd : sockets)
            if (fd >= 0)
                close(fd);
    }
};

} // namespace

// Run the local share of the configured client workload.
// Surviving workers continue the same write sequence through replica loss.
Trial
runWorkload(Config const& config, std::set<unsigned> const& ready, unsigned index,
            uint64_t startMs, DrainTarget const& target)
{
    using namespace std::chrono_literals;
    SharedState shared(config.workloadSeed, index);
    shared.replicas = config.replicas;
    shared.ready = ready;
    shared.quorum = config.quorum();
    shared.timedViews = config.protocol == "iths";
    MAX_IN_FLIGHT = config.inFlight / config.clientThreads;
    DURATION_SEC = config.warmup + config.seconds + config.cooldown;
    g_readPercent = config.readPercent;
    g_clientIndex = index;
    g_clientCount = config.clients();
    std::vector<ClientWorker> workers(config.clientThreads / config.clients());
    std::vector<std::thread> threads;
    for (unsigned i = 0; i < workers.size(); ++i)
    {
        workers[i].workerId = i;
        workers[i].shared = &shared;
        shared.waiters.emplace_back(&workers[i].mu, &workers[i].cv);
    }
    if (startMs)
        std::this_thread::sleep_until(std::chrono::system_clock::time_point{std::chrono::milliseconds(startMs)});
    auto actualStart = unixMs();
    if (startMs && actualStart > startMs + 1000)
        throw std::runtime_error("Missed scheduled start by over one second");
    fprintf(stderr, "[CLIENT_START] index=%u unix_ms=%llu\n", index, (unsigned long long)actualStart);
    shared.startTime = std::chrono::steady_clock::now();
    auto start = shared.startTime + std::chrono::seconds(config.warmup);
    shared.stats.measureFrom = start;
    shared.stats.measureUntil = start + std::chrono::seconds(config.seconds);
    auto end = shared.startTime + std::chrono::seconds(DURATION_SEC);
    for (auto& worker : workers)
        threads.emplace_back(&ClientWorker::run, &worker);

    // A timed run can end mid-group. Wait for every complete group, without
    // padding the last one or waiting for ACKs it cannot receive.
    int second = 1;
    std::optional<uint64_t> expected;
    std::exception_ptr failure;
    // A silent IT-HS leader can cost a full 10-Delta view per group.
    // Draining does not extend the measurement interval.
    auto drain = 15s;
    if (shared.timedViews)
    {
        uint64_t groups = 1 + config.inFlight / config.batchSize;
        auto views = 1 + (config.count() - 1) / 3;
        auto budget = groups * (10 * views + 2) * config.deltaMs / 1000 + 2;
        drain = std::min(180s, std::max(15s, std::chrono::seconds(budget)));
    }
    while (!shared.failed && std::chrono::steady_clock::now() < end + drain)
    {
        if (second <= DURATION_SEC &&
            std::chrono::steady_clock::now() >= shared.startTime + std::chrono::seconds(second))
            shared.stats.reportSecondWindow(shared.startTime, second++);
        if (shared.sendersDone == workers.size())
        {
            if (!expected)
            {
                try
                {
                    expected = shared.reads + target(shared.totalSent - shared.reads);
                }
                catch (...)
                {
                    failure = std::current_exception();
                    break;
                }
            }
            if (shared.totalAcked == *expected)
                break;
        }
        std::this_thread::sleep_for(5ms);
    }
    shared.stop();
    for (auto& t : threads)
        t.join();

    if (failure)
        std::rethrow_exception(failure);
    if (shared.failed || !expected || shared.totalAcked != *expected)
        throw std::runtime_error("Client failed or complete groups did not drain");
    while (second <= DURATION_SEC)
        shared.stats.reportSecondWindow(shared.startTime, second++);
    return {shared.totalSent, shared.totalAcked, shared.stats.measured, shared.reads,
            shared.stats.latencyUs, actualStart};
}
