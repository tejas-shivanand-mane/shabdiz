#include "replica.h"

#ifdef ENABLE_CRASH_INJECTION
#include <cstdio>
#include <cstdlib>

void
Replica::scheduleCrash(std::string const& role, unsigned second, unsigned cutoff)
{
    if ((role != "leader" && role != "non_leader") || !second || second >= cutoff)
        throw std::invalid_argument("Invalid crash schedule");
    targetLeader = role == "leader";
    crashSecond = second;
    // Request IDs interleave the global YCSB worker IDs. Only the first
    // frame on client zero's connection starts the local monotonic clock.
    ingress.firstRequest = [this, second, cutoff](uint64_t request, Clock::time_point start) {
        if (request % config.clientThreads >= config.clientThreads / config.clients())
            return;
        network.post([this, second, cutoff, start] {
            due = start + std::chrono::seconds(second);
            expires = start + std::chrono::seconds(cutoff);
            if (!targetLeader)
                network.at(due, [this] {
                    waitingForFollower = true;
                    checkRole();
                });
            network.at(expires, [] {
                throw std::runtime_error("Missed requested crash role");
            });
        });
    };
}

void
Replica::checkCrash(bool proposing, uint64_t slot, uint64_t view, unsigned leader) const
{
    if (!crashSecond || proposing != targetLeader || proposing != (leader == self) ||
        !leader || due == Clock::time_point{})
        return;
    auto now = Clock::now();
    if (now < due || now >= expires)
        return;
    // Record the very same monotonic interval used by the eligibility check.
    auto start = due - std::chrono::seconds(crashSecond);
    auto elapsed = std::chrono::duration_cast<std::chrono::microseconds>(now - start);
    std::fprintf(stderr, "[CRASH] second=%u replica=%u unix_ms=%llu role=%s leader=%u "
                         "slot=%llu view=%llu replica_elapsed_us=%lld\n",
                 crashSecond, self, (unsigned long long)unixMs(),
                 proposing ? "leader" : "non_leader", leader,
                 (unsigned long long)slot, (unsigned long long)view, (long long)elapsed.count());
    std::fflush(stderr);
    std::_Exit(99);
}
#endif
Replica::Replica(Config const& cfg, unsigned id, Network& transport, std::string const& keyDir)
    : config(cfg), self(id), network(transport),
      committed(cfg.clientThreads), cache(cfg.batchSize, cfg.clientThreads),
      ingress(cfg, transport, [this] {
          protocol->inputAvailable();
#ifdef ENABLE_CRASH_INJECTION
          checkRole();
#endif
      })
{
    protocol = makeProtocol(*this, keyDir);
}

void
Replica::ready()
{
    protocol->start();
    ingress.start(config.replicas.at(self - 1), config.clients());
    network.send(0, Writer(Tag::Ready).bytes);
}

uint64_t
Replica::sequence(std::string const& batch) const
{
    return std::stoull(batch);
}

bool
Replica::valid(std::string const& batch)
{
    auto data = cache.get(batch);
    return data && (data->sequence != executed + 1 || data->before == committed);
}

bool
Replica::follows(std::string const& child, std::string const& parent)
{
    if (parent.empty())
        return sequence(child) == executed + 1 && valid(child);
    auto prior = cache.get(parent);
    if (!prior)
        return false;
    auto expected = prior->after;
    auto data = cache.get(child);
    return data && data->sequence == sequence(parent) + 1 && data->before == expected;
}

std::optional<std::string>
Replica::input(uint64_t seq, std::string const& parent)
{
    // The window bounds speculative depth, independently of client concurrency.
    if (seq <= executed || seq - executed > config.inputWindowBatches)
        return {};
    auto next = committed;
    if (seq != executed + 1)
    {
        auto prior = cache.get(parent);
        if (!prior || prior->sequence != seq - 1)
            return {};
        next = prior->after;
    }
    workload::TransactionBatch batch;
    if (!ingress.window.select(next, batch))
        return {};
    auto data = workload::batchHeader(seq, next) + batch.serialize();
    if (!valid(data))
        throw std::runtime_error("Invalid leader batch or batch exceeds 90000 bytes");
    return data;
}

void
Replica::commit(std::string const& batch)
{
    auto data = cache.get(batch);
    if (!data || data->sequence != executed + 1 || data->before != committed)
        throw std::runtime_error("Invalid or out-of-order decision");
    workload::applyBatch(*data, values);
    applied += data->ops.size();
    history = digest(history + batch);
    auto acks = ingress.window.finish(*data);
    committed = data->after;
    ++executed;
    ingress.reply(std::move(acks));
}

void
Replica::reportIfFinished()
{
    if (!sent || resultSent || ingress.closed != config.clients() ||
        executed < *sent / config.batchSize)
        return;
    if (!ingress.window.drained())
        throw std::runtime_error("Missing client frames or undrained complete batch");
    Writer result(Tag::Result);
    result.u64(ingress.received);
    result.u64(executed);
    result.u64(applied);
    result.string(executed ? history : digest(""));
    result.u64(proposals);
    result.u64(emptyProposals);
    result.u64(early);
    auto delay = network.delayStats();
    result.u64(delay.frames);
    result.u64(delay.totalNs);
    network.send(0, result.bytes);
    resultSent = true;
    network.allowPeerShutdown();
}

void
Replica::receive(unsigned from, Tag tag, Reader& frame)
{
    if (from != 0 && tag == Tag::Consensus)
        protocol->receive(from, frame);
    else if (from == 0 && tag == Tag::Finish && !sent)
    {
        sent = frame.u64(); // committed writes only
        frame.finish();
        protocol->workloadFinished(*sent / config.batchSize);
    }
    else if (from == 0 && tag == Tag::Stop)
    {
        frame.finish();
        if (sent && !resultSent)
            throw std::runtime_error(
                "Stopped before verification. Executed batches " + std::to_string(executed) +
                "/" + std::to_string(*sent / config.batchSize) + ", closed client streams " +
                std::to_string(ingress.closed) + "/" + std::to_string(config.clients()));
        network.finish();
    }
    else
        throw std::runtime_error("Unexpected replica message");
#ifdef ENABLE_CRASH_INJECTION
    checkRole();
#endif
    reportIfFinished();
}

void
Replica::tick()
{
    if (!resultSent)
    {
        protocol->tick();
#ifdef ENABLE_CRASH_INJECTION
        checkRole();
#endif
        reportIfFinished();
    }
}
