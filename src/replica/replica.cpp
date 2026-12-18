#include "replica.h"

Replica::Replica(Config const& cfg, unsigned id, Network& transport, std::string const& keyDir)
    : config(cfg), self(id), network(transport),
      cache(cfg.batchSize),
      ingress(cfg, id, transport, [this] {
          stage();
          protocol->inputAvailable();
      })
{
    protocol = makeProtocol(*this, keyDir);
}

void
Replica::ready()
{
    protocol->start();
    ingress.start(config.replicas.at(self - 1), config.clientThreads);
    network.send(0, Writer(Tag::Ready).bytes);
}

uint64_t
Replica::sequence(std::string const& batch) const
{
    return std::stoull(batch) / config.batchSize + 1;
}

bool
Replica::valid(std::string const& batch)
{
    // All modes use the same single-pass parser, including the
    // consecutive write ID and batch alignment checks.
    return batch.size() <= 90000 && cache.get(batch);
}

void
Replica::stage()
{
    workload::TransactionBatch input;
    while (ingress.window.take(input))
    {
        auto seq = input.transactions.front().txnId / config.batchSize + 1;
        auto data = input.serialize();
        if (data.size() > 90000)
            throw std::runtime_error("Batch exceeds 90000 bytes. Reduce batch_size.");
        if (!valid(data))
            throw std::runtime_error("Invalid local client group");
        pending.emplace(seq, std::move(data));
    }
}

std::optional<std::string>
Replica::input(uint64_t seq)
{
    // A vote can make the leader eligible before the ready callback runs.
    if (!pending.count(seq))
        stage();
    auto it = pending.find(seq);
    if (it == pending.end())
        return {};
    return it->second;
}

void
Replica::commit(std::string const& batch)
{
    auto data = cache.get(batch);
    if (!data || sequence(batch) != executed + 1)
        throw std::runtime_error("Invalid or out-of-order decision");
    auto local = pending.find(executed + 1);
    if (local != pending.end() && local->second != batch)
        throw std::runtime_error("Decision differs from client input");
    workload::applyBatch(*data, values);
    applied += data->size();
    history = digest(history + batch);
    auto acks = ingress.window.finish(executed); // zero-based client group
    pending.erase(++executed);
    if (!acks.empty() && workload::sendCommittedAcks(acks))
        throw std::runtime_error("Client ACK failed");
}

void
Replica::reportIfFinished()
{
    if (!sent || resultSent || ingress.closed != config.clientThreads ||
        executed < *sent / config.batchSize)
        return;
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
        // A faster load generator can leave more than two partial groups
        // queued behind a slower one. All complete groups already have ACKs.
        if (config.clients() > 1)
            ingress.window.closeTail(*sent / config.batchSize);
        protocol->workloadFinished(*sent / config.batchSize);
    }
    else if (from == 0 && tag == Tag::Stop)
    {
        frame.finish();
        if (sent && !resultSent)
            throw std::runtime_error(
                "Stopped before verification. Executed batches " + std::to_string(executed) +
                "/" + std::to_string(*sent / config.batchSize) + ", closed client streams " +
                std::to_string(ingress.closed) + "/" + std::to_string(config.clientThreads));
        network.finish();
    }
    else
        throw std::runtime_error("Unexpected replica message");
    reportIfFinished();
}

void
Replica::tick()
{
    if (!resultSent)
    {
        protocol->tick();
        reportIfFinished();
    }
}
