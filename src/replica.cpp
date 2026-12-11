#include "replica.h"
#include "workload.h"

Replica::Replica(Config const& cfg, unsigned id, Network& transport)
    : config(cfg), self(id), network(transport), values(workload::keyCount)
{
    protocol = config.protocol == "shabdiz" ? makeShabdiz(*this) : makeForgetIT(*this);
}

void
Replica::ready()
{
    network.send(0, Writer(Tag::Ready).bytes);
}

uint64_t
Replica::sequence(std::string const& batch) const
{
    return workload::sequence(batch, config.batchSize);
}

std::optional<std::string>
Replica::input(uint64_t seq) const
{
    auto it = pending.find(seq);
    if (it == pending.end())
        return {};
    return it->second;
}

void
Replica::commit(std::string const& batch)
{
    auto seq = sequence(batch);
    if (seq != executed + 1)
        throw std::runtime_error("Duplicate or out-of-order decision");
    auto local = pending.find(seq);
    if (local != pending.end() && local->second != batch)
        throw std::runtime_error("Decision differs from client input");
    workload::apply(batch, values);
    history = digest(history + batch);
    executed = seq;
    pending.erase(seq);
    network.pauseClient(false);
    if (self == 1)
    {
        Writer ack(Tag::Ack);
        ack.u64(seq);
        network.send(0, ack.bytes);
    }
}

void
Replica::reportIfFinished()
{
    if (!finalSequence || executed != *finalSequence || resultSent)
        return;
    Writer result(Tag::Result);
    result.u64(executed);
    result.string(history);
    result.u64(proposals);
    result.u64(early);
    network.send(0, result.bytes);
    resultSent = true;
    network.allowPeerShutdown();
}

void
Replica::receive(unsigned from, Tag tag, Reader& frame)
{
    if (from != 0)
    {
        if (tag != Tag::Consensus)
            throw std::runtime_error("Unexpected peer message");
        protocol->receive(from, frame);
    }
    else if (tag == Tag::Batch && !finalSequence)
    {
        auto batch = frame.string();
        auto seq = sequence(batch);
        if (seq != ++received)
            throw std::runtime_error("Out-of-order client input");
        // A proposal may arrive before the corresponding client frame.
        if (seq > executed)
        {
            pending.emplace(seq, std::move(batch));
            network.pauseClient(pending.size() == 2);
            protocol->inputAvailable();
        }
    }
    else if (tag == Tag::Finish && !finalSequence)
    {
        finalSequence = frame.u64();
        if (*finalSequence != received || executed > received)
            throw std::runtime_error("Client and replica batch counts differ");
    }
    else if (tag == Tag::Stop && resultSent)
        network.finish();
    else
        throw std::runtime_error("Unexpected client message");
    reportIfFinished();
}

void
Replica::tick()
{
    if (received && !resultSent)
    {
        protocol->tick();
        reportIfFinished();
    }
}
