#include "client.h"
#include "workload.h"
#include <iomanip>
#include <iostream>

using namespace std::chrono_literals;

Client::Client(Config const& cfg, Network& transport) : config(cfg), network(transport) {}

void
Client::ready()
{
    progress = Clock::now();
}

void
Client::refill()
{
    while (outstanding.size() < config.inFlight / config.batchSize && Clock::now() < end)
    {
        auto batch = workload::makeBatch(++sent, config.batchSize, random);
        history = digest(history + batch);
        Writer frame(Tag::Batch);
        frame.string(batch);
        outstanding.push_back(Clock::now());
        network.broadcast(frame.bytes);
    }
    if (outstanding.empty() && !draining)
    {
        draining = true;
        Writer finish(Tag::Finish);
        finish.u64(sent);
        network.broadcast(finish.bytes);
    }
}

void
Client::acknowledge(uint64_t seq)
{
    auto now = Clock::now();
    if (outstanding.empty() || seq != ++acked)
        throw std::runtime_error("Unexpected acknowledgement");
    if (now >= start && now < end)
    {
        ++measured;
        latency += now - outstanding.front();
    }
    outstanding.pop_front();
    progress = now;
    refill();
}

void
Client::receive(unsigned from, Tag tag, Reader& frame)
{
    if (tag == Tag::Ready && readyNodes.insert(from).second)
    {
        if (readyNodes.size() == config.count())
        {
            progress = Clock::now();
            start = progress + std::chrono::seconds(config.warmup);
            end = start + std::chrono::seconds(config.seconds);
            refill();
        }
    }
    else if (tag == Tag::Ack && from == 1)
        acknowledge(frame.u64());
    else if (tag == Tag::Result && draining && results.insert(from).second)
    {
        if (frame.u64() != sent || frame.string() != history)
            throw std::runtime_error("History mismatch at replica " + std::to_string(from));
        proposals += frame.u64();
        early += frame.u64();
        frame.finish();
        if (results.size() == config.count())
        {
            if (!measured)
                throw std::runtime_error("No ACKs in measurement window");
            network.broadcast(Writer(Tag::Stop).bytes);
            network.finish();
            report();
        }
    }
    else
        throw std::runtime_error("Unexpected message at client");
}

void
Client::tick()
{
    auto limit = readyNodes.size() == config.count() ? 30s : 180s;
    if (Clock::now() - progress > limit)
        throw std::runtime_error("Timed out waiting for readiness, ACKs or final results");
}

void
Client::report() const
{
    auto ops = measured * config.batchSize;
    auto pipeline = config.protocol == "forget_it" ? "null" : config.pipeline ? "true" : "false";
    std::cout << std::fixed << std::setprecision(4)
              << "{\"protocol\":\"" << config.protocol << "\""
              << ",\"pipeline\":" << pipeline
              << ",\"replicas\":" << config.count()
              << ",\"batch_size\":" << config.batchSize
              << ",\"in_flight\":" << config.inFlight
              << ",\"warmup_seconds\":" << config.warmup
              << ",\"seconds\":" << config.seconds
              << ",\"acked_ops\":" << ops
              << ",\"throughput_ops_sec\":" << double(ops) / config.seconds
              << ",\"mean_latency_ms\":" << latency.count() / measured
              << ",\"executed_batches\":" << sent
              << ",\"proposals\":" << proposals
              << ",\"early_proposal_pct\":" << (proposals ? 100.0 * early / proposals : 0.0)
              << ",\"verified_replicas\":" << results.size() << "}\n";
}
