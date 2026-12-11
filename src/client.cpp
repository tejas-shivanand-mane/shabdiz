#include "client.h"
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
Client::receive(unsigned from, Tag tag, Reader& frame)
{
    if (tag == Tag::Ready && readyNodes.insert(from).second)
    {
        frame.finish();
        if (readyNodes.size() == config.count())
        {
            trial = runWorkload(config);
            progress = Clock::now();
            Writer finish(Tag::Finish);
            finish.u64(trial.sent);
            network.broadcast(finish.bytes);
        }
    }
    else if (tag == Tag::Result && trial.acked && results.insert(from).second)
    {
        auto received = frame.u64();
        auto executed = frame.u64();
        auto applied = frame.u64();
        auto digest = frame.string();
        if (history.empty())
            history = digest;
        if (received != trial.sent || applied != trial.acked ||
            executed * config.batchSize != applied || digest.size() != SHA256_DIGEST_LENGTH ||
            digest != history)
            throw std::runtime_error("Request, execution or history mismatch at replica " +
                                     std::to_string(from));
        proposals += frame.u64();
        early += frame.u64();
        frame.finish();
        if (results.size() == config.count())
        {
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
    if (Clock::now() - progress > (trial.acked ? 30s : 180s))
        throw std::runtime_error("Timed out waiting for readiness or verification");
}

void
Client::report() const
{
    auto pipeline = config.protocol == "forget_it" ? "null" : config.pipeline ? "true" : "false";
    std::cout << std::fixed << std::setprecision(4)
              << "{\"protocol\":\"" << config.protocol << "\""
              << ",\"pipeline\":" << pipeline
              << ",\"replicas\":" << config.count()
              << ",\"batch_size\":" << config.batchSize
              << ",\"in_flight\":" << config.inFlight
              << ",\"client_threads\":" << config.clientThreads
              << ",\"in_flight_per_thread\":" << config.inFlight / config.clientThreads
              << ",\"warmup_seconds\":" << config.warmup
              << ",\"seconds\":" << config.seconds
              << ",\"workload\":\"WORKLOAD_W\""
              << ",\"client_frames_per_replica\":" << trial.sent
              << ",\"executed_ops\":" << trial.acked
              << ",\"partial_ops\":" << trial.sent - trial.acked
              << ",\"acked_ops\":" << trial.measured
              << ",\"throughput_ops_sec\":" << double(trial.measured) / config.seconds
              << ",\"mean_latency_ms\":" << trial.meanMs
              << ",\"executed_batches\":" << trial.acked / config.batchSize
              << ",\"proposals\":" << proposals
              << ",\"early_proposal_pct\":" << (proposals ? 100.0 * early / proposals : 0.0)
              << ",\"verified_replicas\":" << results.size() << "}\n";
}
