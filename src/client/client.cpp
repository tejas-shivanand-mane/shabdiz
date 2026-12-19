#include "client.h"
#include "workload/WorkloadConfig.h"
#include <iomanip>
#include <iostream>

using namespace std::chrono_literals;

namespace
{
constexpr auto verificationTimeout = 30s;
}

Client::Client(Config const& cfg, Network& transport, std::string dir)
    : config(cfg), network(transport), keys(std::move(dir)) {}

void
Client::ready()
{
    progress = Clock::now();
}

void
Client::startIfReady()
{
    if (trial.acked || readyNodes.size() < config.quorum())
        return;
    if (quorumSince == Clock::time_point{})
        quorumSince = Clock::now();
    if (readyNodes.size() != config.count() && Clock::now() - quorumSince < 2s)
        return;
    trial = runClients(config, readyNodes, keys);
    progress = Clock::now();
    Writer finish(Tag::Finish);
    finish.u64(trial.writesApplied());
    for (unsigned id : readyNodes)
        network.send(id, finish.bytes);
}

void
Client::unavailable(std::set<unsigned> const& missing)
{
    for (auto id : missing)
        if (!results.count(id))
            readyNodes.erase(id);
    if (trial.acked && readyNodes.size() < config.quorum())
        throw std::runtime_error("Lost the verification quorum");
    finishIfVerified();
}

void
Client::finishIfVerified()
{
    if (finished || !trial.acked)
        return;
    if (results != readyNodes || results.size() < config.quorum())
    {
        // ACKs can precede execution at other replicas. Keep the peers online
        // for recovery until every survivor reports or verification expires.
        if (Clock::now() - progress < verificationTimeout)
            return;
        std::string missing;
        for (auto id : readyNodes)
            if (!results.count(id))
                missing += (missing.empty() ? "" : ",") + std::to_string(id);
        auto error = "Verification timed out after " + std::to_string(verificationTimeout.count()) +
                     "s waiting for replicas " + missing;
        if (results.size() < config.quorum())
            throw std::runtime_error(error + ". No matching quorum.");
        std::cerr << error << ". Reporting only the matching quorum.\n";
    }
    finished = true;
    network.broadcast(Writer(Tag::Stop).bytes);
    network.finish();
    report();
}

void
Client::receive(unsigned from, Tag tag, Reader& frame)
{
    // A late control connection cannot join a workload already in flight.
    if (tag == Tag::Ready && trial.acked)
        return;
    if (tag == Tag::Ready && readyNodes.insert(from).second)
    {
        frame.finish();
        startIfReady();
    }
    else if (tag == Tag::Result && trial.acked && readyNodes.count(from) &&
             results.insert(from).second)
    {
        auto received = frame.u64();
        auto executed = frame.u64();
        auto applied = frame.u64();
        auto digest = frame.string();
        if (history.empty())
            history = digest;
        if (received != trial.sent || applied != trial.writesApplied() ||
            executed * config.batchSize != applied || digest.size() != SHA256_DIGEST_LENGTH ||
            digest != history)
            throw std::runtime_error("Request, execution or history mismatch at replica " +
                                     std::to_string(from));
        auto total = frame.u64();
        auto empty = frame.u64();
        if (empty > total)
            throw std::runtime_error("Invalid empty proposal count");
        proposals += total;
        emptyProposals += empty;
        early += frame.u64();
        delay.frames += frame.u64();
        delay.totalNs += frame.u64();
        frame.finish();
        finishIfVerified();
    }
    else
        throw std::runtime_error("Unexpected message at client");
}

void
Client::tick()
{
    startIfReady();
    finishIfVerified();
    if (!trial.acked && Clock::now() - progress > 180s)
        throw std::runtime_error("Timed out waiting for readiness");
}

void
Client::report() const
{
    // Count proposals at their sender, including retries and final drain blocks.
    auto real = proposals - emptyProposals;
    auto percent = [this](uint64_t count) {
        return proposals ? std::to_string(100.0 * count / proposals) : std::string("null");
    };
    auto pipeline = config.protocol != "shabdiz" ? "null" : config.pipeline ? "true" : "false";
    auto catchUp = config.protocol != "shabdiz" ? "null" : config.catchUp ? "true" : "false";
    auto pbftTimeout = config.pbft() ? std::to_string(config.pbftTimeoutMs) : "null";
    auto recovery = config.protocol == "iths" ? "synchronized_blog_views"
                  : config.protocol == "tetrabft" ? "suffix_view_change"
                  : config.protocol.starts_with("simple_it") ? "reliable_notification"
                  : config.pbft() ? "signed_view_change"
                  : config.protocol == "forget_it" ? "guarded_view_change" : "wish";
    std::string verified;
    for (auto id : results)
        verified += (verified.empty() ? "" : ",") + std::to_string(id);
    std::cout << std::fixed << std::setprecision(4)
              << "{\"protocol\":\"" << config.protocol << "\""
              << ",\"pipeline\":" << pipeline
              << ",\"catch_up\":" << catchUp
              << ",\"benchmark_version\":12"
              << ",\"client_delivery\":\"broadcast_f_plus_one\""
              << ",\"confirmations_required\":" << (config.count() - 1) / 3 + 1
              << ",\"max_async_per_client\":" << config.inFlight / config.clients()
              << ",\"batching\":\"leader_fifo\""
              << ",\"workload_seed\":" << config.workloadSeed
              << ",\"zipfian_n\":" << workload::zipfian_n
              << ",\"zipfian_alpha\":" << workload::zipfian_alpha
              << ",\"iths_rotate\":" << (config.protocol != "iths" ? "null" : config.rotateITHS ? "true" : "false")
              << ",\"active_clients\":" << config.clients()
              << ",\"client_start_ms\":" << trial.startMs
              << ",\"start_skew_ms\":" << trial.skewMs
              << ",\"cooldown_seconds\":" << config.cooldown
              << ",\"read_percent\":" << config.readPercent
              << ",\"reads_acked_total\":" << trial.reads
              << ",\"recovery\":\"" << recovery << "\""
              << ",\"skip_failed_leaders\":" << (config.skipFailedLeaders ? "true" : "false")
              << ",\"delta_ms\":" << ((config.pbft() || config.protocol == "shabdiz")
                                            ? "null" : std::to_string(config.deltaMs))
              << ",\"pbft_timeout_ms\":" << pbftTimeout
              << ",\"replica_delay_us\":" << config.replicaDelayUs
              << ",\"delayed_frames\":" << delay.frames
              << ",\"mean_injected_us\":" << (delay.frames ? delay.totalNs / (1000.0 * delay.frames) : 0)
              << ",\"replicas\":" << config.count()
              << ",\"batch_size\":" << config.batchSize
              << ",\"input_window_batches\":" << config.inputWindowBatches
              << ",\"in_flight\":" << config.inFlight
              << ",\"client_threads\":" << config.clientThreads
              << ",\"in_flight_per_thread\":" << config.inFlight / config.clientThreads
              << ",\"warmup_seconds\":" << config.warmup
              << ",\"seconds\":" << config.seconds
              << ",\"workload\":\"" << (config.readPercent ? "WORKLOAD_R" + std::to_string(config.readPercent) : "WORKLOAD_W") << "\""
              << ",\"client_frames_per_replica\":" << trial.sent
              << ",\"executed_ops\":" << trial.writesApplied()
              << ",\"partial_ops\":" << trial.sent - trial.acked
              << ",\"acked_ops\":" << trial.measured
              << ",\"throughput_ops_sec\":" << double(trial.measured) / config.seconds
              << ",\"mean_latency_ms\":" << trial.meanMs()
              << ",\"executed_batches\":" << trial.writesApplied() / config.batchSize
              << ",\"proposals\":" << proposals
              << ",\"real_proposals\":" << real
              << ",\"empty_proposals\":" << emptyProposals
              << ",\"empty_proposal_pct\":" << percent(emptyProposals)
              << ",\"pipeline_utilization_pct\":" << percent(real)
              << ",\"early_proposal_pct\":" << (proposals ? 100.0 * early / proposals : 0.0)
              << ",\"verified_ids\":\"" << verified << "\""
              << ",\"verified_replicas\":" << results.size() << "}\n";
}
