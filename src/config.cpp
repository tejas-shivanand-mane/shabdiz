#include "config.h"
#include "transport/wire.h"

#include <arpa/inet.h>
#include <fstream>
#include <numeric>
#include <set>
#include <sstream>

std::vector<unsigned>
Config::members() const
{
    std::vector<unsigned> ids(count());
    std::iota(ids.begin(), ids.end(), 1);
    return ids;
}

Config
Config::load(std::string const& path)
{
    std::ifstream file(path);
    if (!file)
        throw std::runtime_error("Cannot read " + path);
    std::ostringstream contents;
    contents << file.rdbuf();
    Config config;
    // Reject peers with a different workload generator, even if the config omits defaults.
    config.fingerprint = digest("bench-v12-broadcast-f-plus-one\n" + contents.str());
    std::istringstream lines(contents.str());
    std::set<std::string> settings;
    std::set<std::pair<std::string, unsigned>> endpoints;
    std::string line;
    unsigned number = 0;
    while (std::getline(lines, line))
    {
        ++number;
        std::istringstream row(line.substr(0, line.find('#')));
        std::string key, extra;
        if (!(row >> key))
            continue;
        auto invalid = [&] {
            throw std::runtime_error(path + " line " + std::to_string(number) +
                                     " invalid or duplicate setting " + key);
        };
        if (key != "replica" && key != "extra_client" && !settings.insert(key).second)
            invalid();
        if (key == "replica")
        {
            unsigned id, port;
            std::string ip;
            in_addr address{};
            if (!(row >> id >> ip >> port) || id != config.count() + 1 ||
                !port || port > 65535 || inet_pton(AF_INET, ip.c_str(), &address) != 1 ||
                !endpoints.emplace(ip, port).second)
                invalid();
            // Old four-field configs use the corresponding port starting at 12000.
            unsigned clientPort = 12000 + id - 1;
            if (row >> extra)
            {
                std::istringstream number(extra);
                if (!(number >> clientPort) || !number.eof())
                    invalid();
            }
            else
                row.clear();
            if (!clientPort || clientPort > 65535 || !endpoints.emplace(ip, clientPort).second)
                invalid();
            config.replicas.push_back({ip, static_cast<uint16_t>(port),
                                       static_cast<uint16_t>(clientPort)});
        }
        else if (key == "extra_client")
        {
            std::string ip;
            unsigned port;
            in_addr address{};
            if (!(row >> ip >> port) || !port || port > 65535 ||
                inet_pton(AF_INET, ip.c_str(), &address) != 1 ||
                !endpoints.emplace(ip, port).second)
                invalid();
            config.extraClients.push_back({ip, static_cast<uint16_t>(port), 0});
        }
        else if (key == "protocol")
            row >> config.protocol;
        else if (key == "iths_rotate" || key == "pipeline" || key == "catch_up" ||
                 key == "skip_failed_leaders" || key == "shabdiz_diagnostics" ||
                 key == "communication_counters")
        {
            std::string mode;
            row >> mode;
            if (mode != "on" && mode != "off")
                invalid();
            if (key == "iths_rotate")
                config.rotateITHS = mode == "on";
            else if (key == "communication_counters")
                config.communicationCounters = mode == "on";
            else if (key == "shabdiz_diagnostics")
                config.shabdizDiagnostics = mode == "on";
            else if (key == "skip_failed_leaders")
                config.skipFailedLeaders = mode == "on";
            else
                (key == "pipeline" ? config.pipeline : config.catchUp) = mode == "on";
        }
        else if (key == "delta_ms")
        {
            row >> config.deltaMs;
            if (!config.deltaMs || config.deltaMs > 600000)
                invalid();
        }
        else if (key == "pbft_timeout_ms")
        {
            row >> config.pbftTimeoutMs;
            if (!config.pbftTimeoutMs || config.pbftTimeoutMs > 600000)
                invalid();
        }
        else if (key == "replica_delay_us")
        {
            row >> config.replicaDelayUs;
            if (config.replicaDelayUs > 1000000)
                invalid();
        }
        else if (key == "read_percent")
            row >> config.readPercent;
        else if (key == "cooldown_seconds")
            row >> config.cooldown;
        else if (key == "start_unix_ms")
        {
            row >> config.startMs;
            if (!config.startMs || config.startMs > 10000000000000ull)
                invalid();
        }
        else if (key == "client_lead_seconds")
            row >> config.clientLead;
        else if (key == "collect_after_seconds")
            row >> config.collectAfter;
        else if (key == "collection_rounds")
            row >> config.collectRounds;
        else if (key == "memory_scenario")
            row >> config.memory;
        else if (key == "measured_replica")
            row >> config.measuredReplica;
        else if (key == "window_start")
            row >> config.windowStart;
        else if (key == "window_period")
            row >> config.windowPeriod;
        else if (key == "window_length")
            row >> config.windowLength;
        else if (key == "batch_size")
            row >> config.batchSize;
        else if (key == "workload_seed")
        {
            int64_t seed;
            if (!(row >> seed) || seed < 0 || seed > UINT32_MAX)
                invalid();
            config.workloadSeed = static_cast<uint32_t>(seed);
        }
        else if (key == "input_window_batches")
            row >> config.inputWindowBatches;
        else if (key == "in_flight")
            row >> config.inFlight;
        else if (key == "client_threads")
            row >> config.clientThreads;
        else if (key == "warmup_seconds")
            row >> config.warmup;
        else if (key == "seconds")
            row >> config.seconds;
        else
            invalid();
        if (!row || row >> extra)
            invalid();
    }
    if (config.protocol == "pbft")
        config.protocol = "pbft_fixed";
    if (!config.pbft() && config.protocol != "iths" && config.protocol != "shabdiz" && config.protocol != "forget_it" &&
        config.protocol != "tetrabft" && config.protocol != "simple_it" &&
        config.protocol != "simple_it_bracha")
        throw std::runtime_error("Choose shabdiz, iths, forget_it, tetrabft, simple_it, "
                                 "simple_it_bracha, pbft_fixed or pbft_rotating");
    if (config.shabdizDiagnostics && config.protocol != "shabdiz")
        throw std::runtime_error("shabdiz_diagnostics requires protocol shabdiz");
    if (config.count() < 4 || config.count() > 256 ||
        (config.protocol == "forget_it" && config.count() % 3 != 1))
        throw std::runtime_error("Use 4..256 replicas, with n=3f+1 for Forget-IT");
    if (!config.inputWindowBatches || config.inputWindowBatches > 1000000)
        throw std::runtime_error("Use 1..1000000 input_window_batches");
    if (!config.batchSize || config.inFlight < config.batchSize ||
        config.inFlight > 1000000 || !config.clientThreads || config.clientThreads > 256 ||
        config.inFlight % config.clientThreads)
        throw std::runtime_error("Use a positive batch size, 1..256 client threads and in_flight "
                                 "at least one batch, at most 1000000, divisible by client_threads");
    if (!config.seconds || config.seconds > 86400 || config.warmup > 86400)
        throw std::runtime_error("Use seconds 1..86400 and warmup_seconds 0..86400");
    if (config.readPercent > 100 || config.cooldown > 86400 || config.clientLead > 600 ||
        config.clientThreads % config.clients() ||
        (config.clients() > 1 && !config.clientLead))
        throw std::runtime_error("Check read_percent, durations and equal client shares of threads");
    static std::set<std::string> const scenarios{
        "none", "normal_pruning", "never_pruned", "drop_votes", "pause_pruning"};
    if (!scenarios.count(config.memory) || !config.measuredReplica || config.measuredReplica > config.count() ||
        !config.windowStart || !config.windowLength || config.windowLength >= config.windowPeriod ||
        config.windowPeriod > 1000000000000ull || config.windowStart > 1000000000000ull ||
        ((config.collectRounds || config.memory != "none") && config.protocol != "shabdiz") ||
        (config.collectRounds && (config.memory != "none" ||
          config.collectAfter >= config.warmup + config.seconds + config.cooldown)))
        throw std::runtime_error("Invalid Shabdiz collection or memory settings");
    return config;
}
