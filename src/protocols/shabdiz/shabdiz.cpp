#include "clock.h"
#include "replica/replica.h"
#include "ShabdizConsensus.h"
#include "ShabdizTimeout.h"
#include <deque>
#include <fstream>
#include <iostream>
#include <sstream>

namespace
{
using Engine = consensus::ShabdizConsensus<unsigned, std::string>;
using Block = Engine::Block;
using Message = Engine::Message;
using Kind = Engine::Kind;
const std::string genesis(SHA256_DIGEST_LENGTH, '\0');

std::string
blockHash(uint64_t view, std::string const& parent, std::string const& data)
{
    Writer input;
    input.u64(view);
    input.bytes += parent;
    input.bytes += data;
    return digest(input.bytes);
}

std::string
encode(Message const& message)
{
    Writer out(Tag::Consensus);
    out.u8(static_cast<unsigned>(message.kind));
    out.u64(message.view);
    out.u64(message.epoch);
    out.u64(message.value.view);
    out.string(message.value.hash);
    out.u32(message.origin);
    for (auto list : {&message.dependencies, &message.selected})
    {
        out.u32(list->size());
        for (auto id : *list)
            out.u32(id);
    }
    out.u8(message.block.has_value());
    if (message.block)
    {
        out.string(message.block->parent);
        out.string(message.block->data);
    }
    return std::move(out.bytes);
}

Message
decode(Reader& in, unsigned members)
{
    Message message;
    message.kind = static_cast<Kind>(in.u8());
    if (message.kind > Kind::PoolReady)
        throw FrameError("Unknown Shabdiz message");
    message.view = in.u64();
    message.epoch = in.u64();
    message.value.view = in.u64();
    message.value.hash = in.string();
    if (!message.value.hash.empty() && message.value.hash.size() != genesis.size())
        throw FrameError("Invalid block digest");
    message.origin = in.u32();
    for (auto list : {&message.dependencies, &message.selected})
    {
        auto count = in.u32();
        if (count > members)
            throw FrameError("Invalid membership list");
        for (unsigned i = 0; i < count; ++i)
            list->push_back(in.u32());
    }
    if (in.u8())
    {
        auto parent = in.string();
        if (parent.size() != genesis.size())
            throw FrameError("Invalid parent digest");
        message.block = Block{message.value.view, message.value.hash, parent, in.string()};
    }
    in.finish();
    return message;
}

class Shabdiz final : public Protocol
{
    Replica& node;
    std::map<std::string, Block> blocks;
    std::deque<std::string> committed;
    Engine engine;
    uint64_t generation = 0;
    Clock::time_point deadline{}, retry{}, started = Clock::now(), nextSample{};
    uint64_t firstForced = 0;
    bool complete = false;

    void sample(Clock::time_point now)
    {
        auto const& c = node.config;
        if (c.collectRounds && !firstForced &&
            now - started >= std::chrono::seconds(c.collectAfter))
        {
            firstForced = engine.view() + 1;
            engine.setCollectionWindow(firstForced, c.collectRounds);
            event("armed", firstForced);
        }
        if (c.memory == "none" || node.self != c.measuredReplica || now < nextSample)
            return;
        nextSample = now + std::chrono::seconds(1);
        std::ifstream status("/proc/self/status");
        std::string line;
        uint64_t rss = 0;
        while (std::getline(status, line))
            if (line.starts_with("VmRSS:"))
                std::istringstream(line.substr(6)) >> rss;
        std::ostringstream out;
        out << "[MEMORY] unix_ms=" << unixMs() << " replica=" << node.self
            << " scenario=" << c.memory << " view=" << engine.view()
            << " retained_ballots=" << engine.prepareHistorySize() << " rss_kib=" << rss
            << " dropped_votes=" << engine.droppedVotes()
            << " skipped_prunes=" << engine.skippedPrunes() << '\n';
        std::cerr << out.str();
    }

    void event(char const* kind, uint64_t view)
    {
        std::ostringstream out;
        out << "[COLLECTION] unix_ms=" << unixMs() << " replica=" << node.self
            << " event=" << kind << " view=" << view << '\n';
        std::cerr << out.str();
    }

    std::optional<std::string> nextBatch(std::string const& parent) const
    {
        if (parent == genesis)
            return node.input(1);
        auto it = blocks.find(parent);
        if (it == blocks.end())
            return {};
        return node.input(node.sequence(it->second.data) + 1, it->second.data);
    }

    void flush()
    {
        for (auto const& out : engine.takeOutgoing())
        {
            auto const& msg = out.message;
            if (msg.kind == Kind::FastProposal || msg.kind == Kind::SlowProposal)
            {
                ++node.proposals;
                node.early += msg.kind == Kind::FastProposal &&
                              engine.committed().view < msg.view - 1;
            }
            if (firstForced && engine.inCollectionWindow(msg.view))
            {
                if (msg.kind == Kind::Collect)
                    event("collect", msg.view);
                if (msg.kind == Kind::SlowProposal)
                    event("proposal", msg.view);
            }
            auto bytes = encode(msg);
            if (!out.to)
                node.network.broadcast(bytes);
            else if (*out.to != node.self)
                node.network.send(*out.to, bytes);
        }
        for (auto const& block : engine.takeExecuted())
        {
            node.commit(block.data);
            committed.push_back(block.hash);
            if (committed.size() > 100)
            {
                blocks.erase(committed.front());
                committed.pop_front();
            }
        }
        if (firstForced && !complete &&
            engine.committed().view >= firstForced + node.config.collectRounds)
        {
            complete = true;
            event("complete", engine.committed().view);
        }
        if (generation != engine.timerGeneration())
        {
            generation = engine.timerGeneration();
            deadline = Clock::now() + consensus::shabdizViewTimeout(engine.confirmedView());
        }
    }

  public:
    explicit Shabdiz(Replica& replica)
        : node(replica),
          engine(node.self, node.config.members(), genesis,
                 [this](auto const& hash) -> std::optional<Block> {
                     auto it = blocks.find(hash);
                     if (it == blocks.end())
                         return {};
                     return it->second;
                 },
                 [this](Block const& block) { blocks.emplace(block.hash, block); },
                 blockHash, [this](auto const& parent) { return nextBatch(parent); },
                 [this](auto const& data) { return node.valid(data); },
                 node.config.memory == "never_pruned", false, node.config.pipeline, node.config.catchUp,
                 [this](Block const& parent, Block const& child) {
                     // Each branch must extend the exact sender counts of its parent.
                     // Check the edge before voting and during catch-up.
                     if (Engine::isLeaderPoolBlock(child.data) ||
                         Engine::isLeaderPoolBlock(parent.data))
                         return false;
                     return parent.view ? node.follows(child.data, parent.data)
                                        : node.sequence(child.data) == 1;
                 }) {}

    void start() override
    {
        auto const& c = node.config;
        using Mode = Engine::MemoryExperiment;
        if (node.self == c.measuredReplica && (c.memory == "drop_votes" || c.memory == "pause_pruning"))
            engine.setMemoryExperiment(c.memory == "drop_votes" ? Mode::DropVotes : Mode::PausePruning,
                                       c.windowStart, c.windowPeriod, c.windowLength);
        engine.start();
        flush();
        retry = Clock::now() + std::chrono::seconds(1);
    }

    void inputAvailable() override
    {
        engine.workAvailable();
        flush();
    }

    void receive(unsigned from, Reader& frame) override
    {
        engine.receive(from, decode(frame, node.config.count()));
        flush();
    }

    void unavailable(std::set<unsigned> const& missing) override
    {
        engine.suspectLeaders(missing);
        flush();
    }

    void tick() override
    {
        auto now = Clock::now();
        if (node.config.collectRounds || node.config.memory != "none")
            sample(now);
        bool expired = now >= deadline;
        if (!expired && now < retry)
            return;
        if (expired)
        {
            // The synchronizer runs independently of proposal input.
            deadline = Clock::time_point::max();
            engine.timeout();
        }
        if (now >= retry)
        {
            if (!expired)
                engine.resendWish();
            engine.retransmit();
            retry = now + std::chrono::seconds(1);
        }
        flush();
    }
};
}

std::unique_ptr<Protocol>
makeShabdiz(Replica& node)
{
    return std::make_unique<Shabdiz>(node);
}
