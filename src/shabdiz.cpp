#include "replica.h"
#include "consensus/ShabdizConsensus.h"
#include "consensus/ShabdizTimeout.h"
#include <deque>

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
    Clock::time_point deadline{}, retry{};

    std::optional<std::string> nextBatch(std::string const& parent) const
    {
        if (parent == genesis)
            return node.input(1);
        auto it = blocks.find(parent);
        if (it == blocks.end())
            return {};
        return node.input(node.sequence(it->second.data) + 1);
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
                 false, false, node.config.pipeline, node.config.catchUp,
                 [this](Block const& parent, Block const& child) {
                     // The benchmark only admits consecutive client groups.
                     // Check the edge before voting and during catch-up.
                     if (Engine::isLeaderPoolBlock(child.data) ||
                         Engine::isLeaderPoolBlock(parent.data))
                         return false;
                     auto prior = parent.view ? node.sequence(parent.data) : 0;
                     return node.sequence(child.data) == prior + 1;
                 }) {}

    void start() override
    {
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
