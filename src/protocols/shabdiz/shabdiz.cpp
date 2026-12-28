#include "clock.h"
#include "replica/replica.h"
#include "workload/Transaction.h"
#include "ShabdizConsensus.h"
#include "ShabdizTimeout.h"
#include <deque>
#include <fstream>
#include <iostream>
#include <memory>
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
    uint64_t const base = node.executed;
    std::map<std::string, Block> blocks;
    std::deque<std::string> committed;
    using Timing = Engine::Timing;
    using Time = Timing::Time;
    std::unique_ptr<Timing> timing;
    Engine engine;
    Time lastDecision{};
    uint64_t requestsReceived = 0, repliesSent = 0;
    uint64_t replyBytesSent = 0, replyBytesReceived = 0;
    uint64_t generation = 0;
    Clock::time_point deadline{}, retry{}, nextSample{};
    uint64_t firstForced = 0, forcedExecuted = 0;

    // Cumulative counters. GetBlock counts broadcasts once, BlockData counts
    // individual replies. Byte counts exclude framing and TLS overhead.
    void recovery(char const* event) const
    {
        auto const& r = engine.recoveryStats();
        std::ostringstream out;
        out << "[SHABDIZ_RECOVERY] unix_ms=" << unixMs() << " replica=" << node.self
            << " event=" << event << " view=" << engine.view() << " executed=" << node.executed
            << " diagnostics=" << node.config.shabdizDiagnostics
            << " get_block_tx=" << r.requests << " retries=" << r.retries
            << " suppressed=" << r.suppressed << " cancelled=" << r.cancelled
            << " buffered_hits=" << r.buffered << " pending=" << engine.pendingFetches()
            << " get_block_rx=" << requestsReceived << " block_data_tx=" << repliesSent
            << " block_data_rx=" << r.repliesUsed + r.repliesIgnored + r.repliesInvalid
            << " used=" << r.repliesUsed << " ignored=" << r.repliesIgnored
            << " invalid=" << r.repliesInvalid << " payload_bytes_tx=" << replyBytesSent
            << " payload_bytes_rx=" << replyBytesReceived << '\n';
        std::cerr << out.str();
    }

    void sample(Clock::time_point now)
    {
        auto const& c = node.config;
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

    void collectionCommit(Block const& block)
    {
        auto rounds = node.config.collectRounds;
        if (!firstForced)
        {
            // Only the committed chain identifies the trigger, even during
            // catch-up. The sender is the last field of a serialized write.
            auto pos = block.data.find(workload::collectionMarker);
            if (pos == std::string::npos)
                return;
            pos += sizeof(workload::collectionMarker) - 1;
            if (pos != block.data.size() && block.data[pos] != '|')
                return;
            // When v commits, the pipeline can already have entered v+2.
            // Use the same future view on every replica, never its local tip.
            firstForced = block.view + 3;
            engine.setCollectionWindow(firstForced, rounds);
            event("trigger", block.view);
            event("armed", firstForced);
        }
        if (block.view >= firstForced && forcedExecuted < rounds)
        {
            if (block.view != firstForced + forcedExecuted)
                throw std::runtime_error("Skipped a forced collection view");
            if (++forcedExecuted == rounds)
                event("complete", block.view);
        }
    }

    // Record the existing lookup only. Never probe input twice: selecting a
    // batch also updates the ingress notification threshold.
    std::optional<std::string> nextBatch(std::string const& parent)
    {
        uint64_t seq = base + 1;
        std::optional<std::string> data;
        if (parent == genesis)
            data = node.input(seq);
        else
        {
            auto it = blocks.find(parent);
            if (it == blocks.end())
            {
                if (timing)
                    timing->input(engine.view(), "missing_parent");
                return {};
            }
            seq = node.sequence(it->second.data) + 1;
            data = node.input(seq, it->second.data);
        }
        if (!timing)
            return data;
        char const* miss = nullptr;
        if (!data)
            miss = seq <= node.executed || seq - node.executed > node.config.inputWindowBatches
                       ? "window" : "batch";
        timing->input(engine.view(), miss);
        return data;
    }

    void diagnostic(char const* event, Timing::View const& v, Time now,
                    int64_t gap = -1, int64_t apply = -1)
    {
        auto queues = node.network.peerQueues();
        auto votes = v.decided == Time{} ? engine.voteProgress(v.id) : v.votes;
        auto prev = timing->find(v.id - 1);
        auto ms = Timing::ms;
        auto inputEnd = v.inputReady == Time{} ? now : v.inputReady;
        auto inputMs = !v.misses && v.inputReady != Time{} ? 0 : ms(v.firstMiss, inputEnd);
        std::ostringstream out;
        out << "[SHABDIZ_DELAY] unix_ms=" << unixMs() << " replica=" << node.self
            << " event=" << event << " view=" << v.id << " leader=" << v.leader
            << " executed=" << node.executed << " current_view=" << engine.view()
            << " prepared_view=" << engine.prepared().view
            << " committed_view=" << engine.committed().view
            << " age_ms=" << ms(v.entered, now) << " commit_gap_ms=" << gap
            << " prev_prepare_ms=" << (prev ? ms(prev->voted, prev->prepared) : -1)
            << " prev_commit_ms=" << (prev ? ms(prev->prepared, prev->decided) : -1)
            << " entry_lag_ms=" << (prev ? ms(prev->prepared, v.entered) : -1)
            << " prev_vote_to_proposal_ms=" << (prev ? ms(prev->voted, v.proposed) : -1)
            << " proposal_ms=" << ms(v.entered, v.proposed)
            << " vote_ms=" << ms(v.entered, v.voted)
            << " input_ms=" << inputMs
            << " input_misses=" << v.misses << " last_miss=" << v.lastMiss
            << " prepare_quorum_ms=" << ms(v.voted, votes.reached.prepare)
            << " commit_quorum_ms=" << ms(v.prepared, votes.reached.commit)
            << " prepare_ms=" << ms(v.voted, v.prepared)
            << " commit_ms=" << ms(v.prepared, v.decided)
            << " apply_ms=" << apply << " prepares=" << votes.prepares << " commits=" << votes.commits
            << " quorum=" << engine.quorum()
            << " path=" << (v.proposed == Time{} ? "unknown" : v.slowPath ? "slow" : "fast")
            << " entered_by=" << v.enterTrigger << " proposed_by=" << v.proposalTrigger
            << " voted_by=" << v.voteTrigger << " prepared_by=" << v.prepareTrigger
            << " decided_by=" << v.decisionTrigger
            << " queued_frames=" << queues.frames << " queued_bytes=" << queues.bytes
            << " max_peer=" << queues.maxPeer << " max_peer_bytes=" << queues.maxBytes
            << '\n';
        std::cerr << out.str();
    }

    // Use the existing tick, with at most one in-progress snapshot per view.
    void sampleDelay(Time now, uint64_t id)
    {
        auto v = timing->find(id);
        if (v && !v->sampled && v->decided == Time{} &&
            (node.executed || v->voted != Time{}) && Timing::slow(v->entered, now))
        {
            v->sampled = true;
            diagnostic("waiting", *v, now);
        }
    }

    void flush()
    {
        for (auto const& out : engine.takeOutgoing())
        {
            auto const& msg = out.message;
            if (msg.kind == Kind::FastProposal || msg.kind == Kind::SlowProposal)
            {
#ifdef ENABLE_CRASH_INJECTION
                node.checkCrash(true, msg.view, msg.view, engine.leader(msg.view));
#endif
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
            if (msg.kind == Kind::BlockData && out.to && *out.to != node.self)
            {
                ++repliesSent;
                replyBytesSent += msg.block->data.size();
            }
            auto bytes = encode(msg);
            if (!out.to)
                node.network.broadcast(bytes);
            else if (*out.to != node.self)
                node.network.send(*out.to, bytes);
            if (timing && (msg.kind == Kind::FastProposal || msg.kind == Kind::SlowProposal))
            {
                auto v = timing->find(msg.view);
                auto prev = timing->find(msg.view - 1);
                if (v && (Timing::slow(v->entered, v->proposed) ||
                          (prev && Timing::slow(prev->voted, v->proposed))))
                    diagnostic("proposal", *v, v->proposed);
            }
        }
        for (auto const& block : engine.takeExecuted())
        {
            auto before = timing ? Clock::now() : Time{};
            node.commit(block.data);
            if (node.config.collectRounds)
                collectionCommit(block);
            if (timing)
            {
                auto after = Clock::now();
                auto v = timing->find(block.view);
                if (v && (Timing::slow(v->entered, v->decided) ||
                          Timing::slow(lastDecision, v->decided) || Timing::slow(before, after)))
                    diagnostic("commit", *v, v->decided, Timing::ms(lastDecision, v->decided),
                               Timing::ms(before, after));
                lastDecision = v ? v->decided : Time{};
            }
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
                 node.config.memory == "never_pruned", false, node.config.pipeline, node.config.catchUp,
                 [this](Block const& parent, Block const& child) {
                     // Each branch must extend the exact sender counts of its parent.
                     // Check the edge before voting and during catch-up.
                     if (Engine::isLeaderPoolBlock(child.data) ||
                         Engine::isLeaderPoolBlock(parent.data))
                         return false;
                     return parent.view ? node.follows(child.data, parent.data)
                                        : node.sequence(child.data) == base + 1;
                 }, node.config.proposers)
    {
        if (node.config.shabdizDiagnostics)
        {
            timing = std::make_unique<Timing>();
            engine.observe(*timing);
        }
    }

    ~Shabdiz() override
    {
        if (node.config.leaderEpoch == base)
            recovery("final");
    }

    std::unique_ptr<Protocol> nextEpoch() override
    {
        auto next = std::make_unique<Shabdiz>(node);
        next->engine.inheritRecoveryStats(engine.recoveryStats());
        next->requestsReceived = requestsReceived;
        next->repliesSent = repliesSent;
        next->replyBytesSent = replyBytesSent;
        next->replyBytesReceived = replyBytesReceived;
        return next;
    }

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

#ifdef ENABLE_CRASH_INJECTION
    void checkFollower() const override
    {
        auto v = engine.view();
        if (v)
            node.checkCrash(false, v, v, engine.leader(v));
    }
#endif
    void inputAvailable() override
    {
        if (timing)
            timing->trigger = "input";
        engine.workAvailable();
        flush();
    }

    void receive(unsigned from, Reader& frame) override
    {
        auto msg = decode(frame, node.config.count());
        if (msg.kind == Kind::GetBlock)
            ++requestsReceived;
        if (msg.kind == Kind::BlockData && msg.block)
            replyBytesReceived += msg.block->data.size();
        if (timing)
        {
            switch (msg.kind)
            {
            case Kind::FastProposal:
            case Kind::SlowProposal: timing->trigger = "proposal"; break;
            case Kind::Prepare: timing->trigger = "prepare"; break;
            case Kind::Commit: timing->trigger = "commit"; break;
            case Kind::Committed: timing->trigger = "committed"; break;
            case Kind::GetBlock: timing->trigger = "get_block"; break;
            case Kind::BlockData: timing->trigger = "block_data"; break;
            case Kind::Wish: timing->trigger = "wish"; break;
            default: timing->trigger = "other_message"; break;
            }
        }
        engine.receive(from, msg);
        flush();
    }

    void unavailable(std::set<unsigned> const& missing) override
    {
        if (timing)
            timing->trigger = "disconnect";
        engine.suspectLeaders(missing);
        flush();
    }

    void tick() override
    {
        auto now = Clock::now();
        if (node.config.memory != "none")
            sample(now);
        if (timing)
        {
            sampleDelay(now, engine.view());
            if (engine.view())
                sampleDelay(now, engine.view() - 1);
        }
        bool expired = now >= deadline;
        if (!expired && now < retry)
            return;
        if (expired)
        {
            // The synchronizer runs independently of proposal input.
            deadline = Clock::time_point::max();
            if (timing)
                timing->trigger = "timeout";
            engine.timeout();
        }
        if (now >= retry)
        {
            if (timing)
                recovery("sample");
            if (!expired)
            {
                if (timing)
                    timing->trigger = "resend_wish";
                engine.resendWish();
            }
            if (timing)
                timing->trigger = "retry";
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
