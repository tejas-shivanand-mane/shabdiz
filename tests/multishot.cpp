// Adapted for this benchmark. See NOTICE for attribution and changes.
// Run the actual multi-shot state machine and codec with shuffled delivery.
#include "config.h"
#include "protocols/tetrabft/TetraBFT.h"
#include "protocols/simple_it/SimpleIT.h"

#include <cassert>
#include <iostream>
#include <random>

using Simple = consensus::SimpleITNormal<unsigned, std::string>;

struct FakeClock
{
    using time_point = Clock::time_point;
    static inline time_point t{std::chrono::seconds(1)};
    static time_point now() { return t; }
};

struct Node
{
    unsigned self;
    Config config;
    uint64_t proposals = 0, emptyProposals = 0, executed = 0, available = 0;
    struct Outbox
    {
        std::vector<std::string> frames;
        std::vector<std::pair<unsigned, std::string>> replies;
        void broadcast(std::string const& frame) { frames.push_back(frame); }
        void send(unsigned to, std::string const& frame) { replies.emplace_back(to, frame); }
    } network;
    std::unique_ptr<Protocol> protocol;

    Node(unsigned id, Config const& cfg) : self(id), config(cfg)
    {
        if (cfg.protocol == "tetrabft")
            protocol = std::make_unique<consensus::TetraBFT<Node, FakeClock>>(*this);
        else
            protocol = std::make_unique<consensus::SimpleIT<Node, FakeClock>>(*this);
    }

    // Stand in for the configured input window, with one number per real batch.
    std::optional<std::string> input(uint64_t seq, std::string const& parent = {})
    {
        assert(seq > executed);
        assert(seq == executed + 1 || (!parent.empty() && sequence(parent) + 1 == seq));
        if (seq <= available && seq <= executed + config.inputWindowBatches)
            return std::to_string(seq);
        return {};
    }
    bool valid(std::string const& data) { return !data.empty() && data != "invalid"; }
    uint64_t sequence(std::string const& data) { return std::stoull(data); }
    bool follows(std::string const& child, std::string const& parent)
    {
        return sequence(child) == (parent.empty() ? executed : sequence(parent)) + 1;
    }
    void commit(std::string const& data)
    {
        assert(sequence(data) == executed + 1);
        ++executed;
    }

    void receive(unsigned from, std::string const& bytes)
    {
        Reader frame(bytes);
        assert(frame.u8() == unsigned(Tag::Consensus));
        protocol->receive(from, frame);
        frame.finish();
    }
};

Config config(std::string name, unsigned n)
{
    Config cfg;
    cfg.protocol = name;
    cfg.replicas.resize(n);
    return cfg;
}

void simulate(std::string const& name, unsigned n, unsigned seed, bool delayParent, bool reduced = false)
{
    struct Packet
    {
        unsigned from, to;
        std::string frame;
    };
    std::mt19937 rng(seed);
    std::vector<Packet> events, delayed;
    std::vector<std::unique_ptr<Node>> nodes;
    std::set<uint64_t> rounds;
    bool tetra = name == "tetrabft";
    auto cfg = config(name, n);
    if (reduced)
        cfg.proposers = {2, 3, 4, 6, 7};
    for (unsigned id = 1; id <= n; ++id)
        nodes.push_back(std::make_unique<Node>(id, cfg));

    auto flush = [&](Node& node) {
        for (auto const& bytes : node.network.frames)
        {
            Reader msg(bytes);
            assert(msg.u8() == unsigned(Tag::Consensus));
            auto kind = msg.u8();
            auto round = msg.u64();
            if (!kind)
            {
                assert(node.self == cfg.proposer(round - 1));
                assert(rounds.insert(round).second);
            }
            else if (kind == Simple::Commit)
                msg.finish(); // round only
            else
            {
                assert(msg.string().size() == SHA256_DIGEST_LENGTH);
                msg.finish(); // votes must not carry the batch
                if (name == "simple_it_bracha")
                    assert(kind == Simple::Echo || kind == Simple::Ready || kind == 10); // fetch
            }
            auto& queue = delayParent && kind == Simple::Commit && round == 1
                              ? delayed : events;
            for (unsigned to = 1; to <= n; ++to)
                if (node.self != to)
                    queue.push_back({node.self, to, bytes});
        }
        node.network.frames.clear();
        for (auto& [to, frame] : node.network.replies)
            events.push_back({node.self, to, frame});
        node.network.replies.clear();
    };
    auto drain = [&] {
        while (!events.empty())
        {
            auto i = rng() % events.size();
            std::swap(events[i], events.back());
            auto packet = std::move(events.back());
            events.pop_back();
            auto& recipient = *nodes[packet.to - 1];
            recipient.receive(packet.from, packet.frame);
            if (rng() % 3 == 0)
                recipient.receive(packet.from, packet.frame);
            flush(recipient);
        }
    };
    auto run = [&](unsigned count) {
        for (auto& node : nodes)
        {
            node->available = count;
            node->protocol->inputAvailable();
            flush(*node);
        }
        drain();
        for (auto& node : nodes)
            assert(node->executed == count);
        if (!tetra)
            assert(rounds.size() == count);
    };
    if (delayParent)
    {
        // A decided child must deliver its safe parent even with all
        // first-round commits delayed. Replaying them cannot re-execute it.
        run(2);
        assert(!delayed.empty());
        events.swap(delayed);
        drain();
        for (auto& node : nodes)
            assert(node->executed == 2);
        return;
    }
    run(1);
    assert(rounds.size() == (tetra ? 4 : 1));
    run(2);
    assert(rounds.size() == (tetra ? 8 : 2));
    run(seed == 0 ? 82 : 9); // rotate, prune, and continue after empty blocks
}

void tetraChain()
{
    auto cfg = config("tetrabft", 4);
    Node one(1, cfg), two(2, cfg);
    one.available = two.available = 2;
    one.protocol->inputAvailable();
    auto first = one.network.frames.at(0);
    auto vote = one.network.frames.at(1);
    two.receive(3, first); // wrong leader
    auto bad = first;
    bad.back() ^= 1;
    two.receive(1, bad); // digest mismatch
    assert(two.network.frames.empty());
    two.receive(1, first);
    assert(two.network.frames.size() == 2 && two.proposals == 1);
    // Vote for block 1, propose block 2 immediately, wait for block 1
    // notarization before voting for block 2.
    two.receive(1, vote);
    two.receive(1, vote);
    assert(two.network.frames.size() == 2);
    two.receive(3, vote);
    assert(two.network.frames.size() == 3 && !two.executed);
    auto next = two.network.frames.back();
    for (unsigned round = 2; round <= 4; ++round)
    {
        two.receive(1, next);
        two.receive(1, next);
        assert(!two.executed);
        two.receive(3, next);
        assert(two.executed == (round == 4 ? 1u : 0u));
        if (round == 4)
            break;
        // Empty children still bind to the exact parent hash.
        Reader prev(next);
        prev.take(10);
        auto parent = prev.string();
        std::string hex;
        for (unsigned char c : parent)
        {
            hex += "0123456789abcdef"[c >> 4];
            hex += "0123456789abcdef"[c & 15];
        }
        auto seq = round + 1;
        Writer proposal(Tag::Consensus);
        proposal.u8(0);
        proposal.u64(seq);
        proposal.string(digest("tetra:" + std::to_string(seq) + ":" + hex + ":"));
        proposal.string(parent);
        proposal.string("");
        two.receive(seq, proposal.bytes);
        next = two.network.frames.back();
    }
}

// In round 1 the leader sends an empty value to replica 4 and batch 1 to
// replicas 2 and 3. With the leader's help, those two can deliver and
// commit the batch. Replica 4 must deliver it too, without echoing twice.
void equivocation(std::string const& name)
{
    auto cfg = config(name, 4);
    Node two(2, cfg), three(3, cfg), four(4, cfg);
    std::vector<Node*> correct{&two, &three, &four};
    auto frame = [](unsigned kind, std::string const& data) {
        Writer w(Tag::Consensus);
        w.u8(kind);
        w.u64(1);
        if (kind != Simple::Commit)
            w.string(digest("simple:1:0:" + data));
        if (kind == 0 || kind == 9)
        {
            w.u64(0);
            w.string(data);
        }
        return w.bytes;
    };
    for (auto node : correct)
    {
        node->available = 1;
        node->receive(1, frame(0, node == &four ? "" : "1"));
        if (node != &four)
        {
            node->receive(1, frame(Simple::Echo, "1"));
            node->receive(1, frame(Simple::Ready, "1"));
            node->receive(1, frame(Simple::Commit, ""));
        }
    }
    unsigned echoes = 0;
    auto drain = [&] {
        for (unsigned step = 0; step < 50; ++step)
        {
            bool progress = false;
            for (auto from : correct)
            {
                auto replies = std::move(from->network.replies);
                from->network.replies.clear();
                for (auto& [to, bytes] : replies)
                {
                    progress = true;
                    correct.at(to - 2)->receive(from->self, bytes);
                }
                auto out = std::move(from->network.frames);
                from->network.frames.clear();
                for (auto const& bytes : out)
                {
                    Reader msg(bytes);
                    msg.u8();
                    auto kind = msg.u8();
                    if (msg.u64() != 1)
                        continue;
                    progress = true;
                    if (from == &four && kind == Simple::Echo)
                        ++echoes;
                    for (auto to : correct)
                        if (from != to)
                            to->receive(from->self, bytes);
                }
            }
            if (!progress)
                return;
        }
        assert(false);
    };
    drain();
    assert(two.executed == 1 && three.executed == 1);
    // The Byzantine sender can withhold COMMIT from replica 4. Its
    // decision must be possible using only the three correct replicas.
    assert(echoes == 1);
    if (!four.executed)
        std::cerr << name << " executed " << two.executed << " " << three.executed
                  << " " << four.executed << "\n";
    assert(four.executed == 1);
}

void simpleThresholds()
{
    // At n=8, f=2 the RBC delivery threshold is 5, while a commit
    // still needs 6. Test the two thresholds separately.
    for (bool optimistic : {false, true})
    {
        Simple s;
        s.propose("A");
        for (unsigned id = 1; id <= 4; ++id)
            s.vote(Simple::Ready, id, "A");
        s.advance(0, 0, 8, optimistic, true);
        assert(s.delivered() && s.commitSent()); // own READY makes five
        for (unsigned id = 1; id <= 4; ++id)
            s.commit(id);
        assert(!s.decide(6, 0, true));
        s.commit(5);
        assert(s.decide(6, 0, true));
    }

    for (unsigned n : {4, 7, 8, 16, 48})
    {
        unsigned f = (n - 1) / 3, quorum = n - f;
        unsigned threshold = (n + 2 * f - 1) / 2;
        Simple s;
        assert(s.propose("A") && !s.propose("B"));
        s.advance(0, 0, n, true, true);
        for (unsigned i = 1; i < threshold; ++i)
        {
            s.vote(Simple::Echo, i, "A");
            s.vote(Simple::Echo, i, "B");
            s.advance(0, 0, n, true, true);
            assert(!s.commitSent()); // leader echo excluded
        }
        s.vote(Simple::Echo, threshold, "A");
        s.advance(0, 0, n, true, false);
        assert(!s.commitSent());
        s.advance(0, 0, n, true, true);
        assert(s.commitSent());
        for (unsigned i = 1; i < quorum - 1; ++i)
        {
            s.commit(i);
            s.commit(i);
        }
        assert(!s.decide(quorum, 0, true));
        s.commit(quorum - 1);
        assert(!s.decide(quorum, 0, false));
        assert(s.decide(quorum, 0, true));
        assert(!s.decide(quorum, 0, true));

        Simple bracha;
        bracha.propose("A");
        for (unsigned i = 1; i < quorum; ++i)
            bracha.vote(Simple::Echo, i, "A");
        bracha.advance(0, 0, n, false, true);
        assert(!bracha.commitSent());
        for (unsigned i = 1; i < quorum; ++i)
            bracha.vote(Simple::Ready, i, "A");
        bracha.advance(0, 0, n, false, true);
        assert(bracha.commitSent());
    }
}

// Drop a proposal partway through fanout. Reorder and duplicate the rest,
// stagger disconnect notifications, and repeat with only protocol timeouts.
enum class Failure { Fanout, Staggered, LastBatch };
void crash(std::string const& name, unsigned n, unsigned seed, bool hints,
           Failure failure = Failure::Fanout)
{
    struct Packet { unsigned from, to; std::string data; };
    std::vector<Packet> queue;
    std::vector<std::unique_ptr<Node>> nodes;
    std::mt19937 rng(seed);
    std::set<unsigned> dead;
    auto cfg = config(name, n);
    cfg.deltaMs = 10;
    unsigned f = (n - 1) / 3;
    for (unsigned i = 1; i <= n; ++i)
    {
        nodes.push_back(std::make_unique<Node>(i, cfg));
        nodes.back()->available = failure == Failure::Fanout ? 12 : 1 + (seed % 2 == 0);
    }
    auto flush = [&](Node& node) {
        for (auto& frame : node.network.frames)
        {
            Reader in(frame);
            in.u8();
            auto kind = in.u8();
            auto round = in.u64();
            bool fail = failure == Failure::Fanout && !kind && round == 2 && dead.empty();
            for (unsigned id = 1; id <= n; ++id)
                if (id != node.self && !dead.count(id) && (!fail || id <= seed % (n + 1)))
                    queue.push_back({node.self, id, frame});
            if (fail)
            {
                for (unsigned j = 0; j < f; ++j)
                    dead.insert(2 + j);
                break;
            }
        }
        node.network.frames.clear();
        for (auto& [to, frame] : node.network.replies)
            queue.push_back({node.self, to, frame});
        node.network.replies.clear();
    };
    unsigned steps = 0;
    auto drain = [&](unsigned limit = 400000) {
        while (!queue.empty() && limit--)
        {
            assert(++steps < 400000);
            std::swap(queue[rng() % queue.size()], queue.back());
            auto e = std::move(queue.back());
            queue.pop_back();
            if (dead.count(e.to) || (failure != Failure::Fanout && dead.count(e.from)))
                continue;
            auto& to = *nodes.at(e.to - 1);
            to.receive(e.from, e.data);
            if (rng() % 5 == 0)
                to.receive(e.from, e.data);
            flush(to);
        }
    };
    for (auto& node : nodes)
    {
        node->protocol->inputAvailable();
        flush(*node);
    }
    if (failure != Failure::Fanout)
    {
        // Crash between arbitrary deliveries and drop in-flight frames
        // from stopped senders. Survivors can see different suffix lengths
        // or have already finalized the slot another replica is missing.
        for (unsigned k = 0; k < f; ++k)
        {
            drain(rng() % (4 * n * n));
            unsigned id;
            do { id = 1 + rng() % n; } while (dead.count(id));
            dead.insert(id);
            if (hints)
                for (auto& node : nodes)
                    if (!dead.count(node->self))
                    {
                        drain(rng() % n);
                        node->protocol->unavailable(dead);
                        flush(*node);
                    }
        }
        for (auto& node : nodes)
            if (!dead.count(node->self))
            {
                if (failure == Failure::Staggered)
                    node->available = 7;
                node->protocol->inputAvailable();
                flush(*node);
            }
    }
    drain();
    assert(dead.size() == f);
    auto done = [&] {
        for (auto& node : nodes)
            if (!dead.count(node->self) && node->executed != node->available)
                return false;
        return true;
    };
    for (unsigned i = 0; i < 200 && !done(); ++i)
    {
        FakeClock::t += std::chrono::milliseconds(10);
        for (auto& node : nodes)
            if (!dead.count(node->self))
            {
                if (failure == Failure::Fanout && hints && i == node->self % 3)
                    node->protocol->unavailable(dead);
                node->protocol->tick();
                flush(*node);
            }
        drain();
    }
    if (!done())
    {
        std::cerr << name << " n=" << n << " seed=" << seed << " hints=" << hints;
        for (auto& node : nodes)
            std::cerr << " " << node->executed;
        std::cerr << "\n";
    }
    assert(done());
    if (name == "tetrabft")
    {
        // Matching batch numbers alone would miss a fork in empty blocks.
        using Engine = consensus::TetraBFT<Node, FakeClock>;
        std::set<std::string> tips;
        for (auto& node : nodes)
            if (!dead.count(node->self))
                tips.insert(static_cast<Engine&>(*node->protocol).finalizedHash());
        assert(tips.size() == 1);
    }
}

void evidence()
{
    using namespace consensus::tetra;
    Reports reports;
    Block a{"A", {}, {}}, b{"B", {}, {}};
    for (unsigned id : {1, 2})
    {
        for (unsigned phase = 0; phase < 4; ++phase)
            reports[id].record(phase, 1, a);
    }
    for (bool suggest : {false, true})
    {
        assert(!safe(reports, 2, 3, 1, "A", suggest)); // insufficient reports
        reports[3] = {};
        assert(safe(reports, 2, 3, 1, "A", suggest));
        assert(!safe(reports, 2, 3, 1, "B", suggest)); // prior lock
        reports.erase(3);
    }
    reports[3] = {};
    reports[2].record(0, 2, b);
    assert(reports[2].claims(0, 1, "A"));
    assert(!reports[2].claims(0, 2, "A"));
    assert(safe(reports, 3, 3, 1, "A", false));
    assert(!safe(reports, 3, 3, 1, "B", false));

    // Never sign both COMMIT and TIMEOUT for the same Simple-IT round.
    Node n(4, config("simple_it_bracha", 4));
    n.available = 1;
    n.protocol->unavailable({1});
    assert(n.network.frames.size() == 1);
    Reader timeout(n.network.frames[0]);
    timeout.u8();
    assert(timeout.u8() == 7 && timeout.u64() == 1);
    Node primary(1, config("simple_it_bracha", 4));
    primary.available = 1;
    primary.protocol->inputAvailable();
    n.receive(1, primary.network.frames.at(0));
    for (unsigned id : {1, 2, 3})
    {
        Writer ready(Tag::Consensus);
        ready.u8(Simple::Ready);
        ready.u64(1);
        ready.string(digest("simple:1:0:1"));
        n.receive(id, ready.bytes);
    }
    for (auto const& frame : n.network.frames)
    {
        Reader in(frame);
        in.u8();
        assert(in.u8() != Simple::Commit);
    }
    assert(!n.executed);
}

// Exercise the real codec against one replica. The fixture supplies the
// other authenticated senders so old and future views can be interleaved.
struct Suffix
{
    using Protocol = consensus::TetraBFT<Node, FakeClock>;
    using Block = consensus::tetra::Block;
    using Report = consensus::tetra::Report;
    Node node;
    Protocol& engine;

    Suffix() : node(4, config("tetrabft", 4)), engine(static_cast<Protocol&>(*node.protocol))
    {
        node.available = 2;
    }

    static Block block(uint64_t r, std::string parent, std::string data)
    {
        std::string hex;
        for (unsigned char c : parent)
        {
            hex += "0123456789abcdef"[c >> 4];
            hex += "0123456789abcdef"[c & 15];
        }
        return {digest("tetra:" + std::to_string(r) + ":" + hex + ":" + data), parent, data};
    }
    void proposal(uint64_t r, Block const& b, uint64_t view = 0)
    {
        Writer w(Tag::Consensus);
        w.u8(view ? 9 : 0);
        w.u64(r);
        if (view)
            w.u64(view);
        w.string(b.hash);
        w.string(b.parent);
        w.string(b.data);
        node.receive(view ? view % 4 + 1 : (r - 1) % 4 + 1, w.bytes);
    }
    void votes(uint64_t r, Block const& b, uint64_t view = 0)
    {
        Writer w(Tag::Consensus);
        w.u8(view ? 10 : 6);
        w.u64(r);
        if (view)
            w.u64(view);
        w.string(b.hash);
        for (auto from : {1, 2})
            node.receive(from, w.bytes);
    }
    void change(unsigned from, uint64_t first, uint64_t view, uint64_t end)
    {
        Writer w(Tag::Consensus);
        w.u8(7);
        w.u64(first);
        w.u64(view);
        w.u64(end);
        node.receive(from, w.bytes);
    }
    void evidence(uint64_t r, uint64_t view, Report const& report)
    {
        Writer w(Tag::Consensus);
        w.u8(8);
        w.u64(r);
        w.u64(view);
        report.encode(w);
        for (auto from : {1, 2})
            node.receive(from, w.bytes);
    }
    std::map<uint64_t, Report> reports(uint64_t view)
    {
        std::map<uint64_t, Report> result;
        for (auto const& frame : node.network.frames)
        {
            Reader in(frame);
            in.u8();
            if (in.u8() != 8)
                continue;
            auto r = in.u64();
            assert(in.u64() == view);
            assert(result.emplace(r, Report::decode(in, view)).second);
        }
        node.network.frames.clear();
        return result;
    }
};

void suffixRecovery()
{
    using namespace std::chrono_literals;
    Suffix x;
    std::string parent(32, 0);
    std::vector<Suffix::Block> chain(1);
    for (unsigned i = 1; i <= 5; ++i)
    {
        auto b = x.block(i, parent, i <= 2 ? std::to_string(i) : "");
        parent = b.hash;
        chain.push_back(b);
        if (i != 4) // node 4 proposes its own empty descendant
            x.proposal(i, b);
        if (i < 4)
            x.votes(i, b);
        FakeClock::t += 100ms;
    }
    assert(x.engine.notarizedSlot() == 3 && !x.engine.finalizedSlot());
    x.node.network.frames.clear();
    FakeClock::t += 8499ms;
    x.engine.tick();
    assert(x.node.network.frames.empty());
    FakeClock::t += 1ms;
    x.engine.tick(); // 9Δ after slot 1 opened, not after notarization of 3
    assert(x.node.network.frames.size() == 1);
    Reader timeout(x.node.network.frames.front());
    timeout.u8();
    assert(timeout.u8() == 7 && timeout.u64() == 1 && timeout.u64() == 1 && timeout.u64() == 5);
    x.change(1, 1, 1, 4);
    x.change(1, 1, 1, 4);
    x.change(1, 1, 2, 5); // later requests do not erase the vote for view 1
    assert(x.engine.notarizedSlot() == 3 && !x.engine.viewChanges());
    x.change(2, 1, 1, 5);
    assert(!x.engine.notarizedSlot() && x.engine.largestRewind() == 3);
    auto reports = x.reports(1);
    assert(reports.size() == 5);
    for (unsigned i = 1; i <= 5; ++i)
        for (unsigned phase = 0; phase < 4; ++phase)
            assert(reports.at(i).last[phase].hash == (i + phase <= 4 ? chain[i].hash : ""));
    x.change(2, 1, 1, 5); // duplicate certificate
    x.votes(4, chain[4]); // late votes cannot complete the abandoned branch
    assert(!x.node.executed && x.node.network.frames.empty());

    // A retry must wait for fresh proof and fresh votes, even with the
    // same digest. Deliver the child proposal before the parent quorum.
    for (unsigned r = 1; r <= 5; ++r)
        x.proposal(r, chain[r], 1);
    assert(x.node.network.frames.empty());
    for (unsigned r = 1; r <= 5; ++r)
    {
        x.evidence(r, 1, reports.at(r));
        x.votes(r, chain[r]);
        assert(x.engine.notarizedSlot() == r - 1);
        x.votes(r, chain[r], 1);
        assert(x.engine.notarizedSlot() == r);
        assert(x.node.executed == (r >= 4 ? r - 3 : 0));
    }
    assert(x.engine.finalizedSlot() == 2 && x.engine.viewChanges() == 1);

    // A laggard can still be helped. The finalized prefix is immutable.
    x.change(1, 1, 2, 5);
    x.change(2, 1, 2, 5);
    assert(x.engine.finalizedSlot() == 2 && x.engine.notarizedSlot() == 2);
    assert(x.node.executed == 2);
    auto second = x.reports(2);
    assert(second.at(1).last[3].view == 1);
    auto bad = x.block(1, std::string(32, 0), "2");
    x.proposal(1, bad, 2);
    x.evidence(1, 2, {});
    x.votes(1, bad, 2);
    assert(x.node.network.frames.empty() && x.node.executed == 2);
}

void replaceNotarized()
{
    Suffix x;
    x.node.available = 1;
    auto a = x.block(1, std::string(32, 0), "1");
    auto old = x.block(2, a.hash, "");
    x.proposal(1, a);
    x.votes(1, a);
    x.proposal(2, old);
    x.votes(2, old);
    assert(x.engine.notarizedSlot() == 2);
    x.change(1, 1, 1, 3);
    assert(!x.engine.viewChanges());
    x.change(2, 1, 1, 3); // f+1 triggers self-relay
    auto reports = x.reports(1);
    assert(reports.size() == 3 && x.engine.largestRewind() == 2);
    x.node.available = 2;
    // Slot 2 had no vote-3 or vote-4 lock. Replace its empty block with
    // a real batch and rebuild slot 3 against the replacement hash.
    auto b = x.block(2, a.hash, "2");
    auto c = x.block(3, b.hash, "");
    auto d = x.block(4, c.hash, "");
    auto e = x.block(5, d.hash, "");
    unsigned r = 0;
    for (auto const& value : {a, b, c})
    {
        ++r;
        x.evidence(r, 1, reports.at(r));
        x.proposal(r, value, 1);
        x.votes(r, value, 1);
        assert(x.engine.notarizedSlot() == r);
    }
    x.votes(4, d); // a genuinely new slot resumes at view zero
    assert(x.node.executed == 1);
    x.proposal(5, e);
    x.votes(5, e);
    assert(x.node.executed == 2);
}

void startupTimers()
{
    using namespace std::chrono_literals;
    for (std::string name : {"tetrabft", "simple_it", "simple_it_bracha"})
    {
        auto cfg = config(name, 4);
        cfg.deltaMs = 10;
        Node n(4, cfg);
        n.available = 1;
        FakeClock::t += 2s; // peer and client setup
        n.protocol->start();
        auto bound = name == "tetrabft" ? 90ms : name == "simple_it" ? 80ms : 50ms;
        FakeClock::t += bound - 1ms;
        n.protocol->tick();
        assert(n.network.frames.empty());
        FakeClock::t += 1ms;
        n.protocol->tick();
        assert(n.network.frames.size() == 1);
    }
}

int main(int argc, char** argv)
{
    if (argc == 2 && std::string(argv[1]) == "--stress")
    {
        for (unsigned n : {4, 7, 10})
            for (bool hints : {false, true})
                for (unsigned seed = 1; seed <= 1200; ++seed)
                {
                    crash("tetrabft", n, seed, hints, Failure::Staggered);
                    if (seed <= 200)
                        crash("tetrabft", n, seed, hints, Failure::LastBatch);
                }
        std::cout << "TetraBFT passed 8400 crash schedules with matching finalized chains\n";
        return 0;
    }
    if (argc != 1)
        return 2;
    startupTimers();
    suffixRecovery();
    replaceNotarized();
    evidence();
    tetraChain();
    simpleThresholds();
    equivocation("simple_it");
    equivocation("simple_it_bracha");
    for (std::string name : {"tetrabft", "simple_it", "simple_it_bracha"})
    {
        simulate(name, 7, 0, false, true); // excluded voters never propose
        for (unsigned n : {4, 7, 8, 16})
            for (unsigned seed = 0; seed < 8; ++seed)
                simulate(name, n, seed, false);
        for (auto n : {4, 7})
            for (unsigned seed = 0; seed < 16; ++seed)
                for (bool hints : {false, true})
                    crash(name, n, seed, hints);
        if (name != "tetrabft")
            simulate(name, 4, 9, true);
    }
    // Include prior stalls with partially delivered proposals, concurrent
    // changes and no new client input after the last disconnect.
    for (unsigned n : {4, 7, 10})
        for (unsigned seed : {1, 2, 9, 27, 32, 155, 244, 501})
            for (bool hints : {false, true})
                for (auto failure : {Failure::Staggered, Failure::LastBatch})
                    crash("tetrabft", n, seed, hints, failure);
    std::cout << "TetraBFT and Simple-IT passed 101 rotation and 288 crash schedules, "
                 "suffix recovery and threshold checks\n";
    return 0;
}
