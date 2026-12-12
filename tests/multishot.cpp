// Port of the normal-path checks in stellar-core 431cf4f tests/tetrabft.
// Run the actual multi-shot state machine and codec with shuffled delivery.
#include "consensus/TetraBFT.h"
#include "consensus/SimpleIT.h"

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
    uint64_t proposals = 0, executed = 0, available = 0;
    struct Outbox
    {
        std::vector<std::string> frames;
        void broadcast(std::string const& frame) { frames.push_back(frame); }
    } network;
    std::unique_ptr<Protocol> protocol;

    Node(unsigned id, Config const& cfg) : self(id), config(cfg)
    {
        if (cfg.protocol == "tetrabft")
            protocol = std::make_unique<consensus::TetraBFT<Node, FakeClock>>(*this);
        else
            protocol = std::make_unique<consensus::SimpleIT<Node, FakeClock>>(*this);
    }

    // Stand in for the two-group window, with one number per real batch.
    std::optional<std::string> input(uint64_t seq)
    {
        assert(seq > executed);
        if (seq <= available && seq <= executed + 2)
            return std::to_string(seq);
        return {};
    }
    bool valid(std::string const& data) { return !data.empty() && data != "invalid"; }
    uint64_t sequence(std::string const& data) { return std::stoull(data); }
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

void simulate(std::string const& name, unsigned n, unsigned seed, bool delayParent)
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
    for (unsigned id = 1; id <= n; ++id)
        nodes.push_back(std::make_unique<Node>(id, config(name, n)));

    auto flush = [&](Node& node) {
        for (auto const& bytes : node.network.frames)
        {
            Reader msg(bytes);
            assert(msg.u8() == unsigned(Tag::Consensus));
            auto kind = msg.u8();
            auto round = msg.u64();
            if (!kind)
            {
                assert(node.self == (round - 1) % n + 1);
                assert(rounds.insert(round).second);
            }
            else if (kind == Simple::Commit)
                msg.finish(); // round only
            else
            {
                assert(msg.string().size() == SHA256_DIGEST_LENGTH);
                msg.finish(); // votes must not carry the batch
                if (name == "simple_it_bracha")
                    assert(kind == Simple::Echo || kind == Simple::Ready);
            }
            auto& queue = delayParent && kind == Simple::Commit && round == 1
                              ? delayed : events;
            for (unsigned to = 1; to <= n; ++to)
                if (node.self != to)
                    queue.push_back({node.self, to, bytes});
        }
        node.network.frames.clear();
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

void simpleThresholds()
{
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
void crash(std::string const& name, unsigned n, unsigned seed, bool hints)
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
        nodes.back()->available = 12;
    }
    auto flush = [&](Node& node) {
        for (auto& frame : node.network.frames)
        {
            Reader in(frame);
            in.u8();
            auto kind = in.u8();
            auto round = in.u64();
            bool fail = !kind && round == 2 && dead.empty();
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
    };
    unsigned steps = 0;
    auto drain = [&]() {
        while (!queue.empty())
        {
            assert(++steps < 400000);
            std::swap(queue[rng() % queue.size()], queue.back());
            auto e = std::move(queue.back());
            queue.pop_back();
            if (dead.count(e.to))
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
                if (hints && i == node->self % 3)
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

int main()
{
    evidence();
    tetraChain();
    simpleThresholds();
    for (std::string name : {"tetrabft", "simple_it", "simple_it_bracha"})
    {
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
    std::cout << "TetraBFT and Simple-IT passed 98 healthy and 192 crash schedules plus threshold checks\n";
}
