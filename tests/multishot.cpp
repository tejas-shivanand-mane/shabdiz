// Port of the normal-path checks in stellar-core 431cf4f tests/tetrabft.
// Run the actual multi-shot state machine and codec with shuffled delivery.
#include "multishot.h"

#include <cassert>
#include <iostream>
#include <random>

using Simple = consensus::SimpleITNormal<unsigned, std::string>;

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
    consensus::MultiShot<Node> protocol;

    Node(unsigned id, Config const& cfg) : self(id), config(cfg), protocol(*this) {}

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
        protocol.receive(from, frame);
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
            node->protocol.inputAvailable();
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
    one.protocol.inputAvailable();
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

int main()
{
    tetraChain();
    simpleThresholds();
    for (std::string name : {"tetrabft", "simple_it", "simple_it_bracha"})
    {
        for (unsigned n : {4, 7, 8, 16})
            for (unsigned seed = 0; seed < 8; ++seed)
                simulate(name, n, seed, false);
        if (name != "tetrabft")
            simulate(name, 4, 9, true);
    }
    std::cout << "TetraBFT and Simple-IT passed 98 shuffled schedules and threshold checks\n";
}
