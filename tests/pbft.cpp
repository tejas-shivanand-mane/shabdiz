// Adapted for this benchmark. See NOTICE for attribution and changes.
// Use the production engine, codec and Ed25519 signatures with a fake clock.
#include "protocols/pbft/PBFT.h"
#include "config.h"
#include <cassert>
#include <iostream>
#include <random>

using namespace consensus::pbft;
using namespace std::chrono_literals;

struct FakeClock
{
    using time_point = std::chrono::steady_clock::time_point;
    static inline time_point t{10s};
    static time_point now() { return t; }
};

struct Event
{
    unsigned from, to;
    std::string bytes;
};

struct Channel
{
    unsigned id, n;
    std::vector<Event>& events;

    void send(unsigned to, std::string const& bytes) { events.push_back({id, to, bytes}); }
    void broadcast(std::string const& bytes)
    {
        for (unsigned to = 1; to <= n; ++to)
            if (to != id)
                send(to, bytes);
    }
};

struct Node
{
    Config config;
    unsigned self;
    Channel network;
    uint64_t executed = 0, available = 0, proposals = 0;
    Engine<Node, FakeClock> state;

    Node(Config const& cfg, unsigned id, std::vector<Event>& events, Keys keys)
        : config(cfg), self(id), network{id, config.count(), events},
          state(*this, std::move(keys)) {}

    std::optional<std::string> input(uint64_t seq) const
    {
        return seq <= available ? std::optional(std::to_string(seq)) : std::nullopt;
    }
    bool valid(std::string const& data) const { return !data.empty(); }
    uint64_t sequence(std::string const& data) const { return std::stoull(data); }
    void commit(std::string const& data)
    {
        assert(data == std::to_string(executed + 1));
        ++executed;
    }
};

struct Cluster
{
    unsigned n;
    std::vector<std::unique_ptr<Node>> nodes;
    std::vector<Event> events;
    std::mt19937 random;
    std::set<unsigned> stopped;
    bool suppressCommits = false;
    std::map<uint64_t, std::set<unsigned>> primaries;
    std::map<uint64_t, std::set<uint64_t>> installed;

    Cluster(unsigned count, bool rotate, unsigned seed) : n(count), random(seed)
    {
        Config cfg;
        cfg.protocol = rotate ? "pbft_rotating" : "pbft_fixed";
        cfg.pbftTimeoutMs = 100;
        cfg.replicas.resize(n);
        std::vector<Key> secrets, roster;
        for (unsigned i = 0; i < n; ++i)
        {
            auto k = EVP_PKEY_Q_keygen(nullptr, nullptr, "ED25519");
            assert(k);
            secrets.emplace_back(k, EVP_PKEY_free);
            unsigned char raw[32];
            size_t len = sizeof(raw);
            assert(EVP_PKEY_get_raw_public_key(k, raw, &len) == 1);
            roster.emplace_back(EVP_PKEY_new_raw_public_key(EVP_PKEY_ED25519, nullptr, raw, len),
                                EVP_PKEY_free);
        }
        for (unsigned id = 1; id <= n; ++id)
            nodes.push_back(std::make_unique<Node>(cfg, id, events, Keys(id, secrets[id - 1], roster)));
    }

    auto& state(unsigned id) { return nodes.at(id - 1)->state; }

    void supply(unsigned last)
    {
        for (auto& node : nodes)
            if (!stopped.count(node->self))
            {
                node->available = last;
                node->state.input();
            }
    }

    void drain()
    {
        size_t steps = 0;
        while (!events.empty())
        {
            assert(++steps < 500000);
            std::swap(events[random() % events.size()], events.back());
            auto e = std::move(events.back());
            events.pop_back();
            if (stopped.count(e.from) || stopped.count(e.to))
                continue;
            Reader in(e.bytes);
            assert(in.u8() == unsigned(Tag::Consensus));
            auto seq = in.u64();
            auto packet = decode(in, n);
            if (packet.kind == Commit && suppressCommits)
                continue;
            if (packet.kind == Proposal)
                primaries[seq].insert(e.from);
            if (packet.kind == NewView)
                installed[seq].insert(packet.view);
            state(e.to).receive(e.from, seq, packet);
            if (random() % 7 == 0)
                state(e.to).receive(e.from, seq, packet);
        }
    }

    void finish(unsigned last)
    {
        drain();
        for (unsigned t = 0; t < 500; ++t)
        {
            bool done = true;
            for (auto& node : nodes)
                if (!stopped.count(node->self) && node->executed != last)
                    done = false;
            if (done)
                break;
            FakeClock::t += 50ms;
            for (auto& node : nodes)
                if (!stopped.count(node->self))
                    node->state.tick();
            drain();
        }
        for (auto& node : nodes)
            if (!stopped.count(node->self))
            {
                assert(node->executed == last);
                assert(node->state.seq == last + 1);
                for (unsigned i = 1; i <= last; ++i)
                    assert(node->state.history.at(i).value == std::to_string(i));
            }
    }
};

void preparedRecovery(bool rotating)
{
    Cluster c(4, rotating, 68);
    c.suppressCommits = true;
    c.supply(1);
    c.drain();
    for (auto& node : c.nodes)
        assert(node->state.prepared && !node->executed);

    auto& r = c.state(2);
    auto proof = *r.prepared;
    assert(r.certificate(proof, 1, false));
    auto bad = proof;
    bad.proof.back() = bad.proof.front();
    assert(!r.certificate(bad, 1, false));
    bad = proof;
    bad.proof.front().signature[0] ^= 1;
    assert(!r.certificate(bad, 1, false));
    ++r.seq;
    assert(!r.certificate(proof, 1, false));
    --r.seq;
    assert(!r.certificate(proof, 1, true));

    Packet nv = proof;
    nv.kind = NewView;
    nv.view = 2;
    for (unsigned i : {1, 2, 3})
    {
        Report report;
        report.preparedView = 1;
        report.digest = proof.digest;
        report.author = c.state(i).sign(ViewChange, 2, proof.digest, 1);
        nv.reports.push_back(report);
    }
    auto& backup = c.state(4);
    backup.install(1, nv); // Only primary 2 can install view 2.
    assert(backup.view == 1);
    bad = nv;
    bad.reports.back() = bad.reports.front();
    backup.install(2, bad);
    assert(backup.view == 1);
    bad = nv;
    bad.value = "777";
    backup.install(2, bad);
    assert(backup.view == 1);
    // The new primary must keep the prepared value, even with a different input.
    r.candidate = "999";
    c.stopped.insert(1);
    c.suppressCommits = false;
    c.finish(1);
    auto const& decision = r.history.at(1);
    assert(decision.view > 1 && decision.valueView == 1 && decision.digest == proof.digest);
    assert(c.installed[1].count(decision.view));
    c.supply(2);
    c.finish(2);
    assert(r.history.at(2).view >= decision.view + (rotating ? 1 : 0));
    assert(!c.primaries[2].count(1));
}

void replay(bool rotating)
{
    Cluster c(4, rotating, 65);
    c.stopped.insert(1);
    c.supply(3);
    c.finish(3);
    c.stopped.clear();
    auto forged = c.state(2).history.at(1);
    forged.proof.back() = forged.proof.front();
    c.state(1).receive(2, 1, forged);
    assert(c.state(1).seq == 1);
    c.finish(3); // No more client input. Status/fetch must repair the gap.
    assert(c.state(1).recoveredDecisions == 3);
    c.supply(5);
    c.finish(5);
}

// With two consecutive primary failures, a lagging third replica can be
// essential for the next quorum. A valid decision must immediately open
// retrieval of its successor, even with the retry clock frozen.
void replayGap()
{
    Cluster c(7, false, 51);
    c.stopped = {3};
    c.supply(12);
    c.drain();
    assert(c.state(4).seq == 13);
    c.stopped = {1, 2};
    for (unsigned i = 3; i <= 7; ++i)
        c.state(i).suspect(c.stopped);
    auto& behind = c.state(3);
    auto status = c.state(4).packet(Status);
    behind.receive(4, 13, status);
    auto sent = c.events.size();
    behind.receive(4, 13, status);
    assert(c.events.size() == sent); // throttle retries of the same request
    c.drain();
    assert(behind.recoveredDecisions == 12 && behind.seq == 13);
    c.supply(14);
    c.finish(14);
    for (unsigned i = 3; i <= 7; ++i)
        assert(c.state(i).history.at(14).proof.size() == 5);
}

// Reproduce the 1,139-decision gap seen at n=16, load=400. The first
// 139 decisions are already outside the normal history on every peer.
void replayBeyondHistory()
{
    Cluster c(4, false, 23);
    c.stopped = {4};
    c.supply(1139);
    c.drain();
    auto& donor = c.state(1);
    auto& behind = c.state(4);
    assert(donor.seq == 1140 && donor.history.begin()->first == 140);
    assert(donor.replay.find(1) && donor.replay.find(139) && !donor.replay.find(140));

    // Archived decisions still require a full, valid commit certificate.
    Reader r(*donor.replay.find(1));
    assert(r.u8() == unsigned(Tag::Consensus) && r.u64() == 1);
    auto bad = decode(r, 4);
    bad.proof.front().signature[0] ^= 1;
    behind.receive(1, 1, bad);
    assert(behind.seq == 1 && !behind.recoveredDecisions);

    c.stopped.clear();
    behind.receive(1, donor.seq, donor.packet(Status));
    assert(c.events.size() == 1 && c.events.front().to == 1);
    c.events.clear(); // lose the first request to the preferred peer
    FakeClock::t += 250ms;
    behind.tick();
    c.drain();
    assert(behind.seq == 1140 && behind.recoveredDecisions == 1139);
    assert(donor.replayHits && !donor.fetchMisses);
    for (unsigned id : {2, 3, 4})
        donor.receive(id, 1140, c.state(id).packet(Status));
    assert(!donor.replay.find(139) && donor.replay.evicted == 0);

    // The last batch can be missed after the donors stop advertising.
    c.stopped = {4};
    c.supply(1140);
    c.drain();
    c.stopped.clear();
    behind.workloadFinished(1140);
    assert(behind.seq == 1140);
    c.drain();
    assert(behind.seq == 1141 && behind.recoveredDecisions == 1140);
}

void boundedReplay()
{
    Cluster c(4, false, 24);
    c.supply(2);
    c.finish(2);
    auto& history = c.state(1).history;
    ReplayBuffer buffer(4, 1, encode(2, history.at(2)).size());
    buffer.retain(1, history.at(1));
    buffer.retain(2, history.at(2));
    assert(!buffer.find(1) && buffer.find(2) && buffer.evicted == 1);
    buffer.progress(2, 3);
    buffer.progress(3, 3);
    buffer.progress(2, 1); // stale progress cannot pin old decisions
    buffer.progress(4, 2);
    assert(buffer.find(2));
    buffer.progress(4, 3);
    assert(!buffer.find(2) && buffer.evicted == 1);
}

void skipFailed(bool rotating)
{
    Cluster c(7, rotating, 76);
    c.stopped = {1, 2};
    // Advance many rotations with a frozen clock. A disconnect must not
    // install a view by itself or lower the prepare/commit threshold.
    auto& first = c.state(3);
    first.suspect(c.stopped);
    assert(first.changing && !first.installedViews && first.quorum == 5);
    c.supply(20);
    c.drain();
    assert(first.history.empty());
    for (auto id : {4, 5, 6, 7})
        c.state(id).suspect(c.stopped);
    c.drain();
    // Once committed, even a cleared transport hint cannot restore a
    // retired primary. Existing certificates still use the original IDs.
    for (auto id : {3, 4, 5, 6, 7})
    {
        auto& engine = c.state(id);
        engine.owner.config.proposers = {3, 4, 5, 6, 7};
        engine.suspect({});
        assert(engine.nextLive(8) == 10);
    }
    c.supply(30);
    c.drain();
    for (unsigned seq = 1; seq <= 30; ++seq)
    {
        unsigned expected = rotating ? 3 + (seq - 1) % 5 : 3;
        assert(c.primaries[seq] == std::set<unsigned>{expected});
        for (auto id : {3, 4, 5, 6, 7})
            assert(c.state(id).history.at(seq).proof.size() == 5);
    }
}

int main()
{
    replayGap();
    replayBeyondHistory();
    boundedReplay();
    for (bool rotating : {false, true})
    {
        for (unsigned n : {4, 7, 8, 49})
            for (unsigned seed = 1; seed <= (n == 49 ? 1u : 3u); ++seed)
            {
                Cluster c(n, rotating, seed);
                unsigned last = n == 49 ? 2 : n * 2;
                c.supply(last);
                c.finish(last);
                for (unsigned s = 1; s <= last; ++s)
                {
                    assert(c.primaries[s] == std::set<unsigned>{rotating ? (s - 1) % n + 1 : 1});
                    if (rotating && s > 1)
                        assert(c.installed[s].count(s));
                    else
                        assert(c.installed[s].empty());
                }
            }
        skipFailed(rotating);
        preparedRecovery(rotating);
        replay(rotating);
    }
    std::cout << "PBFT fixed and rotating passed signed quorum, view change, primary loss, "
                 "prepared value and decision replay tests\n";
}
