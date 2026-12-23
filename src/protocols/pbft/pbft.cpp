// Adapted for this benchmark. See NOTICE for attribution and changes.
#include "PBFT.h"
#include "replica/replica.h"
#include <iostream>

namespace
{
using namespace consensus::pbft;

class PBFT final : public Protocol
{
    Engine<Replica> engine;

  public:
    PBFT(Replica& node, std::string const& keyDir)
        : engine(node, Keys::load(node.self, node.config.count(), keyDir)) {}

#ifdef ENABLE_CRASH_INJECTION
    void checkFollower() const override
    {
        if (!engine.changing)
            engine.owner.checkCrash(false, engine.seq, engine.view, engine.leader(engine.view));
    }
#endif
    void inputAvailable() override { engine.input(); }
    void unavailable(std::set<unsigned> const& missing) override { engine.suspect(missing); }
    void tick() override { engine.tick(); }

    void workloadFinished(uint64_t batches) override
    {
        if (engine.seq <= batches)
            std::cerr << "[PBFT_DRAIN] unix_ms=" << unixMs() << " next=" << engine.seq
                      << " target=" << batches << " highest_seen=" << engine.highestSeen << '\n';
        engine.workloadFinished(batches);
    }

    void receive(unsigned from, Reader& frame) override
    {
        auto seq = frame.u64();
        auto packet = decode(frame, engine.n);
        engine.receive(from, seq, packet);
    }

    ~PBFT() override
    {
        std::cerr << ("[PBFT] replica=" + std::to_string(engine.self) +
                      " new_views=" + std::to_string(engine.installedViews) +
                      " recovered_decisions=" + std::to_string(engine.recoveredDecisions) +
                      " replay_hits=" + std::to_string(engine.replayHits) +
                      " replay_evictions=" + std::to_string(engine.replay.evicted) +
                      " fetch_misses=" + std::to_string(engine.fetchMisses) + "\n");
    }
};
}

std::unique_ptr<Protocol>
makePBFT(Replica& node, std::string const& keyDir)
{
    return std::make_unique<PBFT>(node, keyDir);
}
