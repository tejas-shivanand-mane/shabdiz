// Adapted from stellar-core 431cf4f experiments/PBFT.cpp. See NOTICE.
#include "consensus/PBFT.h"
#include "replica.h"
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

    void inputAvailable() override { engine.input(); }
    void unavailable(std::set<unsigned> const& missing) override { engine.suspect(missing); }
    void tick() override { engine.tick(); }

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
                      " recovered_decisions=" + std::to_string(engine.recoveredDecisions) + "\n");
    }
};
}

std::unique_ptr<Protocol>
makePBFT(Replica& node, std::string const& keyDir)
{
    return std::make_unique<PBFT>(node, keyDir);
}
