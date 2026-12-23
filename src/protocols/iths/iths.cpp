// Adapted for this benchmark. See NOTICE for attribution and changes.
#include "ITHSBlogConsensus.h"
#include "clock.h"
#include "replica/replica.h"

namespace
{
using Core = consensus::ITHSBlogConsensus<unsigned>;
using Message = Core::Message;

// Run a single instance per complete group. The instance
// number identifies the agreement. A timestamp only schedules its views.
class ITHS final : public Protocol
{
    struct Slot
    {
        uint64_t epoch = 0, readyAt = 0;
        std::vector<std::pair<unsigned, Message>> pending;
    };
    Replica& node;
    std::map<uint64_t, Slot> slots;
    std::unique_ptr<Core> core;
    std::set<unsigned> missing;
    uint64_t offset = 0;
    unsigned const delta;

    unsigned first(uint64_t seq) const
    {
        return node.config.rotateITHS ? 1 + (seq - 1) % node.config.count() : 1;
    }

    unsigned announcer(uint64_t seq) const
    {
        unsigned id = first(seq);
        while (missing.count(id))
            id = id % node.config.count() + 1;
        return id;
    }

    void start(uint64_t seq, Slot& slot, std::string const& data, uint64_t now)
    {
        if (!slot.readyAt)
            slot.readyAt = now;
        if (!slot.epoch && node.self == announcer(seq))
        {
            slot.epoch = now;
            Writer out(Tag::Consensus);
            out.u64(seq);
            out.u8(0);
            out.u64(now);
            node.network.broadcast(out.bytes);
        }
        // A dead ingress node must not prevent view 1 from starting.
        // If START was lost, use the local batch-ready clock. Never reset
        // an instance or split its vote counts on a late timestamp.
        if (!slot.epoch && now >= slot.readyAt + 2ull * delta)
            slot.epoch = slot.readyAt;
        if (!slot.epoch)
            return;
        auto leaders = node.config.members();
        std::rotate(leaders.begin(), leaders.begin() + first(seq) - 1, leaders.end());
        offset = 0;
        core = std::make_unique<Core>(node.self, std::move(leaders), data,
                                      slot.epoch, now, delta);
        for (auto const& [id, msg] : slot.pending)
            core->receive(id, msg, now);
        slot.pending.clear();
    }

    void drive()
    {
        for (;;)
        {
            uint64_t seq = node.executed + 1, now = unixMs();
            if (!core)
            {
                auto data = node.input(seq);
                if (!data)
                    return;
                start(seq, slots[seq], *data, now);
                if (!core)
                    return;
            }
            core->tick(now + offset);
            // Optional crash-stop acceleration only. Still use full view
            // numbers, SUGGEST evidence, 2*Delta wait and the fixed quorum.
            while (!core->decision() && core->view() && missing.count(core->leader(core->view())))
            {
                offset = core->epoch() + core->view() * 10ull * delta - now;
                core->tick(now + offset);
            }
            for (auto const& out : core->takeOutgoing())
            {
                auto const& m = out.message;
#ifdef ENABLE_CRASH_INJECTION
                if (m.kind == Core::Propose)
                    node.checkCrash(true, seq, m.view, core->leader(m.view));
#endif
                node.proposals += m.kind == Core::Propose;
                Writer w(Tag::Consensus);
                w.u64(seq);
                w.u8(m.kind);
                w.u64(m.view);
                w.u64(m.lockView);
                w.string(m.value);
                if (out.recipient)
                    node.network.send(*out.recipient, w.bytes);
                else
                    node.network.broadcast(w.bytes);
            }
            if (!core->decision())
                return;
            node.commit(*core->decision());
            core.reset();
            slots.erase(seq);
        }
    }

  public:
    explicit ITHS(Replica& n) : node(n), delta(n.config.deltaMs) {}
#ifdef ENABLE_CRASH_INJECTION
    void checkFollower() const override
    {
        if (core && core->view())
            node.checkCrash(false, node.executed + 1, core->view(), core->leader(core->view()));
    }
#endif
    void inputAvailable() override { drive(); }
    void unavailable(std::set<unsigned> const& suspects) override
    {
        missing = suspects;
        drive();
    }
    void tick() override
    {
        if (!core || core->view() == 0)
            return drive();
        auto now = unixMs() + offset;
        auto deadline = core->nextDeadline(now);
        if (!deadline || *deadline <= now ||
            (core->leader(core->view()) == node.self &&
             now >= core->epoch() + (core->view() - 1) * 10ull * delta + 2ull * delta))
            drive();
    }
    void receive(unsigned from, Reader& in) override
    {
        auto seq = in.u64();
        auto kind = in.u8();
        if (!from || from > node.config.count() || from == node.self ||
            seq <= node.executed || seq - node.executed > 64 || kind > Core::Commit)
        {
            in.rest();
            return;
        }
        auto& slot = slots[seq];
        if (!kind)
        {
            auto epoch = in.u64();
            in.finish();
            if (!slot.epoch && from == announcer(seq) && epoch && epoch <= unixMs() + delta)
                slot.epoch = epoch;
        }
        else
        {
            Message m{kind, in.u64(), in.u64(), in.string()};
            in.finish();
            if (!node.valid(m.value) || node.sequence(m.value) != seq)
                return;
            if (core && seq == node.executed + 1)
                core->receive(from, m, unixMs() + offset);
            else
                slot.pending.emplace_back(from, std::move(m));
        }
        drive();
    }
};
}

std::unique_ptr<Protocol>
makeITHS(Replica& node)
{
    return std::make_unique<ITHS>(node);
}
