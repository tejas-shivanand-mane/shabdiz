#include "replica/replica.h"
#include "ForgetITConsensus.h"

namespace
{
using Engine = consensus::ForgetITConsensus<unsigned>;
using Message = Engine::Message;
using Value = Engine::Value;

uint64_t
nowMs()
{
    return std::chrono::duration_cast<std::chrono::milliseconds>(
               Clock::now().time_since_epoch()).count();
}

// A vote can refer to bytes already exchanged on this ordered connection
// in view 1 of this instance. The engine always sees the original value.
struct PeerValues
{
    static constexpr unsigned senderValue = 3;
    static constexpr unsigned recipientValue = 4;
    std::string sent;
    std::string received;

    static bool advertises(Message const& msg)
    {
        return msg.view == 1 && msg.value.tag == Value::Data &&
               (msg.kind == Engine::Prepare || msg.kind == Engine::Vote1);
    }

    std::string encode(uint64_t seq, Message const& msg)
    {
        Writer out(Tag::Consensus);
        out.u64(seq);
        out.u8(msg.kind);
        out.u64(msg.view);
        unsigned tag = msg.value.tag;
        if (msg.view == 1 && (msg.kind == Engine::Vote1 || msg.kind == Engine::Vote2) &&
            tag == Value::Data && !msg.value.data.empty())
        {
            if (sent == msg.value.data)
                tag = senderValue;
            else if (received == msg.value.data)
                tag = recipientValue;
        }
        out.u8(tag);
        if (tag == Value::Data)
            out.string(msg.value.data);
        out.u8(msg.guard.tag);
        if (msg.guard.tag == Value::Data)
            out.string(msg.guard.data);
        if (advertises(msg))
            sent = msg.value.data;
        return std::move(out.bytes);
    }

    Message decode(Reader& in)
    {
        Message msg{in.u8(), in.u64(), {}, {}};
        auto tag = in.u8();
        if (tag == senderValue || tag == recipientValue)
        {
            auto const& bytes = tag == senderValue ? received : sent;
            if (bytes.empty() || msg.view != 1 ||
                (msg.kind != Engine::Vote1 && msg.kind != Engine::Vote2))
                throw FrameError("Invalid Forget-IT value reference");
            msg.value = Value::value(bytes);
        }
        else
        {
            msg.value.tag = tag;
            if (tag == Value::Data)
                msg.value.data = in.string();
        }
        msg.guard.tag = in.u8();
        if (msg.guard.tag == Value::Data)
            msg.guard.data = in.string();
        in.finish();
        if (advertises(msg))
            received = msg.value.data;
        return msg;
    }
};

class ForgetIT final : public Protocol
{
    struct Slot
    {
        std::unique_ptr<Engine> engine;
        std::map<unsigned, PeerValues> peers;
        std::vector<std::pair<unsigned, Message>> early;
        std::optional<std::string> decision;
    };
    Replica& node;
    std::map<uint64_t, Slot> slots;
    std::vector<unsigned> members;

    std::set<unsigned> missing;
    static constexpr uint64_t Window = 64;
    uint64_t lastRequest = 0;

    unsigned leader(uint64_t seq) const { return node.config.proposer(seq - 1); }

    void beginInstance(uint64_t seq, Slot& slot, std::string const& data)
    {
        auto leaders = members;
        auto proposers = node.config.proposers;
        auto& rotation = proposers.empty() ? leaders : proposers;
        std::rotate(rotation.begin(), rotation.begin() + (seq - 1) % rotation.size(), rotation.end());
        slot.engine = std::make_unique<Engine>(node.self, std::move(leaders), data, nowMs(),
                                               node.config.deltaMs, std::move(proposers));
        for (auto const& [from, msg] : slot.early)
            slot.engine->receive(from, msg, nowMs());
        slot.early.clear();
    }

    void flush(uint64_t seq, Slot& slot)
    {
        auto& engine = *slot.engine;
        while (missing.count(engine.leader(engine.state().view)))
        {
            auto view = engine.state().view;
            engine.suspectLeader(nowMs());
            if (engine.state().view == view)
                break;
        }
        for (auto const& msg : engine.takeOutgoing())
        {
#ifdef ENABLE_CRASH_INJECTION
            if (msg.kind == Engine::Prepare && seq == node.executed + 1)
                node.checkCrash(true, seq, msg.view, engine.leader(msg.view));
#endif
            if (msg.kind == Engine::Prepare)
                ++node.proposals;
            for (auto id : members)
                if (id != node.self)
                    node.network.send(id, slot.peers[id].encode(seq, msg));
        }
        if (!slot.decision)
            slot.decision = engine.state().decision;
    }

    bool initial(uint64_t seq, unsigned from, Message const& msg) const
    {
        bool proposal = msg.kind == Engine::Prepare && from == leader(seq) &&
                        msg.guard.tag == Value::Bottom;
        bool ingressVote = from == node.config.proposer(0) && node.self != leader(seq) &&
            ((msg.kind == Engine::Vote1 && msg.guard.tag == Value::Bottom) ||
             (msg.kind == Engine::Vote2 && msg.guard.tag == Value::Safe));
        return msg.view == 1 && msg.value.tag == Value::Data && (proposal || ingressVote);
    }

    // A leader proposes only after local execution of the preceding batch.
    // Followers can receive a full proposal ahead of their own client stream.
    void advance()
    {
        for (;;)
        {
            auto seq = node.executed + 1;
            auto& slot = slots[seq];
            if (!slot.engine && !slot.early.empty())
            {
                auto it = std::find_if(slot.early.begin(), slot.early.end(), [&](auto const& item) {
                    return initial(seq, item.first, item.second);
                });
                if (it != slot.early.end())
                {
                    beginInstance(seq, slot, it->second.value.data);
                    flush(seq, slot);
                }
            }
            if (!slot.engine && (node.self == leader(seq) || missing.count(leader(seq))))
            {
                auto input = node.input(seq);
                if (!input)
                    return;
                if (!node.valid(*input))
                    throw std::runtime_error("Invalid local Forget-IT group");
                beginInstance(seq, slot, *input);
                flush(seq, slot);
            }
            if (!slot.decision)
                return;
            node.commit(*slot.decision);
            // A peer may have missed the last vote from a crashed replica.
            // Keep participating in recent instances on demand.
            if (seq > Window)
                slots.erase(seq - Window);
        }
    }

  public:
    explicit ForgetIT(Replica& replica)
        : node(replica), members(node.config.members()) {}

#ifdef ENABLE_CRASH_INJECTION
    void checkFollower() const override
    {
        auto seq = node.executed + 1;
        auto it = slots.find(seq);
        if (it == slots.end() || !it->second.engine)
            return node.checkCrash(false, seq, 1, leader(seq));
        auto& engine = *it->second.engine;
        auto v = engine.state().view;
        node.checkCrash(false, seq, v, engine.leader(v));
    }
#endif
    void inputAvailable() override { advance(); }

    void unavailable(std::set<unsigned> const& suspects) override
    {
        missing = suspects;
        auto seq = node.executed + 1;
        auto& slot = slots[seq];
        if (slot.engine)
            flush(seq, slot);
        advance();
    }

    void receive(unsigned from, Reader& frame) override
    {
        auto seq = frame.u64();
        if (!seq)
        {
            // A lagging peer asks us to keep the native timers running
            // even when our own decision preceded a partial send.
            auto request = frame.u64();
            frame.finish();
            auto it = slots.find(request);
            if (request <= node.executed && it != slots.end() && it->second.engine)
            {
                it->second.engine->tick(nowMs());
                flush(request, it->second);
            }
            return;
        }
        if ((seq <= node.executed && !slots.count(seq)) ||
            (seq > node.executed && seq - node.executed > Window))
        {
            frame.rest();
            return;
        }
        auto& slot = slots[seq];
        auto msg = slot.peers[from].decode(frame);
        for (auto const* value : {&msg.value, &msg.guard})
        {
            if (value->tag == Value::Data &&
                (!slot.engine || value->data != slot.engine->state().input) &&
                (!node.valid(value->data) || node.sequence(value->data) != seq))
                throw FrameError("Invalid Forget-IT value");
        }
        if (!slot.engine)
        {
            // The preceding batch can change the rotation. Bind the
            // engine only when that decision has been executed locally.
            if (seq > node.executed + 1 || !initial(seq, from, msg))
            {
                slot.early.emplace_back(from, std::move(msg));
                return;
            }
            beginInstance(seq, slot, msg.value.data);
        }
        slot.engine->receive(from, msg, nowMs());
        flush(seq, slot);
        advance();
    }

    void tick() override
    {
        auto seq = node.executed + 1;
        auto& slot = slots[seq];
        // A silent primary may never send PREPARE. Any replica with the
        // local batch can start its timer without voting for that input.
        if (!slot.engine)
        {
            auto input = node.input(seq);
            if (!input || !node.valid(*input))
                return;
            beginInstance(seq, slot, *input);
        }
        auto now = nowMs();
        slot.engine->tick(now);
        flush(seq, slot);
        if (!slot.decision && now - lastRequest >= 250)
        {
            Writer request(Tag::Consensus);
            request.u64(0);
            request.u64(seq);
            node.network.broadcast(request.bytes);
            lastRequest = now;
        }
        advance();
    }
};
}

std::unique_ptr<Protocol>
makeForgetIT(Replica& node)
{
    return std::make_unique<ForgetIT>(node);
}
