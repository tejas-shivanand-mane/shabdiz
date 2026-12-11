#include "replica.h"
#include "consensus/ForgetITConsensus.h"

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
                throw std::runtime_error("Invalid Forget-IT value reference");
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

    unsigned leader(uint64_t seq) const { return members.at((seq - 1) % members.size()); }

    void start(uint64_t seq, Slot& slot, std::string const& data)
    {
        auto leaders = members;
        std::rotate(leaders.begin(), leaders.begin() + (seq - 1) % leaders.size(), leaders.end());
        slot.engine = std::make_unique<Engine>(node.self, leaders, data, nowMs(), 1000);
        for (auto const& [from, msg] : slot.early)
            slot.engine->receive(from, msg, nowMs());
        slot.early.clear();
    }

    void flush(uint64_t seq, Slot& slot)
    {
        for (auto const& msg : slot.engine->takeOutgoing())
        {
            if (msg.kind == Engine::Prepare)
                ++node.proposals;
            for (auto id : members)
                if (id != node.self)
                    node.network.send(id, slot.peers[id].encode(seq, msg));
        }
        slot.decision = slot.engine->state().decision;
    }

    // A leader proposes only after local execution of the preceding batch.
    // Followers can receive a full proposal ahead of their own client stream.
    void advance()
    {
        for (;;)
        {
            auto seq = node.executed + 1;
            auto& slot = slots[seq];
            if (!slot.engine && node.self == leader(seq))
            {
                auto input = node.input(seq);
                if (!input)
                    return;
                if (!node.valid(*input))
                    throw std::runtime_error("Invalid local Forget-IT group");
                start(seq, slot, *input);
                flush(seq, slot);
            }
            if (!slot.decision)
                return;
            node.commit(*slot.decision);
            slots.erase(seq);
        }
    }

  public:
    explicit ForgetIT(Replica& replica)
        : node(replica), members(node.config.members()) {}

    void inputAvailable() override { advance(); }

    void receive(unsigned from, Reader& frame) override
    {
        auto seq = frame.u64();
        if (seq <= node.executed)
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
                throw std::runtime_error("Invalid Forget-IT value");
        }
        if (!slot.engine)
        {
            // Same startup evidence as the fork's ForgetIT.cpp.
            bool proposal = msg.kind == Engine::Prepare && from == leader(seq) &&
                            msg.guard.tag == Value::Bottom;
            bool ingressVote = from == members.front() && node.self != leader(seq) &&
                ((msg.kind == Engine::Vote1 && msg.guard.tag == Value::Bottom) ||
                 (msg.kind == Engine::Vote2 && msg.guard.tag == Value::Safe));
            if (msg.view != 1 || msg.value.tag != Value::Data || !(proposal || ingressVote))
            {
                slot.early.emplace_back(from, std::move(msg));
                return;
            }
            start(seq, slot, msg.value.data);
        }
        slot.engine->receive(from, msg, nowMs());
        flush(seq, slot);
        advance();
    }

    void tick() override
    {
        for (auto& [seq, slot] : slots)
            if (slot.engine && !slot.decision)
            {
                slot.engine->tick(nowMs());
                flush(seq, slot);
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
