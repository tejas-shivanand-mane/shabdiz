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
    Replica& node;
    std::vector<unsigned> leaders;
    std::vector<PeerValues> peers;
    std::unique_ptr<Engine> engine;
    using Packet = std::pair<unsigned, std::string>;
    std::map<uint64_t, std::vector<Packet>> waiting;

    // Start one instance per batch. Rotate only after local execution.
    void drive()
    {
        for (;;)
        {
            auto seq = node.executed + 1;
            if (!engine)
            {
                auto input = node.input(seq);
                if (!input)
                    return;
                engine = std::make_unique<Engine>(node.self, leaders, std::move(*input),
                                                  nowMs(), 1000);
                if (auto it = waiting.find(seq); it != waiting.end())
                {
                    for (auto const& [from, bytes] : it->second)
                    {
                        Reader frame(bytes);
                        engine->receive(from, peers[from].decode(frame), nowMs());
                    }
                    waiting.erase(it);
                }
            }
            for (auto const& msg : engine->takeOutgoing())
            {
                if (msg.kind == Engine::Prepare)
                    ++node.proposals;
                for (auto id : leaders)
                    if (id != node.self)
                        node.network.send(id, peers[id].encode(seq, msg));
            }
            if (!engine->state().decision)
                return;
            node.commit(*engine->state().decision);
            engine.reset();
            peers.assign(peers.size(), {});
            std::rotate(leaders.begin(), leaders.begin() + 1, leaders.end());
        }
    }

  public:
    explicit ForgetIT(Replica& replica)
        : node(replica), leaders(node.config.members()), peers(leaders.size() + 1) {}

    void inputAvailable() override { drive(); }

    void receive(unsigned from, Reader& frame) override
    {
        auto seq = frame.u64();
        if (seq <= node.executed)
            frame.rest();
        else if (!engine || seq != node.executed + 1)
            waiting[seq].emplace_back(from, frame.rest());
        else
        {
            engine->receive(from, peers[from].decode(frame), nowMs());
            drive();
        }
    }

    void tick() override
    {
        if (engine)
        {
            engine->tick(nowMs());
            drive();
        }
    }
};
}

std::unique_ptr<Protocol>
makeForgetIT(Replica& node)
{
    return std::make_unique<ForgetIT>(node);
}
