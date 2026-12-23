#include "transport/communication.h"
#include "protocols/pbft/PBFTWire.h"
#include <cassert>
#include <sstream>

int main()
{
    using namespace consensus::pbft;
    Config cfg;
    cfg.protocol = "pbft_rotating";
    assert(!Communication(cfg).classify);
    cfg.communicationCounters = true;
    Communication counts(cfg);
    auto send = [&](std::string const& payload) {
        Writer frame;
        frame.string(payload);
        counts.completed(frame.bytes);
        return frame.bytes.size();
    };
    send(Writer(Tag::Hello).bytes);
    assert(!counts.messages && !counts.bytes);
    Packet packet;
    packet.kind = Proposal;
    packet.value = "batch";
    auto size = send(encode(1, packet));
    send(encode(1, packet)); // Same broadcast to another destination.
    assert(counts.proposal == 2 * size);
    packet.value.clear();
    packet.kind = Prepare;
    auto vote = send(encode(1, packet));
    packet.kind = NewView;
    auto recovery = send(encode(1, packet));
    packet.kind = Status;
    auto control = send(encode(1, packet));
    assert(counts.voting == vote && counts.recovery == recovery && counts.control == control);
    assert(counts.messages == 5 && counts.bytes == 2 * size + vote + recovery + control);
    Writer report(Tag::Suspect);
    report.u32(1);
    report.u32(2);
    auto reportSize = send(report.bytes);
    assert(counts.control == control + reportSize);
    Writer next(Tag::Epoch);
    next.u64(40);
    packet.kind = Prepare;
    next.bytes.append(encode(1, packet), 1);
    auto wrappedSize = send(next.bytes);
    assert(counts.voting == vote + wrappedSize && wrappedSize == vote + 8);
    std::ostringstream log;
    counts.report(log, 4);
    assert(log.str().starts_with("[COMMUNICATION] replica=4 total_bytes="));
}
