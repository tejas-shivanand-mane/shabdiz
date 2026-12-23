#include "communication.h"
#include "protocols/forget_it/ForgetITConsensus.h"
#include "protocols/iths/ITHSBlogConsensus.h"
#include "protocols/pbft/PBFTWire.h"
#include "protocols/shabdiz/ShabdizConsensus.h"
#include "protocols/simple_it/SimpleIT.h"
#include "protocols/tetrabft/TetraBFT.h"

namespace
{
using Class = Communication::Kind;

// Read only each codec's tag and any preceding slot number. Classify by
// message purpose, including the entire value/certificate in that category.
Class shabdiz(Reader& in)
{
    using K = consensus::ShabdizConsensus<unsigned, std::string>::Kind;
    switch (static_cast<K>(in.u8()))
    {
    case K::FastProposal: case K::SlowProposal: return Class::Proposal;
    case K::Prepare: case K::Commit: return Class::Vote;
    case K::Committed: case K::LeaderPool: case K::PoolReady: return Class::Control;
    case K::Collect: case K::Send: case K::Echo: case K::Ready:
    case K::Wish: case K::GetBlock: case K::BlockData: return Class::Recovery;
    }
    throw FrameError("Unknown Shabdiz message in counters");
}

Class forget(Reader& in)
{
    using F = consensus::ForgetITConsensus<unsigned>;
    if (!in.u64()) // Special catch-up request, no kind byte.
        return Class::Recovery;
    switch (in.u8())
    {
    case F::Prepare: return Class::Proposal;
    case F::Vote1: case F::Vote2: return Class::Vote;
    case F::Echo1: case F::Echo2: case F::Echo3: return Class::Recovery;
    default: throw FrameError("Unknown Forget-IT message in counters");
    }
}

Class iths(Reader& in)
{
    using I = consensus::ITHSBlogConsensus<unsigned>;
    in.u64();
    switch (in.u8())
    {
    case 0: case I::Suggest: return Class::Control;
    case I::Propose: return Class::Proposal;
    case I::Echo: case I::Accept: case I::Lock: case I::Commit: return Class::Vote;
    default: throw FrameError("Unknown IT-HS message in counters");
    }
}

Class tetra(Reader& in)
{
    using T = consensus::TetraBFT<Replica>;
    switch (in.u8())
    {
    case T::Proposal: case T::Retry: return Class::Proposal;
    case T::Vote: case T::Revote: return Class::Vote;
    case T::Evidence: case T::Change: return Class::Recovery;
    default: throw FrameError("Unknown TetraBFT message in counters");
    }
}

Class simple(Reader& in)
{
    using S = consensus::SimpleIT<Replica>;
    using R = consensus::SimpleITNormal<unsigned, std::string>;
    switch (in.u8())
    {
    case S::Proposal: return Class::Proposal;
    case R::Echo: case R::Vote: case R::Ack: case R::Ready: case R::Commit: return Class::Vote;
    case S::Timeout: case S::Accept: case S::Fetch: case S::Relay: return Class::Recovery;
    default: throw FrameError("Unknown Simple-IT message in counters");
    }
}

Class pbft(Reader& in)
{
    using namespace consensus::pbft;
    in.u64();
    switch (in.u32())
    {
    case Proposal: return Class::Proposal;
    case Prepare: case Commit: return Class::Vote;
    case Status: return Class::Control;
    case ViewChange: case NewView: case Fetch: case Decision: return Class::Recovery;
    default: throw FrameError("Unknown PBFT message in counters");
    }
}
}

Communication::Communication(Config const& c)
{
    if (!c.communicationCounters)
        return;
    if (c.protocol == "shabdiz") classify = shabdiz;
    else if (c.protocol == "forget_it") classify = forget;
    else if (c.protocol == "iths") classify = iths;
    else if (c.protocol == "tetrabft") classify = tetra;
    else if (c.protocol == "simple_it" || c.protocol == "simple_it_bracha") classify = simple;
    else if (c.pbft()) classify = pbft;
    else throw std::invalid_argument("Missing communication classifier");
}

void
Communication::completed(std::string_view frame)
{
    Reader in(frame);
    if (in.u32() != frame.size() - 4)
        throw FrameError("Invalid outbound frame length");
    auto tag = static_cast<Tag>(in.u8());
    if (tag == Tag::Epoch)
        in.u64();
    else if (tag != Tag::Consensus && tag != Tag::Suspect)
        return;
    switch (tag == Tag::Suspect ? Kind::Control : classify(in))
    {
    case Kind::Proposal: proposal += frame.size(); break;
    case Kind::Vote: voting += frame.size(); break;
    case Kind::Recovery: recovery += frame.size(); break;
    case Kind::Control: control += frame.size(); break;
    }
    ++messages;
    bytes += frame.size();
}

void
Communication::report(std::ostream& out, unsigned replica) const
{
    out << "[COMMUNICATION] replica=" << replica << " total_bytes=" << bytes
        << " total_messages=" << messages << " proposal_bytes=" << proposal
        << " voting_bytes=" << voting << " recovery_bytes=" << recovery
        << " control_bytes=" << control << '\n';
}
