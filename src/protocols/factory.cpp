#include "protocol.h"
#include "replica/replica.h"
#include "simple_it/SimpleIT.h"
#include "tetrabft/TetraBFT.h"
#include <stdexcept>

std::unique_ptr<Protocol>
makeProtocol(Replica& node, std::string const& keyDir)
{
    auto const& name = node.config.protocol;
    if (name == "shabdiz")
        return makeShabdiz(node);
    if (name == "iths")
        return makeITHS(node);
    if (node.config.pbft())
        return makePBFT(node, keyDir);
    if (name == "forget_it")
        return makeForgetIT(node);
    if (name == "tetrabft")
        return std::make_unique<consensus::TetraBFT<Replica>>(node);
    if (name == "simple_it" || name == "simple_it_bracha")
        return std::make_unique<consensus::SimpleIT<Replica>>(node);
    throw std::invalid_argument("Unknown protocol: " + name);
}
