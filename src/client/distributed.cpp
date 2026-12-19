// Only rendezvous and statistics traverse this link. Each load VM sends
// individual requests directly to all replicas over its persistent connections.
#include "clock.h"
#include "driver.h"
#include "transport/wire.h"
#include <asio.hpp>
#include <asio/ssl.hpp>
#include <openssl/x509v3.h>
#include <thread>

using namespace std::chrono_literals;

namespace
{
using tcp = asio::ip::tcp;
using Link = asio::ssl::stream<tcp::socket>;

void credentials(asio::ssl::context& tls, std::string const& dir)
{
    tls.load_verify_file(dir + "/trust.pem");
    tls.use_certificate_chain_file(dir + "/cert.pem");
    tls.use_private_key_file(dir + "/key.pem", asio::ssl::context::pem);
    tls.set_verify_mode(asio::ssl::verify_peer | asio::ssl::verify_fail_if_no_peer_cert);
    if (SSL_CTX_set_min_proto_version(tls.native_handle(), TLS1_3_VERSION) != 1)
        throw std::runtime_error("TLS 1.3 unavailable");
}

void put(Link& peer, uint64_t n)
{
    Writer w;
    w.u64(n);
    asio::write(peer, asio::buffer(w.bytes));
}

uint64_t get(Link& peer)
{
    char data[8];
    asio::read(peer, asio::buffer(data));
    return Reader({data, 8}).u64();
}

void authenticate(Link& peer, unsigned expected, Config const& c)
{
    peer.handshake(expected ? asio::ssl::stream_base::client : asio::ssl::stream_base::server);
    auto cert = SSL_get_peer_certificate(peer.native_handle());
    auto name = "node-" + std::to_string(expected);
    bool valid = cert && X509_check_host(cert, name.c_str(), name.size(),
                                         X509_CHECK_FLAG_NO_WILDCARDS, nullptr) == 1;
    X509_free(cert);
    if (!valid)
        throw std::runtime_error("Unexpected load generator identity");
    asio::write(peer, asio::buffer(c.fingerprint));
    std::string hash(c.fingerprint.size(), 0);
    asio::read(peer, asio::buffer(hash));
    if (hash != c.fingerprint)
        throw std::runtime_error("Client configurations differ");
}
}

Trial runClients(Config const& c, std::set<unsigned> const& ready, std::string const& keys)
{
    asio::io_context io;
    asio::ssl::context tls(asio::ssl::context::tls);
    std::vector<std::unique_ptr<Link>> peers;
    if (c.clients() > 1)
    {
        if (ready.size() != c.count())
            throw std::runtime_error("Multi-client runs require all replicas at startup");
        credentials(tls, keys);
    }
    for (auto const& host : c.extraClients)
    {
        auto& peer = peers.emplace_back(std::make_unique<Link>(io, tls));
        tcp::endpoint address(asio::ip::make_address_v4(host.ip), host.port);
        auto deadline = std::chrono::steady_clock::now() + 90s;
        for (;;)
        {
            asio::error_code ec;
            peer->next_layer().connect(address, ec);
            if (!ec)
                break;
            if (std::chrono::steady_clock::now() > deadline)
                throw asio::system_error(ec);
            peer->next_layer().close();
            std::this_thread::sleep_for(200ms);
        }
        authenticate(*peer, c.count() + peers.size(), c);
    }
    uint64_t start = c.startMs ? c.startMs : c.clientLead ? unixMs() + c.clientLead * 1000 : 0;
    for (auto& peer : peers)
        put(*peer, start);
    // The final partial batch can belong to any combination of clients.
    // Keep every ACK stream open until the global target has drained.
    auto result = runWorkload(c, ready, 0, start, [&](uint64_t sent, uint64_t reads, uint64_t acked) {
        for (auto& peer : peers)
        {
            sent += get(*peer);
            reads += get(*peer);
            acked += get(*peer);
        }
        bool complete = acked == sent - (sent - reads) % c.batchSize;
        for (auto& peer : peers)
            put(*peer, complete);
        return complete;
    });
    auto first = result.startMs, last = first;
    for (auto& peer : peers)
    {
        result.sent += get(*peer);
        result.acked += get(*peer);
        result.measured += get(*peer);
        result.reads += get(*peer);
        result.latencyUs += get(*peer);
        auto actual = get(*peer);
        first = std::min(first, actual);
        last = std::max(last, actual);
    }
    result.skewMs = last - first;
    if (result.skewMs > 1000 || !result.measured)
        throw std::runtime_error("Excessive start skew or no ACKs in the measurement window");
    return result;
}

void serveLoad(Config const& c, unsigned index, std::string const& keys)
{
    auto const& host = c.extraClients.at(index - 1);
    asio::io_context io;
    asio::ssl::context tls(asio::ssl::context::tls);
    credentials(tls, keys);
    tcp::acceptor listener(io, {asio::ip::make_address_v4(host.ip), host.port});
    Link peer(io, tls);
    listener.accept(peer.next_layer());
    authenticate(peer, 0, c);
    auto ids = c.members();
    auto trial = runWorkload(c, {ids.begin(), ids.end()}, index, get(peer), [&](uint64_t sent, uint64_t reads, uint64_t acked) {
        put(peer, sent);
        put(peer, reads);
        put(peer, acked);
        return get(peer) != 0;
    });
    for (auto n : {trial.sent, trial.acked, trial.measured, trial.reads, trial.latencyUs, trial.startMs})
        put(peer, n);
}
