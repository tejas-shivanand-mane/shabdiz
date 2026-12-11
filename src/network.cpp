#include "network.h"

#include <asio.hpp>
#include <asio/ssl.hpp>
#include <openssl/x509v3.h>
#include <deque>
#include <iostream>
#include <map>

using asio::ip::tcp;
using namespace std::chrono_literals;

namespace
{
using Frame = std::shared_ptr<std::string const>;
constexpr unsigned maxFrame = 1024 * 1024;

Frame
pack(std::string const& payload)
{
    if (payload.empty() || payload.size() > maxFrame)
        throw std::runtime_error("Invalid outgoing frame length");
    Writer out;
    out.u32(payload.size());
    out.bytes += payload;
    return std::make_shared<std::string const>(std::move(out.bytes));
}
}

struct Network::Impl
{
    struct Link;
    Config const& config;
    unsigned self;
    asio::io_context io;
    asio::ssl::context tls{asio::ssl::context::tls};
    tcp::acceptor listener{io};
    asio::steady_timer timer{io};
    std::map<unsigned, std::shared_ptr<Link>> peers;
    Handler* handler = nullptr;
    bool closing = false;
    bool reported = false;
    Clock::time_point started = Clock::now();

    Impl(Config const& cfg, unsigned id, std::string const& dir)
        : config(cfg), self(id)
    {
        tls.load_verify_file(dir + "/trust.pem");
        tls.use_certificate_chain_file(dir + "/cert.pem");
        tls.use_private_key_file(dir + "/key.pem", asio::ssl::context::pem);
        tls.set_verify_mode(asio::ssl::verify_peer |
                            asio::ssl::verify_fail_if_no_peer_cert);
        if (SSL_CTX_set_min_proto_version(tls.native_handle(), TLS1_3_VERSION) != 1)
            throw std::runtime_error("TLS 1.3 unavailable");
    }

    void accept();
    void connect(unsigned id);
    void checkTimer();
    void checkDrained();
};

struct Network::Impl::Link : std::enable_shared_from_this<Link>
{
    Impl& net;
    asio::ssl::stream<tcp::socket> stream;
    unsigned id = 0;
    unsigned expected;
    bool identified = false;
    bool paused = false;
    bool reading = false;
    std::array<char, 4> header{};
    std::string body;
    std::deque<Frame> outgoing;
    size_t queuedBytes = 0;

    Link(Impl& owner, unsigned target)
        : net(owner), stream(owner.io, owner.tls), expected(target) {}

    void handshake()
    {
        stream.next_layer().set_option(tcp::no_delay(true));
        auto role = expected ? asio::ssl::stream_base::client : asio::ssl::stream_base::server;
        stream.async_handshake(role, [this, keep = shared_from_this()](asio::error_code ec) {
            if (ec)
                throw std::runtime_error("TLS handshake failed: " + ec.message());
            Writer hello(Tag::Hello);
            hello.u32(net.self);
            hello.string(net.config.fingerprint);
            write(pack(hello.bytes));
            read();
        });
    }

    void identify(Reader& input)
    {
        if (static_cast<Tag>(input.u8()) != Tag::Hello)
            throw std::runtime_error("Missing peer handshake");
        id = input.u32();
        if (input.string() != net.config.fingerprint)
            throw std::runtime_error("Cluster configuration mismatch");
        input.finish();
        // Lower IDs initiate the one bidirectional connection per pair.
        if (id > net.config.count() || (expected ? id != expected : id >= net.self))
            throw std::runtime_error("Unexpected peer ID");
        auto cert = SSL_get_peer_certificate(stream.native_handle());
        std::string name = "node-" + std::to_string(id);
        bool verified = cert && X509_check_host(cert, name.c_str(), name.size(),
                                                X509_CHECK_FLAG_NO_WILDCARDS, nullptr) == 1;
        X509_free(cert);
        if (!verified || !net.peers.emplace(id, shared_from_this()).second)
            throw std::runtime_error("Invalid certificate identity or duplicate peer");
        identified = true;
        if (net.peers.size() == net.config.count())
        {
            if (net.listener.is_open())
                net.listener.close();
            net.handler->ready();
        }
    }

    void read()
    {
        if (paused || reading || net.closing)
            return;
        reading = true;
        asio::async_read(stream, asio::buffer(header),
            [this, keep = shared_from_this()](asio::error_code ec, size_t) {
                if (ec)
                    return disconnected(ec);
                Reader size({header.data(), header.size()});
                auto length = size.u32();
                if (length == 0 || length > maxFrame)
                    throw std::runtime_error("Invalid incoming frame length");
                body.resize(length);
                asio::async_read(stream, asio::buffer(body),
                    [this, keep](asio::error_code error, size_t) {
                        if (error)
                            return disconnected(error);
                        Reader input(body);
                        if (!identified)
                            identify(input);
                        else
                        {
                            auto tag = static_cast<Tag>(input.u8());
                            net.handler->receive(id, tag, input);
                            input.finish();
                        }
                        reading = false;
                        read();
                    });
            });
    }

    void disconnected(asio::error_code ec)
    {
        if (!net.closing && !(net.reported && identified && id != 0))
            throw std::runtime_error("Connection to peer " + std::to_string(id) +
                                     " ended: " + ec.message());
    }

    void write(Frame frame)
    {
        queuedBytes += frame->size();
        if (queuedBytes > 64 * 1024 * 1024)
            throw std::runtime_error("Peer write queue exceeds 64 MiB");
        outgoing.push_back(std::move(frame));
        if (outgoing.size() == 1)
            writeNext();
    }

    void writeNext()
    {
        asio::async_write(stream, asio::buffer(*outgoing.front()),
            [this, keep = shared_from_this()](asio::error_code ec, size_t bytes) {
                if (ec)
                    throw std::runtime_error("Peer write failed: " + ec.message());
                queuedBytes -= bytes;
                outgoing.pop_front();
                if (!outgoing.empty())
                    writeNext();
                else if (net.closing)
                    net.checkDrained();
            });
    }
};

void
Network::Impl::accept()
{
    auto link = std::make_shared<Link>(*this, 0);
    listener.async_accept(link->stream.next_layer(), [this, link](asio::error_code ec) {
        if (ec == asio::error::operation_aborted)
            return;
        if (ec)
            throw asio::system_error(ec);
        link->handshake();
        accept();
    });
}

void
Network::Impl::connect(unsigned id)
{
    auto link = std::make_shared<Link>(*this, id);
    auto const& endpoint = config.replicas.at(id - 1);
    tcp::endpoint target(asio::ip::make_address_v4(endpoint.ip), endpoint.port);
    link->stream.next_layer().async_connect(target, [this, id, link](asio::error_code ec) {
        if (!ec)
            return link->handshake();
        auto retry = std::make_shared<asio::steady_timer>(io, 250ms);
        retry->async_wait([this, id, retry](asio::error_code error) {
            if (!error)
                connect(id);
        });
    });
}

void
Network::Impl::checkTimer()
{
    timer.expires_after(50ms);
    timer.async_wait([this](asio::error_code ec) {
        if (ec || closing)
            return;
        if (peers.size() == config.count())
            handler->tick();
        else if (Clock::now() - started > 180s)
            throw std::runtime_error("Startup timed out waiting for replicas or client");
        checkTimer();
    });
}

void
Network::Impl::checkDrained()
{
    for (auto const& [id, link] : peers)
        if (!link->outgoing.empty())
            return;
    io.stop();
}

Network::Network(Config const& config, unsigned self, std::string const& dir)
    : impl(std::make_unique<Impl>(config, self, dir)) {}
Network::~Network() = default;

void
Network::run(Handler& handler)
{
    impl->handler = &handler;
    if (impl->self)
    {
        auto const& endpoint = impl->config.replicas.at(impl->self - 1);
        auto& listener = impl->listener;
        listener.open(tcp::v4());
        listener.set_option(tcp::acceptor::reuse_address(true));
        listener.bind(tcp::endpoint(asio::ip::make_address_v4(endpoint.ip), endpoint.port));
        listener.listen();
        impl->accept();
    }
    for (unsigned id = impl->self + 1; id <= impl->config.count(); ++id)
        impl->connect(id);
    impl->checkTimer();
    impl->io.run();
}

void
Network::send(unsigned to, std::string const& data)
{
    impl->peers.at(to)->write(pack(data));
}

void
Network::broadcast(std::string const& data)
{
    auto frame = pack(data);
    for (auto const& [id, link] : impl->peers)
        if (id != 0)
            link->write(frame);
}

void
Network::pauseClient(bool paused)
{
    auto& client = impl->peers.at(0);
    client->paused = paused;
    if (!paused)
        client->read();
}

// A faster replica may receive Stop before its peers do.
void
Network::allowPeerShutdown()
{
    impl->reported = true;
}

void
Network::finish()
{
    impl->closing = true;
    impl->checkDrained();
}
