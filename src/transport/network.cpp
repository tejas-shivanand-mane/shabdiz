#include "network.h"
#include "communication.h"

#include <asio.hpp>
#include <asio/ssl.hpp>
#include <openssl/x509v3.h>
#include <algorithm>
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
pack(std::string const& payload, uint64_t epoch = 0)
{
    bool wrap = epoch && !payload.empty() && payload.front() == static_cast<char>(Tag::Consensus);
    auto size = payload.size() + (wrap ? 8 : 0);
    if (payload.empty() || size > maxFrame)
        throw std::runtime_error("Invalid outgoing frame length");
    Writer out;
    out.bytes.reserve(4 + size);
    out.u32(size);
    if (wrap)
    {
        out.u8(static_cast<unsigned>(Tag::Epoch));
        out.u64(epoch);
        out.bytes.append(payload, 1);
    }
    else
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
    DelayStats stats;
    Communication communication;
    bool closing = false;
    bool reported = false;
    bool active = false;
    uint64_t epoch = 0;

    Clock::time_point quorumSince{};
    Clock::time_point started = Clock::now();

    Impl(Config const& cfg, unsigned id, std::string const& dir)
        : config(cfg), self(id), communication(cfg)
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
    void checkReady();
    void notifyMissing();
    void checkTimer();
    void checkDrained();
};

struct Network::Impl::Link : std::enable_shared_from_this<Link>
{
    Impl& net;
    asio::ssl::stream<tcp::socket> stream;
    unsigned id = 0;
    unsigned expected;
    bool identified = false, lost = false, overloaded = false;
    std::array<char, 4> header{};
    std::string body;
    std::deque<Frame> outgoing;
    struct Arrival
    {
        Clock::time_point received;
        std::string bytes;
    };
    std::deque<Arrival> delayed;
    asio::steady_timer delivery{net.io};
    size_t delayedBytes = 0;
    size_t queuedBytes = 0;

    Link(Impl& owner, unsigned target)
        : net(owner), stream(owner.io, owner.tls), expected(target) {}

    void handshake()
    {
        stream.next_layer().set_option(tcp::no_delay(true));
        auto role = expected ? asio::ssl::stream_base::client : asio::ssl::stream_base::server;
        stream.async_handshake(role, [this, keep = shared_from_this()](asio::error_code ec) {
            if (ec)
                return disconnected(ec);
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
        if (net.active)
            net.notifyMissing();
        else
            net.checkReady();
    }

    void read()
    {
        if (net.closing || lost)
            return;
        asio::async_read(stream, asio::buffer(header),
            [this, keep = shared_from_this()](asio::error_code ec, size_t) {
                if (ec)
                    return disconnected(ec);
                Reader size({header.data(), header.size()});
                auto length = size.u32();
                if (length == 0 || length > maxFrame)
                    return disconnected(asio::error::message_size);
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
                            if (net.self && id && tag != Tag::Consensus &&
                                tag != Tag::Suspect && tag != Tag::Epoch)
                                return disconnected(asio::error::invalid_argument);
                            if (net.self && id && net.config.replicaDelayUs)
                            {
                                delayedBytes += body.size();
                                if (delayedBytes > 64 * 1024 * 1024)
                                    return disconnected(asio::error::no_buffer_space);
                                delayed.push_back({Clock::now(), std::move(body)});
                                if (delayed.size() == 1)
                                    scheduleDelivery();
                            }
                            else
                                dispatch(tag, input);
                        }
                        read();
                    });
            });
    }

    void dispatch(Tag tag, Reader& input)
    {
        try
        {
            net.handler->receive(id, tag, input);
            input.finish();
        }
        catch (FrameError const&)
        {
            if (!id || !net.self)
                throw;
            disconnected(asio::error::invalid_argument);
        }
    }

    // Keep reading TLS frames while earlier ones are in flight. Each frame
    // has its own release time. Waiting a full delay after the previous
    // delivery would serialize the link and introduce an artificial rate cap.
    void scheduleDelivery()
    {
        auto delay = std::chrono::microseconds(net.config.replicaDelayUs);
        delivery.expires_at(delayed.front().received + delay);
        delivery.async_wait([this, keep = shared_from_this(), delay](asio::error_code ec) {
            if (ec || lost || net.closing)
                return;
            while (!delayed.empty() && !lost && !net.closing)
            {
                auto& frame = delayed.front();
                auto elapsed = Clock::now() - frame.received;
                if (elapsed < delay)
                    return scheduleDelivery();
                ++net.stats.frames;
                net.stats.totalNs += std::chrono::duration_cast<std::chrono::nanoseconds>(elapsed).count();
                Reader input(frame.bytes);
                auto tag = static_cast<Tag>(input.u8());
                dispatch(tag, input);
                delayedBytes -= frame.bytes.size();
                delayed.pop_front();
            }
        });
    }

    void disconnected(asio::error_code ec)
    {
        // Read and write completions may both observe the same failure.
        if (lost)
            return;
        lost = true;
        delivery.cancel();
        asio::error_code ignored;
        stream.next_layer().close(ignored);
        if (!identified)
        {
            if (expected && !net.closing)
                net.connect(expected);
            return;
        }
        net.peers.erase(id);
        if (net.closing)
            return net.checkDrained();
        if (net.reported && id)
            return;
        if (!id)
            throw std::runtime_error("Connection to peer " + std::to_string(id) +
                                     " ended: " + ec.message());
        std::cerr << "Replica " << id << " disconnected: " << ec.message()
                  << " unix_ms=" << unixMs() << '\n';
        if (net.active)
            net.notifyMissing();
        if (expected && net.self)
            net.connect(expected);
    }

    void write(Frame frame)
    {
        if (overloaded)
            return;
        queuedBytes += frame->size();
        if (queuedBytes > 64 * 1024 * 1024)
        {
            if (!net.self || !id)
                throw std::runtime_error("Peer write queue exceeds 64 MiB");
            // Defer removal until after broadcast finishes iterating the peers.
            overloaded = true;
            asio::post(net.io, [keep = shared_from_this()] {
                keep->disconnected(asio::error::no_buffer_space);
            });
            return;
        }
        outgoing.push_back(std::move(frame));
        if (outgoing.size() == 1)
            writeNext();
    }

    void writeNext()
    {
        asio::async_write(stream, asio::buffer(*outgoing.front()),
            [this, keep = shared_from_this()](asio::error_code ec, size_t bytes) {
                if (ec)
                    return disconnected(ec);
                if (net.communication.classify && net.self && id)
                    net.communication.completed(*outgoing.front());
                if (lost)
                    return;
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
    if (closing || peers.count(id))
        return;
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
Network::Impl::notifyMissing()
{
    std::set<unsigned> missing;
    for (unsigned id = 1; id <= config.count(); ++id)
        if (id != self && !peers.count(id))
            missing.insert(id);
    handler->unavailable(missing);
}

void
Network::Impl::checkReady()
{
    // Allow a short startup grace period for healthy peers. A single missing
    // replica must not hold up a quorum. The trial coordinator is required.
    auto now = Clock::now();
    if ((self && !peers.count(0)) || peers.size() < config.quorum())
    {
        quorumSince = {};
        return;
    }
    if (quorumSince == Clock::time_point{})
        quorumSince = now;
    if (peers.size() < config.count() && now - quorumSince < 2s)
        return;
    active = true;
    handler->ready();
    notifyMissing();
}

void
Network::Impl::checkTimer()
{
    // Poll the PBFT view timer separately from the client timer.
    auto interval = self && config.pbft() ? std::min(100u, config.pbftTimeoutMs) : 50u;
    if (self && !config.pbft() && config.protocol != "shabdiz")
        interval = std::min(interval, config.deltaMs);
    if (self && config.protocol == "iths")
        interval = std::min(interval, 2u);
    timer.expires_after(std::chrono::milliseconds(interval));
    timer.async_wait([this](asio::error_code ec) {
        if (ec || closing)
            return;
        if (!active)
            checkReady();
        if (active)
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
    if (impl->self && impl->communication.classify)
        impl->communication.report(std::cerr, impl->self);
}

void
Network::send(unsigned to, std::string const& data)
{
    if (auto it = impl->peers.find(to); it != impl->peers.end())
        it->second->write(pack(data, impl->epoch));
    else if (!to)
        throw std::runtime_error("No connection to peer " + std::to_string(to));
}

void
Network::beginEpoch(uint64_t sequence)
{
    impl->epoch = sequence;
}

void
Network::broadcast(std::string const& data)
{
    auto frame = pack(data, impl->epoch);
    for (auto const& [id, link] : impl->peers)
        if (id != 0)
            link->write(frame);
}

void
Network::post(std::function<void()> callback)
{
    asio::post(impl->io, std::move(callback));
}

#ifdef ENABLE_CRASH_INJECTION
void
Network::at(Clock::time_point when, std::function<void()> callback)
{
    auto timer = std::make_shared<asio::steady_timer>(impl->io, when);
    timer->async_wait([timer, callback = std::move(callback)](asio::error_code ec) {
        if (!ec)
            callback();
    });
}
#endif
Network::DelayStats
Network::delayStats() const
{
    return impl->stats;
}

Network::PeerQueues
Network::peerQueues() const
{
    PeerQueues result;
    for (auto const& [id, link] : impl->peers)
    {
        if (!id)
            continue;
        result.frames += link->outgoing.size();
        result.bytes += link->queuedBytes;
        if (link->queuedBytes > result.maxBytes)
        {
            result.maxBytes = link->queuedBytes;
            result.maxPeer = id;
        }
    }
    return result;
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
