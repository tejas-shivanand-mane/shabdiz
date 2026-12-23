// Adapted for this benchmark. See NOTICE for attribution and changes.
#include "ingress.h"
#include <arpa/inet.h>
#include <netinet/tcp.h>
#include <system_error>

using namespace workload;

Ingress::Ingress(Config const& config, Network& transport,
                 std::function<void()> callback)
    : network(transport), allowReads(config.readPercent != 0), replyLimit(config.inFlight),
      onReady(std::move(callback)),
      window(config.batchSize, config.clientThreads, config.inFlight)
{
}

void
Ingress::start(Endpoint const& endpoint, unsigned clients)
{
    listener = socket(AF_INET, SOCK_STREAM, 0);
    sockaddr_in address{};
    address.sin_family = AF_INET;
    address.sin_port = htons(endpoint.clientPort);
    int one = 1;
    if (listener < 0 || setsockopt(listener, SOL_SOCKET, SO_REUSEADDR, &one, sizeof(one)) ||
        inet_pton(AF_INET, endpoint.ip.c_str(), &address.sin_addr) != 1 ||
        bind(listener, reinterpret_cast<sockaddr*>(&address), sizeof(address)) ||
        listen(listener, SOMAXCONN))
        throw std::system_error(errno, std::generic_category(), "Client listener");
    responder = std::thread(&Ingress::sendReplies, this);
    for (unsigned i = 0; i < clients; ++i)
        readers.emplace_back([this] {
            try
            {
                readWorker();
            }
            catch (...)
            {
                if (!stopping)
                    network.post([error = std::current_exception()] { std::rethrow_exception(error); });
            }
        });
}

Ingress::~Ingress()
{
    {
        std::lock_guard lock(replyMutex);
        stopping = true;
    }
    replyReady.notify_all();
    replySpace.notify_all();
    window.stop();
    if (listener >= 0)
        shutdown(listener, SHUT_RDWR);
    {
        std::lock_guard lock(mutex);
        for (auto const& weak : connections)
            if (auto stream = weak.lock())
                shutdown(stream->fd(), SHUT_RDWR);
    }
    for (auto& thread : readers)
        thread.join();
    if (responder.joinable())
        responder.join();
    if (listener >= 0)
        close(listener);
}

// Keep socket writes off the consensus thread. Bound queued replies by the
// aggregate client window, including reads and frames arriving after commit.
void
Ingress::reply(std::vector<ClientAck> acks)
{
    if (acks.empty())
        return;
    std::unique_lock lock(replyMutex);
    replySpace.wait(lock, [&] { return stopping || queued + acks.size() <= replyLimit; });
    if (stopping)
        return;
    queued += acks.size();
    responses.push_back(std::move(acks));
    replyReady.notify_one();
}

void
Ingress::sendReplies()
{
    std::unique_lock lock(replyMutex);
    while (!stopping)
    {
        replyReady.wait(lock, [&] { return stopping || !responses.empty(); });
        if (stopping)
            return;
        auto acks = std::move(responses.front());
        responses.pop_front();
        queued -= acks.size();
        replySpace.notify_all();
        lock.unlock();
        if (sendCommittedAcks(acks) && !stopping)
            network.post([] { throw std::runtime_error("Client reply failed"); });
        lock.lock();
    }
}

void
Ingress::readWorker()
{
    int fd = accept(listener, nullptr, nullptr);
    if (fd < 0)
        throw std::system_error(errno, std::generic_category(), "Client accept");
    auto connection = std::make_shared<Stream>(fd);
    {
        std::lock_guard lock(mutex);
        if (stopping)
            return;
        connections.emplace_back(connection);
    }
    int one = 1;
    if (setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one)))
        throw std::system_error(errno, std::generic_category(), "Client TCP_NODELAY");

    timeval timeout{6, 0};
    if (setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &timeout, sizeof(timeout)))
        throw std::system_error(errno, std::generic_category(), "Client send timeout");

    uint64_t count = 0;
    while (!stopping)
    {
        uint32_t header;
        auto n = recv(fd, &header, sizeof(header), MSG_WAITALL);
        if (n == 0)
            break;
        if (n != sizeof(header) || header == 0 || ntohl(header) > 1024 * 1024)
            throw std::runtime_error("Invalid client frame length");
        std::string data(ntohl(header), '\0');
        if (recv(fd, data.data(), data.size(), MSG_WAITALL) != ssize_t(data.size()))
            throw std::runtime_error("Incomplete client frame");
        auto sep = data.find('|');
        if (sep == std::string::npos || data.find('|', sep + 1) != std::string::npos)
            throw std::runtime_error("Expected one requestId|transaction frame");
        auto requestId = std::stoull(data.substr(0, sep));
#ifdef ENABLE_CRASH_INJECTION
        if (!count && firstRequest)
            firstRequest(requestId, Clock::now());
#endif
        auto txn = Transaction::deserialize(data.substr(sep + 1));
        std::istringstream payload(txn.payload);
        std::string op;
        payload >> op;
        if (op == "READ" && allowReads)
        {
            // A synthetic read returns an immediate ACK without a value lookup.
            ++count;
            reply({{requestId, connection}});
            continue;
        }
        if (op != "UPDATE")
            throw std::runtime_error("Unexpected client operation");

        auto status = window.insert(std::move(txn), {requestId, connection});
        ++count;
        if (status == ClientOpWindow::Admission::Committed)
            reply({{requestId, connection}});
        if (status == ClientOpWindow::Admission::Ready && !posted.exchange(true))
            network.post([this] {
                posted = false;
                onReady();
            });
    }
    network.post([this, count] {
        received += count;
        ++closed;
    });
}
