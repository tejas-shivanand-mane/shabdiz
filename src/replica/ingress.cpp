// Adapted for this benchmark. See NOTICE for attribution and changes.
#include "ingress.h"
#include <arpa/inet.h>
#include <netinet/tcp.h>
#include <system_error>

using namespace workload;

Ingress::Ingress(Config const& config, unsigned id, Network& transport,
                 std::function<void()> callback)
    : network(transport), initialReply(id == 1), allowReads(config.readPercent != 0), maxPending(config.inFlight / config.clientThreads),
      onReady(std::move(callback)),
      window(config.batchSize, config.inputWindowBatches,
             config.clients() > 1 && config.readPercent ? config.inFlight / config.batchSize : 0)
{
}

void
Ingress::start(Endpoint const& endpoint, unsigned threads)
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
    for (unsigned i = 0; i < threads; ++i)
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
    stopping = true;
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
    if (listener >= 0)
        close(listener);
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

    bool reply = initialReply;
    uint64_t count = 0;
    while (!stopping)
    {
        uint32_t header;
        auto n = recv(fd, &header, sizeof(header), MSG_WAITALL);
        if (n == 0)
            break;
        if (n != sizeof(header) || ntohl(header) > 1024 * 1024)
            throw std::runtime_error("Invalid client frame length");
        if (header == 0)
        {
            // A zero-length control frame switches ACKs to this worker socket.
            // Only request and write IDs follow. No transaction is replayed.
            uint32_t pending;
            if (reply || recv(fd, &pending, sizeof(pending), MSG_WAITALL) != sizeof(pending) ||
                ntohl(pending) > maxPending)
                throw std::runtime_error("Invalid ACK subscription");
            reply = true;
            std::vector<uint64_t> ready;
            for (unsigned i = 0; i < ntohl(pending); ++i)
            {
                uint64_t ids[2];
                if (recv(fd, ids, sizeof(ids), MSG_WAITALL) != sizeof(ids))
                    throw std::runtime_error("Incomplete ACK subscription");
                if ((allowReads && be64toh(ids[1]) == UINT64_MAX) ||
                    window.subscribe(be64toh(ids[1]), {be64toh(ids[0]), connection}))
                    ready.push_back(ids[0]);
            }
            if (!ready.empty() && !connection->sendNetworkIds(ready.data(), ready.size()))
                throw std::runtime_error("ACK subscription failed");
            continue;
        }
        std::string data(ntohl(header), '\0');
        if (recv(fd, data.data(), data.size(), MSG_WAITALL) != ssize_t(data.size()))
            throw std::runtime_error("Incomplete client frame");
        auto sep = data.find('|');
        if (sep == std::string::npos || data.find('|', sep + 1) != std::string::npos)
            throw std::runtime_error("Expected one requestId|transaction frame");
        auto requestId = std::stoull(data.substr(0, sep));
        auto txn = Transaction::deserialize(data.substr(sep + 1));
        std::istringstream payload(txn.payload);
        std::string op;
        payload >> op;
        if (op == "READ" && allowReads)
        {
            // A synthetic read returns an immediate ACK without a value lookup.
            ++count;
            uint64_t id = htobe64(requestId);
            if (reply && !connection->sendNetworkIds(&id, 1))
                throw std::runtime_error("Client read ACK failed");
            continue;
        }
        if (op != "UPDATE")
            throw std::runtime_error("Unexpected client operation");

        auto status = window.insert(std::move(txn), {requestId, connection}, reply);
        ++count;
        if (status == ClientOpWindow::Admission::Committed && reply)
        {
            uint64_t id = htobe64(requestId);
            if (!connection->sendNetworkIds(&id, 1))
                throw std::runtime_error("Late client ACK failed");
        }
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
