// Adapted from stellar-core 431cf4f ExperimentClient.cpp. See NOTICE.
#include "ingress.h"
#include <arpa/inet.h>
#include <netinet/tcp.h>
#include <system_error>

using namespace stellar::experiment;

Ingress::Ingress(Config const& config, unsigned id, Network& transport,
                 std::function<void()> callback)
    : network(transport), reply(id == 1), onReady(std::move(callback)), window(config.batchSize)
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

    uint64_t count = 0;
    while (!stopping)
    {
        uint32_t header;
        auto n = recv(fd, &header, sizeof(header), MSG_WAITALL);
        if (n == 0)
            break;
        if (n != sizeof(header) || !ntohl(header) || ntohl(header) > 1024 * 1024)
            throw std::runtime_error("Invalid client frame length");
        std::string data(ntohl(header), '\0');
        if (recv(fd, data.data(), data.size(), MSG_WAITALL) != ssize_t(data.size()))
            throw std::runtime_error("Incomplete client frame");
        auto sep = data.find('|');
        if (sep == std::string::npos || data.find('|', sep + 1) != std::string::npos)
            throw std::runtime_error("Expected one requestId|transaction frame");
        auto requestId = std::stoull(data.substr(0, sep));
        auto txn = CustomTransaction::deserialize(data.substr(sep + 1));
        std::istringstream payload(txn.payload);
        std::string op;
        payload >> op;
        if (op != "UPDATE")
            throw std::runtime_error("The write-only benchmark expects UPDATE");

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
