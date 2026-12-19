// Exercise the real client against four controlled reply streams.
#include "client/driver.h"
#include <arpa/inet.h>
#include <array>
#include <cassert>
#include <endian.h>
#include <future>
#include <iostream>
#include <poll.h>
#include <unistd.h>

using namespace std::chrono_literals;

namespace
{
struct Replica
{
    int listener = socket(AF_INET, SOCK_STREAM, 0);
    int fd = -1;
    sockaddr_in address{};

    Replica()
    {
        address.sin_family = AF_INET;
        address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
        socklen_t size = sizeof(address);
        assert(bind(listener, reinterpret_cast<sockaddr*>(&address), size) == 0);
        assert(getsockname(listener, reinterpret_cast<sockaddr*>(&address), &size) == 0);
        assert(listen(listener, 4) == 0);
    }

    ~Replica()
    {
        close(listener);
        if (fd >= 0)
            close(fd);
    }

    void connectClient()
    {
        pollfd p{listener, POLLIN, 0};
        assert(poll(&p, 1, 5000) == 1);
        fd = accept(listener, nullptr, nullptr);
        timeval timeout{3, 0};
        assert(setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &timeout, sizeof(timeout)) == 0);
    }

    std::string request()
    {
        uint32_t len;
        assert(recv(fd, &len, sizeof(len), MSG_WAITALL) == sizeof(len));
        assert(ntohl(len) > 0 && ntohl(len) < 1024);
        std::string frame(ntohl(len), '\0');
        assert(recv(fd, frame.data(), frame.size(), MSG_WAITALL) == ssize_t(frame.size()));
        assert(frame.find(":UPDATE user") != std::string::npos);
        return frame;
    }

    void reply(uint64_t id)
    {
        auto be = htobe64(id);
        assert(send(fd, &be, sizeof(be), MSG_NOSIGNAL) == sizeof(be));
    }
};
}

int main()
{
    Config c;
    c.batchSize = c.inFlight = c.clientThreads = 2;
    c.warmup = 0;
    c.seconds = 1;
    std::array<Replica, 4> peers;
    for (auto const& p : peers)
        c.replicas.push_back({"127.0.0.1", 0, ntohs(p.address.sin_port)});
    std::promise<void> draining;
    auto client = std::async(std::launch::async, [&] {
        bool first = true;
        return runWorkload(c, {1, 2, 3, 4}, 0, 0, [&](auto sent, auto reads, auto acked) {
            assert(sent == 3 && reads == 0);
            if (first)
            {
                assert(acked == 1);
                draining.set_value();
                first = false;
            }
            return acked == 2;
        });
    });
    for (auto& p : peers)
        p.connectClient();
    auto broadcast = [&] {
        auto frame = peers[0].request();
        for (size_t i = 1; i < peers.size(); ++i)
            assert(peers[i].request() == frame);
        return std::stoull(frame.substr(0, frame.find('|')));
    };
    auto first = broadcast();
    auto second = broadcast();
    assert(first != second);
    peers[0].reply(first);
    peers[0].reply(first);
    // Neither a second connection nor a third request may appear yet.
    pollfd pending[] = {{peers[0].listener, POLLIN, 0}, {peers[0].fd, POLLIN, 0}};
    assert(poll(pending, 2, 50) == 0);
    peers[1].reply(first);
    auto third = broadcast();
    assert(third != first && third != second);
    peers[2].reply(first); // late response must not release another slot
    assert(shutdown(peers[0].fd, SHUT_RDWR) == 0);
    assert(draining.get_future().wait_for(3s) == std::future_status::ready);
    peers[2].reply(second);
    pollfd end{peers[2].fd, POLLIN, 0};
    assert(poll(&end, 1, 50) == 0); // the threshold remains two after a crash
    peers[3].reply(second);
    for (size_t i = 1; i < peers.size(); ++i)
    {
        char byte;
        assert(recv(peers[i].fd, &byte, 1, 0) == 0);
        assert(shutdown(peers[i].fd, SHUT_WR) == 0);
    }
    auto trial = client.get();
    assert(trial.sent == 3 && trial.acked == 2 && trial.measured == 1);
    std::cout << "Verified one stream per replica, shared window, refill and crash drain\n";
}
