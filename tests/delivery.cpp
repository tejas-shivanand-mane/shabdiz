#include "client/Confirmations.h"
#include "client/Delivery.h"
#include <atomic>
#include <cassert>
#include <future>
#include <iostream>
#include <unistd.h>

using namespace std::chrono_literals;

namespace
{
struct Link
{
    int fd[2];

    Link()
    {
        assert(socketpair(AF_UNIX, SOCK_STREAM, 0, fd) == 0);
        int bytes = 2048;
        assert(setsockopt(fd[0], SOL_SOCKET, SO_SNDBUF, &bytes, sizeof(bytes)) == 0);
        timeval timeout{2, 0};
        assert(setsockopt(fd[1], SOL_SOCKET, SO_RCVTIMEO, &timeout, sizeof(timeout)) == 0);
    }

    ~Link()
    {
        for (int socket : fd)
            close(socket);
    }

    void expect(std::string const& bytes)
    {
        std::string received(bytes.size(), '\0');
        auto n = recv(fd[1], received.data(), received.size(), MSG_WAITALL);
        assert(n == ssize_t(bytes.size()) && received == bytes);
    }
};

void distinctConfirmations()
{
    assert(client::Confirmations(4).threshold() == 2);
    assert(client::Confirmations(7).threshold() == 3);
    assert(client::Confirmations(49).threshold() == 17);
    client::Confirmations pending(16);
    assert(pending.threshold() == 6);
    auto start = Clock::now();
    pending.submit(0, start);
    pending.submit(1, start + 1ms);
    std::vector<Clock::time_point> completed;
    auto record = [&](auto time) { completed.push_back(time); };
    for (unsigned id = 2; id <= 6; ++id)
    {
        pending.reply(id, 1, record);
        pending.reply(id, 1, record);
        pending.reply(id, 999, record);
        pending.reply(id, 0, record);
    }
    pending.reply(0, 1, record);
    pending.reply(17, 1, record);
    assert(completed.empty() && pending.size() == 2);
    pending.reply(16, 1, record);
    assert(completed.size() == 1 && completed[0] == start + 1ms && pending.size() == 1);
    for (unsigned id = 7; id <= 16; ++id)
    {
        pending.reply(id, 1, record);
        pending.reply(id, 0, record);
    }
    assert(completed.size() == 2 && completed[1] == start && pending.size() == 0);

    client::Confirmations largest(256);
    largest.submit(UINT64_MAX, start);
    for (unsigned id = 1; id <= 85; ++id)
        largest.reply(id, UINT64_MAX, record);
    assert(largest.size() == 1);
    largest.reply(256, UINT64_MAX, record);
    assert(largest.size() == 0 && completed.size() == 3);
}

void stalledPeer()
{
    // 1 and 5 share a writer. Force partial sends to 1 and leave that
    // socket unread until all other peers have received subsequent frames.
    Link one, two, three, four, five;
    client::Delivery delivery;
    delivery.start({-1, one.fd[0], two.fd[0], three.fd[0], four.fd[0], five.fd[0]}, 3,
                   [](unsigned) { assert(false); });
    std::string large;
    for (unsigned i = 0; i < 12000; ++i)
        large += std::to_string(i);
    assert(delivery.enqueue(large));
    assert(delivery.enqueue("write1"));
    assert(delivery.enqueue("write2"));
    for (auto peer : {&two, &three, &four, &five})
        peer->expect(large + "write1write2");

    auto next = std::async(std::launch::async, [&] { return delivery.enqueue("write3"); });
    assert(next.wait_for(25ms) == std::future_status::timeout);
    one.expect(large + "write1write2");
    assert(next.get());
    assert(delivery.drain());
    for (auto peer : {&one, &two, &three, &four, &five})
        peer->expect("write3");
    delivery.join();
    assert(delivery.stats().frames == 5 * 4);
}

void individualSends()
{
    // Start with a full socket so the writer sees a backlog regardless of
    // scheduling. Even across ring wrap, each small frame gets its own send.
    Link link;
    client::Delivery delivery;
    delivery.start({-1, link.fd[0]}, 75, [](unsigned) { assert(false); });
    for (unsigned pass = 0; pass < 3; ++pass)
    {
        std::string filler(4096, 'x'), expected;
        for (;;)
        {
            auto n = send(link.fd[0], filler.data(), filler.size(), MSG_DONTWAIT);
            if (n < 0)
            {
                assert(errno == EAGAIN || errno == EWOULDBLOCK);
                break;
            }
            expected.append(filler.data(), n);
        }
        for (unsigned i = 0; i < 70; ++i)
        {
            auto frame = std::to_string(i) + "|" + std::string(41 + i, char(i));
            expected += frame;
            assert(delivery.enqueue(std::move(frame)));
        }
        link.expect(expected);
        assert(delivery.drain());
    }
    delivery.join();
    auto stats = delivery.stats();
    assert(stats.frames == 210 && stats.calls - stats.wouldBlock == stats.frames);
}

void wrapAndDisconnect()
{
    Link one, two, three;
    std::atomic<unsigned> failures = 0;
    client::Delivery delivery;
    delivery.start({-1, one.fd[0], two.fd[0], three.fd[0]}, 3, [&](unsigned id) {
        assert(id == 2);
        ++failures;
    });
    assert(shutdown(two.fd[1], SHUT_RDWR) == 0);
    for (int i = 0; i < 150; ++i)
    {
        auto frame = std::to_string(i) + "|update";
        assert(delivery.enqueue(frame));
        one.expect(frame);
        three.expect(frame);
    }
    assert(delivery.drain());
    assert(failures == 1);
}

void silentPeer(bool cancel)
{
    Link slow, fast;
    std::atomic<unsigned> failures = 0;
    client::Delivery delivery;
    delivery.start({-1, slow.fd[0], fast.fd[0]}, 1, [&](unsigned id) {
        assert(id == 1);
        ++failures;
    }, cancel ? 6s : 250ms);
    std::string large(256 * 1024, 'x');
    assert(delivery.enqueue(large));
    auto pending = std::async(std::launch::async, [&] { return delivery.enqueue("next"); });
    if (cancel)
    {
        delivery.stop();
        assert(!pending.get());
        assert(!delivery.drain());
        assert(!delivery.enqueue("more"));
        assert(failures == 0);
    }
    else
    {
        fast.expect(large);
        assert(pending.get());
        fast.expect("next");
        assert(delivery.drain());
        assert(failures == 1);
    }
}
}

int main()
{
    distinctConfirmations();
    stalledPeer();
    individualSends();
    wrapAndDisconnect();
    silentPeer(false);
    silentPeer(true);
    std::cout << "Verified distinct confirmations, parallel delivery, partial writes, ordering, backpressure and shutdown\n";
}
