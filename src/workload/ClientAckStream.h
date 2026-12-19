// SPDX-License-Identifier: Apache-2.0
// Adapted for this benchmark. See NOTICE for attribution and changes.
#pragma once

#include <endian.h>
#include <cstdint>
#include <cerrno>
#include <map>
#include <memory>
#include <mutex>
#include <poll.h>
#include <sys/socket.h>
#include <unistd.h>
#include <vector>

namespace workload
{
// The reader thread owns the connection. Queued requests keep weak references
// so delayed ACKs cannot reach a new connection that reused this descriptor.
class ClientAckStream
{
    int const mFd;
    std::mutex mWriteMutex;
    bool mFailed = false;

  public:
    explicit ClientAckStream(int fd) : mFd(fd) {}
    ~ClientAckStream() { ::close(mFd); }
    int fd() const { return mFd; }

    // A client that received f+1 replies can finish before a lagging
    // replica. Its FIN may already follow unread frames in the receive queue.
    bool inputClosed() const
    {
        pollfd peer{mFd, POLLRDHUP, 0};
        return ::poll(&peer, 1, 0) > 0 && (peer.revents & POLLRDHUP);
    }

    bool
    sendNetworkIds(uint64_t const* ids, size_t count)
    {
        // Immediate READ replies and committed writes share one byte stream.
        std::lock_guard<std::mutex> lock(mWriteMutex);
        if (mFailed)
            return false;
        auto bytes = reinterpret_cast<char const*>(ids);
        size_t remaining = count * sizeof(*ids);
        while (remaining)
        {
            ssize_t sent = ::send(mFd, bytes, remaining, MSG_NOSIGNAL);
            if (sent < 0 && errno == EINTR)
                continue;
            if (sent <= 0)
            {
                // After a partial frame it is unsafe to write another ID.
                mFailed = true;
                // Keep the request side open for final frame verification.
                return false;
            }
            bytes += sent;
            remaining -= sent;
        }
        return true;
    }
};

struct ClientAck
{
    uint64_t batchId;
    std::weak_ptr<ClientAckStream> connection;
};

inline size_t
sendCommittedAcks(std::vector<ClientAck> const& acks)
{
    using Connection = std::weak_ptr<ClientAckStream>;
    std::map<Connection, std::vector<uint64_t>, std::owner_less<Connection>> grouped;
    for (auto const& ack : acks)
        grouped[ack.connection].push_back(htobe64(ack.batchId));

    size_t failedConnections = 0;
    for (auto const& [connection, ids] : grouped)
        if (auto stream = connection.lock())
            if (!stream->sendNetworkIds(ids.data(), ids.size()) && !stream->inputClosed())
                ++failedConnections;
    return failedConnections;
}
}
