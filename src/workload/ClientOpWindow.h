// Adapted for this benchmark. See NOTICE for attribution and changes.
// Deterministic server-side grouping of writes delivered by the clients.
#pragma once
#include "Transaction.h"
#include "ClientAckStream.h"
#include <charconv>
#include <chrono>
#include <condition_variable>
#include <optional>
#include <string_view>
#include <map>
#include <mutex>
#include <set>

namespace workload
{
// All replicas use exactly the same operation groups even if different
// client threads reach different replicas first.
inline std::optional<uint64_t>
clientOpGroup(std::string_view bytes, size_t size)
{
    if (!size)
        return {};
    uint64_t first = 0;
    for (size_t i = 0; i < size; ++i)
    {
        auto colon = bytes.find(':');
        auto next = bytes.find('|');
        if (colon == bytes.npos || colon > next ||
            (next == bytes.npos) != (i + 1 == size))
            return {};
        uint64_t id;
        auto end = bytes.data() + colon;
        auto result = std::from_chars(bytes.data(), end, id);
        if (result.ec != std::errc{} || result.ptr != end)
            return {};
        if (i == 0)
            first = id;
        if (first % size || id < first || id - first != i)
            return {};
        if (next != bytes.npos)
            bytes.remove_prefix(next + 1);
    }
    return first / size;
}

class ClientOpWindow
{
    struct Group
    {
        std::map<uint64_t, Transaction> ops;
        std::vector<ClientAck> acks;
        bool taken = false;
        std::chrono::steady_clock::time_point filledAt{};
    };
    bool mStopped = false;
    uint64_t mLimit = UINT64_MAX;
    size_t const mSize, mActiveGroups, mBufferGroups;
    uint64_t mFirst = 0;
    std::map<uint64_t, Group> mGroups;
    std::set<uint64_t> mFinished;
    mutable std::mutex mMutex;
    std::condition_variable mSpace;

  public:
    // Extra buffering lets final READs drain behind a partial write group.
    // Only the active groups are eligible for proposals.
    ClientOpWindow(size_t size, size_t active, size_t extra = 0)
        : mSize(size), mActiveGroups(active), mBufferGroups(active + extra) {}
    // Unblock readers before the standalone server joins them on shutdown.
    void stop()
    {
        std::lock_guard lock(mMutex);
        mStopped = true;
        mSpace.notify_all();
    }

    // Once every generator has finished, discard only groups which cannot
    // be completed. Still process delayed frames for every complete group.
    void closeTail(uint64_t groups)
    {
        std::lock_guard lock(mMutex);
        mLimit = groups;
        mSpace.notify_all();
    }

    enum class Admission { Buffered, Ready, Committed };

    Admission
    insert(Transaction txn, ClientAck const& ack, bool reply)
    {
        auto group = txn.txnId / mSize;
        std::unique_lock lock(mMutex);
        mSpace.wait(lock, [&] { return mStopped || group >= mLimit || group < mFirst || group - mFirst < mBufferGroups; });
        if (mStopped || group >= mLimit)
            return Admission::Buffered;
        if (group < mFirst || mFinished.count(group))
            return Admission::Committed;
        auto& g = mGroups[group];
        if (reply)
            g.acks.push_back(ack);
        if (g.taken)
            return Admission::Buffered;
        g.ops.try_emplace(txn.txnId, std::move(txn));
        if (g.ops.size() != mSize)
            return Admission::Buffered;
        if (g.filledAt == std::chrono::steady_clock::time_point{})
            g.filledAt = std::chrono::steady_clock::now();
        return Admission::Ready;
    }

    // Register an ACK on a replacement stream after the client's original
    // response replica failed. TCP ordering guarantees the write arrived first.
    // finish() and registration share the lock so execution cannot lose an ACK.
    bool
    subscribe(uint64_t writeId, ClientAck const& ack)
    {
        auto group = writeId / mSize;
        std::lock_guard lock(mMutex);
        if (group < mFirst || mFinished.count(group))
            return true;
        auto it = mGroups.find(group);
        if (it == mGroups.end())
            throw std::runtime_error("Missing write for ACK subscription");
        it->second.acks.push_back(ack);
        return false;
    }

    // Write IDs are interleaved across client processes, independently of READs.
    // Assemble the same bytes at every replica even if its sockets interleave.
    bool
    take(TransactionBatch& batch, std::chrono::steady_clock::time_point* filledAt = nullptr)
    {
        std::lock_guard lock(mMutex);
        for (uint64_t index = mFirst; index - mFirst < mActiveGroups; ++index)
        {
            if (mFinished.count(index))
                continue;
            auto it = mGroups.find(index);
            if (it == mGroups.end())
                return false;
            auto& g = it->second;
            if (g.taken)
                continue;
            if (g.ops.size() != mSize)
                return false;
            batch.transactions.clear();
            batch.transactions.reserve(mSize);
            for (auto& item : g.ops)
                batch.transactions.push_back(std::move(item.second));
            if (filledAt)
                *filledAt = g.filledAt;
            g.ops.clear();
            g.taken = true;
            return true;
        }
        return false;
    }

    bool
    executed(uint64_t group) const
    {
        std::lock_guard lock(mMutex);
        return group < mFirst || mFinished.count(group);
    }

    // Called after local execution. A replica may commit from a proposal
    // before the matching client frames reach its socket reader.
    std::vector<ClientAck>
    finish(uint64_t group)
    {
        std::vector<ClientAck> acks;
        {
            std::lock_guard lock(mMutex);
            if (group < mFirst)
                return acks;
            auto it = mGroups.find(group);
            if (it != mGroups.end())
            {
                acks = std::move(it->second.acks);
                mGroups.erase(it);
            }
            mFinished.insert(group);
            while (mFinished.erase(mFirst))
                ++mFirst;
        }
        mSpace.notify_all();
        return acks;
    }
};

}
