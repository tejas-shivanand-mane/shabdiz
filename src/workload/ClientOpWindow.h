// Adapted for this benchmark. See NOTICE for attribution and changes.
#pragma once
#include "Batch.h"
#include "Transaction.h"
#include "ClientAckStream.h"
#include <algorithm>
#include <condition_variable>
#include <list>
#include <mutex>
#include <stdexcept>
#include <unordered_map>

namespace workload
{
// One ordered TCP stream per sender. Arrival order can differ across replicas.
// Only the proposal fixes a batch's order. Nothing leaves the pool until commit.
class ClientOpWindow
{
    struct Entry
    {
        Transaction txn;
        std::vector<ClientAck> acks;
    };
    using Queue = std::list<Entry>;
    Queue queue;
    std::unordered_map<uint64_t, Queue::iterator> pending;
    // A proposal can reach a follower before the original socket frame.
    // Compare those payloads too, even if the ACK source changes.
    std::unordered_map<uint64_t, std::string> awaitingFrame;
    Frontier executed;
    size_t const batchSize, capacity;
    size_t notifyAt;
    std::mutex mutex;
    std::condition_variable space;
    bool stopped = false;

    bool committed(uint64_t id) const
    {
        return id / executed.size() < executed[id % executed.size()];
    }

  public:
    ClientOpWindow(size_t size, size_t streams, size_t limit)
        : executed(streams), batchSize(size), capacity(limit), notifyAt(size) {}

    void stop()
    {
        std::lock_guard lock(mutex);
        stopped = true;
        space.notify_all();
    }

    enum class Admission { Buffered, Ready, Committed };

    Admission insert(Transaction txn, ClientAck const& ack, bool reply)
    {
        auto id = txn.txnId;
        std::unique_lock lock(mutex);
        space.wait(lock, [&] {
            return stopped || queue.size() < capacity || committed(id) || pending.contains(id);
        });
        if (stopped)
            return Admission::Buffered;
        if (committed(id))
        {
            auto late = awaitingFrame.find(id);
            if (late != awaitingFrame.end())
            {
                if (late->second != txn.payload)
                    throw std::runtime_error("Decision differs from late client write");
                awaitingFrame.erase(late);
            }
            return Admission::Committed;
        }
        auto [it, added] = pending.try_emplace(id);
        if (added)
            it->second = queue.insert(queue.end(), {std::move(txn), {}});
        else if (it->second->txn.serialize() != txn.serialize())
            throw std::runtime_error("Conflicting client write");
        if (reply)
            it->second->acks.push_back(ack);
        if (!added || queue.size() < notifyAt)
            return Admission::Buffered;
        notifyAt = queue.size() + batchSize;
        return Admission::Ready;
    }

    // A subscription follows the original write on this sender's socket.
    bool subscribe(uint64_t id, ClientAck const& ack)
    {
        std::lock_guard lock(mutex);
        if (committed(id))
            return true;
        auto it = pending.find(id);
        if (it == pending.end())
            throw std::runtime_error("Missing write for ACK subscription");
        it->second->acks.push_back(ack);
        return false;
    }

    // The parent's counts include speculative writes. Rebuilding another
    // branch automatically makes its abandoned suffix eligible again.
    bool select(Frontier next, TransactionBatch& batch)
    {
        std::lock_guard lock(mutex);
        if (queue.size() < batchSize)
            return false;
        batch.transactions.clear();
        batch.transactions.reserve(batchSize);
        for (auto const& entry : queue)
        {
            auto id = entry.txn.txnId;
            auto& count = next[id % next.size()];
            if (id / next.size() != count)
                continue;
            ++count;
            batch.transactions.push_back(entry.txn);
            if (batch.transactions.size() == batchSize)
                return true;
        }
        notifyAt = queue.size() + batchSize - batch.transactions.size();
        return false;
    }

    // After all sockets close, only a single incomplete tail may remain.
    bool drained()
    {
        std::lock_guard lock(mutex);
        return awaitingFrame.empty() && queue.size() < batchSize;
    }

    std::vector<ClientAck> finish(Batch const& batch)
    {
        std::lock_guard lock(mutex);
        if (batch.before != executed)
            throw std::runtime_error("Replayed or skipped client write");
        std::vector<ClientAck> acks;
        for (auto const& op : batch.ops)
        {
            auto it = pending.find(op.id);
            if (it == pending.end())
            {
                awaitingFrame.emplace(op.id, op.payload);
                continue;
            }
            auto const& entry = *it->second;
            if (entry.txn.payload != op.payload)
                throw std::runtime_error("Decision differs from client write");
            acks.insert(acks.end(), entry.acks.begin(), entry.acks.end());
            queue.erase(it->second);
            pending.erase(it);
        }
        executed = batch.after;
        notifyAt = std::max(batchSize, queue.size() + 1);
        space.notify_all();
        return acks;
    }
};
}
