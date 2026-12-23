#include "workload/ClientOpWindow.h"
#include "workload/Batch.h"
#include "transport/wire.h"
#include <cassert>
#include <iostream>
#include <unordered_map>

using namespace workload;

int
main()
{
    using Admission = ClientOpWindow::Admission;
    ClientOpWindow leader(4, 2, 12), backup(4, 2, 12);
    auto submit = [](ClientOpWindow& pool, unsigned id) {
        Transaction txn{id, "UPDATE user1 val" + std::to_string(id), 12345, "client"};
        return pool.insert(std::move(txn), {100 + id, {}});
    };
    // No fixed split. One sender alone can fill the first proposal.
    for (auto id : {0, 2, 4})
        assert(submit(leader, id) == Admission::Buffered);
    assert(submit(leader, 6) == Admission::Ready);
    for (auto id : {1, 3, 5, 8})
        submit(leader, id);
    // Another leader sees the same traffic in a different order.
    for (auto id : {1, 0, 3, 5, 2, 4, 6, 8})
        submit(backup, id);
    auto propose = [](ClientOpWindow& pool, unsigned seq, Frontier const& start) {
        TransactionBatch batch;
        assert(pool.select(start, batch));
        return batchHeader(seq, start) + batch.serialize();
    };
    Frontier initial{0, 0};
    BatchCache cache(4, 2);
    auto ordinary = propose(leader, 1, initial);
    auto payload = ordinary.substr(batchHeader(1, initial).size());
    auto marked = parseBatch(batchHeader(1, initial, {2, 4}) + payload, 4, 2);
    assert(marked && marked->retire == std::vector<unsigned>({2, 4}));
    assert(marked->after == Frontier({4, 0}));
    for (std::string bad : {"!!", "!1!", "!0,!", "!1,1,!", "!2,1,!", "!01,!", "!1,"})
        assert(!parseBatch("1#" + bad + "0,0," + payload, 4, 2));
    auto first = cache.get(ordinary);
    auto fork = cache.get(propose(backup, 1, initial));
    assert(first && fork && first->after == Frontier({4, 0}) && fork->after == Frontier({1, 3}));
    // Exclude the actual parent's writes. A discarded branch reserves nothing.
    auto second = cache.get(propose(backup, 2, first->after));
    auto alternate = cache.get(propose(leader, 2, fork->after));
    assert(second && alternate && second->after == Frontier({5, 3}));
    assert(second->ops.front().id == 1 && alternate->ops.front().id == 2);
    TransactionBatch none;
    assert(!leader.select(second->after, none));
    assert(!backup.select(alternate->after, none));
    for (auto pool : {&leader, &backup})
    {
        auto acks = pool->finish(*first);
        assert(acks.size() == 4 && acks[1].batchId == 102 && acks[3].batchId == 106);
        assert(submit(*pool, 4) == Admission::Committed);
        try
        {
            pool->finish(*alternate);
            assert(false);
        }
        catch (std::runtime_error const&) {}
        assert(pool->finish(*second).size() == 4);
    }
    std::unordered_map<std::string, std::string> state;
    applyBatch(*first, state);
    applyBatch(*second, state);
    assert(state.at("user1") == "val8");

    BatchCache small(2, 2);
    assert(small.get("1#0,0,0:UPDATE k v:1:c|2:UPDATE k v:1:c"));
    assert(!small.get("1#0,0,0:UPDATE k v:1:c|0:UPDATE k v:1:c")); // duplicate
    assert(!small.get("1#0,0,0:UPDATE k v:1:c|4:UPDATE k v:1:c")); // skipped write
    assert(!small.get("2#0,0,0:UPDATE k v:1:c|2:UPDATE k v:1:c")); // wrong offset
    assert(!small.get("2#1,1,0:UPDATE k v:1:c|3:UPDATE k v:1:c")); // replay
    assert(!small.get("1#0,0,0:UPDATE k:1:c|1:UPDATE k v:1:c"));
    assert(!small.get("1#0,0,0:DELETE k:1:c|1:UPDATE k v:1:c"));
    assert(!small.get("1#0,0,0:UPDATE k v:1:c|1:UPDATE k v:1:c|"));
    assert(!small.get("0:READ k:1:c|1:RMW k v:1:c")); // legacy encoding

    ClientOpWindow fallback(4, 2, 8);
    submit(fallback, 0);
    auto outstanding = fallback.finish(*first);
    assert(outstanding.size() == 1 && outstanding[0].batchId == 100);
    assert(submit(fallback, 0) == Admission::Committed);
    assert(submit(fallback, 2) == Admission::Committed); // frame after proposal
    assert(submit(fallback, 1) == Admission::Buffered);  // other stream still pending
    assert(!fallback.drained());
    try
    {
        fallback.insert({4, "UPDATE wrong key", 0, "client"}, {});
        assert(false);
    }
    catch (std::runtime_error const&) {}
    assert(submit(fallback, 4) == Admission::Committed);
    assert(submit(fallback, 6) == Admission::Committed);
    assert(fallback.drained());

    // A slow replica may still have requests to drain after the client
    // reaches its threshold elsewhere and closes the reply connection.
    int pair[2];
    assert(socketpair(AF_UNIX, SOCK_STREAM, 0, pair) == 0);
    auto stream = std::make_shared<ClientAckStream>(pair[0]);
    assert(!stream->inputClosed());
    assert(send(pair[1], "tail", 4, MSG_NOSIGNAL) == 4);
    close(pair[1]);
    assert(stream->inputClosed());
    assert(sendCommittedAcks({{42, stream}}) == 0);
    char tail[4];
    assert(recv(stream->fd(), tail, sizeof(tail), MSG_WAITALL) == 4);
    assert(std::string(tail, 4) == "tail");

    Writer frame;
    frame.u32(0x12345678);
    frame.u64(0x0102030405060708);
    frame.string(std::string("x\0y", 3));
    Reader input(frame.bytes);
    assert(input.take(4) == "\x12\x34\x56\x78");
    assert(input.u64() == 0x0102030405060708);
    assert(input.string() == std::string("x\0y", 3));
    input.finish();
    try
    {
        input.u32();
        assert(false);
    }
    catch (std::runtime_error const&) {}
    std::cout << "Leader selection, fork recovery, ACK IDs and wire checks passed\n";
}
