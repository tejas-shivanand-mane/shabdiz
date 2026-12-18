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
    ClientOpWindow window(2, 2);
    TransactionBatch batch;
    auto submit = [&](unsigned id) {
        std::string txn = std::to_string(id) + ":UPDATE user1 val" +
                          std::to_string(id) + ":12345:client-0";
        return window.insert(Transaction::deserialize(txn), {100 + id, {}}, true);
    };
    // Workers may interleave. Groups and the operation order remain deterministic.
    using Admission = ClientOpWindow::Admission;
    assert(submit(1) == Admission::Buffered);
    assert(submit(3) == Admission::Buffered);
    assert(submit(2) == Admission::Ready);
    assert(!window.take(batch));
    assert(submit(0) == Admission::Ready);
    assert(window.take(batch));
    auto data = batch.serialize();
    assert(clientOpGroup(data, 2) == 0);
    assert(data == "0:UPDATE user1 val0:12345:client-0|1:UPDATE user1 val1:12345:client-0");
    workload::BatchCache cache(2);
    auto parsed = cache.get(data);
    assert(parsed && parsed->size() == 2);
    std::unordered_map<std::string, std::string> state;
    workload::applyBatch(*parsed, state);
    assert(state.at("user1") == "val1");
    assert(!cache.get("0:UPDATE k v:1:c|0:UPDATE k v:1:c"));
    assert(!cache.get("1:UPDATE k v:1:c|2:UPDATE k v:1:c")); // unaligned group
    assert(!cache.get("0:UPDATE k:1:c|1:UPDATE k v:1:c"));   // missing value
    assert(!cache.get("0:DELETE k:1:c|1:UPDATE k v:1:c"));   // unknown operation
    assert(!cache.get("0:UPDATE k v:1:c|1:UPDATE k v:1:c|"));
    assert(cache.get("2:READ k:1:c|3:RMW k v:1:c"));
    auto acks = window.finish(0);
    assert(acks.size() == 2 && acks[0].batchId == 101 && acks[1].batchId == 100);
    assert(submit(0) == Admission::Committed);
    assert(window.take(batch) && clientOpGroup(batch.serialize(), 2) == 1);
    assert(window.finish(1).size() == 2);
    assert(!window.take(batch));

    // A ninth buffered group becomes eligible only when the first executes.
    ClientOpWindow wide(1, 8, 1);
    for (unsigned i = 0; i < 9; ++i)
        assert(wide.insert({i, "UPDATE k v", 10, "c"}, {}, false) == Admission::Ready);
    for (unsigned i = 0; i < 8; ++i)
        assert(wide.take(batch) && batch.transactions.front().txnId == i);
    assert(!wide.take(batch));
    wide.finish(0);
    assert(wide.take(batch) && batch.transactions.front().txnId == 8);

    ClientOpWindow fallback(2, 2);
    assert(fallback.insert({0, "UPDATE k v", 10, "c"}, {1, {}}, false) == Admission::Buffered);
    assert(!fallback.subscribe(0, {1, {}}));
    auto outstanding = fallback.finish(0);
    assert(outstanding.size() == 1 && outstanding[0].batchId == 1);
    assert(fallback.subscribe(0, {1, {}})); // already executed at failover
    assert(fallback.finish(0).empty());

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
    std::cout << "Individual writes, group ordering, ACK IDs and wire checks passed\n";
}
