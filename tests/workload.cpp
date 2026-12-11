#include "workload.h"
#include <cassert>
#include <iostream>

int
main()
{
    std::mt19937_64 source(1), expected(1);
    auto batch = workload::makeBatch(1, 100, source);
    assert(workload::sequence(batch, 100) == 1);
    std::vector<uint64_t> actual(workload::keyCount), reference(workload::keyCount);
    workload::apply(batch, actual);
    for (int i = 0; i < 100; ++i)
    {
        auto key = expected() % workload::keyCount;
        reference.at(key) = expected();
    }
    assert(actual == reference);

    Writer data;
    data.u32(0x12345678);
    data.u64(0x0102030405060708);
    data.string(std::string("x\0y", 3));
    Reader input(data.bytes);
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
    try
    {
        batch.pop_back();
        workload::sequence(batch, 100);
        assert(false);
    }
    catch (std::runtime_error const&) {}
    std::cout << "Write execution and wire checks passed\n";
}
