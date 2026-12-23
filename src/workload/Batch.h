// Adapted for this benchmark. See NOTICE for attribution and changes.
#pragma once

#include <cctype>
#include <charconv>
#include <cstdint>
#include <deque>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace workload
{
struct Operation
{
    uint64_t id;
    std::string payload;
    std::string key, value;
};
// Number of writes ordered from each sender, independent of read traffic.
// A batch carries its starting counts. Its ending counts follow from the IDs.
using Frontier = std::vector<uint64_t>;
struct Batch
{
    uint64_t sequence;
    Frontier before, after;
    std::vector<Operation> ops;
    std::vector<unsigned> retire;
};

inline std::string
batchHeader(uint64_t sequence, Frontier const& before,
            std::vector<unsigned> const& retire = {})
{
    std::string result = std::to_string(sequence) + "#";
    // An optional, canonical delta is covered by the normal proposal digest.
    // Ordinary batches retain their original encoding.
    if (!retire.empty())
    {
        result += '!';
        for (auto id : retire)
            result += std::to_string(id) + ",";
        result += '!';
    }
    for (auto count : before)
        result += std::to_string(count) + ",";
    return result;
}

// All protocols validate local and remote batches with the same single pass.
// Retain parsed operations for execution.
inline std::optional<Batch>
parseBatch(std::string_view data, size_t batchSize, size_t streams)
{
    if (data.empty() || !batchSize || data.size() > 90000)
        return {};
    auto parseNumber = [](std::string_view s, uint64_t& value) {
        if (s.empty() || (s.size() > 1 && s.front() == '0'))
            return false;
        auto result = std::from_chars(s.data(), s.data() + s.size(), value);
        return result.ec == std::errc{} && result.ptr == s.data() + s.size();
    };
    auto token = [](std::string_view& s) {
        size_t start = 0;
        while (start < s.size() &&
               std::isspace(static_cast<unsigned char>(s[start])))
            ++start;
        size_t end = start;
        while (end < s.size() &&
               !std::isspace(static_cast<unsigned char>(s[end])))
            ++end;
        auto word = s.substr(start, end - start);
        s.remove_prefix(end);
        return word;
    };
    Batch result;
    auto sep = data.find('#');
    if (!streams || sep == data.npos || !parseNumber(data.substr(0, sep), result.sequence) ||
        !result.sequence || result.sequence > UINT64_MAX / batchSize)
        return {};
    data.remove_prefix(sep + 1);
    if (data.starts_with('!'))
    {
        data.remove_prefix(1);
        while (!data.empty() && data.front() != '!')
        {
            uint64_t id;
            auto comma = data.find(',');
            if (comma == data.npos || !parseNumber(data.substr(0, comma), id) ||
                !id || id > 256 || (!result.retire.empty() && result.retire.back() >= id))
                return {};
            result.retire.push_back(id);
            data.remove_prefix(comma + 1);
        }
        if (data.empty() || result.retire.empty())
            return {};
        data.remove_prefix(1);
    }
    uint64_t remaining = (result.sequence - 1) * batchSize;
    for (size_t i = 0; i < streams; ++i)
    {
        uint64_t count;
        auto comma = data.find(',');
        if (comma == data.npos || !parseNumber(data.substr(0, comma), count) ||
            count > remaining)
            return {};
        result.before.push_back(count);
        remaining -= count;
        data.remove_prefix(comma + 1);
    }
    if (remaining)
        return {};
    result.after = result.before;
    result.ops.reserve(batchSize);
    while (!data.empty())
    {
        auto separator = data.find('|');
        auto txn = data.substr(0, separator);
        size_t a = txn.find(':'), b = txn.find(':', a == txn.npos ? 0 : a + 1);
        size_t c = txn.find(':', b == txn.npos ? 0 : b + 1);
        uint64_t id, timestamp;
        if (a == txn.npos || b == txn.npos || c == txn.npos ||
            txn.find(':', c + 1) != txn.npos ||
            !parseNumber(txn.substr(0, a), id) ||
            !parseNumber(txn.substr(b + 1, c - b - 1), timestamp))
            return {};
        auto payload = txn.substr(a + 1, b - a - 1);
        auto fields = payload;
        auto op = token(fields), key = token(fields), value = token(fields);
        auto& next = result.after[id % streams];
        if (op != "UPDATE" || key.empty() || value.empty() || !token(fields).empty() ||
            id == UINT64_MAX || id / streams != next)
            return {};
        ++next;
        result.ops.push_back({id, std::string(payload), std::string(key), std::string(value)});
        if (result.ops.size() > batchSize)
            return {};
        if (separator == data.npos)
            break;
        data.remove_prefix(separator + 1);
        if (data.empty())
            return {};
    }
    if (result.ops.size() != batchSize)
        return {};
    return result;
}

template <class Store>
void
applyBatch(Batch const& batch, Store& store)
{
    for (auto const& op : batch.ops)
        store[op.key] = op.value;
}

// Validation and execution may see the same batch in overlapping rounds.
// Cache entries match the exact serialized bytes.
class BatchCache
{
    size_t mBatchSize, mStreams;
    std::deque<std::pair<std::string, Batch>> mRecent;

  public:
    BatchCache(size_t batchSize, size_t streams) : mBatchSize(batchSize), mStreams(streams)
    {
    }

    Batch const*
    get(std::string const& data)
    {
        for (auto const& entry : mRecent)
            if (entry.first == data)
                return &entry.second;
        auto parsed = parseBatch(data, mBatchSize, mStreams);
        if (!parsed)
            return nullptr;
        mRecent.emplace_front(data, std::move(*parsed));
        if (mRecent.size() > 8)
            mRecent.pop_back();
        return &mRecent.front().second;
    }
};
} // namespace workload
