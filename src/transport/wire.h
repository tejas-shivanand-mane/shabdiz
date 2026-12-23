#pragma once

#include <cstdint>
#include <openssl/sha.h>
#include <stdexcept>
#include <string>
#include <string_view>

// A TLS stream carries length-prefixed frames. The first byte is a Tag.
// All integers use network byte order and all lengths are in bytes.
enum class Tag : uint8_t
{
    Hello, Ready, Consensus, Finish, Result, Stop, Suspect, Epoch
};

// Distinguish a bad wire frame from a failed local invariant.
struct FrameError : std::runtime_error
{
    using std::runtime_error::runtime_error;
};

inline std::string
digest(std::string_view bytes)
{
    std::string hash(SHA256_DIGEST_LENGTH, '\0');
    SHA256(reinterpret_cast<unsigned char const*>(bytes.data()), bytes.size(),
           reinterpret_cast<unsigned char*>(hash.data()));
    return hash;
}

struct Writer
{
    std::string bytes;
    Writer() = default;
    explicit Writer(Tag tag) { u8(static_cast<uint8_t>(tag)); }

    void u8(unsigned n) { bytes.push_back(static_cast<char>(n)); }
    void u32(uint32_t n)
    {
        for (int i = 24; i >= 0; i -= 8)
            u8(n >> i);
    }
    void u64(uint64_t n)
    {
        u32(n >> 32);
        u32(n);
    }
    void string(std::string_view value)
    {
        u32(value.size());
        bytes.append(value);
    }
};

class Reader
{
    std::string_view data;

  public:
    explicit Reader(std::string_view bytes) : data(bytes) {}
    std::string_view take(size_t n)
    {
        if (n > data.size())
            throw FrameError("Truncated frame");
        auto part = data.substr(0, n);
        data.remove_prefix(n);
        return part;
    }
    std::string_view rest() { return take(data.size()); }
    uint8_t u8() { return static_cast<uint8_t>(take(1).front()); }
    uint32_t u32()
    {
        uint32_t n = 0;
        for (unsigned char byte : take(4))
            n = (n << 8) | byte;
        return n;
    }
    uint64_t u64()
    {
        uint64_t high = u32();
        return (high << 32) | u32();
    }
    std::string string() { return std::string(take(u32())); }
    void finish() const
    {
        if (!data.empty())
            throw FrameError("Unexpected trailing data");
    }
};
