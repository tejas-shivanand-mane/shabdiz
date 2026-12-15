#pragma once

#include "PBFTWire.h"
#include <openssl/pem.h>
#include <memory>
#include <set>

namespace consensus::pbft
{
// TLS identifies the immediate peer. Ed25519 signatures remain verifiable
// when a new primary forwards evidence collected from other replicas.
using Key = std::shared_ptr<EVP_PKEY>;
class Keys
{
    using Context = std::unique_ptr<EVP_MD_CTX, decltype(&EVP_MD_CTX_free)>;
    Key secret;
    std::vector<Key> roster;

    static Hash publicBytes(Key const& key)
    {
        size_t length = 32;
        std::string raw(length, '\0');
        if (!key || EVP_PKEY_id(key.get()) != EVP_PKEY_ED25519 ||
            EVP_PKEY_get_raw_public_key(key.get(), reinterpret_cast<unsigned char*>(raw.data()),
                                        &length) != 1 || length != raw.size())
            throw std::runtime_error("Expected an Ed25519 PBFT key");
        return raw;
    }

  public:
    Keys(unsigned self, Key privateKey, std::vector<Key> publicKeys)
        : secret(std::move(privateKey)), roster(std::move(publicKeys))
    {
        std::set<Hash> seen;
        for (auto const& key : roster)
            if (!seen.insert(publicBytes(key)).second)
                throw std::runtime_error("Duplicate PBFT signing key");
        if (publicBytes(secret) != publicBytes(roster.at(self - 1)))
            throw std::runtime_error("PBFT key does not match replica ID");
    }

    static Keys load(unsigned self, unsigned n, std::string const& dir)
    {
        using File = std::unique_ptr<BIO, decltype(&BIO_free)>;
        File key(BIO_new_file((dir + "/pbft-key.pem").c_str(), "r"), BIO_free);
        File list(BIO_new_file((dir + "/pbft-public.pem").c_str(), "r"), BIO_free);
        if (!key || !list)
            throw std::runtime_error("Missing PBFT signing keys. Generate a fresh set with scripts/keys.py");
        Key local(PEM_read_bio_PrivateKey(key.get(), nullptr, nullptr, nullptr), EVP_PKEY_free);
        std::vector<Key> members;
        for (unsigned i = 0; i < n; ++i)
            members.emplace_back(PEM_read_bio_PUBKEY(list.get(), nullptr, nullptr, nullptr),
                                 EVP_PKEY_free);
        char extra;
        if (BIO_read(list.get(), &extra, 1) != 0)
            throw std::runtime_error("PBFT roster size mismatch");
        return Keys(self, std::move(local), std::move(members));
    }

    Hash domain(Hash const& fingerprint, bool rotating) const
    {
        Writer w;
        w.string("shabdiz-pbft-v1");
        w.string(fingerprint);
        w.u8(rotating);
        for (auto const& key : roster)
            w.bytes += publicBytes(key);
        return digest(w.bytes);
    }

    std::string sign(std::string const& message) const
    {
        Context ctx(EVP_MD_CTX_new(), EVP_MD_CTX_free);
        size_t size = 64;
        std::string signature(size, '\0');
        if (!ctx || EVP_DigestSignInit(ctx.get(), nullptr, nullptr, nullptr, secret.get()) != 1 ||
            EVP_DigestSign(ctx.get(), reinterpret_cast<unsigned char*>(signature.data()), &size,
                           reinterpret_cast<unsigned char const*>(message.data()),
                           message.size()) != 1 || size != signature.size())
            throw std::runtime_error("PBFT signing failed");
        return signature;
    }

    bool verify(Vote const& vote, std::string const& message) const
    {
        if (!vote.signer || vote.signer > roster.size() || vote.signature.size() != 64)
            return false;
        Context ctx(EVP_MD_CTX_new(), EVP_MD_CTX_free);
        if (!ctx || EVP_DigestVerifyInit(ctx.get(), nullptr, nullptr, nullptr,
                                          roster[vote.signer - 1].get()) != 1)
            throw std::runtime_error("PBFT verification setup failed");
        return EVP_DigestVerify(ctx.get(),
                                reinterpret_cast<unsigned char const*>(vote.signature.data()),
                                vote.signature.size(),
                                reinterpret_cast<unsigned char const*>(message.data()),
                                message.size()) == 1;
    }
};
} // namespace consensus::pbft
