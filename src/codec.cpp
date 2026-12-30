#include "pm/database/codec.hpp"

#include <array>
#include <cstring>

namespace pm::database {
namespace {

constexpr std::array<std::uint8_t, 4> k_test_magic{'P', 'M', 'D', 'T'};
constexpr std::uint8_t k_test_version = 1;
constexpr std::size_t k_test_tag_bytes = 8;
constexpr std::size_t k_test_header_bytes = 4 + 1 + k_test_tag_bytes;

std::uint64_t fnv1a_update(std::uint64_t h, std::span<const std::uint8_t> data) noexcept {
    for (std::uint8_t b : data) {
        h ^= static_cast<std::uint64_t>(b);
        h *= 1099511628211ULL;
    }
    return h;
}

std::uint64_t fnv1a_str(std::uint64_t h, std::string_view s) noexcept {
    const auto len = static_cast<std::uint32_t>(s.size());
    std::array<std::uint8_t, 4> lb{
        static_cast<std::uint8_t>(len & 0xFFu),
        static_cast<std::uint8_t>((len >> 8) & 0xFFu),
        static_cast<std::uint8_t>((len >> 16) & 0xFFu),
        static_cast<std::uint8_t>((len >> 24) & 0xFFu),
    };
    h = fnv1a_update(h, lb);
    return fnv1a_update(h, std::span<const std::uint8_t>(
                               reinterpret_cast<const std::uint8_t*>(s.data()), s.size()));
}

std::uint64_t fnv1a_u64(std::uint64_t h, std::uint64_t v) noexcept {
    std::array<std::uint8_t, 8> b{};
    for (std::size_t i = 0; i < 8; ++i)
        b[i] = static_cast<std::uint8_t>((v >> (i * 8)) & 0xFFu);
    return fnv1a_update(h, b);
}

std::uint64_t splitmix64(std::uint64_t& state) noexcept {
    std::uint64_t z = (state += 0x9E3779B97F4A7C15ULL);
    z = (z ^ (z >> 30)) * 0xBF58476D1CE4E5B9ULL;
    z = (z ^ (z >> 27)) * 0x94D049BB133111EBULL;
    return z ^ (z >> 31);
}

std::uint64_t context_seed(std::string_view key, const CodecContext& ctx) noexcept {
    std::uint64_t h = 14695981039346656037ULL;
    h = fnv1a_str(h, "pm.database.test-codec.v1");
    h = fnv1a_str(h, key);
    h = fnv1a_str(h, ctx.account_id);
    h = fnv1a_str(h, ctx.vault_id);
    h = fnv1a_str(h, ctx.record_id);
    h = fnv1a_str(h, ctx.operation_id);
    h = fnv1a_u64(h, ctx.key_epoch);
    h = fnv1a_u64(h, static_cast<std::uint64_t>(ctx.action));
    h = fnv1a_u64(h, ctx.base_revision);
    return h;
}

class PassThroughCodec final : public PayloadCodec {
public:
    Error seal(const CodecContext&,
               std::span<const std::uint8_t> plaintext,
               std::vector<std::uint8_t>& out) const override {
        out.assign(plaintext.begin(), plaintext.end());
        return Error::ok();
    }

    Error open(const CodecContext&,
               std::span<const std::uint8_t> wire,
               std::vector<std::uint8_t>& out) const override {
        out.assign(wire.begin(), wire.end());
        return Error::ok();
    }

    bool is_encrypting() const noexcept override { return false; }
    const char* name() const noexcept override { return "passthrough"; }
};

class TestKeyedCodec final : public PayloadCodec {
public:
    explicit TestKeyedCodec(std::string key) : key_(std::move(key)) {}

    Error seal(const CodecContext& ctx,
               std::span<const std::uint8_t> plaintext,
               std::vector<std::uint8_t>& out) const override {
        if (key_.empty())
            return Error::make(ErrorCode::EncryptionRequired, "test codec key is empty");

        const std::uint64_t seed = context_seed(key_, ctx);
        std::uint64_t prng = seed;

        out.resize(k_test_header_bytes + plaintext.size());
        std::memcpy(out.data(), k_test_magic.data(), k_test_magic.size());
        out[4] = k_test_version;

        std::uint8_t* cipher = out.data() + k_test_header_bytes;
        std::uint64_t word = 0;
        for (std::size_t i = 0; i < plaintext.size(); ++i) {
            if ((i & 7U) == 0)
                word = splitmix64(prng);
            const auto mask = static_cast<std::uint8_t>((word >> ((i & 7U) * 8U)) & 0xFFU);
            cipher[i] = static_cast<std::uint8_t>(plaintext[i] ^ mask);
        }

        std::uint64_t tag = fnv1a_u64(seed, plaintext.size());
        tag = fnv1a_update(tag, std::span<const std::uint8_t>(cipher, plaintext.size()));
        for (std::size_t i = 0; i < k_test_tag_bytes; ++i)
            out[5 + i] = static_cast<std::uint8_t>((tag >> (i * 8U)) & 0xFFU);

        return Error::ok();
    }

    Error open(const CodecContext& ctx,
               std::span<const std::uint8_t> wire,
               std::vector<std::uint8_t>& out) const override {
        if (key_.empty())
            return Error::make(ErrorCode::EncryptionRequired, "test codec key is empty");
        if (wire.size() < k_test_header_bytes)
            return Error::make(ErrorCode::DecryptionFailed, "encrypted payload truncated");
        if (std::memcmp(wire.data(), k_test_magic.data(), k_test_magic.size()) != 0 ||
            wire[4] != k_test_version) {
            return Error::make(ErrorCode::DecryptionFailed, "invalid encrypted envelope header");
        }

        const std::span<const std::uint8_t> cipher = wire.subspan(k_test_header_bytes);
        const std::uint64_t seed = context_seed(key_, ctx);
        std::uint64_t expected_tag = fnv1a_u64(seed, cipher.size());
        expected_tag = fnv1a_update(expected_tag, cipher);

        std::uint8_t diff = 0;
        for (std::size_t i = 0; i < k_test_tag_bytes; ++i) {
            const auto want = static_cast<std::uint8_t>((expected_tag >> (i * 8U)) & 0xFFU);
            diff |= static_cast<std::uint8_t>(wire[5 + i] ^ want);
        }
        if (diff != 0)
            return Error::make(ErrorCode::DecryptionFailed, "authentication tag mismatch (wrong key or tampered bytes)");

        std::uint64_t prng = seed;
        out.resize(cipher.size());
        std::uint64_t word = 0;
        for (std::size_t i = 0; i < cipher.size(); ++i) {
            if ((i & 7U) == 0)
                word = splitmix64(prng);
            const auto mask = static_cast<std::uint8_t>((word >> ((i & 7U) * 8U)) & 0xFFU);
            out[i] = static_cast<std::uint8_t>(cipher[i] ^ mask);
        }
        return Error::ok();
    }

    bool is_encrypting() const noexcept override { return true; }
    const char* name() const noexcept override { return "test-keyed-noncrypto"; }

private:
    std::string key_;
};

} // namespace

std::shared_ptr<PayloadCodec> make_passthrough_codec() {
    return std::make_shared<PassThroughCodec>();
}

std::shared_ptr<PayloadCodec> make_test_keyed_codec(std::string key_material) {
    return std::make_shared<TestKeyedCodec>(std::move(key_material));
}

} // namespace pm::database
