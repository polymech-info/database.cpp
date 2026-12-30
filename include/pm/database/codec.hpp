#pragma once

#include "pm/database/error.hpp"
#include "pm/database/types.hpp"

#include <cstdint>
#include <memory>
#include <span>
#include <string>
#include <vector>

namespace pm::database {

struct CodecContext {
    std::string account_id;
    std::string vault_id;
    std::string record_id;
    std::string operation_id;
    std::uint32_t key_epoch = 0;
    RecordAction action = RecordAction::Upsert;
    std::uint64_t base_revision = 0;
};

/**
 * Optional user-key payload encryption seam.
 *
 * `pm-database-lib` links no crypto library. Callers that want plaintext /
 * local-only storage use PassThroughCodec (the default). Callers that want
 * user-key encryption inject an encrypting codec (e.g. backed by
 * `pm-encryption-lib`). Records stored with `RecordEncoding::Encrypted` fail
 * closed if opened with a non-encrypting codec or wrong key.
 */
class PayloadCodec {
public:
    virtual ~PayloadCodec() = default;

    virtual Error seal(const CodecContext& ctx,
                       std::span<const std::uint8_t> plaintext,
                       std::vector<std::uint8_t>& out) const = 0;

    virtual Error open(const CodecContext& ctx,
                       std::span<const std::uint8_t> wire,
                       std::vector<std::uint8_t>& out) const = 0;

    virtual bool is_encrypting() const noexcept = 0;
    virtual const char* name() const noexcept = 0;
};

/// Default no-op codec for plaintext / local-only mode.
std::shared_ptr<PayloadCodec> make_passthrough_codec();

/**
 * Deterministic test-only codec for exercising the encrypted storage & outbox
 * paths in `pm-database` before linking `pm-encryption-lib`.
 *
 * NOT CRYPTOGRAPHIC. Uses an authenticated FNV-1a/keystream envelope purely
 * to verify fail-closed key mismatch, AAD context binding, and zero plaintext
 * leakage into the outbox/DB. Never use for real user data.
 */
std::shared_ptr<PayloadCodec> make_test_keyed_codec(std::string key_material);

} // namespace pm::database
