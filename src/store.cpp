#include "pm/database/store.hpp"

#include <nlohmann/json.hpp>

namespace pm::database {

namespace detail {
#if PM_DATABASE_HAS_SQLITE
std::unique_ptr<RecordStore> open_sqlite_store(const OpenOptions& opts,
                                               std::shared_ptr<PayloadCodec> codec,
                                               Error& err);
#endif
#if PM_DATABASE_HAS_MEMORY
std::unique_ptr<RecordStore> open_memory_store(const OpenOptions& opts,
                                               std::shared_ptr<PayloadCodec> codec,
                                               Error& err);
#endif
} // namespace detail

Error validate_identifier(std::string_view value, std::string_view field_name, std::size_t max_bytes) {
    if (value.empty())
        return Error::make(ErrorCode::InvalidArgument, std::string(field_name) + " must not be empty");
    if (value.size() > max_bytes)
        return Error::make(ErrorCode::InvalidArgument, std::string(field_name) + " exceeds maximum length");
    for (unsigned char c : value) {
        if (c < 0x20U || c == 0x7FU)
            return Error::make(ErrorCode::InvalidArgument, std::string(field_name) + " contains control characters");
    }
    return Error::ok();
}

Error validate_json_utf8(std::span<const std::uint8_t> bytes, std::string_view field_name) {
    if (bytes.empty())
        return Error::make(ErrorCode::MalformedJson, std::string(field_name) + " is empty JSON");
    const auto* begin = reinterpret_cast<const char*>(bytes.data());
    const auto* end = begin + bytes.size();
    if (!nlohmann::json::accept(begin, end))
        return Error::make(ErrorCode::MalformedJson, std::string(field_name) + " is not valid UTF-8 JSON");
    return Error::ok();
}

std::unique_ptr<RecordStore> open_store(const OpenOptions& opts,
                                        std::shared_ptr<PayloadCodec> codec,
                                        Error& err) {
    err = Error::ok();
    if (!codec)
        codec = make_passthrough_codec();

    switch (opts.backend) {
    case BackendKind::Sqlite:
#if PM_DATABASE_HAS_SQLITE
        return detail::open_sqlite_store(opts, std::move(codec), err);
#else
        err = Error::make(ErrorCode::BackendUnavailable, "sqlite backend is not compiled");
        return nullptr;
#endif
    case BackendKind::Memory:
#if PM_DATABASE_HAS_MEMORY
        return detail::open_memory_store(opts, std::move(codec), err);
#else
        err = Error::make(ErrorCode::BackendUnavailable, "memory backend is not compiled");
        return nullptr;
#endif
    }
    err = Error::make(ErrorCode::InvalidArgument, "unknown database backend");
    return nullptr;
}

std::unique_ptr<RecordStore> open_store(const OpenOptions& opts, Error& err) {
    return open_store(opts, make_passthrough_codec(), err);
}

} // namespace pm::database
