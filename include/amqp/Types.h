#pragma once

#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <limits>
#include <optional>
#include <span>
#include <string_view>

namespace amqp {
using Bytes = std::span<const std::uint8_t>;
using MutableBytes = std::span<std::uint8_t>;

enum class Code : std::uint8_t {
    Ok, Timeout, WouldBlock, Closed, InvalidArgument, NotConnected,
    AlreadyConnected, AuthenticationFailed, ProtocolError, Unsupported,
    FrameTooLarge, MessageTooLarge, NoMemory, ResourceLimit, BrokerClosed,
    ChannelClosed, Unroutable, Rejected, FlowStopped, TransportError,
    TlsError, Busy, InsecureTransport, Empty, InvalidState, HeartbeatTimeout,
    OutOfMemory = NoMemory, LimitExceeded = ResourceLimit, PublisherNack = Rejected,
    IoError = TransportError,
};
using Error = Code;

struct Result {
    Code code{Code::Ok};
    const char* message{"ok"};
    std::uint16_t replyCode{0};
    std::uint16_t classId{0};
    std::uint16_t methodId{0};
    [[nodiscard]] explicit constexpr operator bool() const noexcept { return code == Code::Ok; }
    [[nodiscard]] constexpr bool ok() const noexcept { return code == Code::Ok; }
    [[nodiscard]] static constexpr Result success(const char* text = "ok") noexcept {
        return {Code::Ok, text};
    }
    [[nodiscard]] static constexpr Result failure(Code value, const char* text) noexcept {
        return {value, text};
    }
};

// Capacity counts usable bytes, excluding the trailing NUL. Failed assignment
// leaves the previous value intact. No allocation or implicit truncation.
template<std::size_t Capacity>
class FixedString {
    static_assert(Capacity < std::numeric_limits<std::size_t>::max());
    std::array<char, Capacity + 1> data_{};
    std::size_t size_{0};
public:
    FixedString() noexcept = default;
    explicit FixedString(std::string_view text) noexcept { (void)assign(text); }
    [[nodiscard]] bool assign(std::string_view text) noexcept {
        if (text.size() > Capacity || text.find('\0') != std::string_view::npos) return false;
        if (!text.empty()) std::memmove(data_.data(), text.data(), text.size());
        size_ = text.size(); data_[size_] = '\0';
        return true;
    }
    void clear() noexcept { size_ = 0; data_[0] = '\0'; }
    [[nodiscard]] const char* c_str() const noexcept { return data_.data(); }
    [[nodiscard]] const char* data() const noexcept { return data_.data(); }
    [[nodiscard]] std::size_t size() const noexcept { return size_; }
    [[nodiscard]] static constexpr std::size_t capacity() noexcept { return Capacity; }
    [[nodiscard]] bool empty() const noexcept { return size_ == 0; }
    [[nodiscard]] std::string_view view() const noexcept { return {data_.data(), size_}; }
    [[nodiscard]] operator std::string_view() const noexcept { return view(); }
};

[[nodiscard]] inline Bytes bytes(std::string_view value) noexcept {
    return {reinterpret_cast<const std::uint8_t*>(value.data()), value.size()};
}
[[nodiscard]] inline std::string_view text(Bytes value) noexcept {
    return {reinterpret_cast<const char*>(value.data()), value.size()};
}

// These views contain the entries/elements only, without their uint32 wire
// length. Their backing storage must outlive every use of the view.
struct FieldTableView { Bytes data{}; };
struct FieldArrayView { Bytes data{}; };

struct CodecLimits {
    std::size_t maxDepth{16};
    std::size_t maxTableBytes{65536};
    std::size_t maxStringBytes{1048576};
    std::size_t maxValues{4096};
};
inline constexpr std::size_t MaximumFieldDepth = 32;

// Presence is independent of an empty value. Decoding returns views into the
// content-header buffer, not into the subsequently received message body.
struct BasicProperties {
    std::optional<std::string_view> contentType;
    std::optional<std::string_view> contentEncoding;
    std::optional<FieldTableView> headers;
    std::optional<std::uint8_t> deliveryMode;
    std::optional<std::uint8_t> priority;
    std::optional<std::string_view> correlationId;
    std::optional<std::string_view> replyTo;
    std::optional<std::string_view> expiration;
    std::optional<std::string_view> messageId;
    std::optional<std::uint64_t> timestamp;
    std::optional<std::string_view> type;
    std::optional<std::string_view> userId;
    std::optional<std::string_view> appId;
    std::optional<std::string_view> clusterId;
};

enum class FrameType : std::uint8_t { Method = 1, Header = 2, Body = 3, Heartbeat = 8 };
inline constexpr std::uint8_t FrameEnd = 0xCE;
inline constexpr std::size_t FrameHeaderBytes = 7;
inline constexpr std::size_t FrameOverhead = 8;
inline constexpr std::uint32_t MinimumFrameMax = 4096;
inline constexpr std::array<std::uint8_t, 8> ProtocolHeader{'A', 'M', 'Q', 'P', 0, 0, 9, 1};
struct FrameHeader {
    FrameType type{FrameType::Method};
    std::uint16_t channel{0};
    std::uint32_t payloadSize{0};
};
struct FrameView { FrameHeader header{}; Bytes payload{}; };
struct ContentHeader {
    std::uint16_t classId{60};
    std::uint16_t weight{0};
    std::uint64_t bodySize{0};
    BasicProperties properties{};
};
} // namespace amqp
