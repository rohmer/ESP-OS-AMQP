#pragma once
#include "Types.h"

namespace amqp {

[[nodiscard]] bool validUtf8(std::string_view input, bool rejectNul = true) noexcept;

// Primitive failures retain the cursor and set a sticky Result. A copied
// reader/writer can be committed after a composite operation succeeds.
class Writer {
    MutableBytes buffer_;
    std::size_t position_{0};
    std::uint8_t bitCount_{0};
    Result result_{};
    bool ensure(std::size_t count) noexcept;
public:
    explicit Writer(MutableBytes output) noexcept : buffer_(output) {}
    [[nodiscard]] bool u8(std::uint8_t value) noexcept;
    [[nodiscard]] bool u16(std::uint16_t value) noexcept;
    [[nodiscard]] bool u32(std::uint32_t value) noexcept;
    [[nodiscard]] bool u64(std::uint64_t value) noexcept;
    [[nodiscard]] bool bit(bool value) noexcept;
    [[nodiscard]] bool raw(Bytes value) noexcept;
    [[nodiscard]] bool shortstr(std::string_view value) noexcept;
    [[nodiscard]] bool longstr(Bytes value) noexcept;
    [[nodiscard]] bool longstr(std::string_view value) noexcept { return longstr(amqp::bytes(value)); }
    [[nodiscard]] bool table(FieldTableView value, const CodecLimits& limits = {}) noexcept;
    [[nodiscard]] bool array(FieldArrayView value, const CodecLimits& limits = {}) noexcept;
    [[nodiscard]] std::size_t size() const noexcept { return position_; }
    [[nodiscard]] std::size_t position() const noexcept { return position_; }
    [[nodiscard]] std::size_t remaining() const noexcept { return buffer_.size() - position_; }
    [[nodiscard]] Bytes written() const noexcept { return buffer_.first(position_); }
    [[nodiscard]] Bytes bytes() const noexcept { return written(); }
    [[nodiscard]] Result result() const noexcept { return result_; }
    [[nodiscard]] bool ok() const noexcept { return bool(result_); }
    bool fail(Code code, const char* message) noexcept;
};

class Reader {
    Bytes buffer_;
    std::size_t position_{0};
    std::uint8_t bitIndex_{0}, bitByte_{0};
    Result result_{};
    bool ensure(std::size_t count) noexcept;
public:
    explicit Reader(Bytes input) noexcept : buffer_(input) {}
    [[nodiscard]] bool u8(std::uint8_t& value) noexcept;
    [[nodiscard]] bool u16(std::uint16_t& value) noexcept;
    [[nodiscard]] bool u32(std::uint32_t& value) noexcept;
    [[nodiscard]] bool u64(std::uint64_t& value) noexcept;
    [[nodiscard]] bool bit(bool& value) noexcept;
    [[nodiscard]] bool raw(std::size_t count, Bytes& value) noexcept;
    [[nodiscard]] bool skip(std::size_t count) noexcept;
    [[nodiscard]] bool shortstr(std::string_view& value) noexcept;
    [[nodiscard]] bool longstr(Bytes& value) noexcept;
    [[nodiscard]] bool longstr(std::string_view& value) noexcept;
    [[nodiscard]] bool table(FieldTableView& value, const CodecLimits& limits = {}) noexcept;
    [[nodiscard]] bool array(FieldArrayView& value, const CodecLimits& limits = {}) noexcept;
    [[nodiscard]] std::size_t position() const noexcept { return position_; }
    [[nodiscard]] std::size_t remaining() const noexcept { return buffer_.size() - position_; }
    [[nodiscard]] Bytes rest() const noexcept { return buffer_.subspan(position_); }
    [[nodiscard]] bool empty() const noexcept { return remaining() == 0; }
    [[nodiscard]] Result result() const noexcept { return result_; }
    [[nodiscard]] Result finish() const noexcept;
    [[nodiscard]] bool ok() const noexcept { return bool(result_); }
    bool fail(Code code, const char* message) noexcept;
};

[[nodiscard]] Result validateFieldTable(FieldTableView table, const CodecLimits& limits = {}) noexcept;
[[nodiscard]] Result validateFieldArray(FieldArrayView array, const CodecLimits& limits = {}) noexcept;

struct FieldValueView {
    char type{0};
    Bytes encoded{}; // Value bytes, excluding the one-byte type tag.
    [[nodiscard]] Result boolean(bool& value) const noexcept;
    [[nodiscard]] Result signedInteger(std::int64_t& value) const noexcept;
    [[nodiscard]] Result unsignedInteger(std::uint64_t& value) const noexcept;
    [[nodiscard]] Result string(std::string_view& value) const noexcept;
    [[nodiscard]] Result table(FieldTableView& value) const noexcept;
    [[nodiscard]] Result array(FieldArrayView& value) const noexcept;
};
struct FieldView { std::string_view name{}; FieldValueView value{}; };
class TableReader {
    Reader reader_;
    CodecLimits limits_;
    std::size_t count_{0};
public:
    explicit TableReader(FieldTableView value, const CodecLimits& limits = {}) noexcept : reader_(value.data), limits_(limits) {}
    [[nodiscard]] bool next(FieldView& value) noexcept;
    [[nodiscard]] Result result() const noexcept { return reader_.result(); }
};
[[nodiscard]] Result findField(FieldTableView table, std::string_view name,
    FieldValueView& value, bool& found, const CodecLimits& limits = {}) noexcept;

class TableBuilder {
    Writer writer_;
    CodecLimits limits_;
    std::size_t count_{0};
    bool prefix(std::string_view name, char type, Writer& candidate) noexcept;
    bool commit(Writer& candidate) noexcept;
public:
    explicit TableBuilder(MutableBytes output, const CodecLimits& limits = {}) noexcept : writer_(output), limits_(limits) {}
    [[nodiscard]] bool boolean(std::string_view name, bool value) noexcept;
    [[nodiscard]] bool signed8(std::string_view name, std::int8_t value) noexcept;
    [[nodiscard]] bool unsigned8(std::string_view name, std::uint8_t value) noexcept;
    [[nodiscard]] bool signed16(std::string_view name, std::int16_t value) noexcept;
    [[nodiscard]] bool unsigned16(std::string_view name, std::uint16_t value) noexcept;
    [[nodiscard]] bool signed32(std::string_view name, std::int32_t value) noexcept;
    [[nodiscard]] bool unsigned32(std::string_view name, std::uint32_t value) noexcept;
    [[nodiscard]] bool signed64(std::string_view name, std::int64_t value) noexcept;
    [[nodiscard]] bool float32(std::string_view name, float value) noexcept;
    [[nodiscard]] bool float64(std::string_view name, double value) noexcept;
    [[nodiscard]] bool decimal(std::string_view name, std::uint8_t scale, std::int32_t coefficient) noexcept;
    [[nodiscard]] bool utf8(std::string_view name, std::string_view value) noexcept;
    [[nodiscard]] bool binary(std::string_view name, Bytes value) noexcept;
    [[nodiscard]] bool timestamp(std::string_view name, std::uint64_t value) noexcept;
    [[nodiscard]] bool table(std::string_view name, FieldTableView value) noexcept;
    [[nodiscard]] bool array(std::string_view name, FieldArrayView value) noexcept;
    [[nodiscard]] bool voidValue(std::string_view name) noexcept;
    [[nodiscard]] FieldTableView view() const noexcept { return {writer_.written()}; }
    [[nodiscard]] Result result() const noexcept { return writer_.result(); }
};

[[nodiscard]] Result encodeBasicProperties(Writer& writer, const BasicProperties& value, const CodecLimits& limits = {}) noexcept;
[[nodiscard]] Result decodeBasicProperties(Reader& reader, BasicProperties& value, const CodecLimits& limits = {}) noexcept;
[[nodiscard]] Result encodeContentHeader(Writer& writer, const ContentHeader& value, const CodecLimits& limits = {}) noexcept;
[[nodiscard]] Result decodeContentHeader(Reader& reader, ContentHeader& value, const CodecLimits& limits = {}) noexcept;
[[nodiscard]] Result encodeFrame(FrameType type, std::uint16_t channel, Bytes payload,
    MutableBytes output, std::size_t& written, std::uint32_t frameMax = 0) noexcept;
[[nodiscard]] Result decodeFrameHeader(Bytes input, FrameHeader& value, std::uint32_t frameMax = 0) noexcept;
[[nodiscard]] Result decodeFrame(Bytes input, FrameView& value, std::size_t& consumed, std::uint32_t frameMax = 0) noexcept;
} // namespace amqp
