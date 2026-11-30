#include "amqp/Codec.h"

#include <bit>
#include <cstring>
#include <limits>

namespace amqp {
namespace {
constexpr auto maximum32 = std::numeric_limits<std::uint32_t>::max();
Result protocol(const char* message) noexcept { return Result::failure(Code::ProtocolError, message); }
Result limit(const char* message) noexcept { return Result::failure(Code::ResourceLimit, message); }

bool overlap(Bytes left, Bytes right) noexcept {
    if (left.empty() || right.empty()) return false;
    const auto a = reinterpret_cast<std::uintptr_t>(left.data());
    const auto b = reinterpret_cast<std::uintptr_t>(right.data());
    return a <= b ? b - a < left.size() : a - b < right.size();
}

bool addSize(std::size_t& total, std::size_t amount) noexcept {
    if (amount > std::numeric_limits<std::size_t>::max() - total) return false;
    total += amount; return true;
}

Result validateContainer(Bytes data, bool table, const CodecLimits& limits,
    std::size_t depth, std::size_t& budget) noexcept;

bool readValue(Reader& reader, FieldValueView& output, const CodecLimits& limits,
    std::size_t depth, std::size_t& budget) noexcept {
    auto candidate = reader;
    if (budget == 0) return reader.fail(Code::ResourceLimit, "field value count exceeds codec limit");
    --budget;
    std::uint8_t tag = 0;
    if (!candidate.u8(tag)) return reader.fail(candidate.result().code, candidate.result().message);
    const auto start = candidate.position();
    Bytes ignored;
    std::size_t count = 0;
    switch (tag) {
    case 't': case 'b': case 'B': count = 1; break;
    case 's': case 'U': case 'u': count = 2; break;
    case 'I': case 'i': case 'f': count = 4; break;
    // RabbitMQ accepts both l and L as signed 64-bit. s is its canonical
    // signed-16 tag; U is accepted on input as a compatible client alias.
    case 'l': case 'L': case 'd': case 'T': count = 8; break;
    case 'D': count = 5; break;
    case 'V': break;
    case 'S': case 'x': case 'F': case 'A': {
        Bytes nested;
        if (!candidate.longstr(nested)) return reader.fail(candidate.result().code, candidate.result().message);
        if (tag == 'S' || tag == 'x') {
            if (nested.size() > limits.maxStringBytes)
                return reader.fail(Code::ResourceLimit, "field string exceeds codec limit");
        } else {
            const auto result = validateContainer(nested, tag == 'F', limits, depth + 1, budget);
            if (!result) return reader.fail(result.code, result.message);
        }
        break;
    }
    default: return reader.fail(Code::Unsupported, "unsupported AMQP field-table type tag");
    }
    if (count && !candidate.raw(count, ignored)) return reader.fail(candidate.result().code, candidate.result().message);
    output = {static_cast<char>(tag), reader.rest().subspan(1, candidate.position() - start)};
    reader = candidate;
    return true;
}

Result validateContainer(Bytes data, bool table, const CodecLimits& limits,
    std::size_t depth, std::size_t& budget) noexcept {
    if (depth > limits.maxDepth) return limit("field-table nesting exceeds codec limit");
    if (data.size() > limits.maxTableBytes) return limit("field table or array exceeds codec byte limit");
    Reader reader(data);
    while (!reader.empty()) {
        std::string_view name;
        if (table && !reader.shortstr(name)) return reader.result();
        FieldValueView value;
        if (!readValue(reader, value, limits, depth, budget)) return reader.result();
    }
    return reader.result();
}

Result propertySize(const BasicProperties& value, const CodecLimits& limits, std::size_t& size) noexcept {
    size = 2;
    const std::optional<std::string_view>* strings[] = {&value.contentType, &value.contentEncoding,
        &value.correlationId, &value.replyTo, &value.expiration, &value.messageId, &value.type,
        &value.userId, &value.appId, &value.clusterId};
    for (const auto* field : strings) if (*field) {
        const auto text = **field;
        if (text.size() > 255 || !validUtf8(text)) return Result::failure(Code::InvalidArgument, "invalid basic short-string property");
        if (text.size() > limits.maxStringBytes) return limit("basic property exceeds codec string limit");
        if (!addSize(size, text.size() + 1)) return limit("basic property length overflow");
    }
    if (value.headers) {
        const auto result = validateFieldTable(*value.headers, limits);
        if (!result) return result;
        if (value.headers->data.size() > maximum32 || !addSize(size, 4) || !addSize(size, value.headers->data.size()))
            return limit("basic headers length overflow");
    }
    if (value.deliveryMode && !addSize(size, 1)) return limit("basic property length overflow");
    if (value.priority && !addSize(size, 1)) return limit("basic property length overflow");
    if (value.timestamp && !addSize(size, 8)) return limit("basic property length overflow");
    return Result::success();
}

bool propertyOverlap(const BasicProperties& value, Bytes destination) noexcept {
    const std::optional<std::string_view>* strings[] = {&value.contentType, &value.contentEncoding,
        &value.correlationId, &value.replyTo, &value.expiration, &value.messageId, &value.type,
        &value.userId, &value.appId, &value.clusterId};
    for (const auto* field : strings) if (*field && overlap(amqp::bytes(**field), destination)) return true;
    return value.headers && overlap(value.headers->data, destination);
}

Result frameRules(FrameType type, std::uint16_t channel, std::uint32_t size, std::uint32_t frameMax) noexcept {
    if (frameMax && frameMax < MinimumFrameMax) return Result::failure(Code::InvalidArgument, "frame-max is smaller than AMQP minimum");
    if (frameMax && (size > frameMax || frameMax - size < FrameOverhead))
        return Result::failure(Code::FrameTooLarge, "AMQP frame exceeds negotiated frame-max");
    switch (type) {
    case FrameType::Method:
        if (size < 4) return protocol("method frame lacks class and method identifiers");
        break;
    case FrameType::Header:
        if (!channel || size < 14) return protocol("invalid content-header frame");
        break;
    case FrameType::Body:
        if (!channel) return protocol("content body on connection channel");
        break;
    case FrameType::Heartbeat:
        if (channel || size) return protocol("heartbeat must have channel zero and empty payload");
        break;
    default: return protocol("unknown AMQP frame type");
    }
    return Result::success();
}
} // namespace

bool validUtf8(std::string_view input, bool rejectNul) noexcept {
    std::size_t index = 0;
    while (index < input.size()) {
        const auto first = static_cast<std::uint8_t>(input[index++]);
        if (first < 0x80) { if (first == 0 && rejectNul) return false; continue; }
        std::size_t count = 0;
        if (first >= 0xC2 && first <= 0xDF) count = 1;
        else if (first >= 0xE0 && first <= 0xEF) count = 2;
        else if (first >= 0xF0 && first <= 0xF4) count = 3;
        else return false;
        if (count > input.size() - index) return false;
        const auto second = static_cast<std::uint8_t>(input[index]);
        if ((first == 0xE0 && second < 0xA0) || (first == 0xED && second >= 0xA0) ||
            (first == 0xF0 && second < 0x90) || (first == 0xF4 && second > 0x8F)) return false;
        for (std::size_t i = 0; i < count; ++i) {
            const auto next = static_cast<std::uint8_t>(input[index++]);
            if (next < 0x80 || next > 0xBF) return false;
        }
    }
    return true;
}

bool Writer::fail(Code code, const char* message) noexcept {
    if (result_) result_ = Result::failure(code, message);
    return false;
}
bool Writer::ensure(std::size_t count) noexcept {
    return result_ && (count <= remaining() || fail(Code::FrameTooLarge, "AMQP output buffer is too small"));
}
bool Writer::u8(std::uint8_t value) noexcept {
    if (!ensure(1)) return false;
    bitCount_ = 0; buffer_[position_++] = value; return true;
}
bool Writer::u16(std::uint16_t value) noexcept {
    if (!ensure(2)) return false;
    bitCount_ = 0;
    buffer_[position_++] = static_cast<std::uint8_t>(value >> 8);
    buffer_[position_++] = static_cast<std::uint8_t>(value);
    return true;
}
bool Writer::u32(std::uint32_t value) noexcept {
    if (!ensure(4)) return false;
    bitCount_ = 0;
    for (unsigned i = 4; i; --i) buffer_[position_++] = static_cast<std::uint8_t>(value >> ((i - 1) * 8));
    return true;
}
bool Writer::u64(std::uint64_t value) noexcept {
    if (!ensure(8)) return false;
    bitCount_ = 0;
    for (unsigned i = 8; i; --i) buffer_[position_++] = static_cast<std::uint8_t>(value >> ((i - 1) * 8));
    return true;
}
bool Writer::bit(bool value) noexcept {
    if (!result_) return false;
    if (!bitCount_) {
        if (!ensure(1)) return false;
        buffer_[position_++] = value ? 1 : 0;
        bitCount_ = 1;
    } else {
        if (value) buffer_[position_ - 1] |= static_cast<std::uint8_t>(1u << bitCount_);
        if (++bitCount_ == 8) bitCount_ = 0;
    }
    return true;
}
bool Writer::raw(Bytes value) noexcept {
    if (!ensure(value.size())) return false;
    bitCount_ = 0;
    if (!value.empty()) std::memmove(buffer_.data() + position_, value.data(), value.size());
    position_ += value.size(); return true;
}
bool Writer::shortstr(std::string_view value) noexcept {
    if (!result_) return false;
    if (value.size() > 255 || !validUtf8(value)) return fail(Code::InvalidArgument, "invalid AMQP short string");
    if (!ensure(value.size() + 1)) return false;
    bitCount_ = 0;
    if (!value.empty()) std::memmove(buffer_.data() + position_ + 1, value.data(), value.size());
    buffer_[position_] = static_cast<std::uint8_t>(value.size());
    position_ += value.size() + 1; return true;
}
bool Writer::longstr(Bytes value) noexcept {
    if (!result_) return false;
    if (value.size() > maximum32) return fail(Code::InvalidArgument, "AMQP long string exceeds uint32 length");
    if (remaining() < 4 || value.size() > remaining() - 4) return fail(Code::FrameTooLarge, "AMQP long string exceeds output buffer");
    const auto size = static_cast<std::uint32_t>(value.size());
    // Copy before writing the prefix so a same-buffer expansion is safe.
    if (!value.empty()) std::memmove(buffer_.data() + position_ + 4, value.data(), value.size());
    if (!u32(size)) return false;
    position_ += size; return true;
}
bool Writer::table(FieldTableView value, const CodecLimits& limits) noexcept {
    if (!result_) return false;
    const auto status = validateFieldTable(value, limits);
    if (!status) return fail(status.code, status.message);
    return longstr(value.data);
}
bool Writer::array(FieldArrayView value, const CodecLimits& limits) noexcept {
    if (!result_) return false;
    const auto status = validateFieldArray(value, limits);
    if (!status) return fail(status.code, status.message);
    return longstr(value.data);
}

bool Reader::fail(Code code, const char* message) noexcept {
    if (result_) result_ = Result::failure(code, message);
    return false;
}
bool Reader::ensure(std::size_t count) noexcept {
    return result_ && (count <= remaining() || fail(Code::ProtocolError, "truncated AMQP value"));
}
bool Reader::u8(std::uint8_t& value) noexcept {
    if (!ensure(1)) return false;
    bitIndex_ = 0; value = buffer_[position_++]; return true;
}
bool Reader::u16(std::uint16_t& value) noexcept {
    if (!ensure(2)) return false;
    bitIndex_ = 0;
    value = static_cast<std::uint16_t>((std::uint16_t{buffer_[position_]} << 8) | buffer_[position_ + 1]);
    position_ += 2; return true;
}
bool Reader::u32(std::uint32_t& value) noexcept {
    if (!ensure(4)) return false;
    bitIndex_ = 0; value = 0;
    for (unsigned i = 0; i < 4; ++i) value = (value << 8) | buffer_[position_++];
    return true;
}
bool Reader::u64(std::uint64_t& value) noexcept {
    if (!ensure(8)) return false;
    bitIndex_ = 0; value = 0;
    for (unsigned i = 0; i < 8; ++i) value = (value << 8) | buffer_[position_++];
    return true;
}
bool Reader::bit(bool& value) noexcept {
    if (!result_) return false;
    if (!bitIndex_) {
        if (!ensure(1)) return false;
        bitByte_ = buffer_[position_++];
        value = (bitByte_ & 1) != 0;
        bitIndex_ = 1;
    } else {
        value = (bitByte_ & (1u << bitIndex_)) != 0;
        if (++bitIndex_ == 8) bitIndex_ = 0;
    }
    return true;
}
bool Reader::raw(std::size_t count, Bytes& value) noexcept {
    if (!ensure(count)) return false;
    bitIndex_ = 0; value = buffer_.subspan(position_, count); position_ += count; return true;
}
bool Reader::skip(std::size_t count) noexcept { Bytes ignored; return raw(count, ignored); }
bool Reader::shortstr(std::string_view& value) noexcept {
    auto candidate = *this;
    std::uint8_t length = 0; Bytes data;
    if (!candidate.u8(length) || !candidate.raw(length, data)) return fail(candidate.result_.code, candidate.result_.message);
    const auto decoded = text(data);
    if (!validUtf8(decoded)) return fail(Code::ProtocolError, "invalid UTF-8 or zero in AMQP short string");
    value = decoded; *this = candidate; return true;
}
bool Reader::longstr(Bytes& value) noexcept {
    auto candidate = *this;
    std::uint32_t length = 0; Bytes data;
    if (!candidate.u32(length) || !candidate.raw(length, data)) return fail(candidate.result_.code, candidate.result_.message);
    value = data; *this = candidate; return true;
}
bool Reader::longstr(std::string_view& value) noexcept {
    Bytes data;
    if (!longstr(data)) return false;
    value = text(data); return true;
}
bool Reader::table(FieldTableView& value, const CodecLimits& limits) noexcept {
    auto candidate = *this; Bytes data;
    if (!candidate.longstr(data)) return fail(candidate.result_.code, candidate.result_.message);
    const auto status = validateFieldTable({data}, limits);
    if (!status) return fail(status.code, status.message);
    value = {data}; *this = candidate; return true;
}
bool Reader::array(FieldArrayView& value, const CodecLimits& limits) noexcept {
    auto candidate = *this; Bytes data;
    if (!candidate.longstr(data)) return fail(candidate.result_.code, candidate.result_.message);
    const auto status = validateFieldArray({data}, limits);
    if (!status) return fail(status.code, status.message);
    value = {data}; *this = candidate; return true;
}
Result Reader::finish() const noexcept {
    if (!result_) return result_;
    return empty() ? Result::success() : protocol("trailing bytes in AMQP payload");
}

Result validateFieldTable(FieldTableView table, const CodecLimits& limits) noexcept {
    if (limits.maxDepth > MaximumFieldDepth) return Result::failure(Code::InvalidArgument, "configured field depth exceeds hard codec limit");
    auto budget = limits.maxValues;
    return validateContainer(table.data, true, limits, 1, budget);
}
Result validateFieldArray(FieldArrayView array, const CodecLimits& limits) noexcept {
    if (limits.maxDepth > MaximumFieldDepth) return Result::failure(Code::InvalidArgument, "configured field depth exceeds hard codec limit");
    auto budget = limits.maxValues;
    return validateContainer(array.data, false, limits, 1, budget);
}

Result FieldValueView::boolean(bool& value) const noexcept {
    if (type != 't' || encoded.size() != 1) return protocol("field is not an AMQP boolean");
    value = encoded[0] != 0; return Result::success();
}
Result FieldValueView::signedInteger(std::int64_t& value) const noexcept {
    Reader reader(encoded); std::int64_t decoded = 0;
    if (type == 'b') { std::uint8_t v; if (!reader.u8(v)) return reader.result(); decoded = std::bit_cast<std::int8_t>(v); }
    else if (type == 's' || type == 'U') { std::uint16_t v; if (!reader.u16(v)) return reader.result(); decoded = std::bit_cast<std::int16_t>(v); }
    else if (type == 'I') { std::uint32_t v; if (!reader.u32(v)) return reader.result(); decoded = std::bit_cast<std::int32_t>(v); }
    else if (type == 'l' || type == 'L') { std::uint64_t v; if (!reader.u64(v)) return reader.result(); decoded = std::bit_cast<std::int64_t>(v); }
    else return protocol("field is not a signed integer");
    const auto status = reader.finish(); if (status) value = decoded; return status;
}
Result FieldValueView::unsignedInteger(std::uint64_t& value) const noexcept {
    Reader reader(encoded); std::uint64_t decoded = 0;
    if (type == 'B') { std::uint8_t v; if (!reader.u8(v)) return reader.result(); decoded = v; }
    else if (type == 'u') { std::uint16_t v; if (!reader.u16(v)) return reader.result(); decoded = v; }
    else if (type == 'i') { std::uint32_t v; if (!reader.u32(v)) return reader.result(); decoded = v; }
    else if (type == 'T') { std::uint64_t v; if (!reader.u64(v)) return reader.result(); decoded = v; }
    else return protocol("field is not an unsigned integer or timestamp");
    const auto status = reader.finish(); if (status) value = decoded; return status;
}
Result FieldValueView::string(std::string_view& value) const noexcept {
    if (type != 'S' && type != 'x') return protocol("field is not an AMQP long string or byte array");
    Reader reader(encoded); std::string_view decoded;
    if (!reader.longstr(decoded)) return reader.result();
    const auto status = reader.finish(); if (status) value = decoded; return status;
}
Result FieldValueView::table(FieldTableView& value) const noexcept {
    if (type != 'F') return protocol("field is not an AMQP table");
    Reader reader(encoded); FieldTableView decoded;
    if (!reader.table(decoded)) return reader.result();
    const auto status = reader.finish(); if (status) value = decoded; return status;
}
Result FieldValueView::array(FieldArrayView& value) const noexcept {
    if (type != 'A') return protocol("field is not an AMQP array");
    Reader reader(encoded); FieldArrayView decoded;
    if (!reader.array(decoded)) return reader.result();
    const auto status = reader.finish(); if (status) value = decoded; return status;
}
bool TableReader::next(FieldView& value) noexcept {
    if (!reader_.ok()) return false;
    if (count_ == 0) {
        const auto status = validateFieldTable({reader_.rest()}, limits_);
        if (!status) return reader_.fail(status.code, status.message);
    }
    if (reader_.empty()) return false;
    auto candidate = reader_; FieldView decoded;
    auto budget = limits_.maxValues;
    if (!candidate.shortstr(decoded.name) || !readValue(candidate, decoded.value, limits_, 1, budget))
        return reader_.fail(candidate.result().code, candidate.result().message);
    ++count_; value = decoded; reader_ = candidate; return true;
}
Result findField(FieldTableView table, std::string_view name, FieldValueView& value,
    bool& found, const CodecLimits& limits) noexcept {
    found = false; TableReader reader(table, limits); FieldView field;
    while (reader.next(field)) if (field.name == name) { value = field.value; found = true; }
    return reader.result();
}

bool TableBuilder::prefix(std::string_view name, char type, Writer& candidate) noexcept {
    if (!writer_.ok()) return false;
    if (count_ >= limits_.maxValues) return writer_.fail(Code::ResourceLimit, "field count exceeds builder limit");
    if (!candidate.shortstr(name) || !candidate.u8(static_cast<std::uint8_t>(type)))
        return writer_.fail(candidate.result().code, candidate.result().message);
    return true;
}
bool TableBuilder::commit(Writer& candidate) noexcept {
    if (!candidate.ok()) return writer_.fail(candidate.result().code, candidate.result().message);
    if (limits_.maxDepth > MaximumFieldDepth)
        return writer_.fail(Code::InvalidArgument, "configured field depth exceeds hard codec limit");
    if (candidate.size() > limits_.maxTableBytes)
        return writer_.fail(Code::ResourceLimit, "field table exceeds codec byte limit");
    // Prior entries were validated on commit. Validate only the appended entry
    // and retain the cumulative nested-value budget, avoiding quadratic rebuilds.
    auto budget = limits_.maxValues - count_;
    const auto result = validateContainer(candidate.written().subspan(writer_.size()), true, limits_, 1, budget);
    if (!result) return writer_.fail(result.code, result.message);
    writer_ = candidate; count_ = limits_.maxValues - budget; return true;
}
#define AMQP_TABLE_SCALAR(functionName, inputType, tag, operation, expression) \
bool TableBuilder::functionName(std::string_view name, inputType value) noexcept { \
    auto candidate = writer_; \
    if (!prefix(name, tag, candidate)) return false; \
    (void)candidate.operation(expression); return commit(candidate); \
}
AMQP_TABLE_SCALAR(boolean, bool, 't', u8, value ? 1 : 0)
AMQP_TABLE_SCALAR(signed8, std::int8_t, 'b', u8, std::bit_cast<std::uint8_t>(value))
AMQP_TABLE_SCALAR(unsigned8, std::uint8_t, 'B', u8, value)
AMQP_TABLE_SCALAR(signed16, std::int16_t, 's', u16, std::bit_cast<std::uint16_t>(value))
AMQP_TABLE_SCALAR(unsigned16, std::uint16_t, 'u', u16, value)
AMQP_TABLE_SCALAR(signed32, std::int32_t, 'I', u32, std::bit_cast<std::uint32_t>(value))
AMQP_TABLE_SCALAR(unsigned32, std::uint32_t, 'i', u32, value)
AMQP_TABLE_SCALAR(signed64, std::int64_t, 'l', u64, std::bit_cast<std::uint64_t>(value))
AMQP_TABLE_SCALAR(float32, float, 'f', u32, std::bit_cast<std::uint32_t>(value))
AMQP_TABLE_SCALAR(float64, double, 'd', u64, std::bit_cast<std::uint64_t>(value))
AMQP_TABLE_SCALAR(timestamp, std::uint64_t, 'T', u64, value)
#undef AMQP_TABLE_SCALAR
bool TableBuilder::decimal(std::string_view name, std::uint8_t scale, std::int32_t coefficient) noexcept {
    auto candidate = writer_;
    if (!prefix(name, 'D', candidate)) return false;
    (void)candidate.u8(scale); (void)candidate.u32(std::bit_cast<std::uint32_t>(coefficient));
    return commit(candidate);
}
bool TableBuilder::utf8(std::string_view name, std::string_view value) noexcept {
    if (!validUtf8(value, false)) return writer_.fail(Code::InvalidArgument, "invalid UTF-8 field value");
    auto candidate = writer_;
    if (!prefix(name, 'S', candidate)) return false;
    (void)candidate.longstr(value); return commit(candidate);
}
bool TableBuilder::binary(std::string_view name, Bytes value) noexcept {
    auto candidate = writer_;
    if (!prefix(name, 'x', candidate)) return false;
    (void)candidate.longstr(value); return commit(candidate);
}
bool TableBuilder::table(std::string_view name, FieldTableView value) noexcept {
    auto candidate = writer_;
    if (!prefix(name, 'F', candidate)) return false;
    (void)candidate.table(value, limits_); return commit(candidate);
}
bool TableBuilder::array(std::string_view name, FieldArrayView value) noexcept {
    auto candidate = writer_;
    if (!prefix(name, 'A', candidate)) return false;
    (void)candidate.array(value, limits_); return commit(candidate);
}
bool TableBuilder::voidValue(std::string_view name) noexcept {
    auto candidate = writer_;
    return prefix(name, 'V', candidate) && commit(candidate);
}

Result encodeBasicProperties(Writer& writer, const BasicProperties& value, const CodecLimits& limits) noexcept {
    if (!writer.ok()) return writer.result();
    std::size_t size = 0; const auto checked = propertySize(value, limits, size);
    if (!checked) { writer.fail(checked.code, checked.message); return checked; }
    if (size > writer.remaining()) { writer.fail(Code::FrameTooLarge, "basic properties exceed output buffer"); return writer.result(); }
    const Bytes destination(writer.written().data() + writer.position(), size);
    if (propertyOverlap(value, destination)) { writer.fail(Code::InvalidArgument, "basic property input aliases output"); return writer.result(); }
    std::uint16_t flags = 0;
    const bool present[] = {value.contentType.has_value(), value.contentEncoding.has_value(), value.headers.has_value(),
        value.deliveryMode.has_value(), value.priority.has_value(), value.correlationId.has_value(), value.replyTo.has_value(),
        value.expiration.has_value(), value.messageId.has_value(), value.timestamp.has_value(), value.type.has_value(),
        value.userId.has_value(), value.appId.has_value(), value.clusterId.has_value()};
    for (unsigned i = 0; i < 14; ++i) if (present[i]) flags |= static_cast<std::uint16_t>(1u << (15 - i));
    auto candidate = writer;
    (void)candidate.u16(flags);
    if (value.contentType) (void)candidate.shortstr(*value.contentType);
    if (value.contentEncoding) (void)candidate.shortstr(*value.contentEncoding);
    if (value.headers) (void)candidate.table(*value.headers, limits);
    if (value.deliveryMode) (void)candidate.u8(*value.deliveryMode);
    if (value.priority) (void)candidate.u8(*value.priority);
    if (value.correlationId) (void)candidate.shortstr(*value.correlationId);
    if (value.replyTo) (void)candidate.shortstr(*value.replyTo);
    if (value.expiration) (void)candidate.shortstr(*value.expiration);
    if (value.messageId) (void)candidate.shortstr(*value.messageId);
    if (value.timestamp) (void)candidate.u64(*value.timestamp);
    if (value.type) (void)candidate.shortstr(*value.type);
    if (value.userId) (void)candidate.shortstr(*value.userId);
    if (value.appId) (void)candidate.shortstr(*value.appId);
    if (value.clusterId) (void)candidate.shortstr(*value.clusterId);
    if (!candidate.ok()) { writer.fail(candidate.result().code, candidate.result().message); return writer.result(); }
    writer = candidate; return Result::success();
}

Result decodeBasicProperties(Reader& reader, BasicProperties& value, const CodecLimits& limits) noexcept {
    auto candidate = reader; BasicProperties decoded; std::uint16_t flags = 0;
    if (!candidate.u16(flags)) { reader.fail(candidate.result().code, candidate.result().message); return reader.result(); }
    if (flags & 3) { reader.fail(Code::ProtocolError, "reserved or continued Basic property flags"); return reader.result(); }
    auto stringField = [&](unsigned bit, std::optional<std::string_view>& field) {
        if (!(flags & (1u << bit))) return true;
        std::string_view text;
        if (!candidate.shortstr(text)) return false;
        if (text.size() > limits.maxStringBytes) return candidate.fail(Code::ResourceLimit, "basic property exceeds string limit");
        field = text; return true;
    };
    (void)stringField(15, decoded.contentType);
    (void)stringField(14, decoded.contentEncoding);
    if ((flags & (1u << 13)) && candidate.ok()) {
        FieldTableView table; if (candidate.table(table, limits)) decoded.headers = table;
    }
    if ((flags & (1u << 12)) && candidate.ok()) { std::uint8_t byte; if (candidate.u8(byte)) decoded.deliveryMode = byte; }
    if ((flags & (1u << 11)) && candidate.ok()) { std::uint8_t byte; if (candidate.u8(byte)) decoded.priority = byte; }
    (void)stringField(10, decoded.correlationId);
    (void)stringField(9, decoded.replyTo);
    (void)stringField(8, decoded.expiration);
    (void)stringField(7, decoded.messageId);
    if ((flags & (1u << 6)) && candidate.ok()) { std::uint64_t time; if (candidate.u64(time)) decoded.timestamp = time; }
    (void)stringField(5, decoded.type);
    (void)stringField(4, decoded.userId);
    (void)stringField(3, decoded.appId);
    (void)stringField(2, decoded.clusterId);
    if (!candidate.ok()) { reader.fail(candidate.result().code, candidate.result().message); return reader.result(); }
    value = decoded; reader = candidate; return Result::success();
}

Result encodeContentHeader(Writer& writer, const ContentHeader& value, const CodecLimits& limits) noexcept {
    if (!writer.ok()) return writer.result();
    if (value.classId != 60 || value.weight != 0) { writer.fail(Code::InvalidArgument, "only Basic content headers with weight zero are supported"); return writer.result(); }
    std::size_t size = 0; const auto checked = propertySize(value.properties, limits, size);
    if (!checked) { writer.fail(checked.code, checked.message); return checked; }
    if (!addSize(size, 12) || size > writer.remaining()) { writer.fail(Code::FrameTooLarge, "content header exceeds output buffer"); return writer.result(); }
    if (propertyOverlap(value.properties, {writer.written().data() + writer.position(), size})) {
        writer.fail(Code::InvalidArgument, "content property input aliases output"); return writer.result();
    }
    auto candidate = writer;
    (void)candidate.u16(60); (void)candidate.u16(0); (void)candidate.u64(value.bodySize);
    const auto encoded = encodeBasicProperties(candidate, value.properties, limits);
    if (!encoded) { writer.fail(encoded.code, encoded.message); return encoded; }
    writer = candidate; return Result::success();
}
Result decodeContentHeader(Reader& reader, ContentHeader& value, const CodecLimits& limits) noexcept {
    auto candidate = reader; ContentHeader decoded;
    if (!candidate.u16(decoded.classId) || !candidate.u16(decoded.weight) || !candidate.u64(decoded.bodySize)) {
        reader.fail(candidate.result().code, candidate.result().message); return reader.result();
    }
    if (decoded.classId != 60 || decoded.weight != 0) { reader.fail(Code::ProtocolError, "invalid Basic content class or weight"); return reader.result(); }
    const auto status = decodeBasicProperties(candidate, decoded.properties, limits);
    if (!status) { reader.fail(status.code, status.message); return status; }
    const auto finished = candidate.finish();
    if (!finished) { reader.fail(finished.code, finished.message); return finished; }
    value = decoded; reader = candidate; return Result::success();
}

Result encodeFrame(FrameType type, std::uint16_t channel, Bytes payload,
    MutableBytes output, std::size_t& written, std::uint32_t frameMax) noexcept {
    written = 0;
    if (payload.size() > maximum32) return Result::failure(Code::FrameTooLarge, "frame payload exceeds uint32 length");
    const auto status = frameRules(type, channel, static_cast<std::uint32_t>(payload.size()), frameMax);
    if (!status) return status;
    if (output.size() < FrameOverhead || payload.size() > output.size() - FrameOverhead)
        return Result::failure(Code::FrameTooLarge, "frame exceeds output buffer");
    // Handle caller-buffer overlap without allocating a temporary payload.
    if (!payload.empty()) std::memmove(output.data() + FrameHeaderBytes, payload.data(), payload.size());
    Writer writer(output);
    (void)writer.u8(static_cast<std::uint8_t>(type)); (void)writer.u16(channel); (void)writer.u32(static_cast<std::uint32_t>(payload.size()));
    output[FrameHeaderBytes + payload.size()] = FrameEnd;
    written = payload.size() + FrameOverhead;
    return Result::success();
}
Result decodeFrameHeader(Bytes input, FrameHeader& value, std::uint32_t frameMax) noexcept {
    if (input.size() < FrameHeaderBytes) return Result::failure(Code::WouldBlock, "incomplete AMQP frame header");
    Reader reader(input.first(FrameHeaderBytes)); FrameHeader decoded; std::uint8_t type = 0;
    (void)reader.u8(type); (void)reader.u16(decoded.channel); (void)reader.u32(decoded.payloadSize);
    decoded.type = static_cast<FrameType>(type);
    const auto status = frameRules(decoded.type, decoded.channel, decoded.payloadSize, frameMax);
    if (!status) return status;
    value = decoded; return Result::success();
}
Result decodeFrame(Bytes input, FrameView& value, std::size_t& consumed, std::uint32_t frameMax) noexcept {
    consumed = 0; FrameHeader header;
    const auto status = decodeFrameHeader(input, header, frameMax);
    if (!status) return status;
    if (input.size() < FrameOverhead || header.payloadSize > input.size() - FrameOverhead)
        return Result::failure(Code::WouldBlock, "incomplete AMQP frame payload");
    const auto size = static_cast<std::size_t>(header.payloadSize) + FrameOverhead;
    if (input[size - 1] != FrameEnd) return protocol("invalid AMQP frame terminator");
    value = {header, input.subspan(FrameHeaderBytes, header.payloadSize)};
    consumed = size; return Result::success();
}
} // namespace amqp
