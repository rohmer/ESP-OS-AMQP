#include "amqp/Codec.h"

#include <array>
#include <bit>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <limits>

namespace {
unsigned checks = 0;
#define CHECK(expression) do { ++checks; if (!(expression)) { std::fprintf(stderr, "AMQP_CODEC_FAIL line=%u: %s\n", __LINE__, #expression); std::abort(); } } while (false)
using namespace amqp;

void integers_and_bits() {
    std::array<std::uint8_t, 128> storage{};
    Writer writer(storage);
    CHECK(writer.u8(0x81)); CHECK(writer.u16(0x1234)); CHECK(writer.u32(0xAABBCCDD));
    CHECK(writer.u64(0x0102030405060708ull));
    constexpr std::uint8_t expected[] = {0x81, 0x12, 0x34, 0xAA, 0xBB, 0xCC, 0xDD, 1, 2, 3, 4, 5, 6, 7, 8};
    CHECK(writer.size() == sizeof(expected));
    CHECK(std::memcmp(storage.data(), expected, sizeof(expected)) == 0);
    for (unsigned i = 0; i < 19; ++i) CHECK(writer.bit(i % 3 == 0));
    CHECK(storage[15] == 0x49 && storage[16] == 0x92 && storage[17] == 0x04);
    CHECK(writer.u16(0x9876));
    Reader reader(writer.written());
    std::uint8_t octet; std::uint16_t shortValue; std::uint32_t longValue; std::uint64_t longLong;
    CHECK(reader.u8(octet) && octet == 0x81);
    CHECK(reader.u16(shortValue) && shortValue == 0x1234);
    CHECK(reader.u32(longValue) && longValue == 0xAABBCCDD);
    CHECK(reader.u64(longLong) && longLong == 0x0102030405060708ull);
    for (unsigned i = 0; i < 19; ++i) { bool value; CHECK(reader.bit(value)); CHECK(value == (i % 3 == 0)); }
    CHECK(reader.u16(shortValue) && shortValue == 0x9876);
    CHECK(reader.finish());
    for (std::size_t capacity = 0; capacity < 8; ++capacity) {
        std::array<std::uint8_t, 16> guard; guard.fill(0xA5);
        Writer small(MutableBytes(guard).subspan(4, capacity));
        CHECK(!small.u64(1) && small.size() == 0);
        for (const auto byte : guard) CHECK(byte == 0xA5);
        Reader truncated(Bytes(storage).first(capacity));
        auto sentinel = std::uint64_t{99};
        CHECK(!truncated.u64(sentinel)); CHECK(sentinel == 99 && truncated.position() == 0);
    }
}

void strings() {
    std::array<std::uint8_t, 1024> storage{};
    Writer writer(storage);
    const std::string_view greek = "\xCE\xB1\xCE\xB2";
    CHECK(validUtf8(greek)); CHECK(writer.shortstr(greek)); CHECK(writer.shortstr(""));
    const std::uint8_t binary[] = {0, 0xFF, 0x80, 0xCE};
    CHECK(writer.longstr(Bytes(binary)));
    Reader reader(writer.written()); std::string_view textValue; Bytes binaryValue;
    CHECK(reader.shortstr(textValue) && textValue == greek);
    CHECK(reader.shortstr(textValue) && textValue.empty());
    CHECK(reader.longstr(binaryValue) && binaryValue.size() == sizeof(binary));
    CHECK(std::memcmp(binaryValue.data(), binary, sizeof(binary)) == 0);
    CHECK(reader.finish());
    const std::string_view bad[] = {std::string_view("a\0b", 3), "\xC0\x80", "\xED\xA0\x80", "\xF4\x90\x80\x80", "\x80", "\xE2\x82"};
    for (auto value : bad) { Writer invalid(storage); CHECK(!validUtf8(value)); CHECK(!invalid.shortstr(value)); CHECK(invalid.size() == 0); }
    CHECK(validUtf8(std::string_view("a\0b", 3), false));
    CHECK(validUtf8("\xF0\x9F\x98\x80"));
    std::array<char, 256> maximum; maximum.fill('x');
    Writer accepted(storage); CHECK(accepted.shortstr({maximum.data(), 255}));
    Writer rejected(storage); CHECK(!rejected.shortstr({maximum.data(), 256}));
    for (std::size_t length = 0; length < 9; ++length) {
        Writer complete(storage); CHECK(complete.longstr("test"));
        Reader shortReader(complete.written().first(length < 8 ? length : 8));
        Bytes decoded;
        CHECK(shortReader.longstr(decoded) == (length >= 8));
        if (length < 8) CHECK(shortReader.position() == 0);
    }
}

void tables() {
    std::array<std::uint8_t, 4096> storage{}, nestedStorage{}, arrayStorage{};
    TableBuilder nested(nestedStorage); CHECK(nested.boolean("ready", true));
    Writer array(arrayStorage); CHECK(array.u8('V')); CHECK(array.u8('I')); CHECK(array.u32(0xFFFFFFFD)); CHECK(array.u8('S')); CHECK(array.longstr("item"));
    TableBuilder table(storage);
    CHECK(table.boolean("bool", true));
    CHECK(table.signed8("i8", -128)); CHECK(table.unsigned8("u8", 255));
    CHECK(table.signed16("i16", -32768)); CHECK(table.unsigned16("u16", 65535));
    CHECK(table.signed32("i32", std::numeric_limits<std::int32_t>::min()));
    CHECK(table.unsigned32("u32", std::numeric_limits<std::uint32_t>::max()));
    CHECK(table.signed64("i64", std::numeric_limits<std::int64_t>::min()));
    CHECK(table.float32("float", 1.25f)); CHECK(table.float64("double", -2.5));
    CHECK(table.decimal("decimal", 2, -123)); CHECK(table.utf8("text", "hello"));
    const std::uint8_t data[] = {0, 0xFF}; CHECK(table.binary("binary", data));
    CHECK(table.timestamp("timestamp", 0x0102030405060708ull));
    CHECK(table.table("nested", nested.view())); CHECK(table.array("array", {array.written()})); CHECK(table.voidValue("nothing"));
    CHECK(table.result()); CHECK(validateFieldTable(table.view()));
    FieldValueView value; bool found = false; std::int64_t signedValue; std::uint64_t unsignedValue; bool boolean;
    CHECK(findField(table.view(), "bool", value, found) && found && value.boolean(boolean) && boolean);
    CHECK(findField(table.view(), "i8", value, found) && found && value.signedInteger(signedValue) && signedValue == -128);
    CHECK(findField(table.view(), "i16", value, found) && found && value.signedInteger(signedValue) && signedValue == -32768);
    CHECK(findField(table.view(), "i32", value, found) && found && value.signedInteger(signedValue) && signedValue == std::numeric_limits<std::int32_t>::min());
    CHECK(findField(table.view(), "i64", value, found) && found && value.signedInteger(signedValue) && signedValue == std::numeric_limits<std::int64_t>::min());
    CHECK(findField(table.view(), "u32", value, found) && found && value.unsignedInteger(unsignedValue) && unsignedValue == 0xFFFFFFFFu);
    CHECK(findField(table.view(), "timestamp", value, found) && found && value.unsignedInteger(unsignedValue) && unsignedValue == 0x0102030405060708ull);
    CHECK(findField(table.view(), "nested", value, found) && found);
    FieldTableView decodedNested; CHECK(value.table(decodedNested)); CHECK(validateFieldTable(decodedNested));
    CHECK(findField(table.view(), "array", value, found) && found);
    FieldArrayView decodedArray; CHECK(value.array(decodedArray)); CHECK(validateFieldArray(decodedArray));
    CHECK(findField(table.view(), "absent", value, found) && !found);
    TableReader iterator(table.view()); FieldView entry; unsigned count = 0;
    while (iterator.next(entry)) ++count;
    CHECK(iterator.result() && count == 17);
    CodecLimits constrained; constrained.maxValues = 2;
    CHECK(validateFieldTable(table.view(), constrained).code == Code::ResourceLimit);
    constrained = {}; constrained.maxDepth = 1;
    CHECK(validateFieldTable(table.view(), constrained).code == Code::ResourceLimit);
    constrained = {}; constrained.maxDepth = MaximumFieldDepth + 1;
    CHECK(validateFieldTable({}, constrained).code == Code::InvalidArgument);
    constrained = {}; constrained.maxTableBytes = table.view().data.size() - 1;
    CHECK(!validateFieldTable(table.view(), constrained));
    // Every nested container is checked even when the requested field occurs first.
    std::array<std::uint8_t, 64> malformed{}; Writer bad(malformed);
    CHECK(bad.shortstr("ok")); CHECK(bad.u8('t')); CHECK(bad.u8(1)); CHECK(bad.shortstr("bad")); CHECK(bad.u8('?'));
    CHECK(!findField({bad.written()}, "ok", value, found));
    // RabbitMQ accepts both signed-64 tags; U is a compatible signed-16 alias.
    constexpr std::uint8_t aliases[] = {1, 'x', 'U', 0xFF, 0xFE, 1, 'y', 'L', 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFD};
    CHECK(validateFieldTable({aliases}));
    CHECK(findField({aliases}, "x", value, found) && value.signedInteger(signedValue) && signedValue == -2);
    CHECK(findField({aliases}, "y", value, found) && value.signedInteger(signedValue) && signedValue == -3);
    // Independent wire-width matrix from the field-table type definitions.
    struct Width { char tag; unsigned width; };
    constexpr Width known[] = {{'t',1},{'b',1},{'B',1},{'s',2},{'U',2},{'u',2},
        {'I',4},{'i',4},{'f',4},{'l',8},{'L',8},{'d',8},{'T',8},{'D',5},
        {'S',4},{'x',4},{'F',4},{'A',4},{'V',0}};
    for (unsigned tag = 0; tag < 256; ++tag) {
        const Width* match = nullptr;
        for (const auto& width : known) if (static_cast<unsigned char>(width.tag) == tag) match = &width;
        std::array<std::uint8_t, 16> encoded{}; encoded[0] = 1; encoded[1] = 'k'; encoded[2] = static_cast<std::uint8_t>(tag);
        const auto size = 3 + (match ? match->width : 0);
        const auto status = validateFieldTable({Bytes(encoded).first(size)});
        CHECK(bool(status) == (match != nullptr));
        if (!match) CHECK(status.code == Code::Unsupported);
        else for (std::size_t prefix = 1; prefix < size; ++prefix) CHECK(!validateFieldTable({Bytes(encoded).first(prefix)}));
    }
    std::array<std::uint8_t, 1024> levels[2]{};
    FieldTableView previous{};
    CodecLimits deep; deep.maxDepth = MaximumFieldDepth;
    for (std::size_t depth = 1; depth <= MaximumFieldDepth; ++depth) {
        TableBuilder level(levels[depth % 2], deep);
        if (depth == 1) CHECK(level.voidValue("end"));
        else CHECK(level.table("next", previous));
        previous = level.view(); CHECK(validateFieldTable(previous, deep));
    }
    TableBuilder tooDeep(levels[1], deep);
    CHECK(!tooDeep.table("next", previous)); CHECK(tooDeep.view().data.empty());
}

void properties() {
    std::array<std::uint8_t, 512> tableStorage{}, output{};
    TableBuilder headers(tableStorage); CHECK(headers.utf8("source", "sensor"));
    BasicProperties properties;
    properties.contentType = "text/plain"; properties.contentEncoding = "utf-8"; properties.headers = headers.view();
    properties.deliveryMode = std::uint8_t{2}; properties.priority = std::uint8_t{9}; properties.correlationId = "correlation";
    properties.replyTo = "reply"; properties.expiration = "5000"; properties.messageId = "message";
    properties.timestamp = 0x0102030405060708ull; properties.type = "type"; properties.userId = "user";
    properties.appId = "app"; properties.clusterId = "";
    Writer writer(output); CHECK(encodeBasicProperties(writer, properties));
    CHECK(output[0] == 0xFF && output[1] == 0xFC);
    Reader reader(writer.written()); BasicProperties decoded;
    CHECK(decodeBasicProperties(reader, decoded)); CHECK(reader.finish());
    CHECK(decoded.contentType == properties.contentType && decoded.clusterId.has_value() && decoded.clusterId->empty());
    CHECK(decoded.deliveryMode == 2 && decoded.timestamp == properties.timestamp && decoded.messageId == "message");
    for (std::size_t capacity = 0; capacity < writer.size(); ++capacity) {
        std::array<std::uint8_t, 600> guarded; guarded.fill(0xA5);
        Writer small(MutableBytes(guarded).subspan(4, capacity));
        CHECK(!encodeBasicProperties(small, properties)); CHECK(small.size() == 0);
        for (const auto byte : guarded) CHECK(byte == 0xA5);
        Reader truncated(writer.written().first(capacity)); BasicProperties sentinel; sentinel.appId = "sentinel";
        CHECK(!decodeBasicProperties(truncated, sentinel)); CHECK(truncated.position() == 0 && sentinel.appId == "sentinel");
    }
    for (std::uint16_t invalid : {std::uint16_t{1}, std::uint16_t{2}, std::uint16_t{3}}) {
        const std::uint8_t flags[] = {0, static_cast<std::uint8_t>(invalid)};
        Reader rejected(flags); CHECK(!decodeBasicProperties(rejected, decoded)); CHECK(rejected.position() == 0);
    }
    Writer header(output); ContentHeader content; content.bodySize = 0x0102030405060708ull; content.properties = properties;
    CHECK(encodeContentHeader(header, content));
    Reader encoded(header.written()); ContentHeader rebuilt;
    CHECK(decodeContentHeader(encoded, rebuilt)); CHECK(rebuilt.bodySize == content.bodySize && rebuilt.properties.appId == "app");
    auto extra = header.written().size(); output[extra] = 0;
    Reader trailing(Bytes(output).first(extra + 1)); CHECK(!decodeContentHeader(trailing, rebuilt));
}

void frames() {
    std::array<std::uint8_t, 8192> buffer{};
    const std::uint8_t method[] = {0, 10, 0, 11}; std::size_t written = 99;
    CHECK(encodeFrame(FrameType::Method, 0, method, buffer, written, 4096));
    constexpr std::uint8_t expected[] = {1, 0, 0, 0, 0, 0, 4, 0, 10, 0, 11, 0xCE};
    CHECK(written == sizeof(expected) && std::memcmp(buffer.data(), expected, sizeof(expected)) == 0);
    for (std::size_t count = 0; count < written; ++count) {
        FrameView decoded; std::size_t consumed = 42;
        CHECK(decodeFrame(Bytes(buffer).first(count), decoded, consumed, 4096).code == Code::WouldBlock);
        CHECK(consumed == 0);
    }
    FrameView decoded; std::size_t consumed;
    CHECK(decodeFrame(Bytes(buffer).first(written), decoded, consumed, 4096));
    CHECK(consumed == written && decoded.header.type == FrameType::Method && decoded.payload.size() == 4);
    buffer[written - 1] = 0; CHECK(!decodeFrame(Bytes(buffer).first(written), decoded, consumed, 4096));
    CHECK(encodeFrame(FrameType::Heartbeat, 0, {}, buffer, written, 4096)); CHECK(written == 8);
    CHECK(!encodeFrame(FrameType::Heartbeat, 1, {}, buffer, written));
    CHECK(!encodeFrame(FrameType::Body, 0, method, buffer, written));
    CHECK(!encodeFrame(FrameType::Method, 0, method, buffer, written, 1024));
    std::array<std::uint8_t, 4089> body{};
    CHECK(encodeFrame(FrameType::Body, 1, Bytes(body).first(4088), buffer, written, 4096)); CHECK(written == 4096);
    CHECK(encodeFrame(FrameType::Body, 1, body, buffer, written, 4096).code == Code::FrameTooLarge);
    // Move an existing body inside its own buffer before writing frame header.
    for (std::size_t i = 0; i < 32; ++i) buffer[i] = static_cast<std::uint8_t>(i);
    CHECK(encodeFrame(FrameType::Body, 1, Bytes(buffer).first(32), buffer, written));
    for (std::size_t i = 0; i < 32; ++i) CHECK(buffer[i + 7] == i);
}
} // namespace

int main() {
    integers_and_bits(); strings(); tables(); properties(); frames();
    std::printf("AMQP_CODEC_OK checks=%u\n", checks);
}
