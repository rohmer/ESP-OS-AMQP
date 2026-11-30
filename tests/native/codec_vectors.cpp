#include "amqp/Codec.h"
#include <array>
#include <cstdio>
#include <cstdlib>

using namespace amqp;
namespace {
void require(bool result) { if (!result) std::abort(); }
void emit(const char* name, Bytes data) {
    std::printf("%s ", name);
    for (auto byte : data) std::printf("%02x", static_cast<unsigned>(byte));
    std::putchar('\n');
}
}
int main() {
    std::array<std::uint8_t, 4096> output{}, tableStorage{}, nestedStorage{}, arrayStorage{}, payloadStorage{};
    TableBuilder headers(tableStorage);
    require(headers.utf8("source", "sensor")); require(headers.signed32("counter", -7)); require(headers.boolean("enabled", true));
    BasicProperties properties;
    properties.contentType = "text/plain"; properties.contentEncoding = "utf-8"; properties.headers = headers.view();
    properties.deliveryMode = std::uint8_t{2}; properties.priority = std::uint8_t{9};
    properties.correlationId = "correlation"; properties.replyTo = "reply"; properties.expiration = "5000";
    properties.messageId = "message"; properties.timestamp = 1700000000ull; properties.type = "type";
    properties.userId = "user"; properties.appId = "app"; properties.clusterId = "";
    Writer propertyWriter(output); require(bool(encodeBasicProperties(propertyWriter, properties))); emit("PROPERTIES", propertyWriter.written());
    Writer header(payloadStorage); require(bool(encodeContentHeader(header, {60, 0, 5, properties}))); emit("CONTENT_HEADER", header.written());
    std::size_t size = 0;
    require(bool(encodeFrame(FrameType::Header, 1, header.written(), output, size))); emit("HEADER_FRAME", Bytes(output).first(size));
    Writer method(payloadStorage); require(method.u16(60)); require(method.u16(80)); require(method.u64(0x0102030405060708ull)); require(method.bit(true));
    require(bool(encodeFrame(FrameType::Method, 1, method.written(), output, size))); emit("METHOD_FRAME", Bytes(output).first(size));
    const std::uint8_t body[] = {0, 0xFF, 0xCE, 1, 2};
    require(bool(encodeFrame(FrameType::Body, 1, body, output, size))); emit("BODY_FRAME", Bytes(output).first(size));
    require(bool(encodeFrame(FrameType::Heartbeat, 0, {}, output, size))); emit("HEARTBEAT", Bytes(output).first(size));

    TableBuilder nested(nestedStorage); require(nested.boolean("ready", true));
    Writer array(arrayStorage); require(array.u8('V')); require(array.u8('I')); require(array.u32(0xFFFFFFFD)); require(array.u8('S')); require(array.longstr("item"));
    TableBuilder full(tableStorage);
    require(full.boolean("bool", true)); require(full.signed8("i8", -128)); require(full.unsigned8("u8", 255));
    require(full.signed16("i16", -32768)); require(full.unsigned16("u16", 65535));
    require(full.signed32("i32", -2147483647 - 1)); require(full.unsigned32("u32", 0xFFFFFFFFu));
    require(full.signed64("i64", -0x0102030405060708ll)); require(full.float32("float", 1.25f)); require(full.float64("double", -2.5));
    require(full.decimal("decimal", 2, -123)); require(full.utf8("text", "hello"));
    const std::uint8_t binary[] = {0, 0xFF}; require(full.binary("binary", binary)); require(full.timestamp("timestamp", 1700000000));
    require(full.table("nested", nested.view())); require(full.array("array", {array.written()})); require(full.voidValue("nothing"));
    Writer encoded(output); require(encoded.table(full.view())); emit("TABLE", encoded.written());
}
