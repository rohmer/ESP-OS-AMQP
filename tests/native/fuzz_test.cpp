#include "amqp/Codec.h"

#include <array>
#include <cstdio>
#include <cstdlib>
#include <cstring>

namespace {
std::uint32_t state = 0xA10F091u;
std::uint32_t next() { state ^= state << 13; state ^= state >> 17; state ^= state << 5; return state; }
unsigned cases = 0;
void require(bool value) { if (!value) { std::fprintf(stderr, "AMQP_FUZZ_FAIL case=%u\n", cases); std::abort(); } }
void exercise(amqp::Bytes data) {
    ++cases;
    amqp::CodecLimits limits; limits.maxDepth = 8; limits.maxValues = 64; limits.maxTableBytes = 256; limits.maxStringBytes = 256;
    (void)amqp::validateFieldTable({data}, limits);
    (void)amqp::validateFieldArray({data}, limits);
    amqp::Reader properties(data); amqp::BasicProperties decoded; decoded.appId = "sentinel";
    const auto status = amqp::decodeBasicProperties(properties, decoded, limits);
    if (!status) require(properties.position() == 0 && decoded.appId == "sentinel");
    else require(properties.position() <= data.size());
    amqp::Reader header(data); amqp::ContentHeader content;
    const auto headerStatus = amqp::decodeContentHeader(header, content, limits);
    if (!headerStatus) require(header.position() == 0);
    amqp::FrameView frame; frame.header.channel = 0xBEEF;
    std::size_t consumed = 123;
    const auto frameStatus = amqp::decodeFrame(data, frame, consumed, 4096);
    if (!frameStatus) require(consumed == 0 && frame.header.channel == 0xBEEF);
    else require(consumed <= data.size());
    (void)amqp::validUtf8(amqp::text(data));
}
}
int main() {
    std::array<std::uint8_t, 256> buffer{};
    for (unsigned iteration = 0; iteration < 150000; ++iteration) {
        const auto length = next() % buffer.size();
        for (std::size_t i = 0; i < length; ++i) buffer[i] = static_cast<std::uint8_t>(next());
        const auto original = buffer;
        exercise(amqp::Bytes(buffer).first(length));
        require(buffer == original);
    }
    std::array<std::uint8_t, 256> tableBuffer{}, encoded{};
    amqp::TableBuilder table(tableBuffer);
    require(table.boolean("flag", true)); require(table.utf8("text", "hello")); require(table.signed64("integer", -123456));
    const auto originalTable = tableBuffer;
    for (std::size_t index = 0; index < table.view().data.size(); ++index) {
        for (unsigned value = 0; value < 256; ++value) {
            tableBuffer = originalTable; tableBuffer[index] = static_cast<std::uint8_t>(value);
            exercise(amqp::Bytes(tableBuffer).first(table.view().data.size()));
        }
    }
    tableBuffer = originalTable;
    amqp::BasicProperties properties; properties.contentType = "application/octet-stream"; properties.headers = table.view();
    properties.deliveryMode = std::uint8_t{2}; properties.messageId = "id"; properties.timestamp = 123;
    amqp::Writer writer(encoded); require(amqp::encodeContentHeader(writer, {60, 0, 5, properties}).ok());
    const auto original = encoded;
    for (std::size_t index = 0; index < writer.size(); ++index) {
        for (unsigned value = 0; value < 256; ++value) {
            encoded = original; encoded[index] = static_cast<std::uint8_t>(value);
            exercise(amqp::Bytes(encoded).first(writer.size()));
        }
    }
    for (std::size_t length = 0; length < writer.size(); ++length) exercise(amqp::Bytes(original).first(length));
    std::printf("AMQP_CODEC_FUZZ_OK cases=%u seed=0xA10F091\n", cases);
}
