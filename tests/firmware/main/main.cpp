#include <amqp/Client.h>
#include <amqp/Codec.h>
#include <amqp/EspTransport.h>
#include <amqp/SocketTransport.h>
#include "../../fixtures/WirePeer.h"
#include <algorithm>
#include <array>
#include <cstdio>
#include <cstdlib>
#include <limits>
#include <utility>
#include "esp_heap_caps.h"
#include "freertos/FreeRTOS.h"
#include "freertos/task.h"

namespace {
unsigned checks = 0;
void check(bool condition, unsigned line) {
    ++checks;
    if (!condition) {
        std::printf("AMQP_FIRMWARE_FAILED line=%u checks=%u\n", line, checks);
        std::fflush(stdout);
        std::abort();
    }
}
#define CHECK(value) check(static_cast<bool>(value), __LINE__)

void codecContracts() {
    std::array<std::uint8_t, 512> tableStorage{}, output{};
    amqp::TableBuilder table(tableStorage);
    CHECK(table.signed8("byte", -128));
    CHECK(table.unsigned8("unsigned", 255));
    CHECK(table.signed16("short", -32768));
    CHECK(table.signed64("long", -0x0102030405060708LL));
    CHECK(table.float32("float", 1.25f));
    CHECK(table.float64("double", -2.5));
    CHECK(table.decimal("decimal", 2, -123));
    CHECK(table.utf8("text", "\xCE\xB3\xCE\xB5\xCE\xB9\xCE\xAC"));
    CHECK(amqp::validateFieldTable(table.view()));
    amqp::FieldValueView field;
    bool found = false;
    CHECK(amqp::findField(table.view(), "long", field, found));
    std::int64_t integer = 0;
    CHECK(found && field.signedInteger(integer));
    CHECK(integer == -0x0102030405060708LL);
    amqp::BasicProperties properties;
    properties.contentType = "application/octet-stream";
    properties.headers = table.view();
    properties.deliveryMode = std::uint8_t{2};
    properties.priority = std::uint8_t{9};
    properties.correlationId = "ESP32";
    properties.timestamp = 1700000000;
    properties.clusterId = "";
    amqp::Writer writer(output);
    CHECK(amqp::encodeContentHeader(writer, {60, 0, 8, properties}));
    for (std::size_t available = 0; available < writer.size(); ++available) {
        amqp::Reader reader(writer.written().first(available));
        amqp::ContentHeader decoded;
        decoded.bodySize = 999;
        CHECK(!amqp::decodeContentHeader(reader, decoded));
        CHECK(reader.position() == 0 && decoded.bodySize == 999);
    }
    amqp::Reader reader(writer.written());
    amqp::ContentHeader decoded;
    CHECK(amqp::decodeContentHeader(reader, decoded));
    CHECK(decoded.bodySize == 8 && decoded.properties.contentType == properties.contentType);
    CHECK(decoded.properties.headers->data.size() == table.view().data.size());
    CHECK(decoded.properties.timestamp == properties.timestamp && decoded.properties.clusterId == "");
    CHECK(!amqp::validUtf8("\xED\xA0\x80"));
    std::printf("AMQP_CODEC_SDK_OK checks=%u\n", checks);
}

void clientContracts() {
    const wire::Data payload{0, 1, 2, 128, 255, 0, 13, 37};
    for (const auto chunk : {std::size_t{1}, std::size_t{7}, std::size_t{4096}}) {
        wire::Peer peer;
        peer.readChunk = chunk;
        peer.writeChunk = chunk;
        amqp::Client client;
        CHECK(client.connect(peer, {}, wire::config()));
        CHECK(client.connected() && client.frameMax() == 4096 && client.heartbeatSeconds() == 0);
        peer.append(wire::delivery(payload));
        peer.append(wire::queueOk());
        amqp::QueueInfo queue;
        CHECK(client.queueDeclare("queue", queue));
        CHECK(queue.name.view() == "queue" && queue.messageCount == 3);
        amqp::Event event;
        CHECK(client.poll(event, 0));
        CHECK(event.type == amqp::EventType::Delivery && event.message.deliveryTag == 1);
        CHECK(std::equal(payload.begin(), payload.end(), event.message.body().begin(), event.message.body().end()));
        CHECK(event.message.properties().contentType == "application/octet-stream");
        CHECK(event.message.properties().correlationId == "id-123");
        amqp::Message moved(std::move(event.message));
        CHECK(event.message.body().empty() && !event.message.properties().contentType);
        peer.append(wire::get({}));
        amqp::Message empty;
        CHECK(client.get("queue", empty));
        CHECK(empty.body().empty());
        CHECK(moved.body().size() == payload.size() && moved.properties().correlationId == "id-123");
        CHECK(client.ack(moved.deliveryTag));
        CHECK(client.nack(10, true, false));
        CHECK(client.reject(11, false));
        peer.append(wire::method(0, 10, 51));
        CHECK(client.close());
        CHECK(!client.connected() && peer.closed);
        CHECK(moved.properties().correlationId == "id-123");
    }
    {
        wire::Peer peer;
        amqp::Client client;
        CHECK(client.connect(peer, {}, wire::config()));
        const auto start = peer.incoming.size();
        const auto delivery = wire::delivery(payload);
        peer.append(delivery);
        amqp::Event event;
        for (std::size_t available = 1; available <= delivery.size(); ++available) {
            peer.readGate = start + available;
            const auto result = client.poll(event, 0);
            if (available < delivery.size()) CHECK(result.code == amqp::Code::Timeout && client.connected());
            else CHECK(result && event.message.body().size() == payload.size());
        }
        CHECK(event.message.properties().correlationId == "id-123");
    }
    {
        wire::Peer peer;
        peer.secure = false;
        amqp::Client client;
        CHECK(client.connect(peer, {}, wire::config()).code == amqp::Code::InsecureTransport);
        CHECK(peer.written.empty());
    }
    {
        wire::Peer peer;
        auto config = wire::config();
        config.maxMessageBytes = 3;
        amqp::Client client;
        CHECK(client.connect(peer, {}, config));
        peer.append(wire::delivery(payload));
        amqp::Event event;
        CHECK(client.poll(event, 0).code == amqp::Code::MessageTooLarge);
        CHECK(!client.connected() && peer.closed);
    }
    {
        wire::Peer peer;
        auto config = wire::config();
        config.framePlacement = grasp::Placement::RequireExternal;
        amqp::Client client;
        CHECK(client.connect(peer, {}, config).code == amqp::Code::NoMemory);
        CHECK(!client.connected() && peer.closed);
    }
    std::printf("AMQP_CLIENT_SDK_OK checks=%u\n", checks);
}

void portContracts() {
    amqp::EspTransport transport;
    amqp::EspOptions options;
    options.host = "localhost";
    // No trust source must fail before DNS, SDK network initialization or I/O.
    CHECK(transport.connect(options).code == amqp::Code::InvalidArgument);
    CHECK(!transport.connected() && !transport.isSecure());
    options.useGlobalCaStore = options.useCertificateBundle = true;
    CHECK(transport.connect(options).code == amqp::Code::InvalidArgument);
    options.useGlobalCaStore = false;
    CHECK(transport.connect(options).code == amqp::Code::Unsupported);
    std::array<std::uint8_t, 1> output{};
    CHECK(transport.read(output, 0).code == amqp::IoCode::Closed);
    CHECK(transport.write(output, 0).code == amqp::IoCode::Closed);
    amqp::EspTransport moved(std::move(transport));
    CHECK(!moved.connected());
    amqp::SocketTransport desktop;
    CHECK(desktop.connect({}).code == amqp::Code::Unsupported);
    std::printf("AMQP_PORT_GUARDS_OK checks=%u\n", checks);
}
}

extern "C" void app_main() {
    codecContracts();
    clientContracts();
    portContracts();
    const auto baseline = heap_caps_get_free_size(MALLOC_CAP_INTERNAL | MALLOC_CAP_8BIT);
    for (unsigned cycle = 0; cycle < 20; ++cycle) {
        {
            wire::Peer peer;
            amqp::Client client;
            CHECK(client.connect(peer, {}, wire::config()));
            peer.append(wire::get(wire::Data{0, 255, 0, 42}));
            amqp::Message message;
            CHECK(client.get("queue", message));
            CHECK(message.body().size() == 4 && message.properties().correlationId == "id-123");
        }
        CHECK(heap_caps_check_integrity_all(true));
    }
    const auto finalHeap = heap_caps_get_free_size(MALLOC_CAP_INTERNAL | MALLOC_CAP_8BIT);
    CHECK(finalHeap >= baseline);
    std::printf("AMQP_FIRMWARE_DONE checks=%u heap_before=%u heap_after=%u stack_free=%u\n", checks,
        static_cast<unsigned>(baseline), static_cast<unsigned>(finalHeap),
        static_cast<unsigned>(uxTaskGetStackHighWaterMark(nullptr)));
    std::fflush(stdout);
}
