#include "../fixtures/WirePeer.h"
#include "ClientTest.h"
#include <array>
#include <chrono>
#include <thread>

namespace {
using Clock = std::chrono::steady_clock;
std::uint16_t u16(const wire::Data &data, std::size_t offset) {
    CHECK(offset + 2 <= data.size());
    return static_cast<std::uint16_t>((static_cast<unsigned>(data[offset]) << 8) | data[offset + 1]);
}
std::uint32_t u32(const wire::Data &data, std::size_t offset) {
    CHECK(offset + 4 <= data.size());
    std::uint32_t value = 0;
    for (unsigned i = 0; i < 4; ++i)
        value = (value << 8) | data[offset + i];
    return value;
}
unsigned heartbeats(const wire::Data &data) {
    CHECK(data.size() >= 8);
    std::size_t offset = 8;
    unsigned count = 0;
    while (offset < data.size()) {
        const auto size = u32(data, offset + 3);
        CHECK(offset + size + 8 <= data.size());
        if (data[offset] == 8) {
            CHECK(size == 0 && u16(data, offset + 1) == 0);
            ++count;
        }
        offset += size + 8;
    }
    return count;
}
wire::Data returned(const wire::Data &body) {
    wire::Data args;
    wire::u16(args, 312);
    wire::shortstr(args, "NO_ROUTE");
    wire::shortstr(args, "absent");
    wire::shortstr(args, "route");
    auto out = wire::method(1, 60, 50, args);
    wire::add(out, wire::header(body.size()));
    if (!body.empty())
        wire::add(out, wire::frame(3, 1, body));
    return out;
}
class TimedPeer final : public amqp::Transport {
  public:
    wire::Peer peer{wire::handshake(4096, 1)};
    bool armed{false}, pulseSent{false}, replySent{false}, allowReply{true}, writeTimeout{false};
    Clock::time_point start{};
    void arm(bool reply = true) {
        armed = true;
        allowReply = reply;
        start = Clock::now();
    }
    long elapsed() const {
        return static_cast<long>(
            std::chrono::duration_cast<std::chrono::milliseconds>(Clock::now() - start).count());
    }
    void release() {
        if (!armed || !allowReply)
            return;
        if (!pulseSent && elapsed() >= 600) {
            peer.append(wire::frame(8, 0, {}));
            pulseSent = true;
        }
        if (!replySent && elapsed() >= 1100) {
            peer.append(wire::queueOk("delayed"));
            replySent = true;
        }
    }
    amqp::IoResult read(amqp::MutableBytes output, std::uint32_t timeout) noexcept override {
        release();
        auto result = peer.read(output, 0);
        if (result.code != amqp::IoCode::Timeout || !timeout)
            return result;
        auto delay = static_cast<long>(timeout);
        if (armed && allowReply) {
            const auto next = !pulseSent ? 600L : 1100L;
            delay = std::min(delay, std::max(0L, next - elapsed()));
        }
        if (delay)
            std::this_thread::sleep_for(std::chrono::milliseconds(delay));
        release();
        return peer.read(output, 0);
    }
    amqp::IoResult write(amqp::Bytes input, std::uint32_t timeout) noexcept override {
        if (writeTimeout)
            return {amqp::IoCode::Timeout, 0};
        return peer.write(input, timeout);
    }
    void close() noexcept override { peer.close(); }
    bool isSecure() const noexcept override { return peer.isSecure(); }
};
void preflightAndFragments() {
    wire::Peer peer;
    amqp::Client client;
    CHECK(client.connect(peer, {}, wire::config()));
    const auto baseline = peer.written.size();
    amqp::PublishOptions bad;
    bad.properties.contentType = std::string_view("bad\0type", 8);
    CHECK(!client.publish("exchange", "route", {}, bad));
    CHECK(client.connected());
    CHECK(peer.written.size() == baseline);
    std::array<std::uint8_t, 6000> storage{};
    amqp::TableBuilder table(storage);
    const std::string huge(5000, 'h');
    CHECK(table.utf8("large", huge));
    bad = {};
    bad.properties.headers = table.view();
    CHECK(!client.publish("exchange", "route", {}, bad));
    CHECK(client.connected());
    CHECK(peer.written.size() == baseline);
    wire::Data body(10000);
    for (std::size_t i = 0; i < body.size(); ++i)
        body[i] = static_cast<std::uint8_t>(i);
    amqp::PublishOptions options;
    auto &p = options.properties;
    p.contentType = "binary";
    p.contentEncoding = "identity";
    p.headers = amqp::FieldTableView{};
    p.deliveryMode = std::uint8_t{2};
    p.priority = std::uint8_t{9};
    p.correlationId = "correlation";
    p.replyTo = "reply";
    p.expiration = "1000";
    p.messageId = "id";
    p.timestamp = 0x0102030405060708ULL;
    p.type = "kind";
    p.userId = "user";
    p.appId = "app";
    p.clusterId = "cluster";
    CHECK(client.publish("exchange", "route", body, options));
    std::size_t offset = baseline, received = 0;
    unsigned methods = 0, headers = 0, bodies = 0;
    while (offset < peer.written.size()) {
        const auto size = u32(peer.written, offset + 3);
        CHECK(size + 8 <= 4096);
        CHECK(u16(peer.written, offset + 1) == 1);
        const auto payload = offset + 7;
        if (peer.written[offset] == 1) {
            CHECK(u16(peer.written, payload) == 60 && u16(peer.written, payload + 2) == 40);
            ++methods;
        }
        if (peer.written[offset] == 2) {
            CHECK(u16(peer.written, payload) == 60 && u16(peer.written, payload + 2) == 0);
            CHECK(u32(peer.written, payload + 4) == 0 && u32(peer.written, payload + 8) == body.size());
            CHECK(u16(peer.written, payload + 12) == 0xFFFC);
            ++headers;
        }
        if (peer.written[offset] == 3) {
            CHECK(size == (bodies < 2 ? 4088u : 1824u));
            CHECK(std::equal(peer.written.begin() + payload, peer.written.begin() + payload + size,
                             body.begin() + received));
            received += size;
            ++bodies;
        }
        offset += size + 8;
    }
    CHECK(methods == 1 && headers == 1 && bodies == 3 && received == body.size());
    client.disconnect();
}
void confirmsAndOwnership() {
    wire::Peer peer;
    amqp::Client client;
    CHECK(client.connect(peer, {}, wire::config()));
    peer.append(wire::method(1, 85, 11));
    CHECK(client.confirmSelect());
    const wire::Data body{0, 1, 2, 255};
    peer.afterPublish = returned(body);
    wire::add(peer.afterPublish, wire::ack());
    amqp::PublishOptions options;
    options.mandatory = true;
    amqp::PublishInfo info;
    CHECK(client.publish("absent", "route", body, options, &info).code == amqp::Code::Unroutable);
    CHECK(info.confirmed && info.acknowledged && info.returned && info.returnCode == 312);
    amqp::Event event;
    CHECK(client.poll(event, 0));
    CHECK(event.type == amqp::EventType::Returned && event.replyCode == 312);
    amqp::Message source = std::move(event.message);
    CHECK(!event.message.properties().correlationId && event.message.body().empty() &&
          event.message.exchange.empty());
    {
        amqp::Message destination(std::move(source));
        CHECK(destination.properties().correlationId == "id-123");
        CHECK(destination.body().size() == body.size());
    }
    CHECK(!source.properties().contentType && !source.properties().correlationId && source.body().empty());
    CHECK(source.exchange.empty() && source.routingKey.empty());
    client.disconnect();
}
void heartbeatNegotiation() {
    struct Pair {
        std::uint16_t client, server, expected;
    };
    for (auto pair : {Pair{0, 0, 0}, Pair{0, 3, 3}, Pair{4, 0, 4}, Pair{5, 9, 5}, Pair{9, 5, 5}}) {
        wire::Peer peer(wire::handshake(4096, pair.server));
        amqp::Client client;
        auto config = wire::config();
        config.heartbeatSeconds = pair.client;
        CHECK(client.connect(peer, {}, config));
        CHECK(client.heartbeatSeconds() == pair.expected);
        client.disconnect();
    }
    wire::Peer unsupported(wire::start("EXTERNAL"));
    amqp::Client client;
    CHECK(client.connect(unsupported, {}, wire::config()).code == amqp::Code::Unsupported);
    CHECK(unsupported.written.size() == 8);
}
void heartbeatDuringRpcAndExpiry() {
    {
        TimedPeer peer;
        amqp::Client client;
        auto config = wire::config();
        config.rpcTimeoutMs = 2000;
        CHECK(client.connect(peer, {}, config));
        peer.arm();
        amqp::QueueInfo queue;
        CHECK(client.queueDeclare("delayed", queue));
        CHECK(queue.name.view() == "delayed");
        CHECK(peer.pulseSent && peer.replySent && heartbeats(peer.peer.written) >= 2);
        CHECK(client.connected());
        client.disconnect();
    }
    {
        TimedPeer peer;
        amqp::Client client;
        auto config = wire::config();
        config.rpcTimeoutMs = 2000;
        CHECK(client.connect(peer, {}, config));
        peer.arm(false);
        amqp::Event event;
        CHECK(client.poll(event, 1500).code == amqp::Code::HeartbeatTimeout);
        CHECK(!client.connected() && peer.peer.closed);
    }
    {
        TimedPeer peer;
        amqp::Client client;
        auto config = wire::config();
        CHECK(client.connect(peer, {}, config));
        peer.peer.append(wire::delivery(wire::Data{1, 2, 3}));
        amqp::Event owned;
        CHECK(client.poll(owned, 0));
        std::this_thread::sleep_for(std::chrono::milliseconds(600));
        peer.writeTimeout = true;
        amqp::Event event;
        CHECK(client.poll(event, 0).code == amqp::Code::HeartbeatTimeout);
        CHECK(!client.connected());
        CHECK(owned.message.body().size() == 3 && owned.message.properties().correlationId == "id-123");
    }
}
} // namespace
int main() {
    preflightAndFragments();
    confirmsAndOwnership();
    heartbeatNegotiation();
    heartbeatDuringRpcAndExpiry();
    return amqp_test::done("protocol-preflight-fragments-confirm-return-owned-moves-heartbeat-deadlines");
}
