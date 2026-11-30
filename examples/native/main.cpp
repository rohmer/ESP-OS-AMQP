#include <Amqp.h>
#include <amqp/SocketTransport.h>
#include <charconv>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <string_view>

static std::string_view setting(const char* name, std::string_view fallback) {
    const char* value = std::getenv(name);
    return value && *value ? std::string_view(value) : fallback;
}

static bool check(amqp::Result result, const char* operation) {
    if (result) return true;
    std::fprintf(stderr, "%s: %s (code %u, broker %u)\n", operation, result.message,
                 static_cast<unsigned>(result.code), result.replyCode);
    return false;
}

int main(int argc, char** argv) {
    const bool plaintext = argc == 2 && std::string_view(argv[1]) == "--plaintext";
    if (argc > 1 && !plaintext) {
        std::fprintf(stderr, "Usage: amqp_example [--plaintext]\n"
                             "Configure AMQP_HOST, AMQP_PORT, AMQP_USER, AMQP_PASSWORD, AMQP_VHOST, AMQP_CA_FILE.\n");
        return 2;
    }
    amqp::SocketOptions socket;
    socket.host = setting("AMQP_HOST", "localhost");
    socket.tls = !plaintext;
    socket.caFile = setting("AMQP_CA_FILE", "");
    const auto port = setting("AMQP_PORT", plaintext ? "5672" : "5671");
    unsigned parsedPort = 0;
    const auto parsed = std::from_chars(port.data(), port.data() + port.size(), parsedPort);
    if (parsed.ec != std::errc{} || parsed.ptr != port.data() + port.size() || parsedPort == 0 || parsedPort > 65535) {
        std::fprintf(stderr, "AMQP_PORT must be an integer from 1 to 65535\n");
        return 2;
    }
    socket.port = static_cast<std::uint16_t>(parsedPort);
    // Declare the transport first: it must outlive the client that borrows it.
    amqp::SocketTransport transport;
    if (!check(transport.connect(socket), "transport connect")) return 1;
    amqp::Client client;
    amqp::Credentials credentials{setting("AMQP_USER", "guest"), setting("AMQP_PASSWORD", "guest"),
                                  setting("AMQP_VHOST", "/")};
    amqp::Config config;
    config.allowInsecurePlaintext = plaintext; // Explicit local development opt-in.
    if (!check(client.connect(transport, credentials, config), "AMQP connect")) return 1;

    // Server-named, connection-owned queue: this example never purges user queues.
    amqp::QueueInfo queue;
    amqp::QueueOptions queueOptions;
    queueOptions.exclusive = true;
    if (!check(client.queueDeclare("", queue, queueOptions), "queue declare") ||
        !check(client.confirmSelect(), "confirm select") || !check(client.basicQos(1), "qos")) return 1;
    amqp::FixedString<255> consumer;
    if (!check(client.consume(queue.name.view(), consumer), "consume")) return 1;

    std::uint8_t tableStorage[128]{};
    amqp::TableBuilder headers(tableStorage);
    if (!headers.utf8("source", "ESP-OS example") || !check(headers.result(), "headers")) return 1;
    amqp::PublishOptions publish;
    publish.mandatory = true;
    publish.properties.contentType = "text/plain; charset=utf-8";
    publish.properties.headers = headers.view();
    amqp::PublishInfo info;
    if (!check(client.publish("", queue.name.view(), amqp::bytes("Hello from ESP-OS"), publish, &info), "publish")) return 1;
    std::printf("Broker confirmed publish %llu\n", static_cast<unsigned long long>(info.sequence));

    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(15);
    bool received = false;
    while (std::chrono::steady_clock::now() < deadline) {
        amqp::Event event;
        auto result = client.poll(event, 250); // Also services negotiated heartbeats.
        if (result.code == amqp::Code::Timeout) continue;
        if (!check(result, "poll")) return 1;
        if (event.type == amqp::EventType::Delivery) {
            std::printf("Received %zu bytes\n", event.message.body().size());
            if (!check(client.ack(event.message.deliveryTag), "ack")) return 1;
            received = true;
            break;
        }
        if (event.type == amqp::EventType::Returned || event.type == amqp::EventType::ConsumerCancelled) {
            std::fprintf(stderr, "Message returned or consumer cancelled\n");
            return 1;
        }
    }
    if (!received) { std::fprintf(stderr, "No delivery within 15 seconds\n"); return 1; }
    if (!check(client.cancel(consumer.view()), "cancel") ||
        !check(client.queueDelete(queue.name.view()), "queue delete") || !check(client.close(), "close")) return 1;
    return 0;
}
