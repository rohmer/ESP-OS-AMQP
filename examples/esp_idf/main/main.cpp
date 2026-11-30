#include <Amqp.h>
#include <amqp/EspTransport.h>
#include <ctime>
#include <esp_event.h>
#include <esp_log.h>
#include <esp_netif.h>
#include <esp_netif_sntp.h>
#include <esp_timer.h>
#include <nvs_flash.h>
#include <protocol_examples_common.h>
#include <sdkconfig.h>
#include <string_view>

namespace {
constexpr const char *tag = "amqp_example";

#if CONFIG_AMQP_EXAMPLE_CUSTOM_CA
extern const std::uint8_t caStart[] asm("_binary_trusted_ca_pem_start");
extern const std::uint8_t caEnd[] asm("_binary_trusted_ca_pem_end");
#endif

bool check(amqp::Result result, const char *operation) {
    if (result)
        return true;
    ESP_LOGE(tag, "%s failed: %s (code=%u, broker reply=%u)", operation, result.message,
             static_cast<unsigned>(result.code), static_cast<unsigned>(result.replyCode));
    return false;
}

// Certificate validity dates need a valid clock. This demo uses finite SNTP
// synchronization; a production device should apply its own trusted time policy.
bool prepareClock() {
    constexpr std::time_t january2024 = 1704067200;
    if (std::time(nullptr) >= january2024)
        return true;
    esp_sntp_config_t config = ESP_NETIF_SNTP_DEFAULT_CONFIG(CONFIG_AMQP_EXAMPLE_SNTP_SERVER);
    auto result = esp_netif_sntp_init(&config);
    if (result != ESP_OK) {
        ESP_LOGE(tag, "SNTP initialization failed: %s", esp_err_to_name(result));
        return false;
    }
    result = esp_netif_sntp_sync_wait(pdMS_TO_TICKS(15000));
    esp_netif_sntp_deinit();
    if (result != ESP_OK || std::time(nullptr) < january2024) {
        ESP_LOGE(tag, "No usable clock for certificate validation; SNTP result: %s", esp_err_to_name(result));
        return false;
    }
    return true;
}

bool runDemo() {
    // Declare transport first: Client is destroyed before its borrowed transport.
    amqp::EspTransport transport;
    amqp::Client client;
    amqp::EspOptions endpoint;
    endpoint.host = CONFIG_AMQP_EXAMPLE_HOST;
    endpoint.port = CONFIG_AMQP_EXAMPLE_PORT;
    endpoint.tls = true;
#if CONFIG_AMQP_EXAMPLE_CUSTOM_CA
    // EMBED_TXTFILES includes the trailing NUL required by the PEM parser.
    endpoint.caCertificate = amqp::Bytes(caStart, static_cast<std::size_t>(caEnd - caStart));
#else
    endpoint.useCertificateBundle = true;
#endif
    if (!check(transport.connect(endpoint), "TLS connect"))
        return false;

    amqp::Config config;
    config.frameMax = 8192;
    config.heartbeatSeconds = 10;
    config.maxMessageBytes = 16384;
    config.maxQueuedBytes = 16384;
    // allowInsecurePlaintext stays false. No TLS failure causes a TCP fallback.
    const amqp::Credentials credentials{CONFIG_AMQP_EXAMPLE_USERNAME, CONFIG_AMQP_EXAMPLE_PASSWORD,
                                        CONFIG_AMQP_EXAMPLE_VIRTUAL_HOST};
    if (!check(client.connect(transport, credentials, config), "AMQP connect"))
        return false;

    amqp::QueueOptions queueOptions;
    queueOptions.exclusive = true;
    queueOptions.autoDelete = true;
    amqp::QueueInfo queue;
    // An empty name asks the broker for a fresh queue scoped to this connection.
    if (!check(client.queueDeclare("", queue, queueOptions), "queue declare") ||
        !check(client.confirmSelect(), "enable publisher confirms"))
        return false;

    constexpr std::string_view payload = R"({"source":"ESP-OS","message":"hello"})";
    amqp::PublishOptions publish;
    publish.mandatory = true;
    publish.properties.contentType = "application/json";
    publish.properties.appId = "espos-amqp-example";
    publish.properties.deliveryMode = std::uint8_t{1};
    amqp::PublishInfo confirmation;
    // The default exchange routes using the server-generated queue name.
    if (!check(client.publish("", queue.name.view(), amqp::bytes(payload), publish, &confirmation),
               "publish") ||
        !confirmation.confirmed || !confirmation.acknowledged || confirmation.returned) {
        ESP_LOGE(tag, "Publication was not confirmed and routed");
        return false;
    }

    amqp::Message message;
    if (!check(client.get(queue.name.view(), message), "basic.get") ||
        amqp::text(message.body()) != payload) {
        ESP_LOGE(tag, "Could not retrieve the expected message");
        return false;
    }
    if (!check(client.ack(message.deliveryTag), "acknowledge delivery"))
        return false;
    ESP_LOGI(tag, "Verified TLS, publisher confirmation, owned message and manual acknowledgement");

    // No worker task is created by Client. Call poll regularly whenever no RPC is
    // running: it transmits heartbeats and detects peer silence. RPCs also service
    // heartbeats. A nonfatal poll Timeout means there was no event to deliver.
    const auto end =
        esp_timer_get_time() + static_cast<std::int64_t>(CONFIG_AMQP_EXAMPLE_POLL_SECONDS) * 1000000;
    while (esp_timer_get_time() < end) {
        amqp::Event event;
        const auto result = client.poll(event, 250);
        if (!result && result.code == amqp::Code::Timeout)
            continue;
        if (!check(result, "poll"))
            return false;
        ESP_LOGI(tag, "Received event type %u", static_cast<unsigned>(event.type));
    }

    // Connection.close deletes the exclusive queue. Destructors close immediately
    // on earlier failures; explicit close performs the protocol handshake here.
    if (!check(client.close(), "graceful close"))
        return false;
    ESP_LOGI(tag, "AMQP_ESP_EXAMPLE_OK");
    return true;
}
} // namespace

extern "C" void app_main() {
    if (std::string_view(CONFIG_AMQP_EXAMPLE_HOST) == "broker.example.invalid" ||
        std::string_view(CONFIG_AMQP_EXAMPLE_USERNAME).empty() ||
        std::string_view(CONFIG_AMQP_EXAMPLE_PASSWORD).empty()) {
        ESP_LOGE(tag, "Configure the broker and credentials in menuconfig before running this example");
        return;
    }
    // Do not erase application NVS to recover from errors: preserve stored data.
    auto result = nvs_flash_init();
    if (result != ESP_OK) {
        ESP_LOGE(tag, "NVS initialization failed: %s; resolve storage configuration explicitly",
                 esp_err_to_name(result));
        return;
    }
    result = esp_netif_init();
    if (result == ESP_OK)
        result = esp_event_loop_create_default();
    if (result != ESP_OK) {
        ESP_LOGE(tag, "Network initialization failed: %s", esp_err_to_name(result));
        return;
    }
    // Configure Wi-Fi or Ethernet in the SDK's Example Connection Configuration.
    result = example_connect();
    if (result != ESP_OK) {
        ESP_LOGE(tag, "Network connection failed: %s", esp_err_to_name(result));
        return;
    }
    if (prepareClock())
        (void)runDemo();
    result = example_disconnect();
    if (result != ESP_OK)
        ESP_LOGW(tag, "Network teardown returned: %s", esp_err_to_name(result));
}
