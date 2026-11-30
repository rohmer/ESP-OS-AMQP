#pragma once
#include "Transport.h"
#include <Grasp.h>
#include <utility>

namespace amqp {
struct ClientImpl;
inline constexpr std::size_t MaximumPendingEvents = 4;
inline constexpr std::uint32_t MaximumConfiguredFrame = 1024 * 1024;
inline constexpr std::size_t MaximumConfiguredMessage = 16 * 1024 * 1024;

struct Config {
    std::uint32_t frameMax{8192}; // Total frame bytes, including its 8-byte overhead.
    std::uint16_t heartbeatSeconds{30};
    std::uint32_t rpcTimeoutMs{10000};
    std::size_t maxMessageBytes{65536};
    std::size_t maxQueuedBytes{65536};
    std::size_t pendingEvents{MaximumPendingEvents};
    bool allowInsecurePlaintext{false};
    grasp::Placement framePlacement{grasp::Placement::Internal};
    grasp::Placement bodyPlacement{grasp::Placement::PreferExternal};
    CodecLimits codecLimits{};
};
struct Credentials {
    std::string_view username{"guest"};
    std::string_view password{"guest"};
    std::string_view virtualHost{"/"};
};
struct BrokerReply {
    std::uint16_t code{0}, classId{0}, methodId{0};
    FixedString<255> text;
};
struct QueueOptions {
    bool passive{false}, durable{false}, exclusive{false}, autoDelete{false};
    FieldTableView arguments{};
};
struct ExchangeOptions {
    bool passive{false}, durable{false}, autoDelete{false}, internal{false};
    FieldTableView arguments{};
};
struct QueueInfo {
    FixedString<255> name;
    std::uint32_t messageCount{0}, consumerCount{0};
};
struct ConsumeOptions {
    std::string_view consumerTag{};
    bool noLocal{false}, noAck{false}, exclusive{false};
    FieldTableView arguments{};
};
struct PublishOptions {
    bool mandatory{false};
    BasicProperties properties{};
};
struct PublishInfo {
    std::uint64_t sequence{0};
    bool confirmed{false}, acknowledged{false}, returned{false};
    std::uint16_t returnCode{0};
};

// Each message owns its body and content-header backing storage. Property views
// remain valid across subsequent polls and moves, until this owner is reset or
// destroyed. The fixed method strings are exposed as owners, not cached views.
class Message {
    friend struct ClientImpl;
    grasp::Buffer body_, metadata_;
    BasicProperties properties_{};

  public:
    FixedString<255> exchange, routingKey, consumerTag;
    std::uint64_t deliveryTag{0};
    std::uint32_t messagesRemaining{0};
    bool redelivered{false};
    Message() noexcept = default;
    Message(const Message &) = delete;
    Message &operator=(const Message &) = delete;
    Message(Message &&other) noexcept { *this = std::move(other); }
    Message &operator=(Message &&other) noexcept {
        if (this == &other)
            return *this;
        body_ = std::move(other.body_);
        metadata_ = std::move(other.metadata_);
        properties_ = other.properties_;
        other.properties_ = {};
        exchange = other.exchange;
        routingKey = other.routingKey;
        consumerTag = other.consumerTag;
        other.exchange.clear();
        other.routingKey.clear();
        other.consumerTag.clear();
        deliveryTag = std::exchange(other.deliveryTag, 0);
        messagesRemaining = std::exchange(other.messagesRemaining, 0);
        redelivered = std::exchange(other.redelivered, false);
        return *this;
    }
    [[nodiscard]] Bytes body() const noexcept { return {body_.data<std::uint8_t>(), body_.size()}; }
    [[nodiscard]] const BasicProperties &properties() const noexcept { return properties_; }
    [[nodiscard]] std::size_t ownedBytes() const noexcept { return body_.size() + metadata_.size(); }
};
enum class EventType : std::uint8_t {
    None,
    Delivery,
    Returned,
    ConsumerCancelled,
    ChannelFlow,
    ConnectionBlocked,
    ConnectionUnblocked,
    PublisherAck,
    PublisherNack,
};
struct Event {
    EventType type{EventType::None};
    Message message;
    FixedString<255> text;
    std::uint64_t deliveryTag{0};
    std::uint16_t replyCode{0};
    bool active{true}, multiple{false}, requeue{false};
    Event() noexcept = default;
    Event(const Event &) = delete;
    Event &operator=(const Event &) = delete;
    Event(Event &&) noexcept = default;
    Event &operator=(Event &&) noexcept = default;
};

// A bounded AMQP 0-9-1 client: one connection and channel 1, no background task.
// All calls, message polling and destruction need one externally serialized
// owner. Call poll regularly to service incoming frames and heartbeats.
class Client {
    grasp::UniquePtr<ClientImpl> impl_;

  public:
    Client() noexcept;
    ~Client() noexcept;
    Client(const Client &) = delete;
    Client &operator=(const Client &) = delete;
    [[nodiscard]] Result connect(Transport &transport, const Credentials &credentials = {},
                                 const Config &config = {}) noexcept;
    [[nodiscard]] Result close() noexcept;
    void disconnect() noexcept;
    [[nodiscard]] bool connected() const noexcept;
    [[nodiscard]] std::uint32_t frameMax() const noexcept;
    [[nodiscard]] std::uint16_t heartbeatSeconds() const noexcept;
    [[nodiscard]] BrokerReply brokerReply() const noexcept;

    [[nodiscard]] Result exchangeDeclare(std::string_view name, std::string_view type = "direct",
                                         const ExchangeOptions &options = {}) noexcept;
    [[nodiscard]] Result exchangeDelete(std::string_view name, bool ifUnused = false) noexcept;
    [[nodiscard]] Result exchangeBind(std::string_view destination, std::string_view source,
                                      std::string_view routingKey = {},
                                      FieldTableView arguments = {}) noexcept;
    [[nodiscard]] Result exchangeUnbind(std::string_view destination, std::string_view source,
                                        std::string_view routingKey = {},
                                        FieldTableView arguments = {}) noexcept;
    [[nodiscard]] Result queueDeclare(std::string_view name, QueueInfo &output,
                                      const QueueOptions &options = {}) noexcept;
    [[nodiscard]] Result queueDelete(std::string_view name, std::uint32_t *deletedCount = nullptr,
                                     bool ifUnused = false, bool ifEmpty = false) noexcept;
    [[nodiscard]] Result queuePurge(std::string_view name, std::uint32_t *purgedCount = nullptr) noexcept;
    [[nodiscard]] Result queueBind(std::string_view queue, std::string_view exchange,
                                   std::string_view routingKey = {}, FieldTableView arguments = {}) noexcept;
    [[nodiscard]] Result queueUnbind(std::string_view queue, std::string_view exchange,
                                     std::string_view routingKey = {},
                                     FieldTableView arguments = {}) noexcept;
    [[nodiscard]] Result basicQos(std::uint16_t prefetchCount, std::uint32_t prefetchSize = 0,
                                  bool global = false) noexcept;
    [[nodiscard]] Result consume(std::string_view queue, FixedString<255> &consumerTag,
                                 const ConsumeOptions &options = {}) noexcept;
    [[nodiscard]] Result cancel(std::string_view consumerTag) noexcept;
    [[nodiscard]] Result get(std::string_view queue, Message &output, bool noAck = false) noexcept;
    [[nodiscard]] Result ack(std::uint64_t deliveryTag, bool multiple = false) noexcept;
    [[nodiscard]] Result reject(std::uint64_t deliveryTag, bool requeue = true) noexcept;
    [[nodiscard]] Result nack(std::uint64_t deliveryTag, bool multiple = false, bool requeue = true) noexcept;
    [[nodiscard]] Result recover(bool requeue = true) noexcept;
    [[nodiscard]] Result confirmSelect() noexcept;
    [[nodiscard]] Result txSelect() noexcept;
    [[nodiscard]] Result txCommit() noexcept;
    [[nodiscard]] Result txRollback() noexcept;
    [[nodiscard]] Result publish(std::string_view exchange, std::string_view routingKey, Bytes body,
                                 const PublishOptions &options = {}, PublishInfo *info = nullptr) noexcept;
    // Timeout is nonfatal and preserves partial frames/content. Other read,
    // protocol or resource errors close the connection rather than drop data.
    [[nodiscard]] Result poll(Event &output, std::uint32_t timeoutMs = 0) noexcept;
};
} // namespace amqp
