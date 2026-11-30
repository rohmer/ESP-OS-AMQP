#include <algorithm>
#include <amqp/Client.h>
#include <amqp/Codec.h>
#include <array>
#include <cstring>
#include <limits>
#include <utility>
#if defined(ESP_PLATFORM) || defined(ESP32)
#include "esp_timer.h"
#else
#include <chrono>
#endif

namespace amqp {
namespace {
std::uint64_t nowMs() noexcept {
#if defined(ESP_PLATFORM) || defined(ESP32)
    return static_cast<std::uint64_t>(esp_timer_get_time()) / 1000;
#else
    return static_cast<std::uint64_t>(std::chrono::duration_cast<std::chrono::milliseconds>(
                                          std::chrono::steady_clock::now().time_since_epoch())
                                          .count());
#endif
}
std::uint32_t remaining(std::uint64_t deadline) noexcept {
    const auto now = nowMs();
    return deadline > now ? static_cast<std::uint32_t>(std::min<std::uint64_t>(
                                deadline - now, std::numeric_limits<std::uint32_t>::max()))
                          : 0;
}
void wipe(void *pointer, std::size_t size) noexcept {
    auto *data = static_cast<volatile std::uint8_t *>(pointer);
    while (size--)
        *data++ = 0;
}
bool shortText(std::string_view value) noexcept { return value.size() <= 255 && validUtf8(value); }
bool tokenPresent(std::string_view values, std::string_view wanted) noexcept {
    while (!values.empty()) {
        const auto separator = values.find(' ');
        const auto token = values.substr(0, separator);
        if (token == wanted)
            return true;
        if (separator == std::string_view::npos)
            break;
        values.remove_prefix(separator + 1);
    }
    return false;
}
bool method(Reader &reader, std::uint16_t &classId, std::uint16_t &methodId) noexcept {
    return reader.u16(classId) && reader.u16(methodId);
}
constexpr auto badProtocol = "malformed or unexpected AMQP frame";
} // namespace

struct ClientImpl {
    Config config{};
    Transport *transport{nullptr};
    grasp::Buffer rx, tx;
    std::array<std::uint8_t, FrameHeaderBytes> rxHeader{};
    std::size_t headerUsed{0}, payloadUsed{0};
    FrameHeader currentHeader{};
    bool headerParsed{false}, active{false}, negotiated{false}, channelOpen{false};
    std::uint32_t negotiatedFrame{8192};
    std::uint16_t heartbeat{0};
    std::uint64_t lastRx{0}, lastTx{0};
    bool channelFlow{true}, blocked{false}, confirms{false}, transactional{false};
    std::uint64_t nextSequence{1}, waitingSequence{0};
    bool confirmDone{false}, confirmAck{false}, confirmReturned{false};
    std::uint16_t confirmReturnCode{0};
    BrokerReply lastReply{};
    std::array<Event, MaximumPendingEvents> pending;
    std::size_t head{0}, count{0}, queuedBytes{0};
    Event incoming;
    enum class ContentStage { None, Header, Body } contentStage{ContentStage::None};
    enum class ContentKind { Delivery, Returned, Get } contentKind{ContentKind::Delivery};
    std::size_t expectedBody{0}, receivedBody{0};
    bool getCompleted{false}, waitingGet{false};
    Message getMessage;

    ClientImpl() noexcept = default;
    std::uint64_t deadline() const noexcept { return nowMs() + config.rpcTimeoutMs; }
    Result fail(Result result) noexcept {
        if (transport)
            transport->close();
        transport = nullptr;
        active = channelOpen = negotiated = false;
        // Failure is explicit and the channel is gone. The broker requeues
        // outstanding acknowledged-mode deliveries; do not retain unreachable
        // bodies in a disconnected client (already-returned owners stay valid).
        for (auto &event : pending)
            event = Event{};
        head = count = queuedBytes = 0;
        incoming = Event{};
        contentStage = ContentStage::None;
        expectedBody = receivedBody = 0;
        getMessage = Message{};
        getCompleted = waitingGet = false;
        return result;
    }
    Result fail(Code code, const char *messageText) noexcept {
        return fail(Result::failure(code, messageText));
    }
    void reset() noexcept {
        active = channelOpen = negotiated = false;
        headerUsed = payloadUsed = 0;
        headerParsed = false;
        for (auto &event : pending)
            event = Event{};
        head = count = queuedBytes = 0;
        incoming = Event{};
        contentStage = ContentStage::None;
        getCompleted = waitingGet = false;
        getMessage = Message{};
        channelFlow = true;
        blocked = confirms = transactional = false;
        nextSequence = 1;
        waitingSequence = 0;
        lastReply = {};
    }
    Result ready() const noexcept {
        return active && channelOpen && transport
                   ? Result::success()
                   : Result::failure(Code::NotConnected, "AMQP connection is not open");
    }
    Result writeAll(Bytes bytesToWrite, std::uint64_t until, bool nonblocking = false) noexcept {
        std::size_t position = 0;
        bool attempted = false;
        while (position < bytesToWrite.size()) {
            if (attempted && !nonblocking && nowMs() >= until)
                return fail(Code::Timeout, "AMQP frame write deadline expired");
            const auto output = bytesToWrite.subspan(position);
            const auto io = transport->write(output, nonblocking ? 0 : remaining(until));
            attempted = true;
            if (io.count > output.size())
                return fail(Code::TransportError, "transport returned an invalid write count");
            position += io.count;
            if (io.count)
                lastTx = nowMs();
            if (io.code == IoCode::Closed)
                return fail(Code::Closed, "transport closed while writing an AMQP frame");
            if (io.code == IoCode::Error)
                return fail(Code::TransportError, "AMQP transport write failed");
            if (position == bytesToWrite.size())
                return Result::success();
            if (io.code == IoCode::Ok && io.count == 0)
                return fail(Code::Closed, "transport made no write progress");
            if (io.code == IoCode::Timeout && (nonblocking || nowMs() >= until) && io.count == 0)
                return fail(Code::Timeout, "AMQP frame write deadline expired");
        }
        return Result::success();
    }
    Result timers(std::uint64_t until) noexcept {
        if (!negotiated || heartbeat == 0)
            return Result::success();
        const auto now = nowMs();
        if (now - lastRx >= static_cast<std::uint64_t>(heartbeat) * 1000)
            return fail(Code::HeartbeatTimeout, "AMQP heartbeat receive timeout");
        if (now - lastTx >= static_cast<std::uint64_t>(heartbeat) * 500) {
            constexpr std::array<std::uint8_t, 8> pulse{8, 0, 0, 0, 0, 0, 0, FrameEnd};
            auto sent = writeAll(pulse, until, until <= nowMs());
            if (!sent && sent.code == Code::Timeout) {
                sent.code = Code::HeartbeatTimeout;
                sent.message = "AMQP heartbeat write timeout";
            }
            return sent;
        }
        return Result::success();
    }
    std::uint32_t readWait(std::uint64_t until, bool nonblocking) const noexcept {
        if (nonblocking)
            return 0;
        auto wait = remaining(until);
        if (negotiated && heartbeat) {
            const auto now = nowMs();
            const auto txDue = lastTx + static_cast<std::uint64_t>(heartbeat) * 500;
            const auto rxDue = lastRx + static_cast<std::uint64_t>(heartbeat) * 1000;
            const auto next = std::min(txDue, rxDue);
            const auto timerWait = next > now ? next - now : 0;
            wait = static_cast<std::uint32_t>(std::min<std::uint64_t>(wait, timerWait));
        }
        return wait;
    }
    Result readFrame(FrameView &frame, std::uint64_t until, bool nonblocking = false) noexcept {
        bool attempted = false;
        for (;;) {
            auto tick = timers(until);
            if (!tick)
                return tick;
            if (!nonblocking && attempted && nowMs() >= until)
                return Result::failure(Code::Timeout, "AMQP read deadline expired");
            MutableBytes output;
            if (headerUsed < rxHeader.size())
                output = MutableBytes(rxHeader).subspan(headerUsed);
            else {
                if (!headerParsed) {
                    const auto decoded = decodeFrameHeader(rxHeader, currentHeader, negotiatedFrame);
                    if (!decoded)
                        return fail(decoded);
                    headerParsed = true;
                }
                const auto needed = static_cast<std::size_t>(currentHeader.payloadSize) + 1;
                if (payloadUsed == needed) {
                    auto *data = rx.data<std::uint8_t>();
                    if (data[needed - 1] != FrameEnd)
                        return fail(Code::ProtocolError, "invalid AMQP frame terminator");
                    frame = {currentHeader, Bytes(data, currentHeader.payloadSize)};
                    headerUsed = payloadUsed = 0;
                    headerParsed = false;
                    return Result::success();
                }
                output = MutableBytes(rx.data<std::uint8_t>(), needed).subspan(payloadUsed);
            }
            const auto io = transport->read(output, readWait(until, nonblocking));
            attempted = true;
            if (io.count > output.size())
                return fail(Code::TransportError, "transport returned an invalid read count");
            if (headerUsed < rxHeader.size())
                headerUsed += io.count;
            else
                payloadUsed += io.count;
            if (io.count)
                lastRx = nowMs();
            if (io.code == IoCode::Closed)
                return fail(Code::Closed, "AMQP transport closed");
            if (io.code == IoCode::Error)
                return fail(Code::TransportError, "AMQP transport read failed");
            if (io.code == IoCode::Ok && io.count == 0)
                return fail(Code::Closed, "transport made no read progress");
            if (io.code == IoCode::Timeout && io.count == 0) {
                tick = timers(until);
                if (!tick)
                    return tick;
                if (nonblocking || nowMs() >= until)
                    return Result::failure(Code::Timeout, "no complete AMQP frame available");
            }
        }
    }
    void putFrameHeader(MutableBytes target, FrameType type, std::uint16_t channel,
                        std::size_t size) noexcept {
        target[0] = static_cast<std::uint8_t>(type);
        target[1] = static_cast<std::uint8_t>(channel >> 8);
        target[2] = static_cast<std::uint8_t>(channel);
        target[3] = static_cast<std::uint8_t>(size >> 24);
        target[4] = static_cast<std::uint8_t>(size >> 16);
        target[5] = static_cast<std::uint8_t>(size >> 8);
        target[6] = static_cast<std::uint8_t>(size);
        target[FrameHeaderBytes + size] = FrameEnd;
    }
    Result sendPrepared(FrameType type, std::uint16_t channel, std::size_t size,
                        std::uint64_t until) noexcept {
        const auto tick = timers(until);
        if (!tick)
            return tick;
        auto buffer = MutableBytes(tx.data<std::uint8_t>(), tx.size());
        if (size > negotiatedFrame - FrameOverhead)
            return Result::failure(Code::FrameTooLarge, "outgoing AMQP frame exceeds negotiated limit");
        putFrameHeader(buffer, type, channel, size);
        return writeAll(Bytes(buffer.data(), size + FrameOverhead), until, until <= nowMs());
    }
    template <class Arguments>
    Result sendMethod(std::uint16_t classId, std::uint16_t methodId, std::uint16_t channel,
                      Arguments &&arguments, std::uint64_t until) noexcept {
        Writer writer(
            MutableBytes(tx.data<std::uint8_t>() + FrameHeaderBytes, negotiatedFrame - FrameOverhead));
        (void)writer.u16(classId);
        (void)writer.u16(methodId);
        arguments(writer);
        if (!writer.result())
            return writer.result();
        return sendPrepared(FrameType::Method, channel, writer.size(), until);
    }
    Result queue(Event &&event) noexcept {
        const auto bytesOwned = event.message.ownedBytes();
        if (count >= config.pendingEvents || bytesOwned > config.maxQueuedBytes - queuedBytes)
            return fail(Code::ResourceLimit, "pending AMQP event budget exceeded");
        queuedBytes += bytesOwned;
        pending[(head + count) % pending.size()] = std::move(event);
        ++count;
        return Result::success();
    }
    bool pop(Event &output) noexcept {
        if (count == 0)
            return false;
        queuedBytes -= pending[head].message.ownedBytes();
        output = std::move(pending[head]);
        pending[head] = Event{};
        head = (head + 1) % pending.size();
        --count;
        return true;
    }
    Result completeContent() noexcept {
        contentStage = ContentStage::None;
        if (contentKind == ContentKind::Get) {
            getMessage = std::move(incoming.message);
            getCompleted = true;
            incoming = Event{};
            return Result::success();
        }
        if (incoming.type == EventType::Returned && waitingSequence) {
            confirmReturned = true;
            confirmReturnCode = incoming.replyCode;
        }
        auto completed = std::move(incoming);
        incoming = Event{};
        return queue(std::move(completed));
    }
    Result closeFromBroker(Reader &reader, bool connection, std::uint64_t until) noexcept {
        std::string_view messageText;
        if (!reader.u16(lastReply.code) || !reader.shortstr(messageText) || !reader.u16(lastReply.classId) ||
            !reader.u16(lastReply.methodId) || !reader.finish())
            return fail(Code::ProtocolError, badProtocol);
        (void)lastReply.text.assign(messageText);
        const auto sent = sendMethod(
            connection ? 10 : 20, connection ? 51 : 41, connection ? 0 : 1, [](Writer &) {}, until);
        if (!sent)
            return sent;
        Result result = Result::failure(connection ? Code::BrokerClosed : Code::ChannelClosed,
                                        connection ? "broker closed the AMQP connection"
                                                   : "broker closed the AMQP channel");
        if (connection && !active && (lastReply.code == 403 || lastReply.code == 530))
            result.code = Code::AuthenticationFailed;
        result.replyCode = lastReply.code;
        result.classId = lastReply.classId;
        result.methodId = lastReply.methodId;
        return fail(result);
    }

    // Dispatch non-RPC traffic, retaining complete messages rather than dropping
    // deliveries while a synchronous method is waiting for its response.
    Result dispatch(const FrameView &frame, std::uint64_t until) noexcept {
        if (frame.header.type == FrameType::Heartbeat) {
            if (frame.header.channel != 0 || !frame.payload.empty())
                return fail(Code::ProtocolError, badProtocol);
            return Result::success();
        }
        if (frame.header.channel > 1)
            return fail(Code::Unsupported, "only AMQP channel 1 is supported");
        if (frame.header.type == FrameType::Header) {
            if (frame.header.channel != 1 || contentStage != ContentStage::Header)
                return fail(Code::ProtocolError, badProtocol);
            Reader reader(frame.payload);
            ContentHeader header;
            const auto decoded = decodeContentHeader(reader, header, config.codecLimits);
            if (!decoded || !reader.finish() || header.classId != 60 || header.weight != 0)
                return fail(Code::ProtocolError, badProtocol);
            if (header.bodySize > config.maxMessageBytes ||
                header.bodySize > std::numeric_limits<std::size_t>::max())
                return fail(Code::MessageTooLarge, "incoming AMQP message exceeds configured limit");
            expectedBody = static_cast<std::size_t>(header.bodySize);
            receivedBody = 0;
            if (contentKind != ContentKind::Get &&
                (count >= config.pendingEvents ||
                 frame.payload.size() > config.maxQueuedBytes - queuedBytes ||
                 expectedBody > config.maxQueuedBytes - queuedBytes - frame.payload.size()))
                return fail(Code::ResourceLimit, "incoming message exceeds pending event budget");
            incoming.message.metadata_ = grasp::Buffer(frame.payload.size(), config.framePlacement);
            if (!incoming.message.metadata_.data())
                return fail(Code::NoMemory, "AMQP metadata allocation failed");
            std::memcpy(incoming.message.metadata_.data(), frame.payload.data(), frame.payload.size());
            Reader stable(Bytes(incoming.message.metadata_.data<std::uint8_t>(), frame.payload.size()));
            ContentHeader stableHeader;
            const auto copied = decodeContentHeader(stable, stableHeader, config.codecLimits);
            if (!copied || !stable.finish())
                return fail(Code::ProtocolError, badProtocol);
            incoming.message.properties_ = stableHeader.properties;
            if (expectedBody) {
                incoming.message.body_ = grasp::Buffer(expectedBody, config.bodyPlacement);
                if (!incoming.message.body_.data())
                    return fail(Code::NoMemory, "AMQP message body allocation failed");
            }
            contentStage = ContentStage::Body;
            return expectedBody == 0 ? completeContent() : Result::success();
        }
        if (frame.header.type == FrameType::Body) {
            if (frame.header.channel != 1 || contentStage != ContentStage::Body || frame.payload.empty() ||
                frame.payload.size() > expectedBody - receivedBody)
                return fail(Code::ProtocolError, badProtocol);
            std::memcpy(incoming.message.body_.data<std::uint8_t>() + receivedBody, frame.payload.data(),
                        frame.payload.size());
            receivedBody += frame.payload.size();
            return receivedBody == expectedBody ? completeContent() : Result::success();
        }
        if (frame.header.type != FrameType::Method)
            return fail(Code::ProtocolError, badProtocol);
        Reader reader(frame.payload);
        std::uint16_t classId = 0, methodId = 0;
        if (!method(reader, classId, methodId))
            return fail(Code::ProtocolError, badProtocol);
        if (classId == 10 && methodId == 50 && frame.header.channel == 0)
            return closeFromBroker(reader, true, until);
        if (classId == 20 && methodId == 40 && frame.header.channel == 1)
            return closeFromBroker(reader, false, until);
        if (frame.header.channel == 0 && classId == 10 && (methodId == 60 || methodId == 61)) {
            Event event;
            event.type = methodId == 60 ? EventType::ConnectionBlocked : EventType::ConnectionUnblocked;
            if (methodId == 60) {
                std::string_view reason;
                if (!reader.shortstr(reason) || !event.text.assign(reason))
                    return fail(Code::ProtocolError, badProtocol);
            }
            if (!reader.finish())
                return fail(Code::ProtocolError, badProtocol);
            blocked = methodId == 60;
            return queue(std::move(event));
        }
        if (frame.header.channel != 1)
            return fail(Code::ProtocolError, badProtocol);
        if (classId == 20 && methodId == 20) {
            bool flow = false;
            if (!reader.bit(flow) || !reader.finish())
                return fail(Code::ProtocolError, badProtocol);
            channelFlow = flow;
            auto result = sendMethod(20, 21, 1, [&](Writer &w) { (void)w.bit(flow); }, until);
            if (!result)
                return result;
            Event event;
            event.type = EventType::ChannelFlow;
            event.active = flow;
            return queue(std::move(event));
        }
        if (classId == 60 && methodId == 30) {
            std::string_view tag;
            bool noWait = false;
            if (!reader.shortstr(tag) || !reader.bit(noWait) || !reader.finish())
                return fail(Code::ProtocolError, badProtocol);
            Event event;
            event.type = EventType::ConsumerCancelled;
            if (!event.text.assign(tag))
                return fail(Code::ProtocolError, badProtocol);
            if (!noWait) {
                auto result = sendMethod(60, 31, 1, [&](Writer &w) { (void)w.shortstr(tag); }, until);
                if (!result)
                    return result;
            }
            return queue(std::move(event));
        }
        if (classId == 60 && (methodId == 80 || methodId == 120)) {
            std::uint64_t tag = 0;
            bool multiple = false, requeue = false;
            if (!reader.u64(tag) || !reader.bit(multiple) || (methodId == 120 && !reader.bit(requeue)) ||
                !reader.finish())
                return fail(Code::ProtocolError, badProtocol);
            if (waitingSequence) {
                if (tag != waitingSequence && !(multiple && tag == 0))
                    return fail(Code::ProtocolError, "publisher confirmation sequence is invalid");
                confirmDone = true;
                confirmAck = methodId == 80;
                return Result::success();
            }
            Event event;
            event.type = methodId == 80 ? EventType::PublisherAck : EventType::PublisherNack;
            event.deliveryTag = tag;
            event.multiple = multiple;
            event.requeue = requeue;
            return queue(std::move(event));
        }
        if (classId == 60 && (methodId == 60 || methodId == 50 || methodId == 71)) {
            if (contentStage != ContentStage::None)
                return fail(Code::ProtocolError, "method interrupted AMQP content on channel 1");
            if (methodId == 71 && !waitingGet)
                return fail(Code::ProtocolError, "unsolicited basic.get response");
            incoming = Event{};
            if (methodId == 60) {
                std::string_view tag, exchange, key;
                bool redelivered = false;
                if (!reader.shortstr(tag) || !reader.u64(incoming.message.deliveryTag) ||
                    !reader.bit(redelivered) || !reader.shortstr(exchange) || !reader.shortstr(key) ||
                    !reader.finish() || !incoming.message.consumerTag.assign(tag) ||
                    !incoming.message.exchange.assign(exchange) || !incoming.message.routingKey.assign(key))
                    return fail(Code::ProtocolError, badProtocol);
                incoming.type = EventType::Delivery;
                incoming.message.redelivered = redelivered;
                contentKind = ContentKind::Delivery;
            } else if (methodId == 50) {
                std::string_view reason, exchange, key;
                if (!reader.u16(incoming.replyCode) || !reader.shortstr(reason) ||
                    !reader.shortstr(exchange) || !reader.shortstr(key) || !reader.finish() ||
                    !incoming.text.assign(reason) || !incoming.message.exchange.assign(exchange) ||
                    !incoming.message.routingKey.assign(key))
                    return fail(Code::ProtocolError, badProtocol);
                incoming.type = EventType::Returned;
                contentKind = ContentKind::Returned;
            } else {
                std::string_view exchange, key;
                bool redelivered = false;
                if (!reader.u64(incoming.message.deliveryTag) || !reader.bit(redelivered) ||
                    !reader.shortstr(exchange) || !reader.shortstr(key) ||
                    !reader.u32(incoming.message.messagesRemaining) || !reader.finish() ||
                    !incoming.message.exchange.assign(exchange) || !incoming.message.routingKey.assign(key))
                    return fail(Code::ProtocolError, badProtocol);
                incoming.message.redelivered = redelivered;
                contentKind = ContentKind::Get;
            }
            contentStage = ContentStage::Header;
            return Result::success();
        }
        return fail(Code::Unsupported, "unsupported asynchronous AMQP method");
    }
    Result awaitMethod(std::uint16_t classId, std::uint16_t methodId, std::uint16_t channel,
                       std::uint64_t until, Reader &output, std::uint16_t alternative = 0,
                       std::uint16_t *received = nullptr) noexcept {
        for (;;) {
            FrameView frame;
            auto result = readFrame(frame, until);
            if (!result)
                return result.code == Code::Timeout ? fail(result) : result;
            if (frame.header.type == FrameType::Method && frame.header.channel == channel &&
                (channel == 0 || contentStage == ContentStage::None)) {
                Reader candidate(frame.payload);
                std::uint16_t incomingClass = 0, incomingMethod = 0;
                if (!method(candidate, incomingClass, incomingMethod))
                    return fail(Code::ProtocolError, badProtocol);
                if (incomingClass == classId &&
                    (incomingMethod == methodId || (alternative && incomingMethod == alternative))) {
                    output = candidate;
                    if (received)
                        *received = incomingMethod;
                    return Result::success();
                }
            }
            result = dispatch(frame, until);
            if (!result)
                return result;
            if (nowMs() >= until)
                return fail(Code::Timeout, "AMQP RPC deadline expired");
        }
    }
    template <class Arguments>
    Result rpc(std::uint16_t classId, std::uint16_t methodId, std::uint16_t response, Arguments &&arguments,
               Reader &reply, std::uint64_t until) noexcept {
        auto state = ready();
        if (!state)
            return state;
        auto result = sendMethod(classId, methodId, 1, std::forward<Arguments>(arguments), until);
        if (!result)
            return result;
        return awaitMethod(classId, response, 1, until, reply);
    }
    template <class Arguments>
    Result rpcVoid(std::uint16_t classId, std::uint16_t methodId, std::uint16_t response,
                   Arguments &&arguments) noexcept {
        Reader reply({});
        auto result = rpc(classId, methodId, response, std::forward<Arguments>(arguments), reply, deadline());
        if (!result)
            return result;
        const auto parsed = reply.finish();
        return parsed ? parsed : fail(parsed);
    }
    Result drain(std::uint64_t until) noexcept {
        for (unsigned frames = 0; frames < 64; ++frames) {
            FrameView frame;
            auto result = readFrame(frame, until, true);
            if (!result)
                return result.code == Code::Timeout ? Result::success() : result;
            result = dispatch(frame, until);
            if (!result)
                return result;
            if (nowMs() >= until)
                return fail(Code::Timeout, "AMQP operation deadline expired");
        }
        return Result::success();
    }
};

Client::Client() noexcept : impl_(grasp::makeUnique<ClientImpl>(grasp::Placement::Internal)) {}
Client::~Client() noexcept { disconnect(); }
bool Client::connected() const noexcept { return impl_ && impl_->active && impl_->channelOpen; }
std::uint32_t Client::frameMax() const noexcept { return connected() ? impl_->negotiatedFrame : 0; }
std::uint16_t Client::heartbeatSeconds() const noexcept { return connected() ? impl_->heartbeat : 0; }
BrokerReply Client::brokerReply() const noexcept { return impl_ ? impl_->lastReply : BrokerReply{}; }
void Client::disconnect() noexcept {
    if (!impl_)
        return;
    if (impl_->transport)
        impl_->transport->close();
    impl_->transport = nullptr;
    impl_->reset();
    impl_->rx.reset();
    impl_->tx.reset();
}

Result Client::connect(Transport &transport, const Credentials &credentials, const Config &config) noexcept {
    if (!impl_)
        return Result::failure(Code::NoMemory, "AMQP client allocation failed");
    auto &state = *impl_;
    if (state.active)
        return Result::failure(Code::AlreadyConnected, "AMQP client is already connected");
    if (config.frameMax < MinimumFrameMax || config.frameMax > MaximumConfiguredFrame ||
        config.rpcTimeoutMs == 0 || config.pendingEvents == 0 ||
        config.pendingEvents > MaximumPendingEvents || config.maxMessageBytes > MaximumConfiguredMessage ||
        config.maxQueuedBytes > MaximumConfiguredMessage * MaximumPendingEvents ||
        !grasp::validPlacement(config.framePlacement) || !grasp::validPlacement(config.bodyPlacement) ||
        !shortText(credentials.username) || !shortText(credentials.password) ||
        !shortText(credentials.virtualHost))
        return Result::failure(Code::InvalidArgument, "invalid AMQP configuration or credentials");
    if (!transport.isSecure() && !config.allowInsecurePlaintext) {
        transport.close();
        return Result::failure(
            Code::InsecureTransport,
            "PLAIN authentication requires a secure transport or explicit plaintext opt-in");
    }
    state.reset();
    state.transport = &transport;
    state.config = config;
    state.negotiatedFrame = config.frameMax;
    state.heartbeat = 0;
    state.rx.reset();
    state.tx.reset();
    state.rx = grasp::Buffer(config.frameMax, config.framePlacement);
    state.tx = grasp::Buffer(config.frameMax, config.framePlacement);
    if (!state.rx.data() || !state.tx.data())
        return state.fail(Code::NoMemory, "AMQP frame buffer allocation failed");
    state.lastRx = state.lastTx = nowMs();
    const auto until = state.deadline();
    auto result = state.writeAll(ProtocolHeader, until);
    if (!result)
        return result;
    Reader reply({});
    result = state.awaitMethod(10, 10, 0, until, reply);
    if (!result)
        return result;
    std::uint8_t major = 0, minor = 0;
    FieldTableView serverProperties;
    std::string_view mechanisms, locales;
    if (!reply.u8(major) || !reply.u8(minor) || !reply.table(serverProperties, config.codecLimits) ||
        !reply.longstr(mechanisms) || !reply.longstr(locales) || !reply.finish() || major != 0 || minor != 9)
        return state.fail(Code::ProtocolError, "invalid AMQP connection.start");
    if (!tokenPresent(mechanisms, "PLAIN") || !tokenPresent(locales, "en_US"))
        return state.fail(Code::Unsupported, "broker does not offer PLAIN with en_US");
    std::array<std::uint8_t, 128> capsStorage{}, propertiesStorage{};
    TableBuilder capabilities(capsStorage, config.codecLimits);
    (void)capabilities.boolean("consumer_cancel_notify", true);
    (void)capabilities.boolean("connection.blocked", true);
    (void)capabilities.boolean("authentication_failure_close", true);
    TableBuilder properties(propertiesStorage, config.codecLimits);
    (void)properties.utf8("product", "ESP-OS AMQP");
    (void)properties.table("capabilities", capabilities.view());
    if (!capabilities.result())
        return state.fail(capabilities.result());
    if (!properties.result())
        return state.fail(properties.result());
    std::array<std::uint8_t, 512> authentication{};
    const auto authSize = credentials.username.size() + credentials.password.size() + 2;
    if (!credentials.username.empty())
        std::memcpy(authentication.data() + 1, credentials.username.data(), credentials.username.size());
    if (!credentials.password.empty())
        std::memcpy(authentication.data() + credentials.username.size() + 2, credentials.password.data(),
                    credentials.password.size());
    result = state.sendMethod(
        10, 11, 0,
        [&](Writer &w) {
            (void)w.table(properties.view(), config.codecLimits);
            (void)w.shortstr("PLAIN");
            (void)w.longstr(Bytes(authentication.data(), authSize));
            (void)w.shortstr("en_US");
        },
        until);
    wipe(authentication.data(), authentication.size());
    wipe(state.tx.data(), state.tx.size());
    if (!result)
        return result;
    result = state.awaitMethod(10, 30, 0, until, reply);
    if (!result)
        return result;
    std::uint16_t channelMax = 0, serverHeartbeat = 0;
    std::uint32_t serverFrame = 0;
    if (!reply.u16(channelMax) || !reply.u32(serverFrame) || !reply.u16(serverHeartbeat) || !reply.finish() ||
        (serverFrame != 0 && serverFrame < MinimumFrameMax))
        return state.fail(Code::ProtocolError, "invalid AMQP connection.tune");
    state.negotiatedFrame = serverFrame ? std::min(serverFrame, config.frameMax) : config.frameMax;
    state.heartbeat = config.heartbeatSeconds == 0 || serverHeartbeat == 0
                          ? std::max(config.heartbeatSeconds, serverHeartbeat)
                          : std::min(config.heartbeatSeconds, serverHeartbeat);
    result = state.sendMethod(
        10, 31, 0,
        [&](Writer &w) {
            (void)w.u16(1);
            (void)w.u32(state.negotiatedFrame);
            (void)w.u16(state.heartbeat);
        },
        until);
    if (!result)
        return result;
    state.negotiated = true;
    result = state.sendMethod(
        10, 40, 0,
        [&](Writer &w) {
            (void)w.shortstr(credentials.virtualHost);
            (void)w.shortstr("");
            (void)w.bit(false);
        },
        until);
    if (!result)
        return result;
    result = state.awaitMethod(10, 41, 0, until, reply);
    if (!result)
        return result;
    std::string_view reserved;
    if (!reply.shortstr(reserved) || !reply.finish())
        return state.fail(Code::ProtocolError, badProtocol);
    result = state.sendMethod(20, 10, 1, [](Writer &w) { (void)w.shortstr(""); }, until);
    if (!result)
        return result;
    result = state.awaitMethod(20, 11, 1, until, reply);
    if (!result)
        return result;
    Bytes channelId;
    if (!reply.longstr(channelId) || !reply.finish())
        return state.fail(Code::ProtocolError, badProtocol);
    state.active = state.channelOpen = true;
    return Result::success();
}

Result Client::close() noexcept {
    if (!connected()) {
        disconnect();
        return Result::success();
    }
    auto &state = *impl_;
    const auto until = state.deadline();
    auto result = state.sendMethod(
        10, 50, 0,
        [](Writer &w) {
            (void)w.u16(200);
            (void)w.shortstr("Goodbye");
            (void)w.u16(0);
            (void)w.u16(0);
        },
        until);
    if (result) {
        Reader reply({});
        result = state.awaitMethod(10, 51, 0, until, reply);
        if (result && !reply.finish())
            result = state.fail(Code::ProtocolError, badProtocol);
    }
    disconnect();
    return result;
}
Result Client::exchangeDeclare(std::string_view name, std::string_view type,
                               const ExchangeOptions &options) noexcept {
    if (!impl_)
        return Result::failure(Code::NoMemory, "AMQP client allocation failed");
    return impl_->rpcVoid(40, 10, 11, [&](Writer &w) {
        (void)w.u16(0);
        (void)w.shortstr(name);
        (void)w.shortstr(type);
        (void)w.bit(options.passive);
        (void)w.bit(options.durable);
        (void)w.bit(options.autoDelete);
        (void)w.bit(options.internal);
        (void)w.bit(false);
        (void)w.table(options.arguments, impl_->config.codecLimits);
    });
}
Result Client::exchangeDelete(std::string_view name, bool ifUnused) noexcept {
    if (!impl_)
        return Result::failure(Code::NoMemory, "AMQP client allocation failed");
    return impl_->rpcVoid(40, 20, 21, [&](Writer &w) {
        (void)w.u16(0);
        (void)w.shortstr(name);
        (void)w.bit(ifUnused);
        (void)w.bit(false);
    });
}
Result Client::exchangeBind(std::string_view destination, std::string_view source, std::string_view key,
                            FieldTableView arguments) noexcept {
    if (!impl_)
        return Result::failure(Code::NoMemory, "AMQP client allocation failed");
    return impl_->rpcVoid(40, 30, 31, [&](Writer &w) {
        (void)w.u16(0);
        (void)w.shortstr(destination);
        (void)w.shortstr(source);
        (void)w.shortstr(key);
        (void)w.bit(false);
        (void)w.table(arguments, impl_->config.codecLimits);
    });
}
Result Client::exchangeUnbind(std::string_view destination, std::string_view source, std::string_view key,
                              FieldTableView arguments) noexcept {
    if (!impl_)
        return Result::failure(Code::NoMemory, "AMQP client allocation failed");
    return impl_->rpcVoid(40, 40, 51, [&](Writer &w) {
        (void)w.u16(0);
        (void)w.shortstr(destination);
        (void)w.shortstr(source);
        (void)w.shortstr(key);
        (void)w.bit(false);
        (void)w.table(arguments, impl_->config.codecLimits);
    });
}
Result Client::queueDeclare(std::string_view name, QueueInfo &output, const QueueOptions &options) noexcept {
    if (!impl_)
        return Result::failure(Code::NoMemory, "AMQP client allocation failed");
    Reader reply({});
    auto result = impl_->rpc(
        50, 10, 11,
        [&](Writer &w) {
            (void)w.u16(0);
            (void)w.shortstr(name);
            (void)w.bit(options.passive);
            (void)w.bit(options.durable);
            (void)w.bit(options.exclusive);
            (void)w.bit(options.autoDelete);
            (void)w.bit(false);
            (void)w.table(options.arguments, impl_->config.codecLimits);
        },
        reply, impl_->deadline());
    if (!result)
        return result;
    QueueInfo info;
    std::string_view declared;
    if (!reply.shortstr(declared) || !reply.u32(info.messageCount) || !reply.u32(info.consumerCount) ||
        !reply.finish() || !info.name.assign(declared))
        return impl_->fail(Code::ProtocolError, badProtocol);
    output = info;
    return Result::success();
}
Result Client::queueDelete(std::string_view name, std::uint32_t *deleted, bool ifUnused,
                           bool ifEmpty) noexcept {
    if (!impl_)
        return Result::failure(Code::NoMemory, "AMQP client allocation failed");
    Reader reply({});
    auto result = impl_->rpc(
        50, 40, 41,
        [&](Writer &w) {
            (void)w.u16(0);
            (void)w.shortstr(name);
            (void)w.bit(ifUnused);
            (void)w.bit(ifEmpty);
            (void)w.bit(false);
        },
        reply, impl_->deadline());
    if (!result)
        return result;
    std::uint32_t count = 0;
    if (!reply.u32(count) || !reply.finish())
        return impl_->fail(Code::ProtocolError, badProtocol);
    if (deleted)
        *deleted = count;
    return Result::success();
}
Result Client::queuePurge(std::string_view name, std::uint32_t *purged) noexcept {
    if (!impl_)
        return Result::failure(Code::NoMemory, "AMQP client allocation failed");
    Reader reply({});
    auto result = impl_->rpc(
        50, 30, 31,
        [&](Writer &w) {
            (void)w.u16(0);
            (void)w.shortstr(name);
            (void)w.bit(false);
        },
        reply, impl_->deadline());
    if (!result)
        return result;
    std::uint32_t count = 0;
    if (!reply.u32(count) || !reply.finish())
        return impl_->fail(Code::ProtocolError, badProtocol);
    if (purged)
        *purged = count;
    return Result::success();
}
Result Client::queueBind(std::string_view queue, std::string_view exchange, std::string_view key,
                         FieldTableView arguments) noexcept {
    if (!impl_)
        return Result::failure(Code::NoMemory, "AMQP client allocation failed");
    return impl_->rpcVoid(50, 20, 21, [&](Writer &w) {
        (void)w.u16(0);
        (void)w.shortstr(queue);
        (void)w.shortstr(exchange);
        (void)w.shortstr(key);
        (void)w.bit(false);
        (void)w.table(arguments, impl_->config.codecLimits);
    });
}
Result Client::queueUnbind(std::string_view queue, std::string_view exchange, std::string_view key,
                           FieldTableView arguments) noexcept {
    if (!impl_)
        return Result::failure(Code::NoMemory, "AMQP client allocation failed");
    return impl_->rpcVoid(50, 50, 51, [&](Writer &w) {
        (void)w.u16(0);
        (void)w.shortstr(queue);
        (void)w.shortstr(exchange);
        (void)w.shortstr(key);
        (void)w.table(arguments, impl_->config.codecLimits);
    });
}
Result Client::basicQos(std::uint16_t prefetchCount, std::uint32_t prefetchSize, bool global) noexcept {
    if (!impl_)
        return Result::failure(Code::NoMemory, "AMQP client allocation failed");
    return impl_->rpcVoid(60, 10, 11, [&](Writer &w) {
        (void)w.u32(prefetchSize);
        (void)w.u16(prefetchCount);
        (void)w.bit(global);
    });
}
Result Client::consume(std::string_view queue, FixedString<255> &consumerTag,
                       const ConsumeOptions &options) noexcept {
    if (!impl_)
        return Result::failure(Code::NoMemory, "AMQP client allocation failed");
    Reader reply({});
    auto result = impl_->rpc(
        60, 20, 21,
        [&](Writer &w) {
            (void)w.u16(0);
            (void)w.shortstr(queue);
            (void)w.shortstr(options.consumerTag);
            (void)w.bit(options.noLocal);
            (void)w.bit(options.noAck);
            (void)w.bit(options.exclusive);
            (void)w.bit(false);
            (void)w.table(options.arguments, impl_->config.codecLimits);
        },
        reply, impl_->deadline());
    if (!result)
        return result;
    std::string_view tag;
    if (!reply.shortstr(tag) || !reply.finish() || !consumerTag.assign(tag))
        return impl_->fail(Code::ProtocolError, badProtocol);
    return Result::success();
}
Result Client::cancel(std::string_view consumerTag) noexcept {
    if (!impl_)
        return Result::failure(Code::NoMemory, "AMQP client allocation failed");
    Reader reply({});
    auto result = impl_->rpc(
        60, 30, 31,
        [&](Writer &w) {
            (void)w.shortstr(consumerTag);
            (void)w.bit(false);
        },
        reply, impl_->deadline());
    if (!result)
        return result;
    std::string_view tag;
    if (!reply.shortstr(tag) || !reply.finish() || tag != consumerTag)
        return impl_->fail(Code::ProtocolError, badProtocol);
    return Result::success();
}
Result Client::get(std::string_view queue, Message &output, bool noAck) noexcept {
    if (!impl_)
        return Result::failure(Code::NoMemory, "AMQP client allocation failed");
    auto &state = *impl_;
    auto available = state.ready();
    if (!available)
        return available;
    const auto until = state.deadline();
    state.getCompleted = false;
    state.getMessage = Message{};
    state.waitingGet = true;
    auto result = state.sendMethod(
        60, 70, 1,
        [&](Writer &w) {
            (void)w.u16(0);
            (void)w.shortstr(queue);
            (void)w.bit(noAck);
        },
        until);
    if (!result) {
        state.waitingGet = false;
        return result;
    }
    Reader reply({});
    std::uint16_t received = 0;
    result = state.awaitMethod(60, 71, 1, until, reply, 72, &received);
    if (!result) {
        state.waitingGet = false;
        return result;
    }
    if (received == 72) {
        std::string_view reserved;
        state.waitingGet = false;
        output = Message{};
        if (!reply.shortstr(reserved) || !reply.finish())
            return state.fail(Code::ProtocolError, badProtocol);
        return Result::failure(Code::Empty, "AMQP queue is empty");
    }
    state.incoming = Event{};
    std::string_view exchange, key;
    bool redelivered = false;
    if (!reply.u64(state.incoming.message.deliveryTag) || !reply.bit(redelivered) ||
        !reply.shortstr(exchange) || !reply.shortstr(key) ||
        !reply.u32(state.incoming.message.messagesRemaining) || !reply.finish() ||
        !state.incoming.message.exchange.assign(exchange) || !state.incoming.message.routingKey.assign(key)) {
        state.waitingGet = false;
        return state.fail(Code::ProtocolError, badProtocol);
    }
    state.incoming.message.redelivered = redelivered;
    state.contentKind = ClientImpl::ContentKind::Get;
    state.contentStage = ClientImpl::ContentStage::Header;
    while (!state.getCompleted) {
        FrameView frame;
        result = state.readFrame(frame, until);
        if (!result) {
            state.waitingGet = false;
            return result.code == Code::Timeout ? state.fail(result) : result;
        }
        result = state.dispatch(frame, until);
        if (!result) {
            state.waitingGet = false;
            return result;
        }
        if (nowMs() >= until) {
            state.waitingGet = false;
            return state.fail(Code::Timeout, "AMQP get deadline expired");
        }
    }
    state.waitingGet = false;
    output = std::move(state.getMessage);
    state.getCompleted = false;
    return Result::success();
}
Result Client::ack(std::uint64_t tag, bool multiple) noexcept {
    if (!impl_)
        return Result::failure(Code::NoMemory, "AMQP client allocation failed");
    auto ready = impl_->ready();
    if (!ready)
        return ready;
    if (tag == 0 && !multiple)
        return Result::failure(Code::InvalidArgument, "zero acknowledgement tag requires multiple=true");
    return impl_->sendMethod(
        60, 80, 1,
        [&](Writer &w) {
            (void)w.u64(tag);
            (void)w.bit(multiple);
        },
        impl_->deadline());
}
Result Client::reject(std::uint64_t tag, bool requeue) noexcept {
    if (!impl_)
        return Result::failure(Code::NoMemory, "AMQP client allocation failed");
    auto ready = impl_->ready();
    if (!ready)
        return ready;
    if (tag == 0)
        return Result::failure(Code::InvalidArgument, "reject requires a nonzero delivery tag");
    return impl_->sendMethod(
        60, 90, 1,
        [&](Writer &w) {
            (void)w.u64(tag);
            (void)w.bit(requeue);
        },
        impl_->deadline());
}
Result Client::nack(std::uint64_t tag, bool multiple, bool requeue) noexcept {
    if (!impl_)
        return Result::failure(Code::NoMemory, "AMQP client allocation failed");
    auto ready = impl_->ready();
    if (!ready)
        return ready;
    if (tag == 0 && !multiple)
        return Result::failure(Code::InvalidArgument,
                               "zero negative acknowledgement tag requires multiple=true");
    return impl_->sendMethod(
        60, 120, 1,
        [&](Writer &w) {
            (void)w.u64(tag);
            (void)w.bit(multiple);
            (void)w.bit(requeue);
        },
        impl_->deadline());
}
Result Client::recover(bool requeue) noexcept {
    if (!impl_)
        return Result::failure(Code::NoMemory, "AMQP client allocation failed");
    return impl_->rpcVoid(60, 110, 111, [&](Writer &w) { (void)w.bit(requeue); });
}
Result Client::confirmSelect() noexcept {
    if (!impl_)
        return Result::failure(Code::NoMemory, "AMQP client allocation failed");
    auto ready = impl_->ready();
    if (!ready)
        return ready;
    if (impl_->transactional)
        return Result::failure(Code::InvalidState,
                               "transactions and publisher confirms are mutually exclusive");
    if (impl_->confirms)
        return Result::success();
    auto result = impl_->rpcVoid(85, 10, 11, [](Writer &w) { (void)w.bit(false); });
    if (result) {
        impl_->confirms = true;
        impl_->nextSequence = 1;
    }
    return result;
}
Result Client::txSelect() noexcept {
    if (!impl_)
        return Result::failure(Code::NoMemory, "AMQP client allocation failed");
    auto ready = impl_->ready();
    if (!ready)
        return ready;
    if (impl_->confirms)
        return Result::failure(Code::InvalidState,
                               "transactions and publisher confirms are mutually exclusive");
    if (impl_->transactional)
        return Result::success();
    auto result = impl_->rpcVoid(90, 10, 11, [](Writer &) {});
    if (result)
        impl_->transactional = true;
    return result;
}
Result Client::txCommit() noexcept {
    if (!impl_)
        return Result::failure(Code::NoMemory, "AMQP client allocation failed");
    const auto ready = impl_->ready();
    if (!ready)
        return ready;
    if (!impl_->transactional)
        return Result::failure(Code::InvalidState, "AMQP transaction mode is not selected");
    return impl_->rpcVoid(90, 20, 21, [](Writer &) {});
}
Result Client::txRollback() noexcept {
    if (!impl_)
        return Result::failure(Code::NoMemory, "AMQP client allocation failed");
    const auto ready = impl_->ready();
    if (!ready)
        return ready;
    if (!impl_->transactional)
        return Result::failure(Code::InvalidState, "AMQP transaction mode is not selected");
    return impl_->rpcVoid(90, 30, 31, [](Writer &) {});
}
Result Client::publish(std::string_view exchange, std::string_view key, Bytes body,
                       const PublishOptions &options, PublishInfo *output) noexcept {
    if (output)
        *output = {};
    if (!impl_)
        return Result::failure(Code::NoMemory, "AMQP client allocation failed");
    auto &state = *impl_;
    auto ready = state.ready();
    if (!ready)
        return ready;
    if (body.size() > state.config.maxMessageBytes)
        return Result::failure(Code::MessageTooLarge, "outgoing message exceeds configured limit");
    const auto until = state.deadline();
    auto drained = state.drain(until);
    if (!drained)
        return drained;
    if (!state.channelFlow || state.blocked)
        return Result::failure(Code::FlowStopped, "broker has stopped AMQP publishing");

    // Validate both frames before emitting either one. The content header stays
    // in tx while the bounded method frame is encoded independently on stack.
    std::array<std::uint8_t, 528> methodStorage{};
    Writer publishMethod(
        MutableBytes(methodStorage).subspan(FrameHeaderBytes, methodStorage.size() - FrameOverhead));
    (void)publishMethod.u16(60);
    (void)publishMethod.u16(40);
    (void)publishMethod.u16(0);
    (void)publishMethod.shortstr(exchange);
    (void)publishMethod.shortstr(key);
    (void)publishMethod.bit(options.mandatory);
    (void)publishMethod.bit(false);
    if (!publishMethod.result())
        return publishMethod.result();
    Writer headerWriter(MutableBytes(state.tx.data<std::uint8_t>() + FrameHeaderBytes,
                                     state.negotiatedFrame - FrameOverhead));
    const auto headerResult = encodeContentHeader(
        headerWriter, ContentHeader{60, 0, body.size(), options.properties}, state.config.codecLimits);
    if (!headerResult)
        return headerResult;
    const auto headerSize = headerWriter.size();
    state.putFrameHeader(methodStorage, FrameType::Method, 1, publishMethod.size());
    PublishInfo info;
    if (state.confirms) {
        if (state.nextSequence == 0)
            return state.fail(Code::ResourceLimit, "publisher sequence space exhausted");
        info.sequence = state.nextSequence++;
        state.waitingSequence = info.sequence;
        state.confirmDone = state.confirmAck = state.confirmReturned = false;
        state.confirmReturnCode = 0;
    }
    auto result = state.writeAll(Bytes(methodStorage.data(), publishMethod.size() + FrameOverhead), until);
    if (!result) {
        state.waitingSequence = 0;
        return result;
    }
    result = state.sendPrepared(FrameType::Header, 1, headerSize, until);
    if (!result) {
        state.waitingSequence = 0;
        return state.fail(result);
    }
    for (std::size_t offset = 0; offset < body.size();) {
        const auto size = std::min<std::size_t>(body.size() - offset, state.negotiatedFrame - FrameOverhead);
        std::memcpy(state.tx.data<std::uint8_t>() + FrameHeaderBytes, body.data() + offset, size);
        result = state.sendPrepared(FrameType::Body, 1, size, until);
        if (!result) {
            state.waitingSequence = 0;
            return result;
        }
        offset += size;
        result = state.timers(until);
        if (!result) {
            state.waitingSequence = 0;
            return result;
        }
    }
    if (!state.confirms) {
        if (output)
            *output = info;
        return Result::success();
    }
    while (!state.confirmDone || state.contentStage != ClientImpl::ContentStage::None) {
        FrameView frame;
        result = state.readFrame(frame, until);
        if (!result) {
            state.waitingSequence = 0;
            return result.code == Code::Timeout ? state.fail(result) : result;
        }
        result = state.dispatch(frame, until);
        if (!result) {
            state.waitingSequence = 0;
            return result;
        }
        if (nowMs() >= until) {
            state.waitingSequence = 0;
            return state.fail(Code::Timeout, "publisher confirmation deadline expired");
        }
    }
    state.waitingSequence = 0;
    info.confirmed = true;
    info.acknowledged = state.confirmAck;
    info.returned = state.confirmReturned;
    info.returnCode = state.confirmReturnCode;
    if (output)
        *output = info;
    if (info.returned)
        return Result::failure(Code::Unroutable, "broker returned the mandatory publication");
    return info.acknowledged
               ? Result::success()
               : Result::failure(Code::Rejected, "broker negatively acknowledged the publication");
}
Result Client::poll(Event &output, std::uint32_t timeoutMs) noexcept {
    if (!impl_)
        return Result::failure(Code::NoMemory, "AMQP client allocation failed");
    auto &state = *impl_;
    auto ready = state.ready();
    if (!ready)
        return ready;
    const auto until = nowMs() + timeoutMs;
    const auto tick = state.timers(until);
    if (!tick)
        return tick;
    if (state.pop(output))
        return Result::success();
    for (unsigned frames = 0;; ++frames) {
        FrameView frame;
        auto result = state.readFrame(frame, until, timeoutMs == 0);
        if (!result)
            return result;
        result = state.dispatch(frame, until);
        if (!result && result.code == Code::Timeout && !state.active) {
            result.code = Code::TransportError;
            result.message = "AMQP control response write timed out";
        }
        if (!result)
            return result;
        if (state.pop(output))
            return Result::success();
        if ((timeoutMs == 0 && frames >= 63) || (timeoutMs > 0 && nowMs() >= until))
            return Result::failure(Code::Timeout, "no AMQP event available");
    }
}
} // namespace amqp
