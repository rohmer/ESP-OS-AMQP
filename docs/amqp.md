# AMQP 0-9-1

ESP-OS includes an original C++20 AMQP **0-9-1 client** in
[`components/amqp`](../README.md), intended for RabbitMQ and
embedded applications. It uses Grasp for library-owned dynamic memory and
returns explicit `amqp::Result` errors. It compiles without C++ exceptions.
The implementation follows the official wire specification and RabbitMQ's
published errata; [SPECIFICATION.json](../SPECIFICATION.json)
records reference URLs and downloaded specification hashes.

## Build and connect

ESP-IDF / generated ESP-OS component:

```cmake
idf_component_register(SRCS "main.cpp" INCLUDE_DIRS "." REQUIRES amqp)
target_compile_features(${COMPONENT_LIB} PUBLIC cxx_std_20)
```

Native CMake:

```cmake
set(AMQP_NATIVE_TLS ON CACHE BOOL "Enable verified OpenSSL 3 TLS")
add_subdirectory(path/to/ESPOS/components/amqp amqp)
target_link_libraries(my_application PRIVATE amqp::amqp)
```

The component pulls in Grasp. Native TLS requires OpenSSL 3 development files;
native TCP without TLS only needs Winsock or POSIX sockets. ESP-IDF uses ESP-TLS
and lwIP. Wrong-platform adapters return `Unsupported`. Platform SDK, TLS, and
socket resources retain their provider's allocation/release contracts.

```cpp
#include <Amqp.h>
#include <amqp/EspTransport.h>

// First initialize the application network and the SDK TLS prerequisites.
amqp::EspTransport transport; // Must outlive client.
amqp::EspOptions options;
options.host = "broker.example.com";
options.useCertificateBundle = true; // Enable SDK certificate bundle in menuconfig.
auto result = transport.connect(options); // Verified TLS, port 5671.
if (!result) return;

amqp::Client client;
amqp::Config config;
config.maxMessageBytes = 16384;
config.maxQueuedBytes = 32768;
result = client.connect(transport, {"device-user", "secret-from-secure-storage", "/"}, config);
if (!result) return;
// Use the client from this one task, and check every returned Result.
```

For native hosts use `amqp::SocketTransport` and `SocketOptions`. Its
`caFile` is an optional PEM trust file; empty uses OpenSSL's configured system
roots. ESP-TLS requires exactly one explicit trust source: `caCertificate`,
`useGlobalCaStore`, or `useCertificateBundle`. PEM bytes include the terminating
NUL; DER is supported. The adapter copies supplied CA bytes through teardown.
Both TLS adapters verify peer identity; there is no verification-disable flag
or automatic plaintext fallback. The application owns network setup, time
synchronization, credentials, and SDK entropy prerequisites. Hostname lookup
uses the operating system resolver and may block separately from the socket
connection timeout.

For local test-only plaintext, set the transport's `tls=false`, select its TCP
port, and set `Config::allowInsecurePlaintext=true`. Otherwise `Client::connect`
rejects SASL PLAIN on an insecure transport. Credentials and the virtual host
must be valid UTF-8 without embedded NUL, at most 255 bytes each. SASL PLAIN is
the supported authentication mechanism; authentication data is cleared from
temporary library buffers after transmission.

## Publish and receive

```cpp
amqp::QueueInfo queue;
amqp::QueueOptions queueOptions;
queueOptions.exclusive = true;
auto result = client.queueDeclare("", queue, queueOptions); // Broker chooses name.
if (!result) return;
result = client.confirmSelect();
if (!result) return;

amqp::PublishOptions publish;
publish.mandatory = true;
publish.properties.contentType = "text/plain; charset=utf-8";
publish.properties.deliveryMode = std::uint8_t{1};
amqp::PublishInfo confirmation;
result = client.publish("", queue.name.view(), amqp::bytes("Hello"), publish, &confirmation);
if (!result) return;

amqp::Message message;
result = client.get(queue.name.view(), message); // Manual acknowledgement by default.
if (result.code == amqp::Code::Empty) { /* Queue currently empty; not a disconnect. */ }
else if (!result) return;
else {
    // Process message.body() and message.properties() before acknowledging.
    result = client.ack(message.deliveryTag);
    if (!result) return;
}
```

Publishing handles arbitrary binary bodies and fragments them into negotiated
frames. Header properties are optional: absence and an explicitly empty value
are preserved. A publisher confirm reports the broker's acknowledgement of
that publish; consumer acknowledgement is a separate operation. Neither
implies that an external side effect happened exactly once. A connection error
after transmitting a publish can leave its outcome unknown. Applications must
choose their own retry, idempotency, and deduplication policy.

After `confirmSelect`, `publish` waits for that single publish's ack/nack and
fills `PublishInfo`. A mandatory unroutable publish returns `Unroutable` and
queues an owned `Returned` event. `Rejected` reports a publisher nack. Without
confirm mode, a successful publish means its frames were written; it does not
mean the broker accepted/routed the message. `txSelect`, `txCommit`, and
`txRollback` provide broker transactions instead; confirms and transactions
cannot be selected together on this channel.

For a consumer, call `basicQos(1)`, then `consume(queue, consumerTag)`, and
process `poll(event, timeoutMs)` results. `Delivery` contains an owned message;
ack, reject, or nack its delivery tag after processing. `multiple=true` applies
to delivery tags up to the supplied tag on this channel. Set `noAck` only when
loss without redelivery is acceptable. `cancel(tag)` stops a consumer;
`ConsumerCancelled` reports broker-initiated cancellation. Avoid indefinite
requeue loops. The [complete native example](../examples/native/main.cpp)
shows confirms, consuming, acknowledgement, cancellation, and cleanup.

The main operations are synchronous; successful topology methods wait for the
broker's corresponding `*-ok` reply. This API does not expose `no-wait` RPCs.

| API | Purpose and notable parameters |
| --- | --- |
| `exchangeDeclare(name, type, options)` | Declare or passively check a direct/topic/fanout/headers exchange; durable/auto-delete/internal flags and argument table. |
| `exchangeDelete(name, ifUnused)` | Delete an exchange with an optional broker-side unused check. |
| `exchangeBind` / `exchangeUnbind` | RabbitMQ exchange-to-exchange bindings, with destination, source, routing key and arguments. |
| `queueDeclare(name, info, options)` | Declare/check a queue; empty name asks the broker to choose one. Returns name, ready-message count and consumer count. |
| `queueBind` / `queueUnbind` | Bind/unbind queue, exchange, routing key and optional argument table. |
| `queuePurge(name, count)` | Remove ready messages and optionally return the broker's count. |
| `queueDelete(name, count, ifUnused, ifEmpty)` | Delete with optional safety conditions and count output. |
| `basicQos(count, size, global)` | Set prefetch; broker support determines nonzero byte limits and global semantics. |
| `consume(queue, tag, options)` / `cancel(tag)` | Begin/end delivery events; empty requested tag lets the broker generate it. |
| `get(queue, message, noAck)` | Fetch one message; `Empty` means no ready message. |
| `ack(tag, multiple)` / `reject(tag, requeue)` / `nack(tag, multiple, requeue)` | Settle delivered messages; `nack` is the RabbitMQ extension. |
| `recover(requeue)` | Request redelivery of unacknowledged messages. |
| `confirmSelect` / `publish` | Enable synchronous publisher confirmation and publish binary content. |
| `txSelect` / `txCommit` / `txRollback` | Select and manage a transaction instead of publisher confirms. |
| `poll(event, timeoutMs)` | Service wire traffic and heartbeats; return an owned asynchronous event. |
| `close` / `disconnect` | Protocol close handshake / immediate teardown. |

`passive` declarations check existing topology and may cause the broker to
close the channel if it does not exist or its attributes differ. The client
then closes its sole connection; inspect `brokerReply()` and reconnect before
issuing more work. Default exchanges and reserved broker names retain broker
rules; the library does not circumvent permissions or topology restrictions.

## Polling, concurrency, and lifetime

The client supports **one connection with channel 1** and multiple consumer
tags on that channel. Every client/transport operation and destruction must be
serialized by one owner. It creates no tasks or worker threads and performs no
automatic reconnection, topology restoration, resubscription, or replay.
Construct the transport before the client and keep it alive and unmoved until
the client disconnects. The client borrows it and closes it on disconnect or a
fatal error. Destroying or moving a borrowed transport is invalid.

Call `poll` frequently even when idle. Negotiated heartbeats are sent after
half the negotiated interval without outbound traffic; lack of inbound
traffic for a full interval ends the connection with `HeartbeatTimeout`.
Negotiation uses the minimum nonzero proposal, or the maximum if either side
proposes zero; both zero disables heartbeats. A blocked application task cannot
service heartbeats. Use bounded polls and bounded application work.

An ordinary `poll` `Timeout` is nonfatal and retains partial frames/content.
`get` `Empty` is also nonfatal. RPC timeouts, failed/partial writes, malformed
frames, broker/channel closes, and receive resource-limit failures close the
connection rather than silently lose content. `brokerReply()` retains a
broker's reply code, class, method, and bounded text. `close()` performs the
protocol close handshake; `disconnect()` immediately tears down the transport
and owned state. To recover, reconnect the transport then call `connect` again.

During RPCs, asynchronous deliveries, returns, flow/blocked notices and consumer
cancellations are queued for later polling. `ChannelFlow` and
`ConnectionBlocked` stop new publishing with `FlowStopped` until resumed;
continue polling to receive the corresponding update. Publisher confirmation
events can also be observed when appropriate. The bounded event queue prevents
unlimited buffering and closes on overflow. No callback runs unexpectedly from
a second task.

`Message` and `Event` are move-only. A message owns its body and property backing
storage; its views survive later network reads and moves to a new owner. They
expire when that owner is overwritten or destroyed. Moving clears the source's
property views. Received exchange/routing-key/consumer-tag strings have fixed
255-byte storage. Caller-provided outgoing strings, body spans, and field-table
views must remain valid until the synchronous operation returns. Codec-only
views borrow their input buffer and have its lifetime.

## Memory and wire limits

Defaults are deliberately bounded; tune them to measured application needs:

| Setting | Default | Meaning |
| --- | ---: | --- |
| `frameMax` | 8192 bytes | Total frame size, including 8-byte overhead; minimum 4096, hard maximum 1 MiB. |
| `maxMessageBytes` | 65536 bytes | Maximum complete incoming or outgoing body; hard maximum 16 MiB. |
| `maxQueuedBytes` | 65536 bytes | Budget for retained incoming body **and property storage**, not only payloads. |
| `pendingEvents` | 4 | Maximum queued asynchronous events; configurable 1–4. |
| `rpcTimeoutMs` | 10000 | RPC deadline. |
| `heartbeatSeconds` | 30 | Proposal, negotiated with broker. |
| `framePlacement` | Internal | Receive/transmit frames and received property storage placement. |
| `bodyPlacement` | PreferExternal | Received message bodies prefer PSRAM with internal fallback. |

The session object, transmit and receive frames, current incoming message,
pending events and externally retained messages are distinct memory users.
Queue budgets are not a total heap limit; an application retaining messages
outside the client owns their additional memory. A payload equal to the queue
budget can exceed it after metadata is counted. Use `RequireExternal` if PSRAM
is mandatory; allocation failure returns `NoMemory`. Size/body/count overflow
is rejected before allocating or transmitting an impossible frame. Do not use
this API from an ISR or cache-disabled context. No global allocator is replaced.

Default codec limits are nesting depth 16 (hard cap 32), table/array bytes 65536, string bytes
1048576, and 4096 values. Lower limits can constrain untrusted metadata. No
recursive unbounded allocations are performed by the codec. Its readers and
writers work with caller buffers, validate bounds/UTF-8/bit packing/property
flags, and retain sticky errors. Frame integers are network byte order.

## Field tables and binary codec

```cpp
std::uint8_t storage[128]{};
amqp::TableBuilder table(storage);
if (!table.utf8("device", "panel-1") || !table.signed32("attempt", 2)) return;
amqp::PublishOptions options;
options.properties.headers = table.view();
// Keep storage alive until publish returns.
```

`FieldTableView` and `FieldArrayView` contain entry bytes **without** their
outer 32-bit length. `Writer::table/array` supply that length; `Reader` removes
it. The builder/validator supports booleans, signed and unsigned 8/16/32-bit
values, signed 64-bit values, float/double, decimal, UTF-8, binary, timestamps,
nested tables/arrays, and void. RabbitMQ errata determine ambiguous type tags;
`s` means signed 16-bit and `l` means signed 64-bit. There is no unsigned 64-bit
integer table type; timestamps use their own unsigned 64-bit tag. All 14 Basic
properties are supported. See public `Types.h`/`Codec.h` for allocation-free
frame, content-header, property, table-reader and writer APIs.

## Scope and validation

This client does not implement AMQP 1.0, multiple channels, server-side broker
behavior, SASL challenge-response mechanisms other than PLAIN, streaming bodies
larger than the configured whole-message budget, connection multiplexing,
automatic recovery, or background keepalive. Unsupported/malformed incoming
methods fail explicitly. An application must choose queue durability, message
persistence, broker permissions, trust roots, acknowledgement policy, and
failure recovery appropriate to its data.

See [tests/README.md](../tests/README.md) for native, malformed
input, scripted peer, independent wire-oracle, broker, and firmware checks.
Validation is a reproducible test suite, not a claim of full protocol
certification or measured physical-board performance.

Primary protocol references: [AMQP 0-9-1 specification](https://www.rabbitmq.com/resources/specs/amqp0-9-1.pdf),
[extended method XML](https://www.rabbitmq.com/resources/specs/amqp0-9-1.extended.xml),
[RabbitMQ errata](https://www.rabbitmq.com/amqp-0-9-1-errata),
[publisher confirms and consumer acknowledgements](https://www.rabbitmq.com/docs/confirms),
and [heartbeats](https://www.rabbitmq.com/docs/heartbeats).
