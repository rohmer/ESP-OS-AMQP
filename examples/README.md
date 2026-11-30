# AMQP examples

These examples use the ESP-OS AMQP **0-9-1** client and a RabbitMQ broker.
They create a server-named exclusive queue, publish a message with a publisher
confirm, consume it, acknowledge it, and remove the temporary queue. Existing
application queues are not purged. See [the library guide](../docs/amqp.md)
for limits, memory ownership, heartbeats, and failure handling.

## Native Windows / Linux

Requires CMake 3.22+, a C++20 compiler, and OpenSSL 3 development files for TLS.
From the ESP-OS repository root:

```sh
cmake -S ESPOS/examples/amqp/native -B ESPOS/build/amqp-example -DAMQP_NATIVE_TLS=ON
cmake --build ESPOS/build/amqp-example --config Release
```

Set `AMQP_HOST`, `AMQP_PORT`, `AMQP_USER`, `AMQP_PASSWORD`, `AMQP_VHOST`, and
optionally `AMQP_CA_FILE` in the launching environment, then run `amqp_example`
(under `Release/` for multi-configuration generators). Defaults are
`localhost:5671`, `guest`/`guest`, and `/`; RabbitMQ normally restricts its guest
account to local connections. TLS verifies the certificate chain and host name;
`AMQP_CA_FILE` supplies a PEM CA file for a private broker. Empty uses OpenSSL's
configured system trust. Do not put production credentials in source control.

For an explicitly trusted local test broker without TLS:

```sh
cmake -S ESPOS/examples/amqp/native -B ESPOS/build/amqp-example-tcp -DAMQP_NATIVE_TLS=OFF
cmake --build ESPOS/build/amqp-example-tcp --config Release
# Defaults to localhost:5672 only with this explicit argument:
ESPOS/build/amqp-example-tcp/amqp_example --plaintext
```

On Windows, use the generated `.exe` path. A build without native TLS reports
`Unsupported` when asked to use TLS; it never silently changes to plaintext.

## ESP-IDF / ESP-OS

See [esp_idf](esp_idf/README.md) for the network-connected firmware example.
In an existing generated ESP-OS project, add `amqp` to the calling component's
`REQUIRES`, include `<Amqp.h>` and `<amqp/EspTransport.h>`, then connect after
your network and TLS clock/entropy prerequisites are ready. The library does
not start Wi-Fi or create a background task.
