# AMQP for ESP-OS

A C++20 **AMQP 0-9-1 client** for RabbitMQ, with a transport-independent session,
bounded binary codec, ESP-IDF ESP-TLS transport, and native TCP / optional
OpenSSL 3 transport. Library-owned dynamic storage uses **Grasp**.

This is an embedded client profile: **one connection and channel 1**, one
externally serialized owner, and explicit polling. It is not an AMQP 1.0
implementation or a broker. TLS verification is enabled by default; SASL PLAIN
over unencrypted transports requires an explicit configuration opt-in.

- [API and integration guide](docs/amqp.md)
- [Native and ESP-IDF examples](examples/README.md)
- [Tests and reproducible validation](tests/README.md)
- [Specification references](SPECIFICATION.json)
- [MIT license](LICENSE.md)

Implemented operations include exchange and queue declaration/binding/deletion,
purge, QoS, publish, get, consume/cancel, consumer ack/reject/nack/recover,
publisher confirms, transactions, heartbeats, flow and blocked notifications,
mandatory returns, broker closes, and all Basic content properties. Confirms
and transactions are mutually exclusive. Incoming messages own their data.

Add `REQUIRES amqp` to an ESP-IDF component, or use CMake target `amqp::amqp`
on native hosts. The component is opt-in and does not start a network service
as part of ESP-OS boot.
