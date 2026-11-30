# AMQP test suite

These tests exercise the actual Client, Codec and transport implementations.
They cover the supported AMQP 0-9-1 client profile; they do not claim exhaustive
protocol certification. The client has one externally serialized owner and no
background task. The suite does not treat concurrent calls to one client as a
supported use case.

See [recorded results and limits](VALIDATION.md), the [API guide](../docs/amqp.md),
and the [canonical examples](../examples/README.md).

## Native Windows

Install CMake, Ninja, Python 3 and Visual Studio C++ desktop tools. The wrapper
imports the compiler environment into its own process. It never installs tools.
From the ESPOS repository root:

```powershell
./ESPOS/components/amqp/tests/run_native.ps1 -VcVersion 14.44 -Jobs 2
```

The default build uses Winsock TCP and tests that an explicit TLS request returns
`Unsupported`; it never silently falls back to plaintext. `-CMake`, `-CTest`,
`-Python` and `-BuildDirectory` select nondefault tool or artifact paths.

## Native Linux and sanitizers

Install a C++20 compiler, CMake, Ninja and Python. Verified TLS also needs the
OpenSSL 3 development package and the `openssl` command for temporary test
certificates. The suite uses the normal system packages or explicitly supplied
CMake package paths, without downloads.

```sh
python3 ESPOS/components/amqp/tests/run_native.py --jobs 2
python3 ESPOS/components/amqp/tests/run_native.py \
  --build-dir ESPOS/build/amqp-linux-asan --jobs 2 --sanitizers --tls
```

Both production variants are compiled without C++ exception support. Release
assertions stay enabled. `--repeat N` repeats every CTest until failure, at most
N times. Each run writes `results.xml` in its build directory; the compiler log
and CTest `Testing/Temporary/LastTest.log` identify the exact checks performed.
Keep distinct build directories for different platforms and simultaneous builds.

## Independent wire oracle

The default suite is self-contained. To add the independent Pika oracle, install
the test-only Pika package separately and supply the directory containing it:

```sh
python3 ESPOS/components/amqp/tests/run_native.py --pika-path /path/to/test-packages
```

On Windows use `-PikaPath`. This enables a CTest which compares six complete
encoded wire vectors with Pika and checks all seventeen field tags against an
independent Python `struct` encoder. Requested but unavailable Pika fails the
test. See [the oracle source](codec_oracle.py) for documented Pika 1.3 decoder
limitations; those fields are compared against independent wire bytes instead
of adopting the decoder's incorrect semantic interpretation.

## Coverage

| Area | Checks |
| --- | --- |
| Codec | Integer and float boundaries, all seventeen field tags, UTF-8, tables/arrays/depth, bit packing, all fourteen Basic properties, frame headers/end markers, length/capacity and truncation boundaries |
| Malformed inputs | Fixed-seed random byte streams and structured mutations, malformed frame/content transitions, oversized message/frame declarations, inconsistent transport counts, bounded pending-event storage |
| Session | Fragmented handshake and binary messages, negotiation bounds, auth/security guards, routing/topology RPCs, async deliveries during RPC, zero-length bodies, partial polls, acknowledgments and cancellation |
| Controls | Heartbeat negotiation/transmission/expiry, flow/blocked notifications, mandatory returns, publisher ack/nack, confirm/transaction exclusion, transaction commit/rollback, broker/channel closes |
| Ownership | Stable body/property views after moves and later polls, 256 deterministic fragmented binary-message trials, 256 allocation-tracked connect/message/disconnect cycles |
| Allocation failure | Real Grasp ESP allocation layer with a fake heap: failed Pimpl, receive/transmit buffers, header metadata and message body; no credential transmission before buffer allocation succeeds; tracked buffers released |
| TCP | Independent Python loopback peer checks partial binary I/O, nonblocking read, move/close and remote EOF; owned peer threads are joined |
| Verified TLS | OpenSSL builds additionally check trusted DNS/IP certificates, untrusted roots, SAN mismatch and bounded stalled TLS handshake against Python SSL peers |
| Packaging | Metadata/license/documentation links and compilation of the canonical native example source |

Fault tests compile the real Client/Codec and real Grasp ESP platform with fake
SDK heap functions; the peer uses separate host allocations. This isolates the
library's fallible allocation paths, and is not proof of ESP hardware allocation
behavior. No mock replaces the production codec or client in native tests.

## ESP-IDF firmware

The [firmware fixture](firmware/main/main.cpp) uses the actual ESP-IDF build,
real Grasp storage and an independent scripted transport. It initializes no
network or physical display. [The runner](run_firmware.py) builds and optionally
runs a finite ESP32-S3 QEMU check, records logs/results and stops the QEMU child
it owns. Use an ESP-IDF environment and the repository's matching QEMU tools:

```sh
python ESPOS/components/amqp/tests/run_firmware.py --help
python ESPOS/components/amqp/tests/run_firmware.py --target esp32s3
python ESPOS/components/amqp/tests/run_firmware.py --target esp32p4 --build-only
```

ESP transport trust guards and provider compilation are tested without starting
Wi-Fi/Ethernet. Physical network, real-board latency, PSRAM execution, and
certificate-bundle/global-store connections need separate board validation.

## Explicit real-broker integration

`amqp_broker_cli` is built but never automatically run by CTest. It creates and
removes its own temporary exchange and exclusive queue on the selected broker.
Use a dedicated test account/vhost; command-line passwords are test credentials.
Run it only against a broker on which those writes are authorized:

```sh
amqp_broker_cli HOST PORT TLS_0_OR_1 CA_FILE_OR_DASH USER TEST_PASSWORD
amqp_broker_cli HOST PORT TLS_0_OR_1 CA_FILE_OR_DASH USER WRONG_TEST_PASSWORD auth-fail
```

It checks binary properties, confirm/get/ack, consume/cancel, purge, mandatory
returns, transaction rollback/commit on a second session, and graceful close.
TLS mode requires certificate and hostname verification. Plaintext is explicitly
opted into only for the specified test connection. The library defaults remain
verified TLS and refusal to transmit SASL PLAIN on an insecure transport.
