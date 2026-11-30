# AMQP validation record

Recorded on 2026-11-26. These are observed results for this source tree, not a
claim of AMQP certification or proof of all possible failures.

| Environment | Observed result | Artifacts beneath `ESPOS/build` |
| --- | --- | --- |
| Windows x64, MSVC 19.44, Release, exceptions disabled in library, TLS off | **12/12 CTests passed**, including independent Pika 1.3.2 oracle; canonical example source compiled | `amqp-native-final.log`, `amqp-native/results.xml`, `amqp-native/Testing/Temporary/LastTest.log` |
| Linux GCC 15, OpenSSL 3.5.5, ASan+UBSan, strict compiler warnings | **13/13 CTests passed**, including Pika oracle and all five verified/rejected/deadline TLS peer cases | `amqp-linux-asan/ctest-final.log`, `amqp-linux-asan/results.xml` |
| Real RabbitMQ 4.0.5, native Linux ASan binary, explicit TCP test opt-in | **19 broker checks passed** | `amqp-linux-asan/broker-auth-recheck.log` |
| Real RabbitMQ 4.0.5, native Linux ASan binary, verified TLS | **19 broker checks passed**, plus **2 authentication-failure checks** with incorrect test credentials | `amqp-linux-asan/broker-auth-recheck.log` |
| Canonical native example, Linux GCC 15 with warnings as errors | Built and completed both TCP and verified TLS round trips | `amqp-example-linux/runner.log` |
| Canonical networked ESP-IDF example, configured ESP32-S3 endpoint (build only) | Full AMQP/TLS image linked, 982752 bytes; private-CA branch compiled and shipped placeholder correctly rejected | `amqp-example-s3/configured-build.log`, `amqp-example-s3/private-ca-compile.log`, `amqp-example-s3/private-ca-placeholder-check.log` |
| ESP32-S3, ESP-IDF 6.1, finite QEMU execution, actual Grasp storage | **605 checks passed**, including 20 ownership cycles and exact heap guard; owned QEMU process stopped | `amqp-qa-esp32s3/qemu.log` |
| ESP32-P4, ESP-IDF 6.1 | Full firmware compile and link passed, including all four production source files | `amqp-firmware-p4-runner.log` |
| Fresh minimal ESP32-S3 project from the normal Project Creator executable | Exported AMQP component compiled and booted in QEMU; all 13 production file hashes match, tests excluded, Grasp included without Vault/Aspect | Workspace `build/amqp-export-qa/amqp-consumer/amqp-export-verification.json`, `build/amqp-export-qa/consumer-build.log`, `build/amqp-export-qa/amqp-consumer/build-smoke/qemu.log` |
| ESP-OS Project Creator GeneratorTests, Windows | **1/1 CTest passed** in 96.24 seconds, including AMQP export inclusion/exclusion assertions; two symlink fixtures explicitly skipped because Windows symlink privilege was unavailable | `project-creator/Testing/Temporary/LastTest.log`, `project-creator/amqp-generator-results.xml` |

The Windows native run includes 59,679 codec checks, 184,142 fixed-seed malformed
or structured mutation cases, 998 handshake/I/O/message checks, 102 additional
protocol/heartbeat checks, 1,819 fault/lifetime checks and 2,304 seeded stress
checks. Counts describe individual suite assertions/cases, not unique protocol
requirements. The optional oracle matched six complete Pika wire vectors and
an independent Python encoder for all seventeen typed field tags.

The final Project Creator generator run used its normal 120-second test limit
and a temporary directory outside OneDrive. An earlier run in OneDrive hit a
Windows sharing/access error while renaming a fixture source directory; it did
not pass. Moving this test's temporary files avoided the observed sharing lock.
The two unavailable symlink fixtures remain skipped rather than counted as
tested. A separate deterministic, no-network package check followed seventeen
local documentation links across seven shipped documents successfully.

The final firmware fixture reported internal heap free bytes **379,276 before and
after** its ownership cycles and stack minimum free **4,848 bytes** from its
16,384-byte main-task stack. These values belong to this instrumented fixture
in QEMU; they are not general library RAM requirements or physical-board
latency measurements. PSRAM was disabled. Transport negative trust guards and
actual SDK provider compilation passed; the firmware did not initialize a
network or perform a board TLS handshake.

The temporary RabbitMQ server used an isolated loopback test account and its
own generated certificate/state. Broker integration tested real frames,
properties, confirms, delivery acknowledgments, consume/cancel, mandatory
returns and transactions. It did not modify an existing broker service. The
owned broker and Erlang children were stopped after validation; recorded state
marks the temporary service inactive.

Outstanding hardware validation: actual Wi-Fi/Ethernet I/O on a board, TLS
certificate-bundle/global-CA-store connections, PSRAM placement,
long-running broker reconnect scenarios and latency/resource measurements on
physical hardware. OS/SDK DNS lookup can block outside socket/TLS deadlines;
the transport headers and API guide document this limitation.
