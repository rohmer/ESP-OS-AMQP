# ESP-IDF verified-TLS AMQP example

This standalone example uses the ESP-OS `amqp` and `grasp` components. It creates
an exclusive server-named queue, enables publisher confirms, publishes JSON with
mandatory routing, retrieves and acknowledges the message, polls briefly for
heartbeats, and closes the connection. Success logs `AMQP_ESP_EXAMPLE_OK`.
It requires a reachable RabbitMQ-compatible AMQP 0-9-1 broker and real networking;
the example does not start a broker or alter broker configuration.

With an activated ESP-IDF environment:

```sh
cd ESPOS/examples/amqp/esp_idf
idf.py set-target esp32s3
idf.py menuconfig
idf.py build
idf.py -p YOUR_SERIAL_PORT flash monitor
```

In **Example Connection Configuration**, choose Wi-Fi or Ethernet and configure
your board/network. The helper comes from the installed SDK's
`examples/common_components/protocol_examples_common`; it owns the network
driver setup. ESP32-S3 has Wi-Fi; other targets require their supported network
hardware and SDK configuration. No NVS erase is performed on initialization
failure.

In **AMQP TLS example**, configure the DNS hostname, TLS port (default 5671),
username, password, and virtual host. Defaults deliberately refuse to connect.
The broker certificate must match the configured hostname. The default trust
source is the SDK public CA bundle. For a private broker, replace
`main/trusted_ca.pem` with its trusted PEM CA certificate and choose the embedded
CA option; configuration rejects the placeholder. The public certificate is
embedded with its trailing NUL. There is no certificate-verification bypass,
plaintext mode, or TLS-to-TCP fallback.

The demonstration credentials are compiled into the firmware and can appear in
local build configuration. Use a dedicated restricted broker account and keep
those local files private. Production applications should retrieve credentials
from their chosen protected provisioning store. A password hash cannot replace
the password required by SASL PLAIN over TLS.

Certificate validation needs a correct system clock. If no recent clock exists,
this example waits at most 15 seconds for SNTP and fails rather than ignoring
certificate dates. Ordinary SNTP does not authenticate time; production devices
must apply a trusted time policy appropriate to their deployment. Networking
remains active during TLS so the SDK's normal Wi-Fi entropy source is available;
applications using a different network/entropy setup own the SDK entropy
prerequisites.

`Client` is called only from `app_main`; it creates no background task and borrows
the `EspTransport`. Keep the transport alive longer than the client. RPCs service
heartbeats while waiting, and idle application code must call `poll` regularly.
Here, `poll(event, 250)` runs for six seconds. A normal `Code::Timeout` is harmless;
heartbeat, protocol, or transport failures close the session. Do not block this
owner for longer than the negotiated heartbeat interval. The message owns its
body and property metadata independently of subsequent polls.

The demo bounds frame storage at 8 KiB per RX/TX buffer and message/event bodies
at 16 KiB. TLS, networking, and the SDK own additional memory outside these
budgets. Grasp places control/frame storage in internal RAM and prefers PSRAM
for message bodies when available, with checked internal fallback.
The defaults reserve a 1500 KiB application partition for the networking/TLS build;
adjust the flash size and partition table for your board when needed.
