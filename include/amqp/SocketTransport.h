#pragma once
#include "Transport.h"
#include <Grasp.h>

namespace amqp {
struct SocketOptions {
    std::string_view host{"localhost"};
    std::uint16_t port{5671};
    bool tls{true};
    std::uint32_t connectTimeoutMs{10000};
    // OpenSSL PEM trust file. Empty means OpenSSL's configured system roots.
    std::string_view caFile{};
};
struct SocketTransportImpl;

// Native Winsock/POSIX transport. One caller serializes connect, I/O and close.
// Socket/TLS waits obey deadlines; OS hostname resolution may block separately.
// TLS always verifies peer trust and DNS/IP identity. It never falls back to TCP.
class SocketTransport final : public Transport {
    grasp::UniquePtr<SocketTransportImpl> impl_;
public:
    SocketTransport() noexcept;
    ~SocketTransport() noexcept override;
    SocketTransport(const SocketTransport&)=delete;
    SocketTransport& operator=(const SocketTransport&)=delete;
    SocketTransport(SocketTransport&&) noexcept;
    SocketTransport& operator=(SocketTransport&&) noexcept;
    [[nodiscard]] Result connect(const SocketOptions& options = {}) noexcept;
    [[nodiscard]] bool connected() const noexcept;
    [[nodiscard]] static bool tlsAvailable() noexcept;
    IoResult read(MutableBytes output,std::uint32_t timeoutMs) noexcept override;
    // A TLS write deadline closes the transport: an incomplete TLS record must
    // not be retried as different plaintext. Read timeouts preserve the session.
    IoResult write(Bytes input,std::uint32_t timeoutMs) noexcept override;
    void close() noexcept override;
    [[nodiscard]] bool isSecure() const noexcept override;
};
}
