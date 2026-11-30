#pragma once
#include "Transport.h"
#include <Grasp.h>

namespace amqp {
struct EspOptions {
    std::string_view host{};
    std::uint16_t port{5671};
    bool tls{true};
    std::uint32_t connectTimeoutMs{10000};
    // PEM must include its trailing NUL; DER is also supported by ESP-TLS.
    // The adapter copies this buffer and owns it through connection teardown.
    Bytes caCertificate{};
    bool useGlobalCaStore{false};
    bool useCertificateBundle{false};
};
struct EspTransportImpl;

// ESP-IDF ESP-TLS adapter. The application initializes networking and maintains
// the SDK's entropy prerequisites. TLS requires an explicit trusted CA source;
// certificate/hostname verification cannot be disabled by this API.
class EspTransport final : public Transport {
    grasp::UniquePtr<EspTransportImpl> impl_;
public:
    EspTransport() noexcept;
    ~EspTransport() noexcept override;
    EspTransport(const EspTransport&)=delete;
    EspTransport& operator=(const EspTransport&)=delete;
    EspTransport(EspTransport&&) noexcept;
    EspTransport& operator=(EspTransport&&) noexcept;
    [[nodiscard]] Result connect(const EspOptions& options) noexcept;
    [[nodiscard]] bool connected() const noexcept;
    IoResult read(MutableBytes output,std::uint32_t timeoutMs) noexcept override;
    IoResult write(Bytes input,std::uint32_t timeoutMs) noexcept override;
    void close() noexcept override;
    [[nodiscard]] bool isSecure() const noexcept override;
};
}
