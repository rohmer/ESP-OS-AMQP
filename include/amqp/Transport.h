#pragma once
#include "Types.h"

namespace amqp {
enum class IoCode : std::uint8_t { Ok, Timeout, Closed, Error };
struct IoResult {
    IoCode code{IoCode::Ok};
    std::size_t count{0};
};

// One owner serializes every use. A transport is connected separately, before
// Client::connect(), and must outlive the client or its explicit disconnect().
// Short counts are valid, including progress accompanying a Timeout. Counts
// must never exceed the span size. timeoutMs==0 means a nonblocking attempt.
class Transport {
  public:
    virtual ~Transport() = default;
    virtual IoResult read(MutableBytes output, std::uint32_t timeoutMs) noexcept = 0;
    virtual IoResult write(Bytes input, std::uint32_t timeoutMs) noexcept = 0;
    virtual void close() noexcept = 0;
    [[nodiscard]] virtual bool isSecure() const noexcept = 0;
};
} // namespace amqp
