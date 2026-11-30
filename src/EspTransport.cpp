#include "amqp/EspTransport.h"

#if defined(ESP_PLATFORM)
#include "esp_timer.h"
#include "esp_tls.h"
#include "freertos/FreeRTOS.h"
#include "freertos/task.h"
#include "lwip/sockets.h"
#if CONFIG_MBEDTLS_CERTIFICATE_BUNDLE
#include "esp_crt_bundle.h"
#endif
#include <algorithm>
#include <array>
#include <cerrno>
#include <climits>
#include <cstring>
#include <limits>

namespace amqp {
namespace {
std::uint64_t nowMs() noexcept {return static_cast<std::uint64_t>(esp_timer_get_time()/1000);}
std::uint32_t remaining(std::uint64_t deadline) noexcept {const auto now=nowMs();return now>=deadline?0:static_cast<std::uint32_t>(deadline-now);}
enum class Ready {Yes,Timeout,Error};
Ready waitSocket(int socket,bool write,std::uint64_t deadline) noexcept {
    if(socket<0 || socket>=FD_SETSIZE)return Ready::Error;
    for(;;) {
        fd_set reads,writes,errors;FD_ZERO(&reads);FD_ZERO(&writes);FD_ZERO(&errors);
        FD_SET(socket,write?&writes:&reads);FD_SET(socket,&errors);
        const auto left=remaining(deadline);timeval timeout{static_cast<time_t>(left/1000),static_cast<suseconds_t>((left%1000)*1000)};
        const auto result=select(socket+1,&reads,&writes,&errors,&timeout);
        if(result>0)return Ready::Yes;
        if(result==0)return Ready::Timeout;
        if(errno!=EINTR)return Ready::Error;
        if(nowMs()>=deadline)return Ready::Timeout;
    }
}
}
struct EspTransportImpl {
    esp_tls_t* tls{nullptr};
    esp_tls_cfg_t config{};
    grasp::Buffer ca;
    std::array<char,254> host{};
    int socket{-1};
    bool connected{false},secure{false};
    ~EspTransportImpl() noexcept {release();}
    void release() noexcept {
        if(tls){(void)esp_tls_conn_destroy(tls);tls=nullptr;}
        ca.reset();config={};host.fill('\0');socket=-1;connected=false;secure=false;
    }
};
EspTransport::EspTransport() noexcept:impl_(grasp::makeUnique<EspTransportImpl>(grasp::Placement::Internal)){}
EspTransport::~EspTransport() noexcept=default;
EspTransport::EspTransport(EspTransport&&) noexcept=default;
EspTransport& EspTransport::operator=(EspTransport&&) noexcept=default;
void EspTransport::close() noexcept {if(impl_)impl_->release();}
bool EspTransport::connected() const noexcept{return impl_ && impl_->connected;}
bool EspTransport::isSecure() const noexcept{return connected() && impl_->secure;}
Result EspTransport::connect(const EspOptions& options) noexcept {
    close();
    if(!impl_)return Result::failure(Code::OutOfMemory,"ESP transport allocation failed");
    if(options.host.empty() || options.host.size()>253 || options.host.find('\0')!=std::string_view::npos || !options.port || (!options.caCertificate.data() && !options.caCertificate.empty()) || options.caCertificate.size()>std::numeric_limits<unsigned>::max())
        return Result::failure(Code::InvalidArgument,"invalid ESP endpoint or certificate buffer");
    const auto trustSources=static_cast<unsigned>(!options.caCertificate.empty())+static_cast<unsigned>(options.useGlobalCaStore)+static_cast<unsigned>(options.useCertificateBundle);
    if(options.tls && trustSources!=1)return Result::failure(Code::InvalidArgument,"TLS requires exactly one CA trust source");
#if !CONFIG_MBEDTLS_CERTIFICATE_BUNDLE
    if(options.tls && options.useCertificateBundle)return Result::failure(Code::Unsupported,"SDK certificate bundle support is disabled");
#endif
    if(options.tls && !options.caCertificate.empty()) {
        impl_->ca=grasp::Buffer(options.caCertificate.size(),grasp::Placement::Internal);
        if(!impl_->ca.data())return Result::failure(Code::OutOfMemory,"CA certificate allocation failed");
        std::memcpy(impl_->ca.data(),options.caCertificate.data(),options.caCertificate.size());
    }
    std::memcpy(impl_->host.data(),options.host.data(),options.host.size());
    impl_->config.non_block=true;
    impl_->config.timeout_ms=static_cast<int>(std::max<std::uint32_t>(1,std::min<std::uint32_t>(options.connectTimeoutMs,INT_MAX)));
    impl_->config.is_plain_tcp=!options.tls;
    impl_->config.skip_common_name=false;
    impl_->config.common_name=impl_->host.data();
    if(options.tls) {
        impl_->config.cacert_buf=impl_->ca.data<unsigned char>();
        impl_->config.cacert_bytes=static_cast<unsigned>(impl_->ca.size());
        impl_->config.use_global_ca_store=options.useGlobalCaStore;
#if CONFIG_MBEDTLS_CERTIFICATE_BUNDLE
        if(options.useCertificateBundle)impl_->config.crt_bundle_attach=esp_crt_bundle_attach;
#endif
    }
    impl_->tls=esp_tls_init();
    if(!impl_->tls){close();return Result::failure(Code::OutOfMemory,"ESP-TLS context allocation failed");}
    const auto deadline=nowMs()+options.connectTimeoutMs;
    for(;;) {
        const auto result=esp_tls_conn_new_async(impl_->host.data(),static_cast<int>(options.host.size()),options.port,&impl_->config,impl_->tls);
        if(result==1)break;
        if(result<0){close();return Result::failure(options.tls?Code::TlsError:Code::IoError,"ESP connection or TLS verification failed");}
        if(nowMs()>=deadline){close();return Result::failure(Code::Timeout,"ESP connection timed out");}
        // ESP-TLS's async connect does not expose the handshake's WANT direction.
        // Yield at least one tick between attempts instead of busy-polling a
        // socket that can remain writable while the handshake wants to read.
        const auto ticks=pdMS_TO_TICKS(1);vTaskDelay(ticks? ticks:1);
    }
    if(esp_tls_get_conn_sockfd(impl_->tls,&impl_->socket)!=ESP_OK || impl_->socket<0){close();return Result::failure(Code::IoError,"ESP socket is unavailable");}
    int enabled=1;(void)setsockopt(impl_->socket,IPPROTO_TCP,TCP_NODELAY,&enabled,sizeof(enabled));
    impl_->secure=options.tls;impl_->connected=true;return Result::success();
}
IoResult EspTransport::read(MutableBytes output,std::uint32_t timeoutMs) noexcept {
    if(!connected())return {IoCode::Closed,0};
    if(output.empty())return {IoCode::Ok,0};
    const auto deadline=nowMs()+timeoutMs;
    for(;;) {
        errno=0;const auto count=esp_tls_conn_read(impl_->tls,output.data(),output.size());
        if(count>0)return {IoCode::Ok,static_cast<std::size_t>(count)};
        if(count==0){close();return {IoCode::Closed,0};}
        const bool wantWrite=count==ESP_TLS_ERR_SSL_WANT_WRITE;
        const bool retry=count==ESP_TLS_ERR_SSL_WANT_READ || wantWrite || (count==-1 && (errno==EAGAIN || errno==EWOULDBLOCK || errno==EINTR));
        if(count==ESP_TLS_ERR_SSL_TIMEOUT)return {IoCode::Timeout,0};
        if(!retry){close();return {IoCode::Error,0};}
        const auto ready=waitSocket(impl_->socket,wantWrite,deadline);
        if(ready==Ready::Timeout)return {IoCode::Timeout,0};
        if(ready==Ready::Error){close();return {IoCode::Error,0};}
    }
}
IoResult EspTransport::write(Bytes input,std::uint32_t timeoutMs) noexcept {
    if(!connected())return {IoCode::Closed,0};
    if(input.empty())return {IoCode::Ok,0};
    const auto deadline=nowMs()+timeoutMs;
    for(;;) {
        errno=0;const auto count=esp_tls_conn_write(impl_->tls,input.data(),input.size());
        if(count>0)return {IoCode::Ok,static_cast<std::size_t>(count)};
        if(count==0){close();return {IoCode::Closed,0};}
        const bool wantRead=count==ESP_TLS_ERR_SSL_WANT_READ;
        const bool retry=wantRead || count==ESP_TLS_ERR_SSL_WANT_WRITE || (count==-1 && (errno==EAGAIN || errno==EWOULDBLOCK || errno==EINTR));
        if(count==ESP_TLS_ERR_SSL_TIMEOUT){if(impl_->secure)close();return {IoCode::Timeout,0};}
        if(!retry){close();return {IoCode::Error,0};}
        const auto ready=waitSocket(impl_->socket,!wantRead,deadline);
        if(ready==Ready::Timeout){if(impl_->secure)close();return {IoCode::Timeout,0};}
        if(ready==Ready::Error){close();return {IoCode::Error,0};}
    }
}
}
#else
namespace amqp {
struct EspTransportImpl{};
EspTransport::EspTransport() noexcept=default;EspTransport::~EspTransport() noexcept=default;
EspTransport::EspTransport(EspTransport&&) noexcept=default;EspTransport& EspTransport::operator=(EspTransport&&) noexcept=default;
Result EspTransport::connect(const EspOptions&) noexcept{return Result::failure(Code::Unsupported,"ESP transport requires ESP-IDF");}
bool EspTransport::connected() const noexcept{return false;}
IoResult EspTransport::read(MutableBytes,std::uint32_t) noexcept{return {IoCode::Closed,0};}
IoResult EspTransport::write(Bytes,std::uint32_t) noexcept{return {IoCode::Closed,0};}
void EspTransport::close() noexcept{}bool EspTransport::isSecure() const noexcept{return false;}
}
#endif
