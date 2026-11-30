#include "ClientTest.h"
#include <amqp/SocketTransport.h>
#include <array>
#include <charconv>
#include <chrono>
#include <cstring>
#include <string_view>
int main(int argc,char** argv){
    if(argc!=6)return 2;
    unsigned port=0;auto parsed=std::from_chars(argv[2],argv[2]+std::strlen(argv[2]),port);
    if(parsed.ec!=std::errc{} || !port || port>65535)return 3;
    amqp::SocketOptions options;options.host=argv[1];options.port=static_cast<std::uint16_t>(port);options.tls=std::string_view(argv[3])=="1";
    options.caFile=std::string_view(argv[4])=="-"?std::string_view{}:std::string_view(argv[4]);options.connectTimeoutMs=2000;
    const std::string_view mode=argv[5];if(mode=="timeout")options.connectTimeoutMs=30;
    amqp::SocketTransport original;const auto result=original.connect(options);
    if(mode=="timeout"){CHECK(result.code==amqp::Code::Timeout && !original.connected());return amqp_test::done("TLS-handshake-deadline");}
    if(mode=="reject"){
        CHECK(!result && !original.connected() && !original.isSecure());
        CHECK(result.code==amqp::Code::TlsError || result.code==amqp::Code::Unsupported || result.code==amqp::Code::IoError);
        return amqp_test::done("socket-connect-rejected");
    }
    if(!result){std::fprintf(stderr,"connect failed: %s\n",result.message);return 4;}
    CHECK(original.connected() && original.isSecure()==options.tls);
    amqp::SocketTransport transport(std::move(original));CHECK(!original.connected() && transport.connected());
    std::array<std::uint8_t,16384> payload{};for(std::size_t i=0;i<payload.size();++i)payload[i]=static_cast<std::uint8_t>((i*31+7)&255);
    if(mode=="closed"){
        auto closed=transport.read(payload,1000);CHECK(closed.code==amqp::IoCode::Closed || closed.code==amqp::IoCode::Error);CHECK(!transport.connected());
        return amqp_test::done("socket-peer-close");
    }
    std::array<std::uint8_t,1> untouched{0xA5};const auto waiting=transport.read(untouched,0);
    CHECK(waiting.code==amqp::IoCode::Timeout && waiting.count==0 && untouched[0]==0xA5 && transport.connected());
    CHECK(transport.read({},0).code==amqp::IoCode::Ok);CHECK(transport.write({},0).code==amqp::IoCode::Ok);
    std::size_t sent=0;while(sent<payload.size()){
        auto progress=transport.write(amqp::Bytes(payload).subspan(sent),1000);CHECK(progress.code==amqp::IoCode::Ok && progress.count>0 && progress.count<=payload.size()-sent);sent+=progress.count;
    }
    std::array<std::uint8_t,16384> received{};std::size_t count=0;
    while(count<received.size()){
        auto progress=transport.read(amqp::MutableBytes(received).subspan(count,std::min<std::size_t>(91,received.size()-count)),1000);
        CHECK(progress.code==amqp::IoCode::Ok && progress.count>0 && progress.count<=91);count+=progress.count;
    }
    CHECK(received==payload);transport.close();CHECK(!transport.connected() && !transport.isSecure());
    return amqp_test::done("socket-move-fragmented-binary-roundtrip");
}
