#include "ClientTest.h"
#include <amqp/SocketTransport.h>
#include <amqp/EspTransport.h>
#include <array>
#include <string>
int main(){
    amqp::SocketTransport transport;std::array<std::uint8_t,1> byte{};
    CHECK(!transport.connected() && !transport.isSecure());
    CHECK(transport.read(byte,0).code==amqp::IoCode::Closed);CHECK(transport.write(byte,0).code==amqp::IoCode::Closed);
    transport.close();transport.close();
    amqp::SocketOptions options;options.host="";CHECK(transport.connect(options).code==amqp::Code::InvalidArgument);
    options.host="localhost";options.port=0;CHECK(transport.connect(options).code==amqp::Code::InvalidArgument);
    options.port=5672;std::string host(254,'a');options.host=host;CHECK(transport.connect(options).code==amqp::Code::InvalidArgument);
    options.host=std::string_view("local\0host",10);CHECK(transport.connect(options).code==amqp::Code::InvalidArgument);
    options.host="localhost";options.caFile=std::string_view("a\0b",3);CHECK(transport.connect(options).code==amqp::Code::InvalidArgument);
    if(!amqp::SocketTransport::tlsAvailable()){options.caFile={};CHECK(transport.connect(options).code==amqp::Code::Unsupported);}
    amqp::SocketTransport moved(std::move(transport));CHECK(!transport.connected() && !moved.connected());
    amqp::EspTransport esp;CHECK(esp.connect({}).code==amqp::Code::Unsupported);CHECK(!esp.isSecure());
    return amqp_test::done("socket-invalid-options-platform-contracts");
}
