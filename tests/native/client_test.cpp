#include "ClientTest.h"
#include "../fixtures/WirePeer.h"
#include <array>
#include <cstring>
#include <string>

namespace {
std::uint16_t read16(const wire::Data& bytes,std::size_t at){CHECK(at+2<=bytes.size());return static_cast<std::uint16_t>((bytes[at]<<8)|bytes[at+1]);}
std::uint32_t read32(const wire::Data& bytes,std::size_t at){CHECK(at+4<=bytes.size());return (static_cast<std::uint32_t>(bytes[at])<<24)|(static_cast<std::uint32_t>(bytes[at+1])<<16)|(bytes[at+2]<<8)|bytes[at+3];}
unsigned methodCount(const wire::Data& bytes,unsigned classId,unsigned methodId){
    CHECK(bytes.size()>=8 && std::equal(amqp::ProtocolHeader.begin(),amqp::ProtocolHeader.end(),bytes.begin()));
    std::size_t at=8;unsigned count=0;
    while(at<bytes.size()){CHECK(at+8<=bytes.size());const auto size=read32(bytes,at+3);CHECK(at+size+8<=bytes.size() && bytes[at+size+7]==0xCE);if(bytes[at]==1 && size>=4 && read16(bytes,at+7)==classId && read16(bytes,at+9)==methodId)++count;at+=size+8;}
    return count;
}
}
int main(){
    const wire::Data payload{0,1,2,128,255,0,13,37};
    for(std::size_t chunk:{std::size_t{1},std::size_t{2},std::size_t{7},std::size_t{4096}}){
        wire::Peer peer;peer.readChunk=chunk;peer.writeChunk=chunk;peer.writeTimeoutProgress=chunk==2;
        amqp::Client client;CHECK(client.connect(peer,{},wire::config()));CHECK(client.connected() && client.frameMax()==4096);
        CHECK(methodCount(peer.written,10,11)==1 && methodCount(peer.written,10,31)==1 && methodCount(peer.written,10,40)==1 && methodCount(peer.written,20,10)==1);
        peer.append(wire::delivery(payload));peer.append(wire::queueOk());amqp::QueueInfo queue;
        CHECK(client.queueDeclare("queue",queue));CHECK(queue.name.view()=="queue" && queue.messageCount==3);
        amqp::Event event;CHECK(client.poll(event,0));CHECK(event.type==amqp::EventType::Delivery && event.message.deliveryTag==1);
        CHECK(std::equal(payload.begin(),payload.end(),event.message.body().begin(),event.message.body().end()));
        CHECK(event.message.properties().contentType=="application/octet-stream" && event.message.properties().correlationId=="id-123");
        amqp::Message moved(std::move(event.message));peer.append(wire::get(wire::Data{}));amqp::Message empty;
        CHECK(client.get("queue",empty));CHECK(empty.body().empty());
        CHECK(moved.properties().correlationId=="id-123" && moved.body().size()==payload.size());
        CHECK(client.ack(moved.deliveryTag));CHECK(client.nack(10,true,false));CHECK(client.reject(11,false));
        CHECK(methodCount(peer.written,60,80)==1 && methodCount(peer.written,60,120)==1 && methodCount(peer.written,60,90)==1);
        peer.append(wire::method(0,10,51));CHECK(client.close());CHECK(!client.connected());
    }
    {
        wire::Peer peer;peer.secure=false;amqp::Client client;
        CHECK(client.connect(peer,{},wire::config()).code==amqp::Code::InsecureTransport);
        const std::string wireText(peer.written.begin(),peer.written.end());CHECK(wireText.find("guest")==std::string::npos);
    }
    {
        wire::Data data=wire::start();wire::add(data,wire::close(403));wire::Peer peer(std::move(data));amqp::Client client;
        CHECK(client.connect(peer,{},wire::config()).code==amqp::Code::AuthenticationFailed);CHECK(!client.connected());
    }
    for(unsigned tune:{0u,1u,4095u,4096u,8192u}){
        wire::Peer peer(wire::handshake(tune));amqp::Client client;const auto result=client.connect(peer,{},wire::config());
        CHECK(static_cast<bool>(result)==(tune==0 || tune>=4096));client.disconnect();
    }
    {
        wire::Peer peer;amqp::Client client;CHECK(client.connect(peer,{},wire::config()));
        const auto start=peer.incoming.size();const auto body=wire::delivery(payload);peer.append(body);amqp::Event event;
        for(std::size_t available=1;available<=body.size();++available){
            peer.readGate=start+available;const auto result=client.poll(event,0);
            if(available<body.size())CHECK(result.code==amqp::Code::Timeout && client.connected());
            else CHECK(result && event.message.body().size()==payload.size());
        }
        client.disconnect();
    }
    return amqp_test::done("handshake-partial-I/O-interleaved-RPC-owned-messages");
}
