#include "ClientTest.h"
#include "../fixtures/WirePeer.h"
int main(){
    for(unsigned mutation=0;mutation<7;++mutation){
        wire::Peer peer;amqp::Client client;auto config=wire::config();config.maxMessageBytes=16;CHECK(client.connect(peer,{},config));
        wire::Data bad;
        if(mutation==0){bad=wire::frame(8,0,{});bad.back()=0;}
        if(mutation==1)bad=wire::frame(8,1,{});
        if(mutation==2)bad=wire::frame(7,1,{});
        if(mutation==3){bad={3,0,1,0x7F,0xFF,0xFF,0xFF};}
        if(mutation==4)bad=wire::frame(3,1,wire::Data{1});
        if(mutation==5){bad=wire::method(1,60,60,wire::Data{});}
        if(mutation==6)bad=wire::delivery(wire::Data(17,0xA5));
        peer.append(bad);amqp::Event event;const auto result=client.poll(event,0);CHECK(!result && result.code!=amqp::Code::Timeout);CHECK(!client.connected() && peer.closed);
    }
    for(bool write:{false,true}){
        wire::Peer peer;peer.badReadCount=!write;peer.badWriteCount=write;amqp::Client client;
        CHECK(client.connect(peer,{},wire::config()).code==amqp::Code::TransportError);CHECK(peer.closed);
    }
    {
        wire::Peer peer;amqp::Client client;auto config=wire::config();config.pendingEvents=1;CHECK(client.connect(peer,{},config));
        peer.append(wire::delivery(wire::Data{1},1));peer.append(wire::delivery(wire::Data{2},2));peer.append(wire::queueOk());amqp::QueueInfo info;
        CHECK(client.queueDeclare("queue",info).code==amqp::Code::ResourceLimit);CHECK(!client.connected());
    }
    return amqp_test::done("malformed-frames-counts-size-and-backpressure-bounds");
}
