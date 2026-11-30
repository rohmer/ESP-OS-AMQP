#include "ClientTest.h"
#include "../fixtures/WirePeer.h"
#include <random>

int main() {
    std::mt19937 random(0xA091B00BU);
    for(unsigned trial=0;trial<256;++trial) {
        wire::Peer peer;
        peer.readChunk=random()%71+1;
        peer.writeChunk=random()%47+1;
        peer.writeTimeoutProgress=(random()&1U)!=0;
        amqp::Client client;
        CHECK(client.connect(peer,{},wire::config()));
        wire::Data bytes(random()%257);
        for(auto& byte:bytes)byte=static_cast<std::uint8_t>(random());
        peer.append(wire::delivery(bytes,trial+1));
        amqp::Event event;
        CHECK(client.poll(event,0));
        CHECK(event.type==amqp::EventType::Delivery && event.message.deliveryTag==trial+1);
        CHECK(std::equal(bytes.begin(),bytes.end(),event.message.body().begin(),event.message.body().end()));
        amqp::Message first(std::move(event.message)),second;
        second=std::move(first);
        CHECK(first.body().empty() && !first.properties().correlationId);
        CHECK(second.body().size()==bytes.size() && second.properties().correlationId=="id-123");
        peer.append(wire::delivery(wire::Data{1,0,255},trial+257));
        CHECK(client.poll(event,0));
        CHECK(std::equal(bytes.begin(),bytes.end(),second.body().begin(),second.body().end()));
        client.disconnect();
        CHECK(second.properties().contentType=="application/octet-stream");
    }
    return amqp_test::done("seed-A091B00B-256-fragmented-binary-message-lifetimes");
}
