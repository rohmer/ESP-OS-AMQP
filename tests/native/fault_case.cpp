#include "ClientTest.h"
#include "../fixtures/WirePeer.h"
#include <esp_heap_caps.h>

namespace {
amqp::Config internalConfig() {
    auto config=wire::config();
    config.bodyPlacement=grasp::Placement::Internal;
    return config;
}
void emptyHeap() {
    CHECK(fake_heap_caps_allocations.empty());
    CHECK(fake_heap_caps_sizes.empty());
}
}
int main() {
    // Fixtures use the host standard allocator; failpoints affect real Grasp
    // platform allocations in the library, rather than the scripted peer.
    for(std::size_t allocation=1;allocation<=3;++allocation) {
        fake_heap_caps_reset();
        fake_heap_caps_fail_at_attempt=allocation;
        {
            wire::Peer peer;
            amqp::Client client;
            const auto result=client.connect(peer,{},internalConfig());
            CHECK(result.code==amqp::Code::NoMemory);
            CHECK(!client.connected());
            CHECK(peer.written.empty());
        }
        emptyHeap();
    }
    for(std::size_t allocation=1;allocation<=2;++allocation) {
        fake_heap_caps_reset();
        {
            wire::Peer peer;
            amqp::Client client;
            CHECK(client.connect(peer,{},internalConfig()));
            fake_heap_caps_fail_at_attempt=fake_heap_caps_attempts+allocation;
            peer.append(wire::delivery(wire::Data{0,255,0,128}));
            amqp::Event event;
            CHECK(client.poll(event,0).code==amqp::Code::NoMemory);
            CHECK(!client.connected() && peer.closed);
            CHECK(event.type==amqp::EventType::None && event.message.ownedBytes()==0);
        }
        emptyHeap();
    }
    for(unsigned cycle=0;cycle<256;++cycle) {
        fake_heap_caps_reset();
        {
            wire::Peer peer;
            peer.readChunk=cycle%17+1;
            peer.writeChunk=cycle%11+1;
            amqp::Client client;
            CHECK(client.connect(peer,{},internalConfig()));
            const wire::Data bytes(cycle%65,static_cast<std::uint8_t>(cycle));
            peer.append(wire::delivery(bytes,cycle+1));
            amqp::Event event;
            CHECK(client.poll(event,0));
            amqp::Message owner=std::move(event.message);
            client.disconnect();
            CHECK(owner.body().size()==bytes.size());
            CHECK(std::equal(bytes.begin(),bytes.end(),owner.body().begin(),owner.body().end()));
            CHECK(owner.properties().correlationId=="id-123");
        }
        emptyHeap();
    }
    return amqp_test::done("real-Grasp-fault-injection-and-256-owner-lifetimes");
}
