#include "ClientTest.h"
#include "../fixtures/WirePeer.h"
int main(){
    {
        wire::Peer peer;amqp::Client client;CHECK(client.connect(peer,{},wire::config()));
        wire::Data reason;wire::shortstr(reason,"memory alarm");peer.append(wire::method(0,10,60,reason));
        amqp::Event event;CHECK(client.poll(event,0));CHECK(event.type==amqp::EventType::ConnectionBlocked && event.text.view()=="memory alarm");
        CHECK(client.publish("x","key",{}).code==amqp::Code::FlowStopped);
        peer.append(wire::method(0,10,61));CHECK(client.poll(event,0));CHECK(event.type==amqp::EventType::ConnectionUnblocked);
        peer.append(wire::method(1,20,20,wire::Data{0}));CHECK(client.poll(event,0));CHECK(event.type==amqp::EventType::ChannelFlow && !event.active);
        CHECK(client.publish("x","key",{}).code==amqp::Code::FlowStopped);
        peer.append(wire::method(1,20,20,wire::Data{1}));CHECK(client.poll(event,0));CHECK(event.active);
        wire::Data cancel;wire::shortstr(cancel,"ctag");cancel.push_back(0);peer.append(wire::method(1,60,30,cancel));
        CHECK(client.poll(event,0));CHECK(event.type==amqp::EventType::ConsumerCancelled && event.text.view()=="ctag");client.disconnect();
    }
    for(bool nack:{false,true}){
        wire::Peer peer;amqp::Client client;CHECK(client.connect(peer,{},wire::config()));peer.append(wire::method(1,85,11));
        CHECK(client.confirmSelect());CHECK(client.txSelect().code==amqp::Code::InvalidState);
        peer.afterPublish=wire::ack(1,nack);amqp::PublishInfo info;const auto result=client.publish("x","key",wire::Data{1,2,3},{},&info);
        CHECK(static_cast<bool>(result)==!nack);CHECK(info.confirmed && info.acknowledged==!nack && info.sequence==1);client.disconnect();
    }
    {
        wire::Peer peer;amqp::Client client;CHECK(client.connect(peer,{},wire::config()));peer.append(wire::method(1,90,11));CHECK(client.txSelect());
        CHECK(client.confirmSelect().code==amqp::Code::InvalidState);peer.append(wire::method(1,90,21));CHECK(client.txCommit());peer.append(wire::method(1,90,31));CHECK(client.txRollback());client.disconnect();
    }
    for(bool channel:{false,true}){
        wire::Peer peer;amqp::Client client;CHECK(client.connect(peer,{},wire::config()));peer.append(wire::close(channel?404:320,channel));amqp::Event event;
        CHECK(client.poll(event,0).code==(channel?amqp::Code::ChannelClosed:amqp::Code::BrokerClosed));CHECK(!client.connected());CHECK(client.brokerReply().code==(channel?404:320));
    }
    return amqp_test::done("flow-blocked-cancel-confirms-transactions-close");
}
