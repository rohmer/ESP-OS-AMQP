#include "ClientTest.h"
#include <amqp/SocketTransport.h>
#include <array>
#include <charconv>
#include <chrono>
#include <cstring>
#include <string>

namespace {
bool requireResult(amqp::Result result,const char* operation){
    if(result)return true;
    std::fprintf(stderr,"AMQP broker operation %s failed code=%u reply=%u: %s\n",operation,static_cast<unsigned>(result.code),result.replyCode,result.message);return false;
}
}
#define OP(expression) do{if(!requireResult((expression),#expression))return 10;}while(false)
int main(int argc,char** argv){
    if(argc!=7 && argc!=8){std::fputs("Usage: amqp_broker_cli HOST PORT TLS_0_OR_1 CA_FILE_OR_DASH USER TEST_PASSWORD [auth-fail]\n",stderr);return 2;}
    unsigned port=0;const auto parsed=std::from_chars(argv[2],argv[2]+std::strlen(argv[2]),port);
    if(parsed.ec!=std::errc{} || !port || port>65535)return 3;
    const bool tls=std::string_view(argv[3])=="1";
    amqp::SocketOptions endpoint;endpoint.host=argv[1];endpoint.port=static_cast<std::uint16_t>(port);endpoint.tls=tls;endpoint.connectTimeoutMs=5000;
    endpoint.caFile=std::string_view(argv[4])=="-"?std::string_view{}:std::string_view(argv[4]);
    amqp::SocketTransport transport;OP(transport.connect(endpoint));
    amqp::Config config;config.allowInsecurePlaintext=!tls;config.rpcTimeoutMs=5000;config.frameMax=4096;config.heartbeatSeconds=5;
    const amqp::Credentials credentials{argv[5],argv[6],"/"};
    amqp::Client client;const auto connected=client.connect(transport,credentials,config);
    if(argc==8){CHECK(!connected && connected.code==amqp::Code::AuthenticationFailed);CHECK(!client.connected());return amqp_test::done("real-broker-authentication-rejected");}
    OP(connected);
    const auto unique=std::chrono::steady_clock::now().time_since_epoch().count();
    const auto exchange="espos-test-"+std::to_string(unique);const auto queueName=exchange+"-queue";
    OP(client.exchangeDeclare(exchange,"direct"));
    amqp::QueueOptions queueOptions;queueOptions.exclusive=true;amqp::QueueInfo queue;
    OP(client.queueDeclare(queueName,queue,queueOptions));CHECK(queue.name.view()==queueName && queue.messageCount==0);
    OP(client.queueBind(queueName,exchange,"binary"));OP(client.basicQos(1));OP(client.confirmSelect());
    CHECK(client.txSelect().code==amqp::Code::InvalidState);
    const std::array<std::uint8_t,8> body{0,1,2,128,255,0,13,37};
    std::array<std::uint8_t,256> fields{};amqp::TableBuilder table(fields);CHECK(table.utf8("origin","integration"));CHECK(table.boolean("test",true));
    amqp::PublishOptions publish;publish.properties.contentType="application/octet-stream";publish.properties.correlationId="corr-123";publish.properties.headers=table.view();publish.properties.deliveryMode=1;
    amqp::PublishInfo info;OP(client.publish(exchange,"binary",body,publish,&info));CHECK(info.confirmed && info.acknowledged && !info.returned && info.sequence==1);
    amqp::Message message;OP(client.get(queueName,message));CHECK(message.body().size()==body.size() && std::equal(body.begin(),body.end(),message.body().begin()));
    CHECK(message.properties().contentType=="application/octet-stream" && message.properties().correlationId=="corr-123" && message.properties().headers.has_value());
    amqp::FieldValueView field;bool found=false;OP(amqp::findField(*message.properties().headers,"origin",field,found));std::string_view origin;CHECK(found && field.string(origin) && origin=="integration");
    amqp::Message moved(std::move(message));OP(client.ack(moved.deliveryTag));CHECK(moved.properties().correlationId=="corr-123");
    CHECK(client.get(queueName,message).code==amqp::Code::Empty);
    amqp::FixedString<255> consumer;amqp::ConsumeOptions consume;consume.consumerTag="espos-test-consumer";OP(client.consume(queueName,consumer,consume));CHECK(consumer.view()==consume.consumerTag);
    OP(client.publish(exchange,"binary",body,publish,&info));
    amqp::Event event;bool delivered=false;
    for(unsigned i=0;i<8 && !delivered;++i){OP(client.poll(event,2000));delivered=event.type==amqp::EventType::Delivery;}
    CHECK(delivered && event.message.consumerTag.view()==consumer.view());CHECK(event.message.body().size()==body.size());OP(client.ack(event.message.deliveryTag));OP(client.cancel(consumer.view()));
    for(unsigned i=0;i<3;++i)OP(client.publish(exchange,"binary",body,publish,&info));
    std::uint32_t purged=0;OP(client.queuePurge(queueName,&purged));CHECK(purged==3);
    publish.mandatory=true;const auto returned=client.publish(exchange,"unbound-route",body,publish,&info);
    CHECK(returned.code==amqp::Code::Unroutable && info.returned && info.returnCode==312);
    bool sawReturn=false;for(unsigned i=0;i<8 && !sawReturn;++i){OP(client.poll(event,2000));sawReturn=event.type==amqp::EventType::Returned;}
    CHECK(sawReturn && event.message.body().size()==body.size());
    amqp::SocketTransport transactionTransport;OP(transactionTransport.connect(endpoint));amqp::Client transactional;OP(transactional.connect(transactionTransport,credentials,config));OP(transactional.txSelect());
    CHECK(transactional.confirmSelect().code==amqp::Code::InvalidState);
    OP(transactional.publish(exchange,"binary",body));OP(transactional.txRollback());CHECK(client.get(queueName,message).code==amqp::Code::Empty);
    OP(transactional.publish(exchange,"binary",body));OP(transactional.txCommit());OP(client.get(queueName,message));CHECK(message.body().size()==body.size());OP(client.ack(message.deliveryTag));OP(transactional.close());
    std::uint32_t deleted=0;OP(client.queueDelete(queueName,&deleted));OP(client.exchangeDelete(exchange));OP(client.close());
    std::printf("AMQP_BROKER_OK tls=%u binary=1 properties=1 consume=1 confirms=1 returns=1 tx_commit_rollback=1\n",tls?1u:0u);
    return amqp_test::done("owned-real-broker-roundtrip");
}
