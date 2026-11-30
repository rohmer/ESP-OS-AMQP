#pragma once
#include <amqp/Client.h>
#include <Grasp.h>
#include <algorithm>
#include <cstring>
#include <limits>
#include <vector>

// Independent wire fixtures: these helpers do not call the library's Codec.
namespace wire {
#if defined(ESP_PLATFORM) && !defined(AMQP_TEST_HOST_PORT)
using Data=grasp::Vector<std::uint8_t>;
#else
using Data=std::vector<std::uint8_t>;
#endif
inline void add(Data& out,const Data& input){out.insert(out.end(),input.begin(),input.end());}
inline void u16(Data& out,std::uint16_t value){out.push_back(static_cast<std::uint8_t>(value>>8));out.push_back(static_cast<std::uint8_t>(value));}
inline void u32(Data& out,std::uint32_t value){for(int shift=24;shift>=0;shift-=8)out.push_back(static_cast<std::uint8_t>(value>>shift));}
inline void u64(Data& out,std::uint64_t value){for(int shift=56;shift>=0;shift-=8)out.push_back(static_cast<std::uint8_t>(value>>shift));}
inline void shortstr(Data& out,std::string_view value){out.push_back(static_cast<std::uint8_t>(value.size()));out.insert(out.end(),value.begin(),value.end());}
inline void longstr(Data& out,std::string_view value){u32(out,static_cast<std::uint32_t>(value.size()));out.insert(out.end(),value.begin(),value.end());}
inline Data frame(std::uint8_t type,std::uint16_t channel,const Data& payload){Data out{type};u16(out,channel);u32(out,static_cast<std::uint32_t>(payload.size()));add(out,payload);out.push_back(0xCE);return out;}
inline Data method(std::uint16_t channel,std::uint16_t classId,std::uint16_t methodId,const Data& args={}){Data payload;u16(payload,classId);u16(payload,methodId);add(payload,args);return frame(1,channel,payload);}
inline Data start(std::string_view mechanisms="PLAIN AMQPLAIN"){Data args{0,9};u32(args,0);longstr(args,mechanisms);longstr(args,"en_US");return method(0,10,10,args);}
inline Data tune(std::uint32_t maximum=8192,std::uint16_t heartbeat=0){Data args;u16(args,0);u32(args,maximum);u16(args,heartbeat);return method(0,10,30,args);}
inline Data handshake(std::uint32_t maximum=8192,std::uint16_t heartbeat=0){Data out;add(out,start());add(out,tune(maximum,heartbeat));add(out,method(0,10,41,Data{0}));add(out,method(1,20,11,Data{0,0,0,0}));return out;}
inline Data header(std::uint64_t size,bool properties=true){Data out;u16(out,60);u16(out,0);u64(out,size);u16(out,properties?0x8400:0);if(properties){shortstr(out,"application/octet-stream");shortstr(out,"id-123");}return frame(2,1,out);}
inline Data delivery(const Data& body,std::uint64_t tag=1){Data args;shortstr(args,"ctag");u64(args,tag);args.push_back(0);shortstr(args,"x");shortstr(args,"route");Data out=method(1,60,60,args);add(out,header(body.size()));if(!body.empty()){const auto middle=body.size()/2;if(middle)add(out,frame(3,1,Data(body.begin(),body.begin()+middle)));add(out,frame(3,1,Data(body.begin()+middle,body.end())));}return out;}
inline Data get(const Data& body,std::uint64_t tag=2){Data args;u64(args,tag);args.push_back(0);shortstr(args,"x");shortstr(args,"route");u32(args,0);Data out=method(1,60,71,args);add(out,header(body.size()));if(!body.empty())add(out,frame(3,1,body));return out;}
inline Data ack(std::uint64_t tag=1,bool nack=false){Data args;u64(args,tag);args.push_back(0);return method(1,60,nack?120:80,args);}
inline Data queueOk(std::string_view name="queue"){Data args;shortstr(args,name);u32(args,3);u32(args,0);return method(1,50,11,args);}
inline Data close(std::uint16_t replyCode=320,bool channel=false){Data args;u16(args,replyCode);shortstr(args,"scripted close");u16(args,0);u16(args,0);return method(channel?1:0,channel?20:10,channel?40:50,args);}

class Peer final:public amqp::Transport {
public:
    Data incoming,written;
    std::size_t position{0},readChunk{std::numeric_limits<std::size_t>::max()},writeChunk{std::numeric_limits<std::size_t>::max()},readGate{std::numeric_limits<std::size_t>::max()};
    bool secure{true},closed{false},writeTimeoutProgress{false},badReadCount{false},badWriteCount{false};
    std::size_t closes{0};
    Data afterPublish;
    std::size_t writtenParsed{0};
    bool publishing{false};
    std::uint64_t publishRemaining{0};
    Peer():incoming(handshake()){}
    explicit Peer(Data data):incoming(std::move(data)){}
    void append(const Data& bytes){add(incoming,bytes);}
    void inspectWritten() {
        if(writtenParsed==0){if(written.size()<8)return;writtenParsed=8;}
        while(written.size()-writtenParsed>=8){
            const auto at=writtenParsed;
            const auto size=(static_cast<std::uint32_t>(written[at+3])<<24)|(static_cast<std::uint32_t>(written[at+4])<<16)|(written[at+5]<<8)|written[at+6];
            if(size>written.size()-at-8)return;
            const auto payload=at+7;
            if(written[at]==1 && size>=4 && written[payload]==0 && written[payload+1]==60 && written[payload+2]==0 && written[payload+3]==40)publishing=true;
            else if(publishing && written[at]==2 && size>=12){
                publishRemaining=0;for(unsigned i=4;i<12;++i)publishRemaining=(publishRemaining<<8)|written[payload+i];
            }else if(publishing && written[at]==3)publishRemaining-=std::min<std::uint64_t>(publishRemaining,size);
            if(publishing && (written[at]==2 || written[at]==3) && publishRemaining==0){append(afterPublish);afterPublish.clear();publishing=false;}
            writtenParsed+=size+8;
        }
    }
    amqp::IoResult read(amqp::MutableBytes output,std::uint32_t) noexcept override {
        if(closed)return {amqp::IoCode::Closed,0};
        if(badReadCount)return {amqp::IoCode::Ok,output.size()+1};
        if(position>=incoming.size() || position>=readGate)return {amqp::IoCode::Timeout,0};
        const auto size=std::min({output.size(),readChunk,incoming.size()-position,readGate-position});
        if(size)std::memcpy(output.data(),incoming.data()+position,size);
        position+=size;return {amqp::IoCode::Ok,size};
    }
    amqp::IoResult write(amqp::Bytes input,std::uint32_t) noexcept override {
        if(closed)return {amqp::IoCode::Closed,0};
        if(badWriteCount)return {amqp::IoCode::Ok,input.size()+1};
        const auto size=std::min(input.size(),writeChunk);written.insert(written.end(),input.begin(),input.begin()+size);
        inspectWritten();
        return {writeTimeoutProgress?amqp::IoCode::Timeout:amqp::IoCode::Ok,size};
    }
    void close() noexcept override{closed=true;++closes;}
    bool isSecure() const noexcept override{return secure && !closed;}
};
inline amqp::Config config(){amqp::Config result;result.frameMax=4096;result.heartbeatSeconds=0;result.rpcTimeoutMs=50;return result;}
}
