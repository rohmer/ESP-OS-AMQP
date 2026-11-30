#pragma once
#include <amqp/Client.h>
#include <amqp/Codec.h>
#include <atomic>
#include <cstdio>
#include <cstdlib>
namespace amqp_test {
inline std::atomic_size_t checks{0};
inline void require(bool condition,const char* expression,const char* file,int line) {
    checks.fetch_add(1,std::memory_order_relaxed);
    if(!condition){std::fprintf(stderr,"AMQP_TEST_FAILED %s:%d %s\n",file,line,expression);std::exit(1);}
}
inline int done(const char* name){std::printf("AMQP_TEST_OK %s checks=%zu\n",name,checks.load());return 0;}
}
#define CHECK(value) amqp_test::require(static_cast<bool>(value),#value,__FILE__,__LINE__)
