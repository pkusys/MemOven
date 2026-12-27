#pragma once
#include <algorithm>
#include <array>
#include <chrono>
#include <cmath>
#include <cstdint>
#include <cstring>
#include <fstream>
#include <limits>
#include <map>
#include <numeric>
#include <optional>
#include <set>
#include <sstream>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>
#include <time.h>
#include <unistd.h>

namespace oven {
using Time = std::int64_t;                   // integer microseconds, CLOCK_MONOTONIC
constexpr Time never = INT64_MAX / 4;
constexpr int K = 0, P = 1;
constexpr int max_slots = 12;
inline Time usec(clockid_t which=CLOCK_MONOTONIC) {
    timespec t{};
    if (clock_gettime(which,&t)) throw std::runtime_error("clock_gettime");
    return t.tv_sec*1000000ll + t.tv_nsec/1000;
}
inline void require(bool ok, const std::string &reason) {
    if (!ok) throw std::runtime_error(reason);
}
inline void os_check(bool ok, const char *what) {
    if (!ok) throw std::runtime_error(std::string(what)+": "+strerror(errno));
}
using Bytes = int64_t;
constexpr Bytes MiB=1LL<<20;
struct Function {
    int id=0, owner=0, kind=0, group=0, workload=0;
    // Guest parameters in MiB are independent of the nominal byte model.
    int base=0, lang=0, data=0, scratch=0;
    int handlerMiB()const{return data;}
    Time bare_us=0, lang_us=0, user_us=0, hot_us=0;
    Bytes bare=0, runtime=0, prewarm=0, keep=0, fixed=0, perItem=0;
    Bytes cost(int mode)const{return mode==P?prewarm:keep;}
    Bytes layerCost(int layer,bool executed)const{
        if(layer==1)return bare;
        if(layer==2)return runtime;
        return executed?keep:prewarm;
    }
    Bytes execution(int b)const{
        require(b>0&&b<=20000,"invalid execution batch");
        // load() checked even the largest legal batch for overflow.
        return keep+fixed+Bytes(b)*perItem;
    }
    void check()const{
        require(workload>=0&&owner>=0&&kind>=0&&kind<9&&group>=0&&group<=65535,"invalid function identity");
        require(data>0&&data<=1024&&base>0&&base<=1024&&lang>0&&lang<=1024&&scratch>0&&scratch<=1024,
                "guest parameters out of range");
        require(bare>0&&bare<runtime&&runtime<prewarm&&prewarm<keep&&keep<=32000000000LL&&
                fixed>=0&&fixed<=32000000000LL&&perItem>0&&perItem<=(INT64_MAX-keep-fixed)/20000,
                "invalid nominal shape or execution overflow");
        require(bare>=MiB*(base+16)&&runtime>=MiB*(base+lang+16)&&
                prewarm>=MiB*(base+lang+data+16)&&keep>=MiB*(base+lang+data+scratch+16),
                "guest working set larger than nominal specification");
        for(auto us:{bare_us,lang_us,user_us,hot_us})
            require(us>0&&us<=3600000000LL,"invalid time");
    }
    Time startup() const { return bare_us+lang_us+user_us; }
};
struct Choice { int mode=K, n=0; };
inline char label(int mode) { return mode==K?'K':'P'; }

struct Config {
    std::string policy;
    Bytes margin=100*MiB, quantum=8*MiB;
    int cap=12, history=4, max_proactive=40, window=6;
    double beta=.7, tie_band=.1, rc_alpha=.996, quantile=.8;
    double min_extra=0, rate=24;
    Time bucket=60000000, period=60000000, offset=0;
    Time rc_floor=60000000;
    bool oven() const { return policy=="oven"; }
    bool rainbow() const { return policy=="rc"; }
};
} // namespace oven
