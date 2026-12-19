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
struct Function {
    int id=0, owner=0, kind=0, group=0, data=8, scratch=2, scale=1;
    int base=4, lang=4, extra=0;
    // In RR1 the handler materializes init_units MiB. data is the
    // independent logical charge of its retained function layer.
    int init_units=0;
    int handlerMiB()const{return init_units?init_units:data;}
    // Startup and warm execution times in microseconds.
    Time bare_us=1700, lang_us=2000, user_us=12000, hot_us=1000;
    int mib(int layer=3,bool fresh=false) const {
        return base+(layer>=2 ? lang:0)+(layer==3 ? data+extra+(fresh?0:scratch):0);
    }
    int cost(int mode) const { return mib(3,mode==P); }
    Time startup() const { return bare_us+lang_us+user_us; }
};
struct Choice { int mode=K, n=0; };
inline char label(int mode) { return mode==K?'K':'P'; }

struct Config {
    std::string policy="oven", modes="KP", partial="raw";
    std::string fc="paper", user_forecast="ar1";
    int margin=0, quantum=1, cap=12, history=6, adaptive=1;
    int max_proactive=4, window=6, fc_monotone=1;
    double beta=.8, tie_band=.12, rc_alpha=.996, quantile=.8;
    double min_extra=0, switch_penalty=0, rate=0;
    Time bucket=60000000, period=60000000, offset=0;
    Time rc_floor=0, rc_cap=600000000;
    bool oven() const { return policy=="oven"; }
    bool rainbow() const { return policy=="rc"; }
};
} // namespace oven
