#pragma once
#include "config.hpp"
namespace cluster {
struct Box {
    long id=0,seq=0,rid=0;
    int f=0,w=0,mode=K,layer=3,pid=0,rank=-1;
    Bytes mb=0; // Total nominal bytes on this worker, including retiring instances.
    bool executed=false,revoked=false;

    Bytes lease=0;
    char op='.';
    Time last=0,ready=0,expires=never;
    double score=0;
    bool idle() const {return op=='.';}
    bool dying()const{return op=='D';}
    bool active()const{return !dying()&&rid;}
    bool preparing()const{return op=='C'||op=='I';}
};
using Fleet=std::map<long,Box>;

struct History {
    std::deque<Time> recent;
    int freq=0;
};
struct Timer {
    Time due=0;
    int f=0;
    Time until=0;
    bool operator<(const Timer& b)const{return std::tie(due,f)>std::tie(b.due,b.f);}
};
struct Policies {
    const Params& cfg;
    const std::vector<Function>& fs;
    std::vector<History> stats;
    std::priority_queue<Timer> timers;
    double clock=0;
    explicit Policies(const Params& c,const std::vector<Function>& f):cfg(c),fs(f),stats(f.size()){}
    // Prewarming uses this function's recent arrivals, with a 1 ms minimum span.
    void arrival(int i,Time t){
        auto& r=stats[i].recent;
        r.push_back(t);
        if(int(r.size())>cfg.window)r.pop_front();
        Time dt;
        if(r.size()<2){
            if(!cfg.rc_warmup_ms)return;
            dt=1000LL*cfg.rc_warmup_ms;
        }else{
            double rate=double(r.size())/std::max<Time>(1000,t-r.front());
            auto prediction=Time(std::min(double(never/2),-std::log1p(-cfg.quantile)/rate));
            dt=((prediction+999999)/1000000)*1000000;
        }
        timers.push({t+dt,i,t+dt+1000LL*cfg.pre_retry_ms});
    }

    Time keep(int i,int layer,Bytes bytes,Time now)const{
        const auto& f=fs[i];
        const Time cost=layer==3?f.user_us:(layer==2?f.lang_us:f.bare_us);
        const double mb=double(bytes)/MiB;
        const Time ceiling=1000000LL*Time(std::ceil(
            cfg.rc_alpha*(cost/1e6)/((1-cfg.rc_alpha)*mb)));
        auto observedRate=[&](int j){
            const auto& r=stats[j].recent;
            return r.empty()||now<=r.front()?0.:double(r.size())/(now-r.front());
        };
        double perUs=0;
        if(layer==3)perUs=observedRate(i);
        else for(const auto& g:fs)if(layer==1||g.group==f.group)perUs+=observedRate(g.id);
        if(perUs<=0)return ceiling;
        Time alive=1000000LL*Time(std::ceil(-std::log1p(-cfg.quantile)/(perUs*1e6)));
        // The floor test precedes the cost bound, even when they cross.
        if(alive<cfg.rc_floor)return cfg.rc_floor;
        if(alive>ceiling)return ceiling;
        return alive;
    }

    void touched(Box& b,Time t){
        b.last=t;
        b.expires=never;
        if(cfg.policy=="fc"){
            int freq=++stats[b.f].freq;
            const auto& f=fs[b.f];
            b.score=clock+double(freq)*f.startup()/(f.keep/double(MiB));
        }
    }
    void evicted(const Box& b,int remaining){
        if(cfg.policy!="fc")return;
        clock=b.score;
        if(!remaining)stats[b.f].freq=0;
    }
};
}
