#pragma once
#include "config.hpp"
namespace cluster {
struct Box {
    long id=0,seq=0,rid=0;
    int f=0,w=0,mb=0,mode=K,layer=3,uses=0,pid=0;

    int lease=0;
    char op='.';
    Time born=0,last=0,ready=0,expires=never;
    double score=0;
    bool helper=false,donate=false;
    std::set<int> recipients;
    bool idle() const {return op=='.';}
    bool dying()const{return op=='D';}
    bool active()const{return !dying()&&rid;}
    bool preparing()const{return op=='C'||op=='I'||op=='Z';}
};
using Fleet=std::map<long,Box>;

struct History {
    std::deque<Time> recent;
    std::deque<Time> gaps;
    std::map<int,int> histogram;
    std::deque<Time> misses;
    int freq=0,seen=0,samples=0,oob=0,version=0;
    Time lastArrival=-1,lastDone=-1;
};
struct Timer {
    Time due=0;
    int f=0,version=0;
    Time until=0;
    bool operator<(const Timer& b)const{return std::tie(due,f,version)>std::tie(b.due,b.f,b.version);}
};
struct Policies {
    const Params& cfg;
    const std::vector<Function>& fs;
    std::vector<History> stats;
    std::priority_queue<Timer> timers;
    double clock=0;
    std::mt19937_64 rng{0x0135295f};
    explicit Policies(const Params& c,const std::vector<Function>& f):cfg(c),fs(f),stats(f.size()){}
    double lambda(int f,Time t)const{
        const auto& r=stats[f].recent;
        return r.size()<2?0.:double(r.size())/std::max<Time>(1000,t-r.front());
    }
    Time iat(int f,int layer,Time t)const{
        double rate=0;
        if(layer==3)rate=lambda(f,t);
        else for(auto& g:fs)if(layer==1||g.group==fs[f].group)rate+=lambda(g.id,t);
        if(!rate)return never;
        auto prediction=Time(std::min(double(never/2),-std::log1p(-cfg.quantile)/rate));
        return cfg.rc_seconds?((prediction+999999)/1000000)*1000000:prediction;
    }

    Time boundedLifetime(Time cost,int mb,double perUs)const{
        Time ceiling=cfg.rc_cap;
        if(cost>=0&&mb>0)ceiling=1000000LL*Time(std::ceil(
            cfg.rc_alpha*(cost/1e6)/((1-cfg.rc_alpha)*mb)));
        if(perUs<=0)return ceiling;
        Time alive=1000000LL*Time(std::ceil(-std::log1p(-cfg.quantile)/(perUs*1e6)));

        if(alive<cfg.rc_floor)return cfg.rc_floor;
        if(alive>ceiling)return ceiling;
        return alive;
    }
    Time keep(int i,int layer,int mb,Time now)const{
        const auto& f=fs[i];
        Time cost=layer==3?f.user_us:(layer==2?f.lang_us:f.bare_us);
        if(cfg.rc_bounded){

            auto observedRate=[&](int j){
                const auto& r=stats[j].recent;
                return r.empty()||now<=r.front()?0.:double(r.size())/(now-r.front());
            };
            double perUs=0;
            if(layer==3)perUs=observedRate(i);
            else for(const auto& g:fs)if(layer==1||g.group==f.group)perUs+=observedRate(g.id);
            return boundedLifetime(cost,mb,perUs);
        }
        auto observed=iat(i,layer,now);
        Time bound=Time((cfg.rc_alpha/(1-cfg.rc_alpha))*cost/mb);
        return std::min<Time>(cfg.rc_cap,std::max(cfg.rc_floor,std::min(observed,bound)));
    }

    std::pair<Time,Time> window(int i)const{
        auto& h=stats[i];
        auto unit=Time(cfg.hist_bin)*1000;
        int bins=cfg.hist_default/cfg.hist_bin;
        if(h.oob>h.samples && h.gaps.size()>=3){
            std::vector<int> ms;
            for(auto gap:h.gaps)ms.push_back(int(gap/1000));
            double dt=forecast(ms,cfg)*1000;
            return {Time(dt*.85),Time(dt*1.15)};
        }
        double m2=0.;
        for(auto [bin,count]:h.histogram)m2+=double(count)*count;
        double cv=h.samples?std::sqrt(std::max(0.,m2*bins/(double(h.samples)*h.samples)-1)):0;
        if(h.samples<cfg.hist_samples||cv<cfg.hist_cv)return {0,cfg.hist_default*1000LL};
        int sum=0,lo=-1,hi=0;
        for(auto [bin,count]:h.histogram){
            sum+=count;
            if(lo<0&&sum*100LL>=h.samples*5LL)lo=bin;
            if(sum*100LL>=h.samples*99LL){hi=bin+1;break;}
        }
        return {lo*unit*9/10,hi*unit*11/10};
    }
    void arrival(int i,Time t){
        auto& h=stats[i];h.seen++;h.version++;
        if(cfg.hist()&&h.lastDone>=0&&h.lastDone>=h.lastArrival){
            auto dt=t-h.lastDone;
            if(dt>=cfg.hist_default*1000LL)h.oob++;
            else {h.histogram[int(dt/(cfg.hist_bin*1000LL))]++;h.samples++;}
            h.gaps.push_back(dt);
        }
        if(cfg.pag()&&h.lastArrival>=0)h.gaps.push_back(t-h.lastArrival);
        if(h.gaps.size()>1024)h.gaps.pop_front();
        h.lastArrival=t;
        if(cfg.rainbow()){
            h.recent.push_back(t);
            if(int(h.recent.size())>cfg.window)h.recent.pop_front();
            Time dt=iat(i,3,t);
            if(dt==never&&cfg.rc_warmup_ms)dt=1000LL*cfg.rc_warmup_ms;
            if(cfg.rc_trigger && dt<never)timers.push({t+dt,i,0,t+dt+1000LL*cfg.pre_retry_ms});
        }
    }

    std::set<int> recipients(int owner,Time t){
        std::vector<std::pair<double,int>> scored;
        for(auto& f:fs){
            if(owner==f.id||f.group!=fs[owner].group||stats[f.id].seen==0)continue;
            auto& m=stats[f.id].misses;
            while(!m.empty()&&t-m.front()>3600000000LL)m.pop_front();
            auto u=std::generate_canonical<double,53>(rng);
            scored.emplace_back(-std::log(std::max(u,1e-20))/(1.+m.size()),f.id);
        }
        std::sort(scored.begin(),scored.end());
        std::set<int> out{owner};
        for(int n=0;n<std::min(cfg.pag_k,int(scored.size()));++n)out.insert(scored[n].second);
        return out;
    }
    Time idle(int i) const{
        const auto& d=stats[i].gaps;
        if(int(d.size())<cfg.pag_samples)return cfg.pag_idle*1000LL;
        auto tmp=d;
        auto rank=tmp.begin()+(tmp.size()*95-1)/100;
        std::nth_element(tmp.begin(),rank,tmp.end());
        return *rank;
    }
    void touched(Box& b,Fleet& slots,int layer,Time t){
        ++b.uses; b.last=t;b.expires=never;
        int i=b.f;
        if(cfg.policy=="fc"){
            auto& h=stats[i];h.freq++;
            int freq=h.freq;
            if(cfg.fc=="shared"){
                freq=0;
                for(auto& [id,s]:slots)if(s.f==i&&!s.dying())freq+=s.uses;
            }
            b.score=clock+double(freq)*fs[i].startup()/fs[i].mib();
            if(cfg.fc!="paper")for(auto& [id,s]:slots)
                if(s.f==i&&!s.dying())s.score=b.score;
        }
        if(cfg.pag()&&layer<3)stats[i].misses.push_back(t);
    }
    void evicted(Box& b,const Fleet& slots,int remaining=-1){
        if(cfg.policy!="fc")return;
        clock=cfg.fc_monotone?std::max(clock,b.score):b.score;
        if(remaining>0)return;
        if(remaining<0)for(auto& [id,s]:slots)if(id!=b.id&&!s.dying()&&s.f==b.f)return;
        stats[b.f].freq=0;
    }
};
}
