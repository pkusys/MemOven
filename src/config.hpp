#pragma once
#include "plan.hpp"
#include <deque>
#include <iostream>
#include <tuple>
#include <queue>
#include <numeric>
#include <iomanip>
#include <random>
#include <future>
#include <unordered_map>

namespace cluster {
using namespace oven;
struct Params : Config {
    int64_t capacity_kb=32000000,pressure_base_kb=0,pressure_ppm=1000000;
    int node=30517, max_load=10, max_create=5, pre_node=2, reserve=0;
    int hist_bin=60000, hist_default=14400000, pag_idle=60000, pag_extra=192, pag_k=40;
    int pag_limit=1, pag_life=900000, rc_trigger=1, refill_ms=0, k_first=0;
    int pag_ready=0, pag_refill=0, pag_samples=30;
    double exchange=0.,weight=0.,demand_floor=0.,smooth_a=0,smooth_b=0;
    Time season=0,lookahead=3000000,late=1000000,refresh_us=200000;
    double mix=0,p_factor=1;
    Time phase_bin=0,recurrence_ahead=0;
    int recurrence=0,smooth_h=60,recovery=0;
    int phase_residual=0;
    double urgency=0,residual_strength=0;
    int group_exchange=0,pre_evict=0,pre_retry_ms=0;
    double spread=0;
    int rc_bounded=0;
    int grace_ms=0,burst_n=0,settle_ms=0,backoff_ms=0;
    double first_mass=1.,fast_per_min=0.,slow_rate=1.;
    int rc_seconds=0,rc_warmup_ms=0,hist_samples=3;
    double hist_cv=2.;
    int trim_limit=2, queue_reserve=1, adopt=1;
    bool hist()const{return policy=="hist";}
    bool pag()const{return policy=="pag";}
    void read(const std::string& path="policy.cfg"){
        std::ifstream src(path);
        require(bool(src),"policy.cfg missing");
        margin=100;quantum=8;history=3;tie_band=.10;max_proactive=8;rate=12;
        std::string key,val;
        while(src>>key){
            require(bool(src>>val),"missing parameter");
#define SET(x,T) if(key==#x){x=T(val);continue;}
            SET(policy,std::string) SET(fc,std::string) SET(modes,std::string) SET(partial,std::string)
            SET(capacity_kb,std::stoll) SET(pressure_base_kb,std::stoll) SET(pressure_ppm,std::stoll)
            SET(node,std::stoi) SET(max_load,std::stoi) SET(max_create,std::stoi)
            SET(pre_node,std::stoi) SET(margin,std::stoi) SET(reserve,std::stoi)
            SET(cap,std::stoi) SET(quantum,std::stoi) SET(history,std::stoi) SET(adaptive,std::stoi)
            SET(max_proactive,std::stoi) SET(rate,std::stod) SET(beta,std::stod) SET(tie_band,std::stod)
            SET(trim_limit,std::stoi) SET(queue_reserve,std::stoi) SET(adopt,std::stoi) SET(switch_penalty,std::stod)
            SET(weight,std::stod) SET(exchange,std::stod) SET(min_extra,std::stod)
            SET(demand_floor,std::stod) SET(k_first,std::stoi) SET(refill_ms,std::stoi)
            SET(period,std::stol) SET(bucket,std::stol) SET(offset,std::stol)
            SET(window,std::stoi) SET(group_exchange,std::stoi)
            SET(fc_monotone,std::stoi) SET(rc_alpha,std::stod) SET(quantile,std::stod)
            SET(rc_floor,std::stol) SET(rc_cap,std::stol) SET(rc_trigger,std::stoi)
            SET(hist_bin,std::stoi) SET(hist_default,std::stoi)
            SET(pag_idle,std::stoi) SET(pag_extra,std::stoi) SET(pag_k,std::stoi)
            SET(pag_limit,std::stoi) SET(pag_life,std::stoi)
            SET(pag_ready,std::stoi) SET(pag_refill,std::stoi) SET(pag_samples,std::stoi)
            SET(pre_evict,std::stoi) SET(pre_retry_ms,std::stoi) SET(spread,std::stod)
            SET(grace_ms,std::stoi) SET(burst_n,std::stoi)
            SET(settle_ms,std::stoi) SET(backoff_ms,std::stoi) SET(first_mass,std::stod)
            SET(fast_per_min,std::stod) SET(slow_rate,std::stod)
            SET(rc_bounded,std::stoi) SET(rc_seconds,std::stoi) SET(rc_warmup_ms,std::stoi)
            SET(hist_samples,std::stoi) SET(hist_cv,std::stod)
            SET(recurrence,std::stoi) SET(recurrence_ahead,std::stol)
            SET(season,std::stol) SET(lookahead,std::stol) SET(late,std::stol) SET(refresh_us,std::stol)
            SET(phase_bin,std::stol) SET(urgency,std::stod) SET(residual_strength,std::stod) SET(phase_residual,std::stoi)
            SET(mix,std::stod) SET(p_factor,std::stod) SET(user_forecast,std::string)
            SET(smooth_a,std::stod) SET(smooth_b,std::stod) SET(smooth_h,std::stoi) SET(recovery,std::stoi)
#undef SET
            throw std::runtime_error("unknown setting "+key);
        }
        require(oven()||hist()||pag()||rainbow()||policy=="fc","bad method");
        require(capacity_kb>0&&capacity_kb<=32000000&&pressure_base_kb==0&&pressure_ppm==1000000,
                "invalid trace budget settings");
        require(node==30517&&cap>=1&&cap<=max_slots&&quantum>0&&margin>=0&&reserve>=0&&
                max_load>0&&max_create>0&&period>=100000&&bucket>=100000&&history>0&&queue_reserve>=0&&trim_limit>=0&&
                beta>0&&beta<1&&rc_alpha>0&&rc_alpha<1&&quantile>0&&quantile<1&&window>0&&
                hist_bin>0 && hist_default>=hist_bin&&pag_k>0&&pag_idle>0&&pag_extra>=0&&pag_extra<=1024&&
                pag_limit>0&&pag_samples>0&&pag_samples<=1024&&pag_life>0&&
                (pag_ready==0||pag_ready==1)&&(pag_refill==0||pag_refill==1)&&
                grace_ms>=0&&burst_n>=0&&
                (rc_bounded==0||(rc_bounded==1&&rainbow()&&rc_floor==60000000&&rc_cap==600000000))&&
                fast_per_min>=0.&&slow_rate>0.&&settle_ms>=0&&backoff_ms>=0&&first_mass>0.&&first_mass<=1.&&
                pre_retry_ms>=0&&spread>=0&&rc_warmup_ms>=0&&hist_samples>0&&hist_cv>=0&&
                recurrence>=0&&recurrence<=1440&&recurrence_ahead>=0&&recurrence_ahead<bucket&&
                season>=0&&lookahead>0&&late>=0&&refresh_us>0&&(!season||lookahead+late<season)&&
                phase_bin>=0&&(!phase_bin||(season&&season%phase_bin==0&&phase_bin+lookahead+late<season))&&
                (!phase_residual||(phase_bin&&phase_residual==1))&&urgency>=0&&urgency<=1&&
                residual_strength>=0&&residual_strength<=1&&(!residual_strength||(phase_bin&&season))&&
                mix>=0&&mix<=1&&p_factor>0&&p_factor<=1&&rc_cap>=rc_floor&&
                std::isfinite(smooth_b)&&smooth_b>=smooth_a&&smooth_a>=0&&smooth_h>=1&&smooth_h<=1440&&
                (recovery==0||(recovery==1&&!weight))&&(!smooth_b||(!switch_penalty&&!weight))&&rate>=0&&max_proactive>=0&&pre_node>=0,"bad parameter");
    }
};
#include "trace_budget.hpp"
struct Request {
    Time at=0,arrived=-1,dispatch=-1,ready=-1,send=-1,response=-1;
    uint64_t input=0;
    int charge=0;
    int f=0,scale=0,layer=-1,path=0,ready_at_arrival=0;
    std::array<int,2> ranks{};
};
// The feeder exposes just the next wakeup time to the event loop. It
// decodes no function, request key or scale before its release deadline.
struct Trace {
private:
    std::ifstream file;
    Time due=never;
    size_t emitted=0;
    void nextWake(){
        if(emitted+1==calls.size()){
            due=never;
        }else{
            file.read(reinterpret_cast<char*>(&due),8);
            require(file&&due>=calls[emitted].at&&due<end,"bad arrival");
        }
    }
public:
    TraceBudget budget;
    Time wake()const{return due;}
    void release(size_t rid,Time t){
        require(rid==emitted+1&&rid<calls.size()&&due<=t,"arrival unavailable");
        auto& x=calls[rid];x.at=due;
        file.read(reinterpret_cast<char*>(&x.input),8);
        file.read(reinterpret_cast<char*>(&x.f),4);
        file.read(reinterpret_cast<char*>(&x.scale),4);
        require(file&&size_t(x.f)<fs.size()&&x.scale>0&&x.scale<=20000,"bad request");
        ++emitted;
        nextWake();
    }
    Time warm=0,end=0;
    std::vector<Function> fs;
    std::vector<Request> calls;
    void load(const Params& cfg,const std::string& path,Time limit){
        static_assert(sizeof(int)==4&&sizeof(Time)==8,"RR1 needs 32-bit int and 64-bit time");
        file.open(path,std::ios::binary);size_t nf=0,nr=0,np=0;
        std::string version;file>>version;
        uint16_t word=1;
        require(version=="RR1"&&*reinterpret_cast<unsigned char*>(&word)==1,"expected little endian RR1");
        file>>warm>>end>>nf>>nr>>np;
        require(file&&nf&&nr&&!warm&&end>0&&nf<=100000&&nr<=1000000000&&nr==np,"bad RR1 dimensions");
        fs.resize(nf);
        for(size_t i=0;i<nf;i++){
            auto& f=fs[i];
            file>>f.id>>f.owner>>f.kind>>f.group>>f.base>>f.lang>>f.data>>f.scratch>>f.scale>>f.extra
                >>f.bare_us>>f.lang_us>>f.user_us>>f.hot_us;
            file>>f.init_units;
            require(file&&f.init_units>0&&f.init_units<=1024&&f.scale>0&&f.scale<=20000&&
                    f.base<=1024&&f.lang<=1024&&f.scratch<=1024&&f.extra<=cfg.node&&
                    f.group>=0&&f.data<=cfg.node&&f.base+f.lang+f.init_units+f.scratch+16<=cfg.node-128,
                    "invalid RR1 function");
            require(file&&int(i)==f.id&&f.owner>=0&&f.kind>=0&&f.kind<9&&f.data>0&&f.base>=0&&
                    f.lang>=0&&f.scratch>=0&&f.extra>=0&&f.startup()>0&&f.mib()<=cfg.node,"bad function");
        }
        require(file.get()=='\n',"bad RR1 header termination");
        const auto first=std::streamoff(file.tellg());
        require(limit>=0&&limit<=end,"prefix out of range");
        if(limit&&limit<end){
            end=limit;
            size_t left=0,right=nr;
            while(left<right){
                size_t mid=(left+right)/2;
                Time at=0;
                file.seekg(first+std::streamoff(mid)*24);
                require(bool(file.read(reinterpret_cast<char*>(&at),8)),"invalid timestamp");
                if(at<end)left=mid+1;
                else right=mid;
            }
            nr=left;
            require(nr&&file.seekg(first),"no arrivals in prefix");
        }
        budget.match(path,first);
        budget.open(path,first+std::streamoff(np)*24,nr,warm,end,cfg,np);
        calls.resize(nr+1);
        nextWake();
    }
};
struct Log {
    std::ofstream baselines{"baselines.csv"},stream{"stream.csv"},commands{"commands.csv"},events{"events.csv"},responses{"responses.csv"},
           ledger{"ledger.csv"},plans{"plans.csv"},quotas{"quotas.csv"},shadow{"shadow.csv"},
           decisions{"decisions.csv"},predictions{"predictions.csv"},dp{"dp.csv"};
    Log(){
        for(auto s:{&baselines,&stream,&commands,&events,&responses,&ledger,&plans,&quotas,&shadow,&decisions,&predictions,&dp})
            s->exceptions(std::ios::badbit|std::ios::failbit);
        baselines<<std::setprecision(17)<<"t,event,id,w,f,layer,clock,freq,startup,mib,score,free,retiring,ttl\n";
        stream<<"t,type,id,worker,seq\n";
        commands<<"t,worker,seq,op,id,rid,f,mode,charge,busy,held,retiring,preparing,load,reason,access_us\n";
        events<<"t,worker,seq,op,id,rid,rc,pid,begin,created,task,start,boot,end,guest,cpu,hash,memory\n";
        responses<<"rid,input,f,owner,kind,scale,scheduled,arrival,dispatch,ready,send,response,worker,id,pid,mode,layer,path,avail,guest,cpu,hash\n";
        ledger<<"t,worker,budget,busy,held,retiring,preparing,load,queue,arrived,completed,live,desired,available,ctl_cpu,ctl_rss\n";
        plans<<"nominal,snapshot,apply,cpu,solve_us,cells,budget,target,users,positive,k,p\n";
        quotas<<"t,f,mode,n,busy_k,hold_k,gradient,cause\n";
        shadow<<"t,rid,f,kr,pr,ku1,pu1\n";
        decisions<<"t,reason,id,f,worker,score,layer,other\n";
        dp<<std::setprecision(17)<<"epoch,f,owner,expected,busy,held,forbid_p,prior,prior_n,chosen,n,k,p\n";
        predictions<<"epoch,f,owner,calls,expected,ku1,pu1,kn,pn,gap,streak,due,confidence\n";
    }
};
}
