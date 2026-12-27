#pragma once
#include "plan.hpp"
#include <deque>
#include <iostream>
#include <tuple>
#include <queue>
#include <numeric>
#include <iomanip>

namespace cluster {
using namespace oven;
struct Params : Config {
    int64_t capacity_kb=32000000,pressure_base_kb=0,pressure_ppm=1000000;
    int hard_mib=30517, max_load=18, max_create=7, pre_node=4;
    Bytes nodeBytes()const{return capacity_kb*1000;}
    int refill_ms=25;
    double exchange=2.25, demand_floor=0, smooth_a=5, smooth_b=60;
    Time season=60000000, lookahead=2350000, late=550000, refresh_us=65000;
    double mix=.66, p_factor=.82;
    Time phase_bin=1000000, recurrence_ahead=7500000;
    int recurrence=16, smooth_h=60;
    double urgency=.4, residual_strength=.95, spread=.35;
    double first_mass=.1, fast_per_min=1, slow_rate=3.2;
    int rc_warmup_ms=1000, pre_retry_ms=0;

    void read(const std::string& path="policy.cfg"){
        std::ifstream src(path);
        require(bool(src),"policy.cfg missing");
        std::map<std::string,std::string> settings;
        std::string key,val;
        while(src>>key){
            require(bool(src>>val),"missing value for "+key);
            require(settings.emplace(key,val).second,"duplicate setting "+key);
        }
        // Consume only the fields used by this method, in any input order.
        auto take=[&](const std::string& name,auto& dest){
            auto it=settings.find(name);
            require(it!=settings.end(),"missing setting "+name);
            std::istringstream text(it->second);
            require(bool(text>>dest)&&text.peek()==EOF,"bad value for "+name);
            settings.erase(it);
        };
        take("policy",policy);
        require(oven()||rainbow()||policy=="fc","unknown method");
        take("hard_mib",hard_mib);
        take("max_load",max_load);
        take("max_create",max_create);
        take("pre_node",pre_node);
        take("spread",spread);
        // These are case fields supplied by the driver, independent of the method.
        if(settings.count("capacity_kb"))take("capacity_kb",capacity_kb);
        if(settings.count("pressure_base_kb"))take("pressure_base_kb",pressure_base_kb);
        if(settings.count("pressure_ppm"))take("pressure_ppm",pressure_ppm);
        require((capacity_kb==28000000||capacity_kb==30000000||capacity_kb==32000000)
            &&pressure_base_kb==0&&pressure_ppm==1000000&&hard_mib==30517,"bad capacity");
        require(max_load==18&&max_create==7&&pre_node==4&&spread>=0,"bad worker parameters");
        if(oven()){
            take("margin_bytes",margin);
            take("quantum_bytes",quantum);
            take("cap",cap);
            take("period",period);
            take("bucket",bucket);
            take("offset",offset);
            take("history",history);
            take("beta",beta);
            take("tie_band",tie_band);
            take("exchange",exchange);
            take("min_extra",min_extra);
            take("demand_floor",demand_floor);
            take("smooth_a",smooth_a);
            take("smooth_b",smooth_b);
            take("smooth_h",smooth_h);
            take("p_factor",p_factor);
            take("season",season);
            take("lookahead",lookahead);
            take("late",late);
            take("refresh_us",refresh_us);
            take("phase_bin",phase_bin);
            take("urgency",urgency);
            take("residual_strength",residual_strength);
            take("mix",mix);
            take("recurrence",recurrence);
            take("recurrence_ahead",recurrence_ahead);
            take("first_mass",first_mass);
            take("rate",rate);
            take("max_proactive",max_proactive);
            take("refill_ms",refill_ms);
            take("fast_per_min",fast_per_min);
            take("slow_rate",slow_rate);
            require(cap>=1&&cap<=max_slots&&quantum>=MiB&&quantum<=1024*MiB
                &&margin>=0&&margin<=nodeBytes()&&bucket==60000000&&period==60000000
                &&offset>=0&&history>0&&history<60&&beta>0&&beta<1
                &&first_mass>0&&first_mass<=1&&fast_per_min>=0&&slow_rate>0
                &&recurrence>=0&&recurrence<=1440&&recurrence_ahead>=0&&recurrence_ahead<bucket
                &&season>=0&&lookahead>0&&late>=0&&refresh_us>0&&(!season||lookahead+late<season)
                &&phase_bin>=0&&(!phase_bin||(season&&season%phase_bin==0&&phase_bin+lookahead+late<season))
                &&(!season||!residual_strength||phase_bin>0)
                &&urgency>=0&&urgency<=1&&residual_strength>=0&&residual_strength<=1&&mix>=0&&mix<=1
                &&p_factor>0&&p_factor<=1&&smooth_b>=smooth_a&&smooth_a>=0&&smooth_h>=1&&smooth_h<=1440
                &&rate>=0&&max_proactive>=0&&refill_ms>=0,"bad MemOven parameter");
        }else if(rainbow()){
            take("rc_alpha",rc_alpha);
            take("quantile",quantile);
            take("window",window);
            take("rc_floor",rc_floor);
            take("rc_warmup_ms",rc_warmup_ms);
            take("pre_retry_ms",pre_retry_ms);
            require(rc_alpha>0&&rc_alpha<1&&quantile>0&&quantile<1&&window>0
                &&rc_floor>=0&&rc_floor<=600000000&&rc_warmup_ms>=0&&pre_retry_ms>=0,
                "bad RainbowCake parameter");
        }
        if(!settings.empty())throw std::runtime_error("unknown setting for "+policy+": "+settings.begin()->first);
    }
};
#include "trace_budget.hpp"
struct Request {
    Time at=0,arrived=-1,dispatch=-1,ready=-1,send=-1,response=-1;
    uint64_t input=0;
    Bytes charge=0;
    int f=0,scale=0,worker=-1,layer=-1,path=0,ready_at_arrival=0;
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
    void load(const Params& cfg,const std::string& path,Time limit=0){
        static_assert(sizeof(int)==4&&sizeof(Time)==8,"replay needs 32-bit int and 64-bit time");
        file.open(path,std::ios::binary);size_t nf=0,nr=0,np=0;
        std::string version;file>>version;
        uint16_t word=1;
        require(version==TraceBudget::format&&*reinterpret_cast<unsigned char*>(&word)==1,"expected little endian replay");
        file>>warm>>end>>nf>>nr>>np;
        require(file&&nf&&nr&&warm>=0&&end>warm&&nf<=100000&&nr<=np&&np<=1000000000,"bad replay dimensions");
        fs.resize(nf);std::map<int,Bytes> runtimes;
        for(size_t i=0;i<nf;i++){
            auto& f=fs[i];
            file>>f.id>>f.owner>>f.kind>>f.group>>f.base>>f.lang>>f.data>>f.scratch
                >>f.bare_us>>f.lang_us>>f.user_us>>f.hot_us
                >>f.bare>>f.runtime>>f.prewarm>>f.keep>>f.fixed>>f.perItem>>f.workload;
            require(file&&int(i)==f.id,"invalid replay function");
            f.check();
            require(!i||f.bare==fs[0].bare,"inconsistent base layer");
            require(runtimes.emplace(f.group,f.runtime).first->second==f.runtime,"inconsistent runtime layer");
            require(f.keep<=cfg.nodeBytes(),"function larger than worker");
        }
        require(file.get()=='\n',"bad replay header termination");
        const auto first=std::streamoff(file.tellg());
        const auto storedCalls=nr,carry=np-nr;
        require((!limit||limit>warm)&&limit<=end,"prefix out of range");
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
        budget.match(path,first,carry);
        budget.open(path,first+std::streamoff(storedCalls)*24,nr+carry,warm,end,cfg,np);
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
        baselines<<std::setprecision(17)<<"t,event,id,w,f,layer,clock,freq,startup,keep_bytes,score,free,retiring,ttl\n";
        stream<<"t,type,id,worker,seq\n";
        commands<<"t,worker,seq,op,id,rid,f,mode,charge,busy,held,retiring,preparing,load,reason,access_us\n";
        events<<"t,worker,seq,op,id,rid,rc,pid,begin,created,task,start,boot,end,guest,cpu,hash,memory\n";
        responses<<"rid,input,f,owner,kind,scale,scheduled,arrival,dispatch,ready,send,response,worker,id,pid,mode,layer,path,avail,guest,cpu,hash\n";
        ledger<<"t,worker,budget,busy,held,retiring,preparing,load,queue,arrived,completed,live,desired,available,ctl_cpu,ctl_rss\n";
        plans<<"nominal,snapshot,apply,cpu,solve_us,cells,budget,target,users,positive,k,p\n";
        quotas<<"t,f,mode,n,previous_mode,previous_n,gradient,cause\n";
        shadow<<"t,rid,f,kr,pr,ku1,pu1\n";
        decisions<<"t,reason,id,f,worker,score,layer,other\n";
        dp<<std::setprecision(17)<<"epoch,f,owner,expected,prior,prior_n,chosen,n,k,p\n";
        predictions<<"epoch,f,owner,calls,expected,ku1,pu1,kn,pn,gap,streak,due,confidence\n";
    }
};
}
