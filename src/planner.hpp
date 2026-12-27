#pragma once
#include "season.hpp"
#include "recurrence.hpp"
#include <functional>
namespace cluster {

struct Planner {
    const Params& cfg;
    const std::vector<Function>& fs;
    Log& log;
    std::vector<Shadow> shadows;
    std::vector<Season> seasonal;
    std::vector<Recurrence> intermittent;
    std::vector<Curve> pred;
    std::vector<Choice> target;
    std::function<void(int,Choice,Choice,Time)> changedQuota;
    std::vector<unsigned> observed=std::vector<unsigned>(fs.size());
    std::map<int,Demand> demand;

    bool dirty=true;
    std::vector<Time> validUntil=std::vector<Time>(fs.size(),-1);
    std::vector<unsigned char> useful=std::vector<unsigned char>(fs.size(),0);
    Time next,lastBucket=-1,nextRefresh=0;
    int epoch=0;Bytes wanted=0,available=0;
    Planner(const Params& c,const std::vector<Function>& functions, Log& out)
      :cfg(c),fs(functions),log(out),seasonal(fs.size()),intermittent(fs.size()),pred(fs.size()),target(fs.size()),next(c.offset?c.offset:c.period){
        shadows.reserve(fs.size());
        for(const auto& f:fs){
            shadows.emplace_back(f.startup(),cfg);
            demand.try_emplace(f.owner);
        }
    }
    void refresh(int i, Time t){
        if(validUntil[i]<0)return;

        if(t>=validUntil[i])validUntil[i]=-1;
        shadows[i].predict(t,pred[i]);
        if(cfg.season)seasonal[i].blend(t,cfg,pred[i]);
        if(cfg.recurrence)intermittent[i].blend(t,cfg,pred[i]);

        if(cfg.p_factor!=1)
            for(int n=1;n<=cfg.cap;++n)pred[i].hits[P][n]*=cfg.p_factor;

        mark(i);
        useful[i]=pred[i].hits[P][cfg.cap]>0||pred[i].hits[K][cfg.cap]>0;
    }
    void bucket(Time t) {
        if(lastBucket==t/cfg.bucket&&((!cfg.season&&!cfg.recurrence)||t<nextRefresh))return;
        nextRefresh=t+cfg.refresh_us;
        for(auto& f:fs)refresh(f.id,t);
        lastBucket=t/cfg.bucket;
    }
    void arrive(Time t,int rid,Request& x){
        int i=x.f;
        dirty=true;
        validUntil[i]=never;
        demand.at(fs[i].owner).arrival(t,cfg);
        ++observed[i];
        x.ranks=shadows[i].arrival(t);
        if(cfg.season)seasonal[i].push(t,x.ranks);
        if(cfg.recurrence)intermittent[i].observe(t,x.ranks,cfg);
        refresh(i,t);
        const auto epochs=std::max(cfg.history,intermittent[i].gap)+1;
        validUntil[i]=std::max<Time>((t/cfg.bucket+epochs)*cfg.bucket,
            t+cfg.season*(cfg.history+1)+cfg.late+cfg.phase_bin+1);
        log.shadow<<t<<','<<rid<<','<<i<<','<<x.ranks[K]<<','<<x.ranks[P]<<','
                  <<pred[i].hits[K][1]<<','<<pred[i].hits[P][1]<<'\n';
    }
    void complete(int f,Time t){shadows[f].completion(t);}
    Bytes cost(int i,int m,int n)const{return n*fs[i].cost(m);}
    double forecastRank(int i,int m,int n)const {
        double benefit=pred[i].marginal(m,n);
        return observed[i]==1?benefit*cfg.first_mass:benefit;
    }
    double gradient(int i,int m,int n)const {
        if(n<=0)return 0.;
        double benefit=forecastRank(i,m,n);
        double exposure=std::max(0.,benefit)*fs[i].startup()/cfg.bucket;
        return -std::expm1(-exposure)/fs[i].cost(m);
    }
    void assign(int i,int m,int n,Time t,const char* cause){
        require(n>=0&&n<=cfg.cap,"quota bounds");
        auto& q=target[i];
        if(!n)m=K;
        if(m==q.mode&&n==q.n)return;
        log.quotas<<t<<','<<i<<','<<label(m)<<','<<n<<','<<label(q.mode)<<','<<q.n
            <<','<<gradient(i,m,n)<<','<<cause<<'\n';
        dirty=true;
        Choice old=q;
        q={m,n};
        if(changedQuota)changedQuota(i,old,q,t);
        mark(i);
    }
    Snapshot snapshot(Time t,int& positive){
        Snapshot s;
        s.budget=available;
        ++epoch;
        s.current=target;
        positive=0;
        s.smooth_a=cfg.smooth_a;s.smooth_b=cfg.smooth_b;
        const bool smooth=cfg.smooth_b>0;

        const int horizon=smooth?cfg.smooth_h:1;
        for(auto&[id,a]:demand){
            double value=a.estimate(t,cfg);
            if(value>0)++positive;
            s.demand[id]=value?horizon*std::max(value,cfg.demand_floor):0.;
        }
        for(const auto& f:fs)refresh(f.id,t);
        s.curves=pred;
        if(smooth){

            std::map<int,double> mass;
            for(const auto& f:fs)
                mass[f.owner]+=shadows[f.id].predict(t,s.curves[f.id],true);
            for(const auto& f:fs){
                double denom=mass.at(f.owner);
                double scale=denom>0?s.demand.at(f.owner)/denom:0.;

                for(int m:{K,P})
                    for(int n=1;n<=cfg.cap;++n)
                        s.curves[f.id].hits[m][n]*=scale*(m==P?cfg.p_factor:1.);
            }
        }
        for(const auto& f:fs){
            int i=f.id;
            const auto& x=s.curves[i];
            log.predictions<<epoch<<','<<i<<','<<f.owner<<','<<x.latest<<','<<s.demand[f.owner]<<','
              <<x.hits[K][1]<<','<<x.hits[P][1]<<','<<x.hits[K][cfg.cap]<<','<<x.hits[P][cfg.cap]<<','
              <<intermittent[i].gap<<','<<intermittent[i].run<<','<<intermittent[i].due<<','<<intermittent[i].confidence<<'\n';
        }

        return s;
    }
    void solve(Time t,Time zero){
        auto nominal=next;
        next+=cfg.period;
        int positive=0;
        auto p=optimize(cfg,fs,snapshot(t,positive));
        int totals[2]={};
        for(auto& f:fs){
            auto q=p.next[f.id];totals[q.mode]+=q.n;
            assign(f.id,q.mode,q.n,t,"dp");

            const auto& input=p.input;
            const auto& prior=input.current[f.id];
            log.dp<<epoch<<','<<f.id<<','<<f.owner<<','<<input.demand.at(f.owner)<<','
                <<label(prior.mode)<<','<<prior.n<<','<<label(q.mode)<<','<<q.n;
            for(int m:{K,P}){
                for(int rank=0;rank<=cfg.cap;++rank)
                    log.dp<<(rank?'|':',')<<input.curves[f.id].hits[m][rank];
            }
            log.dp<<'\n';
        }
        log.plans<<nominal<<','<<t<<','<<usec()-zero<<','<<p.cpu<<','<<p.solve_us<<','<<p.cells<<','
          <<available<<','<<std::setprecision(12)<<p.target<<','<<demand.size()<<','<<positive<<','<<totals[K]<<','<<totals[P]<<'\n';
    }
#include "indices.hpp"

    void adjust(Time t,Bytes free,Time zero){
        if(!dirty&&t<next&&available==std::max<Bytes>(0,free-cfg.margin)&&lastBucket==t/cfg.bucket&&
           ((!cfg.season&&!cfg.recurrence)||t<nextRefresh))return;
        dirty=false;
        bucket(t);
        available=std::max<Bytes>(0,free-cfg.margin);
        if(t>=next)solve(t,zero);
        allocate(t);
    }
};
}
