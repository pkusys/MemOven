#pragma once
#include "config.hpp"

namespace cluster {
// A seasonal EWMA of *previously observed ranks*. For a request at time t,
// estimate activity in a window around the same phase of each past cycle.
// The ordinary count estimator remains active for unpredictable traffic.
class Season {
    struct Observed {
        Time t;
        std::array<int,2> ranks;
    };
    std::deque<Observed> past;
    // Estimate the predictability of an observed phase separately for
    // each function. Use only full, elapsed periods. Do not use the most
    // recent, incomplete period to fit its own expected invocation count.
    Time fitted=-1;
    double mean=0,regularity=0,repetition=0;
    void fit(Time t,const Params& cfg){
        const Time period=cfg.season,epoch=t/period;
        if(epoch==fitted)return;
        fitted=epoch;
        int n=int(std::min<Time>(epoch,cfg.history));
        mean=regularity=repetition=0;
        if(!n)return;
        std::vector<int> counts(n);
        std::map<std::pair<int,Time>,int> cells;
        for(auto& e:past){
            int j=int(epoch-1-e.t/period);
            if(j<0||j>=n)continue;
            ++counts[j];++cells[{j,e.t%period/cfg.phase_bin}];
        }
        double w=1,den=0,avg2=0;
        for(int x:counts){
            den+=w;mean+=w*x;avg2+=w*x*x;w*=cfg.beta;
        }
        mean/=den;
        if(mean==0)return;
        double variance=std::max(0.,avg2/den-mean*mean);
        regularity=std::min(1.,6./mean)/(1+variance/std::max(1.,mean));
        // With one complete period we cannot yet distinguish true repeats
        // from noise. Limit the effect of isolated coincidences.
        if(n==1){
            repetition=std::min(.4,2./mean);
            return;
        }
        int overlap=0,total=0;
        for(int j=0;j<n-1;j++)total+=std::max(counts[j],counts[j+1]);
        for(auto& [cell,count]:cells){
            auto [j,b]=cell;
            auto it=cells.find({j+1,b});
            if(it!=cells.end())overlap+=std::min(count,it->second);
        }
        if(total){
            double chance=std::min(.92,1.-std::exp(-mean*cfg.phase_bin/period));
            repetition=std::clamp((double(overlap)/total-chance)/(1-chance),0.,1.);
        }
    }
    double residual(Time now,const Params& cfg)const{
        if(!mean||!regularity)return 1.;
        Time start=now/cfg.season*cfg.season;
        auto it=std::lower_bound(past.begin(),past.end(),start,
            [](const Observed& e,Time t){return e.t<t;});
        double remaining=std::max(0.,mean-double(past.end()-it));
        double fraction=double(start+cfg.season-now)/cfg.season;
        double rate=std::min(4.,remaining/(mean*std::max(.08,fraction)));
        double tail=std::min(1.,double(start+cfg.season-now)/(cfg.lookahead+cfg.late));
        return 1+cfg.residual_strength*regularity*tail*(rate-1);
    }
public:
    void push(Time t, const std::array<int,2>& ranks){past.push_back({t,ranks});}
    void blend(Time now, const Params& cfg, Curve& out){
        const Time period=cfg.season;
        const Time ahead=cfg.lookahead, back=cfg.late;
        if(!period||(!cfg.mix&&!cfg.residual_strength))return;
        // Optional binning uses only phase observations from previous
        // periods. The expanded search covers rounding across a boundary.
        const Time bin=cfg.phase_bin;
        Time retain=period*(cfg.history+int(cfg.residual_strength>0))+back+bin;
        while(!past.empty()&&past.front().t<now-retain)past.pop_front();
        if(now+ahead<period||past.empty())return;
        double mix=cfg.mix,scale=1;
        if(cfg.residual_strength){
            fit(now,cfg);
            scale=residual(now,cfg);
            mix*=.04+.96*repetition;
        }
        Curve cyclic;
        Time center=now-period;
        double norm=0,w=1;
        for(int j=0;j<cfg.history && center+ahead>=0;++j,center-=period,w*=cfg.beta){
            const Time lo=std::max<Time>(0,center-back);
            const Time hi=center+ahead;
            if(hi<=lo)continue;
            norm+=w*double(hi-lo)/cfg.bucket;
            auto it=std::lower_bound(past.begin(),past.end(),lo-bin,
                [](const Observed& e,Time t){return e.t<t;});
            // Within a bin, discount arrivals already observed in the
            // current cycle, in order. For each prior cycle the residual
            // is max(0, historic count - arrivals so far). This only
            // changes prediction. Neither row of shadow slots is altered.
            auto actual=past.end();
            if(cfg.phase_residual)
                actual=std::lower_bound(past.begin(),past.end(),now-back-bin,
                    [](const Observed& e,Time t){return e.t<t;});
            for(;it!=past.end() && it->t<hi+bin;++it){
                Time phase=bin?it->t/bin*bin+bin/2:it->t;
                if(phase<lo||phase>=hi)continue;
                if(cfg.phase_residual){
                    const Time begin=phase-bin/2+period*(j+1);
                    while(actual!=past.end()&&actual->t<begin)++actual;
                    if(actual!=past.end()&&actual->t<=now&&actual->t<begin+bin){
                        ++actual;
                        continue;
                    }
                }
                // Linear intensity kernel with unit mean over a full window.
                // A later expected arrival gets a smaller share of scarce
                // admission slots. Raw inclusion ranks are untouched.
                double position=double(phase-center+back)/(ahead+back);
                double mass=w*(1+cfg.urgency*(1-2*position));
                for(int m:{K,P}){
                    int rank=it->ranks[m];
                    if(rank)cyclic.hits[m][rank]+=mass;
                }
            }
        }
        if(norm<=0)return;
        // Avoid division by a very short exposure at the first boundary.
        norm=std::max(norm,double(ahead+back)/cfg.bucket);
        for(int m:{K,P}){
            double sum=0;
            for(int n=1;n<=cfg.cap;++n){
                sum+=cyclic.hits[m][n];
                double& old=out.hits[m][n];
                old=(1-mix)*scale*old+mix*sum/norm;
            }
        }
    }
};
}
