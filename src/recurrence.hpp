#pragma once
#include "config.hpp"

namespace cluster {
// Estimate recurrence from the gaps between active buckets.
class Recurrence {
    struct Active {
        Time epoch;
        Bucket sample;
    };
    std::deque<Active> active;
public:
    int gap=0,run=0;
    bool due=false;
    double confidence=0;
    void observe(Time t,const std::array<int,2>& ranks,const Params& cfg){
        const Time index=t/cfg.bucket;
        if(active.empty()||active.back().epoch!=index){
            require(active.empty()||active.back().epoch<index,"active order");
            active.push_back({index,{}});
            if(active.size()>6)active.pop_front();
        }
        auto& b=active.back().sample;
        ++b.calls;
        for(int m:{K,P})if(int n=ranks[m]){
            require(n>=1&&n<=cfg.cap,"active rank");
            ++b.rank[m][n];
        }
    }
    void blend(Time t,const Params& cfg,Curve& x){
        gap=run=0;due=false;confidence=0;
        if(!cfg.recurrence||active.size()<2)return;
        const int l=int(active.size())-1;
        Time d=active[l].epoch-active[l-1].epoch;
        if(d<=1||d>cfg.recurrence)return;
        // Invalidate the fit as soon as an expected bucket has elapsed
        // without an observation. Dense activity uses the regular estimator.
        const Time start=(active[l].epoch+d)*cfg.bucket;
        if(t>=start+cfg.bucket||active[l].sample.calls>4||active[l-1].sample.calls>4)return;
        gap=int(d);
        for(int j=l;j>0&&active[j].epoch-active[j-1].epoch==d&&active[j-1].sample.calls<=4;--j)++run;
        if(!run)return;
        confidence=run>=2?.995:(l==1?.82:.48);
        due=t>=start-cfg.recurrence_ahead;
        // One-period forecast conditioned on the observed activity gap.
        // The raw rank histogram is untouched. If the current activation
        // already started, retain its additional expected demand.
        double sum=0,w=1,calls=0;
        Curve q;
        for(int j=l;j>=l-run;--j,w*=cfg.beta){
            auto& b=active[j].sample;
            sum+=w;calls+=w*b.calls;
            for(int m:{K,P}){
                int hits=0;
                for(int n=1;n<=cfg.cap;++n){
                    hits+=b.rank[m][n];
                    q.hits[m][n]+=w*hits;
                }
            }
        }
        double fraction=0;
        if(due){
            // Once the expected minute starts, unseen activity is spread
            // over its remaining exposure. Bound the intensity near the end.
            fraction=1/std::clamp(double(start+cfg.bucket-t)/cfg.bucket,.25,1.);
        }else if(t/cfg.bucket==active.back().epoch){
            fraction=std::max(0.,1-active.back().sample.calls*sum/calls);
        }
        for(int m:{K,P})for(int n=1;n<=cfg.cap;++n){
            auto& old=x.hits[m][n];
            old=(1-confidence)*old+confidence*fraction*q.hits[m][n]/sum;
        }
    }
};
}
