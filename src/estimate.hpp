#pragma once
#include "common.hpp"
#include <deque>
namespace oven {

struct Curve {
    using Row = std::array<double,max_slots+1>;
    std::array<Row,2> hits{};           // U(n) = S(0)-S(n), n = 0..cap
    int latest=0;
    double marginal(int m,int n) const {
        return n>0 ? hits[m][n]-hits[m][n-1] : 0;
    }
};

struct Bucket {
    int calls=0;
    // A request hitting shadow rank i saves one cold start for each quota
    // n>=i. Record the rank once rather than writing the whole suffix.
    std::array<std::array<int,max_slots+1>,2> rank{};
    int avoided(int mode,int count) const {
        return std::accumulate(rank[mode].begin()+1,rank[mode].begin()+1+count,0);
    }
    int cold(int mode,int count) const {return calls-avoided(mode,count);}
};

class Shadow {
    std::array<std::array<Time,max_slots>,2> ready{};
    Time last=0;
    int cap;
    Time startup;
    const Config& cfg;
    std::deque<Bucket> buckets{Bucket{}};
    Time index=0;
public:
    Shadow(Time delay,const Config& c):cap(c.cap),startup(delay),cfg(c) {}
    void delay(Time us) { startup=us; }
    const Bucket& current() const {return buckets.back();}
    const auto& states() const {return ready;}
    void advance(Time now) {
        if (now<last) throw std::logic_error("shadow time regressed");
        last=now;
        Time next=now/cfg.bucket;
        if (next==index) return;
        int keep=cfg.history+1;
        if (next-index>=keep) {buckets.clear(); index=next-keep;}
        while (index<next) {
            buckets.emplace_back();
            if(int(buckets.size())>keep) buckets.pop_front();
            ++index;
        }
    }
    std::array<int,2> arrival(Time now) {
        std::array<int,2> result{};
        advance(now);
        auto& b=buckets.back();
        ++b.calls;
        for (int m:{P,K}) {
            for (int i=0;i<cap;++i) {
                if (ready[m][i]<=now) {
                    ready[m][i]=(m==K ? never:now+startup);
                    result[m]=i+1;
                    ++b.rank[m][i+1];
                    break;
                }
            }
        }
        return result;
    }
    void completion(Time now) {
        advance(now);
        for(int i=0;i<cap;i++) {
            if (ready[K][i]==never) {
                ready[K][i]=now;
                break;
            }
        }
    }
    // A preview cannot create synthetic observations. Empty buckets decay
    // scores at their actual boundaries. Estimate per one bucket of demand.
    double predict(Time now,Curve& curve,bool closed=false) {
        advance(now);
        curve.latest=current().calls;
        for (auto &row:curve.hits) std::fill_n(row.begin(),cap+1,0.);
        double norm=0, weight=1, requests=0;
        int skip=closed||cfg.partial=="closed" ? 1:0;
        int start=int(buckets.size())-1-skip;
        for (int j=start;j>=0 && start-j<cfg.history;j--,weight*=cfg.beta) {
            const auto &b=buckets[j];
            double exposure=1.;
            if(cfg.partial=="exposure" && j==int(buckets.size())-1)
                exposure=std::max(.05,double(now%cfg.bucket)/cfg.bucket);
            norm+=weight*exposure;
            requests+=weight*b.calls;
            if (!b.calls) continue;
            for(int m:{K,P}) for(int k=1;k<=cap;++k)
                curve.hits[m][k]+=weight*b.rank[m][k];
        }
        if(norm) for(int m:{K,P}){
            double sum=0;
            for(int k=1;k<=cap;++k) {
                sum+=curve.hits[m][k];
                curve.hits[m][k]=sum/norm;
            }
        }
        return norm ? requests/norm : 0.;
    }
};

// Only complete counts before the current bucket enter the AR fit.
// ARIMA(1,0,0) with intercept, clamped slope and last-count cold start.
inline double forecast(const std::vector<int>& y,const Config& cfg) {
    int n=y.size();
    if(!n) return 0;
    if(cfg.user_forecast=="last") return y.back();
    if(cfg.user_forecast=="ewma") {
        double sum=0,norm=0;
        for(int x:y){ sum=sum*cfg.beta+x; norm=norm*cfg.beta+1; }
        return sum/norm;
    }
    if(n<3) return y.back();
    double avg0=std::accumulate(y.begin(),y.end()-1,0.)/(n-1);
    double avg1=std::accumulate(y.begin()+1,y.end(),0.)/(n-1);
    double var=0,cov=0;
    for(int i=1;i<n;++i) {
        var+=std::pow(y[i-1]-avg0,2);
        cov+=(y[i-1]-avg0)*(y[i]-avg1);
    }
    double slope=var?std::clamp(cov/var,-.99,.99):0;
    return std::max(0.,avg1+slope*(y.back()-avg0));
}

struct Demand {
    std::deque<int> buckets{0};
    Time ix=0;
    void advance(Time now,const Config& cfg) {
        auto next=now/cfg.bucket;
        if(next-ix>cfg.history+1){buckets.clear();ix=next-cfg.history-1;}
        for(;ix<next;++ix){
            buckets.push_back(0);
            if(int(buckets.size())>cfg.history+1) buckets.pop_front();
        }
    }
    void arrival(Time now,const Config& cfg){advance(now,cfg); ++buckets.back();}
    double estimate(Time now,const Config& cfg) {
        advance(now,cfg);
        return forecast({buckets.begin(),buckets.end()-1},cfg);
    }
};
} // namespace oven
