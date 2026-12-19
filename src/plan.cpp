#include "plan.hpp"
#include <queue>

namespace oven {
namespace {
struct Option {int cost; double gain; Choice pick;};
struct Item {int f; std::vector<Option> choices;};
struct User {
    double expected=0,a=0,b=0;
    double level(double saved) const {
        // Maximize the complement of the worst predicted cold rate.
        // Inactive users are excluded from both the search and feasibility.
        return (std::min(saved,expected)+(b-a))/(expected+b);
    }
    int allocation=0;
    std::vector<Item> items;
    std::vector<double> best;
    std::vector<uint8_t> path;
    int width() const {return int(best.size());}
    void pack(int budget) {
        // A user cannot buy more than its largest undominated option per
        // function. A small profile should not consume a full budget table.
        int bound=0;
        for(const auto &item:items) bound=std::min(budget,bound+item.choices.back().cost);
        best.assign(bound+1,0.);
        path.resize(best.size()*items.size());
        for(size_t i=0;i<items.size();i++){
            auto &opts=items[i].choices;
            // Descending caps keep every source cell on the previous row.
            for(int m=bound;m>=0;--m) {
                uint8_t pick=0;
                for(int j=1;j<int(opts.size()) && opts[j].cost<=m;++j){
                    double v=best[m-opts[j].cost]+opts[j].gain;
                    if(v>best[m]) { best[m]=v; pick=j; }
                }
                path[i*width()+m]=pick;
            }
        }
    }
    int minimum(double ratio) const {
        if(!ratio || !expected) return 0;
        // Divide as in the candidate generation to avoid an inverse-rounding
        // error just above a reachable level.
        int lo=-1,hi=width();
        while(hi-lo>1) {
            int m=(lo+hi)/2;
            if(level(best[m])>=ratio) hi=m; else lo=m;
        }
        return hi;
    }
    std::pair<double,int> next_step(int left) const {
        double gain=0.;
        int step=0;
        for(int i=1;i<=left && allocation+i<width();++i) {
            double slope=(best[allocation+i]-best[allocation])/i;
            if(slope>gain){gain=slope; step=i;}
        }
        return {gain,step};
    }
    void reconstruct(std::vector<Choice>& picks) const {
        int m=allocation;
        for (size_t i=items.size();i-->0;){
            const auto& item=items[i];
            auto &opt=item.choices[path[i*width()+m]];
            picks[item.f]=opt.pick;
            m-=opt.cost;
        }
    }
};
int units(const Function& f,int m,const Config& cfg) {
    return (f.cost(m)+cfg.quantum-1)/cfg.quantum;
}
Item options(const Function& f,const Snapshot& snap,const Config& cfg) {
    const auto &u=snap.curves[f.id];
    std::vector<Option> list;
    for (int mode:{K,P}){
        if(cfg.modes.find(label(mode))==std::string::npos) continue;
        if(mode==P && !snap.forbid_p.empty() && snap.forbid_p[f.id]) continue;
        for(int n=1;n<=cfg.cap;++n){
            double value=u.hits[mode][n];
            if(cfg.switch_penalty>0 && !snap.current.empty() && snap.current[f.id].n &&
               snap.current[f.id].mode!=mode)
                value=std::max(0.,value-cfg.switch_penalty);
            if(!value) continue;
            list.push_back({units(f,mode,cfg)*snap.count(f.id,mode,n),value,{mode,n}});
        }
    }
    std::sort(list.begin(),list.end(),[](auto &a,auto &b) {
        if (a.cost!=b.cost) return a.cost<b.cost;
        if (a.gain!=b.gain) return a.gain>b.gain;
        return a.pick.mode<b.pick.mode;
    });
    Item item{f.id,{{0,0.,{}}}};
    for(auto &o:list) if(o.gain>item.choices.back().gain) item.choices.push_back(o);
    return item;
}
} // namespace

Plan optimize(const Config& cfg,const std::vector<Function>& funcs, Snapshot snap) {
    auto begin=usec(), cpu=usec(CLOCK_THREAD_CPUTIME_ID);
    Plan out;
    out.next.resize(funcs.size());
    int capacity=snap.budget/cfg.quantum;
    std::map<int,User> users;
    for(auto& f:funcs) {
        auto& user=users[f.owner];
        auto opt=options(f,snap,cfg);
        if(opt.choices.size()>1) user.items.push_back(std::move(opt));
    }
    std::vector<double> levels{0};
    for(auto &[id,u]:users){
        u.expected=snap.demand.at(id);u.a=snap.smooth_a;u.b=snap.smooth_b;
        u.pack(capacity);
        out.cells+=u.path.size();
        if(!u.expected) continue;
        // Even a zero allocation can be a binding smoothed level.
        if(u.b>0)levels.push_back(u.level(0));
        double prev=0;
        for(double val:u.best) {
            if(val>prev) levels.push_back(u.level(val));
            prev=val;
            if(val>=u.expected) break;
        }
    }
    std::sort(levels.begin(),levels.end());
    levels.erase(std::unique(levels.begin(),levels.end()),levels.end());
    int lower=0,upper=levels.size();
    while(upper-lower>1) {
        int mid=(lower+upper)/2,left=capacity;
        for(auto &[id,u]:users) {
            int minimum=u.minimum(levels[mid]);
            if(minimum>=u.width() || minimum>left) {left=-1;break;}
            left-=minimum;
        }
        if(left>=0) lower=mid;
        else upper=mid;
    }
    out.target=levels[lower];
    int remaining=capacity;
    for(auto &[id,u]:users) {
        u.allocation=u.minimum(out.target);
        remaining-=u.allocation;
    }
    // Secondary tie-break after attaining the optimal minimum. A stale
    // candidate that no longer fits is recomputed against the smaller slack.
    using Step=std::tuple<double,int,int>;
    std::priority_queue<Step> steps;
    auto push=[&](int id,const User& u) {
        auto [gain,step]=u.next_step(remaining);
        if(step) steps.emplace(gain,-id,step);
    };
    for(auto &[id,u]:users) push(id,u);
    while (remaining>0 && !steps.empty()) {
        auto [slope,neg_id,step]=steps.top();
        steps.pop();
        auto& u=users.at(-neg_id);
        if(step<=remaining) {u.allocation+=step;remaining-=step;}
        push(-neg_id,u);
    }
    for(auto &[id,u]:users) u.reconstruct(out.next);
    // Avoid a policy switch or an extra replenishment when it preserves
    // predicted utility exactly and the unused physical slack permits it.
    if(cfg.tie_band>0 && cfg.modes=="KP" && !cfg.switch_penalty) {
        int slack=capacity;
        for (auto& f:funcs) {
            auto x=out.next[f.id];
            slack-=snap.count(f.id,x.mode,x.n)*units(f,x.mode,cfg);
        }
        for(auto& f:funcs) {
            auto& x=out.next[f.id];
            if(!x.n || x.mode==K) continue;
            int extra=snap.count(f.id,K,x.n)*units(f,K,cfg)-x.n*units(f,P,cfg);
            auto& c=snap.curves[f.id];
            if(extra<=slack && c.hits[K][x.n]>=c.hits[P][x.n]) {
                slack-=extra;
                x.mode=K;
            }
        }
    }
    out.input=std::move(snap);
    out.cpu=usec(CLOCK_THREAD_CPUTIME_ID)-cpu;
    out.solve_us=usec()-begin;
    return out;
}
} // namespace oven
