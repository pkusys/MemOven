// Included in Planner. Maintain exactly one original last-rank loss per
// charged function. An offer wins locally on at most two intervals in spare
// memory: only the cheaper mode is feasible, then both are. Orders include
// the original function id for all equal-gain or equal-loss ties.
using Loss=std::tuple<double,int,int>;
using Bid=std::tuple<double,int,int>;
using Range=std::pair<int,int>;
struct Pick {double gain=0;int i=-1,m=0,inc=0;};
using Book=std::set<Bid>;
std::map<Range,Book> books;
std::set<Loss> losses;
struct Entry {
    int paid=0;
    Loss value{};
    struct Offer {Book* book=nullptr;Bid bid{};};
    std::array<Offer,2> sale{};
    bool marked=false;
};
std::vector<Entry> index=std::vector<Entry>(fs.size());
std::vector<int> changed;
std::set<int> excess,shortage;
void mark(int i){
    if(!index[i].marked){index[i].marked=true;changed.push_back(i);}
}
void sync(int i){
    auto& old=index[i];
    auto q=target[i];
    auto a=physical[i];
    auto membership=[i](auto& s,bool yes){
        if(yes)s.insert(i);else s.erase(i);
    };
    membership(excess,a.held(1-q.mode)>0||a.held(q.mode)>q.n);
    membership(shortage,q.n>a.availableForQuota(q.mode));
    int bill=cost(i,q.mode,q.n);
    wanted+=bill-old.paid;
    if(bill){
        Loss loss{gradient(i,q.mode,q.n),i,bill-cost(i,q.mode,q.n-1)};
        if(!old.paid||loss!=old.value){
            if(old.paid)losses.erase(old.value);
            losses.insert(loss);old.value=loss;
        }
    }else if(old.paid)losses.erase(old.value);
    old.paid=bill;
    std::array<Entry::Offer,2> updated{};
    int n=0;
    if(useful[i]&&q.n<cfg.cap){
        auto offer=[&](Pick pick,int end){
            updated[n++]={&books[{pick.inc,end}],{-pick.gain,i,pick.m}};
        };
        Pick k,p;
        for(int m:{K,P}){
            if((q.n&&q.mode!=m)||cfg.modes.find(label(m))==std::string::npos)continue;
            double g=gradient(i,m,q.n+1);
            if(g<=0||(q.n&&g<=cfg.min_extra)||0.>=g*(1-cfg.tie_band))continue;
            (m==K?k:p)={g,i,m,cost(i,m,q.n+1)-cost(i,m,q.n)};
        }
        if(k.i>=0||p.i>=0){
            bool useK=p.i<0||k.gain>=p.gain*(1-cfg.tie_band);
            auto high=useK?k:p,low=useK?p:k;
            if(low.i>=0&&low.inc<high.inc)offer(low,high.inc);
            offer(high,INT32_MAX);
        }
    }
    // A tied rank can move between the two fields without changing its
    // key. Remove the old keys before inserting new ones.
    for(int j=0;j<2;++j){
        auto& s=old.sale[j];auto& u=updated[j];
        if(s.book&&(s.book!=u.book||s.bid!=u.bid))s.book->erase(s.bid);
    }
    for(int j=0;j<2;++j){
        auto& s=old.sale[j];auto& u=updated[j];
        if(u.book&&(s.book!=u.book||s.bid!=u.bid))u.book->insert(u.bid);
        s=u;
    }
}
void syncAll(){
    for(int i:changed){index[i].marked=false;sync(i);}
    changed.clear();
}
Pick best(int spare)const{
    Pick w;
    for(auto& [r,b]:books){
        if(b.empty()||r.first>spare||(r.second!=INT32_MAX&&spare>=r.second))continue;
        auto [neg,i,m]=*b.begin();
        if(-neg>w.gain||(-neg==w.gain&&i<w.i))w={-neg,i,m,r.first};
    }
    return w;
}
void allocate(Time t){
    syncAll();
    auto remove=[&](int i,const char* why){
        auto q=target[i];
        assign(i,q.mode,q.n-1,t,why);syncAll();
    };
    while(wanted>available){
        require(!losses.empty(),"no logical victim");
        remove(std::get<1>(*losses.begin()),"pressure");
    }
    if(!cfg.adaptive)return;
    auto grow=[&](Pick win,const char* why){
        assign(win.i,win.m,target[win.i].n+1,t,why);syncAll();
    };
    if(cfg.exchange>1.){
        auto win=best(INT32_MAX);
        int need=win.inc-(available-wanted);
        if(win.i>=0&&need>0){
            int victim=-1;
            double totalLoss=0;
            int deficit=need;
            std::vector<int> selected;
            for(auto [g,i,delta]:losses){
                if(!(win.gain>cfg.exchange*g))break;
                if(i==win.i||!delta)continue;
                if(delta>=need){victim=i;break;}
                if(cfg.group_exchange&&deficit>0){
                    deficit-=delta;totalLoss+=g*delta;selected.push_back(i);
                }
            }
            if(victim>=0){
                remove(victim,"exchange");grow(win,"exchange");
            }else if(cfg.group_exchange&&deficit<=0&&win.gain*win.inc>cfg.exchange*totalLoss){
                for(int i:selected)remove(i,"exchange-group");
                grow(win,"exchange-group");
            }
        }
    }
    for(;;){
        auto win=best(available-wanted);
        if(win.i<0)break;
        grow(win,"gradient");
    }
    require(wanted>=0&&wanted<=available,"logical allocation exceeded");
}
