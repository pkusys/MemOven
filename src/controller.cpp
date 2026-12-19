#include "planner.hpp"
#include "policies.hpp"
#include "transport.hpp"
#include <csignal>
#include <sys/resource.h>

namespace cluster {
struct Usage {
    int busy=0,held=0,retiring=0,preparing=0,load=0,initial=0,pre=0,live=0;
    int total()const{return busy+held+retiring;}
    void add(const Box& b,int sign){
        int value=b.mb*sign;
        live+=sign;
        if(b.dying())retiring+=value;
        else if(b.active())busy+=value;
        else held+=value;
        if(b.preparing()){
            preparing+=value;
            initial+=sign;
            if(!b.active())pre+=sign;
        }
        if(!b.idle()&&!b.dying())load+=sign;
    }
    auto key()const{return std::make_tuple(busy,held,retiring,preparing,load,initial,pre,live);}
};

#include "ledger.hpp"
class Controller {
    const Params& cfg;
    Trace& input;
    const std::vector<Function>& fs;
    std::vector<Request>& requests;
    int count;
    Log log;
    Planner plan;
    std::vector<std::set<long>> idle=std::vector<std::set<long>>(fs.size());
    std::array<std::set<long>,16> byNode;
    std::vector<std::array<int,16>> copies=std::vector<std::array<int,16>>(fs.size());
    // Indices only filter candidates. Preserve the original order at ties.
    std::map<int,std::set<long>> language;
    std::set<long> bare;
    std::vector<int> prepared=std::vector<int>(fs.size()),alive=prepared;
    using Expiry=std::pair<Time,long>;
    std::priority_queue<Expiry,std::vector<Expiry>,std::greater<Expiry>> expiry;
    void locate(const Box& b,int sign){
        if(b.dying())return;
        alive[b.f]+=sign;
        copies[b.f][b.w]+=sign;
        if(b.layer==3&&!b.active()&&(b.idle()||b.preparing()||b.op=='K'))prepared[b.f]+=sign;
        if(!b.idle())return;
        auto change=[&](std::set<long>& s){
            if(sign>0)s.insert(b.id);else s.erase(b.id);
        };
        change(byNode[b.w]);
        if(b.layer==3)change(idle[b.f]);
        if(b.layer==2)change(language[fs[b.f].group]);
        if(b.layer==1)change(bare);
    }
    Ledger ledger;
    CacheLedger cache;
    Policies policy;
    std::array<Channel,16> link;
    std::array<Usage,16> use;
    std::array<std::map<long,std::string>,16> seen;
    Fleet slots;
    long nextId=0,protectedHit=0;
    std::deque<int> waiting;
    std::priority_queue<Timer> donors;
    int arrived=0,completed=0;
    Time zero=0,nextMeter=0,lastRefill=0,nextScan=0,lastToken=0;
    double tokens=0,slowTokens=0;
    bool drain=false;
    Time now()const{return usec()-zero;}
    int space(int w)const{return cfg.node-128-use[w].total();}
    int surplus()const{return input.budget.available();}
    int cost(int i,int layer=3,int m=K)const{
        auto& f=fs[i];
        if(layer==4)return f.mib()+cfg.pag_extra;
        if(layer<3)return f.mib(layer)+f.extra;
        return f.cost(m);
    }
    // Account the materialized guest layers separately from logical P/K
    // costs. Reserve 16 MiB per process and another 128 MiB per worker.
    int physical(int i,int layer=3,int mode=K)const{
        const auto& f=fs[i];
        if(layer==4)return 16+f.base+f.lang+f.handlerMiB()+f.scratch+cfg.pag_extra;
        return 16+f.base+(layer>=2?f.lang:0)+(layer==3?f.handlerMiB()+(mode==K?f.scratch:0):0);
    }
    void startLedger(){
        input.budget.start(count,cfg);
        cache.start=input.warm;cache.end=input.end;
    }
    void finishLedger(){
        for(int w=0;w<count;++w)ledger.observe(w,now(),input.warm,input.end,use[w]);
        ledger.check(count,cfg.node,input,arrived,completed,plan.epoch,now());
        cache.observe(now(),surplus());
        cache.print();
        input.budget.finish();
        input.budget.print(std::cout);
    }
    void account(const Box& b,int sign){
        auto& u=use[b.w];
        auto t=now();
        ledger.observe(b.w,t,input.warm,input.end,u);
        cache.observe(t,surplus());
        cache.add(b,sign);
        u.add(b,sign);
        ledger.high[b.w]=std::max(ledger.high[b.w],u.total());
        locate(b,sign);
        require(u.busy>=0&&u.held>=0&&u.retiring>=0&&u.total()<=cfg.node&&u.live>=0,"node admission/accounting");
        if(!cfg.oven()||b.dying())return;
        plan.dirty=true;plan.mark(b.f);
        auto& p=plan.physical[b.f];
        if(b.active()){if(b.mode==K)p.busyK+=sign;}
        else if(b.mode==K)p.heldK+=sign;
        else p.heldP+=sign;
        auto q=plan.target[b.f];
        if(q.n>p.availableForQuota(q.mode))plan.shortage.insert(b.f);
        else plan.shortage.erase(b.f);
    }
    void meter(Time t){
        decltype(use) check;
        std::vector<ReplicaCounts> verify(fs.size());
        int active=0,held=0,departing=0;
        for(auto& [id,b]:slots){
            check[b.w].add(b,1);
            if(!b.active())held+=b.lease;
            if(b.dying())departing+=b.lease;
            if(b.dying())continue;
            auto& p=verify[b.f];
            if(b.active()){++active;if(b.mode==K)++p.busyK;}
            else if(b.mode==K)++p.heldK;
            else ++p.heldP;
        }
        if(cfg.oven())for(auto& f:fs){
            auto& p=verify[f.id];auto& q=plan.physical[f.id];
            require(p.busyK==q.busyK&&p.heldK==q.heldK&&p.heldP==q.heldP,"K credit mismatch");
        }
        require(held==cache.used&&departing==cache.retiring,"retained charge mismatch");
        require(active+int(waiting.size())+completed==arrived,"request conservation");
        rusage ctl{};getrusage(RUSAGE_SELF,&ctl);
        for(int w=0;w<count;w++){
            auto& u=use[w];
            require(u.key()==check[w].key()&&space(w)>=0,"node conservation");
            log.ledger<<t<<','<<w+1<<','<<cfg.node<<','<<u.busy<<','<<u.held<<','<<u.retiring<<','
              <<u.preparing<<','<<u.load<<','<<waiting.size()<<','<<arrived<<','<<completed<<','<<u.live
              <<','<<plan.wanted<<','<<plan.available<<','<<usec(CLOCK_PROCESS_CPUTIME_ID)<<','<<ctl.ru_maxrss<<'\n';
        }
        log.ledger.flush();log.responses.flush();
    }
    void note(Time t,const char* reason,const Box& b,double score=0,int other=-1){
        log.decisions<<t<<','<<reason<<','<<b.id<<','<<b.f<<','<<b.w+1<<','<<score<<','<<b.layer<<','<<other<<'\n';
    }
    // b has been removed from the usage ledger while changing states.
    void issue(Box& b,char op,const char* reason){
        b.op=op;
        cache.command(b,now());
        account(b,1);
        auto& c=link[b.w];b.seq=++c.seq;
        const auto& f=fs[b.f];auto& r=requests[b.rid];
        auto t=now();
        if(op=='R')r.send=t;
        auto& u=use[b.w];
        log.stream<<t<<",send,"<<b.id<<','<<b.w+1<<','<<b.seq<<'\n';
        log.commands<<t<<','<<b.w+1<<','<<b.seq<<','<<op<<','<<b.id<<','<<b.rid<<','<<b.f<<','
          <<label(b.mode)<<','<<b.mb<<','<<u.busy<<','<<u.held<<','<<u.retiring<<','<<u.preparing
          <<','<<u.load<<','<<reason<<','<<b.last<<'\n';
        std::ostringstream msg;
        msg<<b.seq<<' '<<op<<' '<<b.id<<' '<<b.rid<<' '<<b.f<<' '<<f.kind<<' '<<f.group
           <<' '<<f.base<<' '<<f.lang<<' '<<f.handlerMiB()<<' '<<f.scratch<<' '
           <<(b.rid?r.scale:f.scale)<<' '<<(op=='Z'?uint64_t(cfg.pag_ready):r.input)<<' '
           <<(op=='Z'?f.handlerMiB()+f.scratch+cfg.pag_extra:0)<<'\n';
        c.send(msg.str());
    }
    // The cache and physical reservation survive K. Only its ACK restores
    // dispatch eligibility. The lease clock continues while K is in flight.
    void retain(Box& b){
        if(b.idle()){
            account(b,-1);
            issue(b,'K',"retain");
        }
    }
    void baseline(Time t,const char* ev,const Box& b,Time ttl=0){
        log.baselines<<t<<','<<ev<<','<<b.id<<','<<b.w+1<<','<<b.f<<','<<b.layer<<','
          <<policy.clock<<','<<policy.stats[b.f].freq<<','<<fs[b.f].startup()<<','<<fs[b.f].mib()
          <<','<<b.score<<','<<space(b.w)<<','<<use[b.w].retiring<<','<<ttl<<'\n';
    }
    void retire(Box& b,const char* reason,bool donate=false){
        require(b.idle(),"retire active");
        if(cfg.oven()&&cfg.backoff_ms&&(!std::strcmp(reason,"pressure")||!std::strcmp(reason,"trim")))
            reviewAt[b.f]=now()+1000LL*cfg.backoff_ms;
        account(b,-1);
        if(cfg.policy=="fc")baseline(now(),"evict",b);
        policy.evicted(b,slots,alive[b.f]);
        if(cfg.policy=="fc")baseline(now(),"clock",b);
        b.donate=donate;
        issue(b,'D',reason);
    }
    int choose(int mb,bool pre,int function)const{
        int best=-1;
        double score=INFINITY;
        for(int w=0;w<count;w++){
            auto& u=use[w];
            if(space(w)<mb+(pre?cfg.reserve:0)||u.load>=cfg.max_load||u.initial>=cfg.max_create||
               (pre&&u.pre>=cfg.pre_node))continue;
            double rank=u.load+.4*u.initial+double(u.total())/cfg.node;
            if(cfg.spread>0)for(int j=copies[function][w];j>0;--j)rank+=cfg.spread;
            if(rank<score){best=w;score=rank;}
        }
        return best;
    }
    Box& spawn(int w,int i,int rid,int mode,int layer,Time t){
        Box b;
        b.id=++nextId;b.rid=rid;b.f=i;b.w=w;b.mode=mode;b.layer=layer;
        b.lease=cost(i,layer,rid?K:mode);
        b.mb=physical(i,layer,rid?K:mode);
        b.born=b.last=t;
        if(layer==4)b.recipients=policy.recipients(i,t);
        return slots.emplace(b.id,std::move(b)).first->second;
    }
    bool canDonate(int i)const{
        // The donor payload must fit in a single 1024 MiB field.
        const auto& f=fs[i];
        return (f.handlerMiB()+f.scratch+cfg.pag_extra<=1024&&
                               physical(i,4)<=cfg.node-128);
    }
    bool preheat(int i,int m,int layer,Time t,const char* why){
        if(layer==4&&!canDonate(i))return false;
        int mb=physical(i,layer,m);
        if(t>=input.end||(cache.used+cost(i,layer,m)>surplus()))return false;
        int w=choose(mb,true,i);
        if(w<0)return false;
        auto& b=spawn(w,i,0,m,layer,t);
        issue(b,layer==4?'Z':'C',why);
        return true;
    }
    double value(const Box& b)const{
        if(cfg.policy=="fc")return b.score;
        if(!cfg.oven())return double(b.last);
        int n=plan.physical[b.f].availableForQuota(b.mode);
        auto x=plan.target[b.f];
        if(!x.n||x.mode!=b.mode)return 0;
        return plan.gradient(b.f,b.mode,std::min(n,cfg.cap));
    }
    // A pending deletion is only a forecast. Callers must test used (which
    // includes retiring bytes) at admission, even if recovery is underway.
    void recover(int extra,Time t,const Box* protect=nullptr){
        int deficit=cache.used-cache.retiring+extra-surplus();
        if(deficit<=0)return;
        std::vector<std::tuple<double,Time,long>> candidates;
        for(auto& [id,b]:slots)if(b.idle() && &b!=protect)
            candidates.emplace_back(value(b),b.last,id);
        std::make_heap(candidates.begin(),candidates.end(),std::greater<>{});
        while(!candidates.empty()&&deficit>0){
            std::pop_heap(candidates.begin(),candidates.end(),std::greater<>{});
            auto [v,last,id]=candidates.back();candidates.pop_back();
            auto& b=slots.at(id);
            ++cache.reclaimed;deficit-=b.lease;
            note(t,"evict",b,v);retire(b,"pressure");
        }
    }
    bool updateBudget(Time t){
        if(input.budget.wake()>t)return false;
        cache.observe(t,surplus());
        const bool changed=input.budget.advance(t);
        if(changed)recover(0,t);
        return changed;
    }
    // Select an actually placeable worker. Retiring entries help forecast
    // release, but the command is never admitted until their D reply.
    bool makeRoom(int need,Time t,const Box* protect=nullptr){
        int worker=-1;
        double best=INFINITY;
        std::vector<long> win;
        for(int w=0;w<count;w++){
            auto& u=use[w];
            if(protect&&protect->w!=w)continue;
            if(u.load>=cfg.max_load||((!protect||protect->layer<3)&&u.initial>=cfg.max_create))continue;
            int free=space(w)+u.retiring;
            if(free>=need)return true;
            std::vector<std::tuple<double,Time,long>> candidates;
            for(auto id:byNode[w]){
                auto& b=slots.at(id);
                if(&b!=protect)candidates.emplace_back(value(b),b.last,id);
            }
            std::sort(candidates.begin(),candidates.end());
            std::vector<long> victims;
            double worst=-INFINITY;
            for(auto [v,last,id]:candidates){
                victims.push_back(id);free+=slots.at(id).mb;worst=v;
                if(free>=need)break;
            }
            if(free>=need && worst<best){
                worker=w;best=worst;win=std::move(victims);
            }
        }
        if(worker>=0)for(auto id:win){
            auto& b=slots.at(id);note(t,"evict",b,value(b));retire(b,"pressure");
        }
        return worker>=0;
    }
    int match(const Box& b,int f) const {
        if(!b.idle())return -1;
        if(cfg.oven()&&plan.target[f].n&&b.mode!=plan.target[f].mode)return -1;
        if(b.layer==3&&b.f==f)return 3;
        if(cfg.rainbow()&&(b.layer==1||(b.layer==2&&fs[b.f].group==fs[f].group)))return b.layer;
        if(cfg.pag()&&b.layer==4&&b.recipients.count(f))return cfg.pag_ready&&b.f==f?3:2;
        return -1;
    }
    bool dispatch(int rid,Time t,bool evict){
        auto& r=requests[rid];int i=r.f;
        int layer=0;
        Box* slot=nullptr;
        int mode=cfg.oven()?plan.target[i].mode:K;
        int need=r.charge;
        protectedHit=0;
        Box* blocked=nullptr;
        int blockedLayer=0;
        auto inspect=[&](Box& b){
            int l=match(b,i);
            if(l<1)return;
            auto& u=use[b.w];
            if(space(b.w)+b.mb<need ||u.load>=cfg.max_load||(l<3&&u.initial>=cfg.max_create)){
                if(u.load<cfg.max_load&&(l==3||u.initial<cfg.max_create)&&
                   (!blocked||l>blockedLayer||(l==blockedLayer&&std::tie(u.load,blocked->last)<
                       std::tie(use[blocked->w].load,b.last)))){
                    blocked=&b;blockedLayer=l;
                }
                return;
            }
            auto priority=[&](const Box& candidate,int hit){
                // Pagurus checks private, helper, own zygote, then donor.
                if(!cfg.pag())return hit;
                return candidate.layer==4?(candidate.f==i?2:1):(candidate.helper?3:4);
            };
            int rank=priority(b,l),current=slot?priority(*slot,layer):0;
            if(!slot||rank>current||(rank==current&&std::tie(u.load,slot->last)<std::tie(use[slot->w].load,b.last))){
                layer=l;slot=&b;
            }
        };
        if(!cfg.pag()){
            for(auto id:idle[i])inspect(slots.at(id));
            if(!layer&&cfg.rainbow())for(auto id:language[fs[i].group])inspect(slots.at(id));
            if(!layer&&cfg.rainbow())for(auto id:bare)inspect(slots.at(id));
        }else
        for(auto& [id,b]:slots)inspect(b);
        // With a larger running workspace, free space may be insufficient
        // even for a fully initialized hit. Prefer preserving the best hit
        // and wait for D acknowledgements on exactly that worker. If its
        // load or busy bytes preclude expansion, try another placement.
        if(evict&&blocked&&blockedLayer>layer&&makeRoom(need-blocked->mb,t,blocked)){
            protectedHit=blocked->id;
            return false;
        }
        // A hot hit consumes its existing image. For an initialization,
        // check the incremental logical space before dispatch. Once active,
        // the request is represented by the external trace pressure only.
        if(layer<3){
            int extra=std::max(0,cost(i)-(slot?slot->lease:0));
            if(cache.used+extra>surplus()){
                if(evict){
                    ++cache.pressureWait;
                    if(slot)protectedHit=slot->id;
                    recover(extra,t,slot);
                }
                return false;
            }
        }
        if(!slot){
            int w=choose(need,false,i);
            if(w<0){
                if(evict)makeRoom(need,t);
                return false;
            }
            slot=&spawn(w,i,rid,mode,3,t);
        }else{
            account(*slot,-1);
            if(layer==3)mode=slot->mode;
            r.path=slot->layer;
            if(layer<3)note(t,slot->layer==4?"borrow":"share",*slot,0,i);
            if(slot->layer==4){
                if(layer==3)note(t,"reclaim",*slot,0,i);
                if(cfg.pag_refill)donors.push({t+100000,slot->f,0,t+100000+1000LL*cfg.pre_retry_ms});
            }
        }
        auto& b=*slot;
        if(!r.path)r.path=layer;
        b.helper=(r.path==4&&layer<3)||b.helper;
        b.recipients.clear();
        // Keep a larger donor fully charged until guest confirms the
        // specialization (including release of its old memory).
        ++ledger.dispatch[b.w];
        b.rid=rid;b.f=i;b.mb=std::max(b.mb,need);b.layer=3;b.mode=mode;
        b.lease=cost(i);
        r.dispatch=t;r.layer=layer;
        if(layer==3)r.ready=b.ready;
        policy.touched(b,slots,layer,t);
        if(cfg.policy=="fc")baseline(t,"touch",b);
        if(layer==3)issue(b,'R',"hot");
        else if(layer)issue(b,'I',"partial");
        else issue(b,'C',"cold");
        return true;
    }
    void arrive(int rid,Time t){
        auto& r=requests[rid];
        require(r.arrived<0&&r.at<=t,"arrival mismatch");
        r.arrived=t;
        r.charge=physical(r.f);
        log.stream<<t<<",arrival,"<<rid<<",0,0\n";
        if(cfg.oven()){
            observePressure(r.f,t);
            plan.arrive(t,rid,r);
        }
        else policy.arrival(r.f,t);
        if(!cfg.pag()){
            for(auto id:idle[r.f])if(match(slots.at(id),r.f)==3){r.ready_at_arrival=1;break;}
        }else
        for(auto& [id,b]:slots)if(match(b,r.f)==3){r.ready_at_arrival=1;break;}
        // Serialize only blocked admissions, never the arrival/estimator.
        if(!waiting.empty()||!dispatch(rid,t,waiting.empty()))waiting.push_back(rid);
        if(cfg.oven())optimizeNow(now());
    }
    void respond(Box& b,Time t,const Reply& ack){
        auto& r=requests[b.rid];auto& f=fs[b.f];
        require(r.response<0&&r.arrived>=r.at&&r.dispatch>=r.arrived&&r.send>=r.dispatch&&r.ready>=0&&
               r.ready<=r.send&&t>=r.send&&b.pid==ack.pid,"invalid response lifecycle");
        r.response=t;completed++;++ledger.reply[b.w];
        log.responses<<b.rid<<','<<r.input<<','<<b.f<<','<<f.owner<<','<<f.kind<<','<<r.scale<<','
          <<r.at<<','<<r.arrived<<','<<r.dispatch<<','<<r.ready<<','<<r.send<<','<<t<<','<<b.w+1<<','
          <<b.id<<','<<ack.pid<<','<<label(b.mode)<<','<<r.layer<<','<<r.path<<','<<r.ready_at_arrival<<','
          <<ack.guest<<','<<ack.cpu<<','<<ack.hash<<'\n';
        if(cfg.oven())plan.complete(b.f,t);
        else policy.stats[b.f].lastDone=t;
    }
    void receive(int w){
        auto line=link[w].line();
        auto t=now();
        Reply a(line);
        auto& replies=seen[w];
        auto [it,fresh]=replies.try_emplace(a.seq,line);
        if(!fresh){
            require(it->second==line,"conflicting duplicate");
            log.decisions<<t<<",duplicate,"<<a.id<<",-1,"<<w+1<<",0,0,"<<a.seq<<"\n";
            return;
        }
        if(replies.size()>8192)replies.erase(replies.begin());
        link[w].confirm(a.seq);
        auto formatted=line;std::replace(formatted.begin(),formatted.end(),' ',',');
        log.stream<<t<<",ack,"<<a.id<<','<<w+1<<','<<a.seq<<'\n';
        log.events<<t<<','<<w+1<<','<<formatted<<'\n';
        auto& b=slots.at(a.id);
        require(b.seq==a.seq&&b.w==w&&b.rid==a.rid&&b.op==a.op,"stale reply");
        require(!a.rc,"invoker error "+std::to_string(w+1)+" "+line);
        if(b.pid)require(b.pid==a.pid,"pid mismatch");
        else {require(a.pid>0&&a.boot>0,"unbooted guest");b.pid=a.pid;}
        account(b,-1);
        if(a.op=='D'){
            bool donate=b.donate;int f=b.f;
            slots.erase(a.id);
            if(donate&&!drain&&waiting.empty())preheat(f,K,4,t,"zygote");
            return;
        }
        if(a.op=='R'){
            respond(b,t,a);
            // Return only the running increment on completion. Even a
            // consumed P retains its scratch until its delete is confirmed.
            b.mb=physical(b.f);
            b.rid=0;
        }else if(a.op=='L'||a.op=='B'){
            b.layer=a.op=='L'?2:1;b.mb=physical(b.f,b.layer);b.lease=cost(b.f,b.layer);
        }else if(b.rid){
            require(a.op=='C'||a.op=='I',"invalid initialization");
            requests[b.rid].ready=t;
            b.mb=requests[b.rid].charge;
            issue(b,'R',"execute");
            return;
        }
        b.op='.';b.ready=t;
        account(b,1);
        if(drain){retire(b,"drain");return;}
        if(a.op=='K'){
            if(cfg.rainbow())expiry.emplace(b.expires,b.id);
            return;
        }
        if(cfg.oven()){
            if(a.op=='R'&&b.mode==P)retire(b,"consumeP");
        }else if(cfg.rainbow()){
            b.expires=t+policy.keep(b.f,b.layer,b.lease,t);
            baseline(t,"keep",b,b.expires-t);
        }else if(cfg.hist()){
            auto [lo,hi]=policy.window(b.f);
            if(a.op=='R'&&lo>0){
                policy.timers.push({t+lo,b.f,policy.stats[b.f].version,t+lo+1000LL*cfg.pre_retry_ms});
                retire(b,"hist_gap");
            }else b.expires=t+std::max<Time>(1000,hi-(a.op=='R'?0:lo));
        }else if(cfg.pag()){
            b.expires=t+(b.layer==4||b.helper?Time(cfg.pag_life)*1000:policy.idle(b.f));
        }
        retain(b);
    }
    // A warm instance beyond the planned target can still absorb a burst.
    // Delay only the proactive trim. The slot remains fully charged and
    // eligible for makeRoom().
    std::vector<std::deque<Time>> arrivalsInSecond{fs.size()};
    std::vector<Time> reviewAt=std::vector<Time>(fs.size());
    void observePressure(int i,Time t){
        reviewAt[i]=0; // new evidence cancels the bounded refill deferral
        if(!cfg.burst_n)return;
        auto& v=arrivalsInSecond[i];
        v.push_back(t);
        while(int(v.size())>cfg.burst_n)v.pop_front();
    }
    bool deferTrim(const Box& b,Time t)const{
        // An initialization just completed. Do not trim it immediately on
        // a transient contraction. Real admissions can still evict it.
        if(cfg.settle_ms&&!b.uses&&plan.target[b.f].mode==b.mode&&
           t-b.ready<1000LL*cfg.settle_ms)return true;
        if(!cfg.grace_ms||b.mode!=K||plan.target[b.f].mode!=K||
           b.uses==0||t-b.ready>=1000LL*cfg.grace_ms)return false;
        if(!cfg.burst_n)return true;
        const auto& v=arrivalsInSecond[b.f];
        return !waiting.empty()||(int(v.size())==cfg.burst_n&&t-v.front()<1000000);
    }

    void optimizeNow(Time t){
        // Reserve space for the next queued requests before adjusting the cache.
        int queued=0;
        for(int i=0;i<std::min<int>(waiting.size(),cfg.queue_reserve);++i)
            queued+=cost(requests[waiting[i]].f);
        plan.adjust(t,surplus()-queued,zero);
        // Equivalent to filtering the ordered fleet. Re-check counts below
        // because adoption and retirement can change them inside the loop.
        std::vector<long> extra;
        for(int i:plan.excess)extra.insert(extra.end(),idle[i].begin(),idle[i].end());
        std::sort(extra.begin(),extra.end());
        for(auto id:extra){
            auto& b=slots.at(id);
            if(!b.idle()||b.id==protectedHit)continue;
            auto q=plan.target[b.f];
            if(cfg.adopt&&q.mode!=b.mode&&q.n>plan.physical[b.f].held(q.mode)){
                // An already initialized user image is valid for either
                // lifecycle. Keep all resident scratch charged on K -> P.
                int charge=std::max(b.mb,physical(b.f,3,q.mode));
                int lease=std::max(b.lease,cost(b.f,3,q.mode));
                if(charge<=space(b.w)+b.mb&&(cache.used+lease-b.lease<=surplus())){
                    account(b,-1);
                    b.mode=q.mode;b.mb=charge;b.lease=lease;
                    account(b,1);
                    log.stream<<now()<<",adopt,"<<b.id<<','<<b.w+1<<','<<charge<<'\n';
                    note(t,"adopt",b,charge,q.mode);
                }
            }
            if(q.mode!=b.mode||plan.physical[b.f].held(b.mode)>q.n){
                if(deferTrim(b,t))continue;
                if(cfg.trim_limit&&use[b.w].retiring>=cfg.trim_limit*physical(b.f))continue;
                note(t,"trim",b,value(b));retire(b,"trim");
            }
        }
        if(!waiting.empty()||!cfg.max_proactive||!cfg.pre_node||!cfg.rate||t<nextScan)return;
        const double elapsed=(t-lastToken)/1e6;
        // Keep a small shared allowance for ranks with weak immediate
        // evidence. Stronger ranks can consume the full common rate.
        if(cfg.fast_per_min>0)
            slowTokens=std::min(std::max(1.,cfg.slow_rate),slowTokens+elapsed*cfg.slow_rate);
        tokens=std::min(double(cfg.max_proactive),tokens+elapsed*cfg.rate);lastToken=t;
        int pending=0;
        for(int w=0;w<count;++w)pending+=use[w].pre;
        int n=std::min(int(tokens),cfg.max_proactive-pending);
        if(n<=0)return;
        using Candidate=std::tuple<double,int,int,int>;
        std::priority_queue<Candidate> todo;
        for(int i:plan.shortage){
            auto q=plan.target[i];
            if(t<reviewAt[i])continue;
            int rank=plan.physical[i].availableForQuota(q.mode)+1;
            if(rank>q.n)continue;
            auto benefit=plan.gradient(i,q.mode,rank);
            if(benefit>0)todo.emplace(benefit,-i,q.mode,rank);
        }
        while(n&&!todo.empty()){
            auto [v,neg,m,rank]=todo.top();todo.pop();
            int i=-neg;
            bool slow=cfg.fast_per_min>0&&plan.forecastRank(i,m,rank)*60e6<cfg.fast_per_min*cfg.bucket;
            if(slow&&slowTokens<1)continue;
            if(!preheat(i,m,3,t,m==K?"fillK":"fillP"))continue;
            if(slow)--slowTokens;
            --n;--tokens;
            if(rank<plan.target[i].n)todo.emplace(plan.gradient(i,m,rank+1),neg,m,rank+1);
        }
        nextScan=t+cfg.refill_ms*1000LL;
    }
    void expire(Time t){
        if(cfg.policy=="fc")return;
        while(!donors.empty()&&donors.top().due<=t){
            auto a=donors.top();donors.pop();
            int existing=0;
            for(auto& [id,b]:slots)if(b.f==a.f&&(b.donate||b.layer==4))existing++;
            if(existing>=cfg.pag_limit||t>=input.end)continue;
            if(waiting.empty()&&preheat(a.f,K,4,t,"replace_zygote"))continue;
            if(t<a.until){
                if(waiting.empty()&&cfg.pre_evict)makeRoom(physical(a.f,4),t);
                a.due=t+20000;donors.push(a);
            }
        }
        auto expireOne=[&](Box& b){
            if(!b.idle()||b.expires>t)return;
            if(cfg.rainbow()&&b.layer>1){
                account(b,-1);
                issue(b,b.layer==3?'L':'B',"expire_layer");
            }else if(cfg.pag()&&b.layer==3&&!b.helper&&canDonate(b.f)){
                int existing=0;
                for(auto& [id2,s]:slots)if(s.f==b.f&&(s.donate||s.layer==4))existing++;
                if(existing<cfg.pag_limit)retire(b,"offer",true);
                else {b.expires=t+cfg.pag_life*1000LL;retain(b);}
            }else retire(b,"ttl");
        };
        if(cfg.rainbow()){
            std::vector<long> due;
            while(!expiry.empty()&&expiry.top().first<=t){
                auto [end,id]=expiry.top();expiry.pop();
                auto it=slots.find(id);
                if(it!=slots.end()&&it->second.idle()&&it->second.expires==end)due.push_back(id);
            }
            std::sort(due.begin(),due.end());
            for(auto id:due)expireOne(slots.at(id));
        }else
        for(auto& [id,b]:slots)expireOne(b);
        while(!policy.timers.empty()&&policy.timers.top().due<=t){
            auto a=policy.timers.top();policy.timers.pop();
            if(a.version&&policy.stats[a.f].version!=a.version)continue;
            bool missing=prepared[a.f]==0;
            if(!missing||t>=input.end)continue;
            if(waiting.empty()&&preheat(a.f,K,3,t,cfg.hist()?"histogram":"poisson"))continue;
            if(t<a.until){
                if(waiting.empty()&&cfg.pre_evict)makeRoom(physical(a.f),t);
                a.due=t+20000;policy.timers.push(a);
            }
        }
    }
    void cycle(){
        auto t=now();
        updateBudget(t);
        if(t>=input.end&&!drain&&arrived+1==int(requests.size())&&arrived==completed){
            drain=true;
            for(auto& [id,b]:slots)if(b.idle())retire(b,"drain");
        }
        if(drain)return;
        recover(0,t);
        while(!waiting.empty()&&dispatch(waiting.front(),now(),true))waiting.pop_front();
        if(cfg.oven())optimizeNow(now());
        else expire(now());
    }
public:
    Controller(const Params& params,Trace& data,int workers):
      cfg(params),input(data),fs(input.fs),requests(input.calls),count(workers),
      plan(cfg,fs,log),policy(cfg,fs),tokens(cfg.max_proactive){
    }
    void run(const std::string& runId){
        pollfd fds[16]{};
        startLedger();
        for(int i=0;i<count;i++){
            link[i].connectBridge(i,runId);
            fds[i]={link[i].fd,POLLIN,0};
        }
        zero=usec();
        int first=0;
        Time tick=0;
        while(!drain||!slots.empty()){
            Time t=now();
            require(t<=input.end+180000000,"drain timeout");
            bool changed=updateBudget(t);
            while(arrived+1<int(requests.size())&&input.wake()<=t){
                ++arrived;
                updateBudget(now());
                input.release(arrived,now());
                arrive(arrived,now());
                changed=true;
            }
            if(changed||t>=tick||t>=input.end){
                cycle();tick=now()+10000;
            }
            if(t>=nextMeter){
                meter(now());nextMeter=t+200000;
                if(t>=lastRefill){
                    std::cout<<"t_us="<<t<<" arrived="<<arrived<<" done="<<completed
                             <<" queue="<<waiting.size()<<" containers="<<slots.size()<<std::endl;
                    lastRefill=t+10000000;
                }
            }
            if(drain&&slots.empty())break;
            Time deadline=std::min({tick,now()+10000,input.budget.wake()});
            if(arrived+1<int(requests.size()))deadline=std::min(deadline,input.wake());
            Time dt=std::max<Time>(0,deadline-now());
            for(int w=0;w<count;++w)if(link[w].buffered())dt=0;
            timespec ts{dt/1000000,(dt%1000000)*1000};
            int ready=ppoll(fds,count,&ts,nullptr);
            if(ready<0&&errno==EINTR)continue;
            os_check(ready>=0,"ppoll");
            bool replied=false;
            for(int j=0;j<count;++j){
                int w=(first+j)%count;
                if(fds[w].revents||link[w].buffered()){
                    updateBudget(now());
                    receive(w);replied=true;
                }
            }
            first=(first+1)%count;
            if(replied)cycle();
        }
        meter(now());
        finishLedger();
        for(int w=0;w<count;w++)link[w].finish();
        require(completed+1==int(requests.size()),"short run");
        std::cout<<"DRAINED "<<completed<<" us="<<now()<<" instances="<<nextId<<std::endl;
    }
};
}
int main(int argc,char** argv){
    try {
        std::signal(SIGPIPE,SIG_IGN);
        oven::require(argc==5,"control RUN WORKERS INPUT SECONDS");
        const int workers=std::stoi(argv[2]);
        const int seconds=std::stoi(argv[4]);
        oven::require(workers>0&&workers<=16&&seconds>=0&&seconds<=86400,"invalid replay parameters");
        cluster::Params cfg;cfg.read();
        cluster::Trace trace;trace.load(cfg,argv[3],int64_t(seconds)*1000000);
        std::cout<<"REPLAY "<<argv[1]<<" "<<workers<<" "<<trace.warm<<" "<<trace.end<<" "<<trace.calls.size()-1<<std::endl;
        cluster::Controller c(cfg,trace,workers);
        c.run(argv[1]);
    }catch(const std::exception& ex){
        std::cerr<<"ABORT "<<ex.what()<<std::endl;
        return 1;
    }
}
