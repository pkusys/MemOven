#include "planner.hpp"
#include "policies.hpp"
#include "slots.hpp"
#include "transport.hpp"
#include <csignal>
#include <sys/resource.h>

namespace cluster {
struct Usage {
    Bytes busy=0,held=0,retiring=0,preparing=0;
    int load=0,initial=0,pre=0,live=0;
    Bytes total()const{return busy+held+retiring;}
    void add(const Box& b,int sign){
        Bytes value=b.mb*sign;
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
    std::vector<SlotRow> rows=std::vector<SlotRow>(fs.size());
    std::set<int> shortage;
    std::vector<std::set<long>> idle=std::vector<std::set<long>>(fs.size());
    std::array<std::set<long>,16> byNode;
    std::vector<std::array<int,16>> copies=std::vector<std::array<int,16>>(fs.size());
    std::map<int,std::set<long>> language;
    std::set<long> bare;
    std::vector<int> prepared=std::vector<int>(fs.size()),alive=prepared;
    using Expiry=std::pair<Time,long>;
    std::priority_queue<Expiry,std::vector<Expiry>,std::greater<Expiry>> expiry;
    // A natural expiry cannot consume a nineteenth load permit. Keep
    // these images charged and evictable, but out of the reuse indices.
    std::set<long> deferredExpiry;
    Ledger ledger;
    CacheLedger cache;
    Policies policy;
    std::array<Channel,16> link;
    std::array<std::map<long,std::string>,16> seen;
    std::array<Usage,16> use;
    Fleet slots;
    long nextId=0;
    std::deque<int> waiting;
    int arrived=0,completed=0,protectedWorker=-1;
    Time zero=0,nextMeter=0,lastRefill=0,nextScan=0,lastToken=0;
    double tokens=0,slowTokens=0;
    bool drain=false;
    std::array<long,16> placements{},releases{};
    long fills=0,waitingFills=0,canceled=0,adoptions=0,slotEvictions=0,unreserved=0;
    long checks=0,updates=0,demotions=0,partial=0,queuePressure=0;
    Time now()const{
        return usec()-zero;
    }
    Bytes space(int w)const{return cfg.nodeBytes()-use[w].total();}
    Bytes surplus()const{return input.budget.available();}
    void locate(const Box& b,int sign){
        if(b.dying())return;
        alive[b.f]+=sign;
        copies[b.f][b.w]+=sign;
        bool expired=b.idle()&&!deferredExpiry.empty()&&deferredExpiry.count(b.id);
        if(!expired&&b.layer==3&&!b.active()&&(b.idle()||b.preparing()||b.op=='K'))prepared[b.f]+=sign;
        if(!b.idle())return;
        auto index=[&](std::set<long>& s){
            if(sign>0)s.insert(b.id);else s.erase(b.id);
        };
        index(byNode[b.w]);
        if(expired)return;
        if(b.layer==3)index(idle[b.f]);
        if(b.layer==2)index(language[fs[b.f].group]);
        if(b.layer==1)index(bare);
    }
    void startLedger(){
        input.budget.start(count,cfg);
        cache.start=input.warm;cache.end=input.end;
    }
    void finishLedger(){
        for(int w=0;w<count;++w){
            ledger.observe(w,now(),input.warm,input.end,use[w]);
            require(placements[w]==releases[w]&&!use[w].total()&&!use[w].live,"worker did not drain");
        }
        require(deferredExpiry.empty(),"undrained deferred expiry");
        ledger.check(count,cfg.nodeBytes(),input,arrived,completed,plan.epoch,now());
        cache.observe(now(),surplus());
        cache.print();
        input.budget.finish();
        input.budget.print(std::cout);
        std::cout<<"AUDIT "<<cfg.nodeBytes()<<" "<<cfg.hard_mib<<" "<<checks<<" "<<updates<<" "
                 <<fills<<" "<<waitingFills<<" "<<canceled<<" "<<adoptions<<" "<<slotEvictions<<" "
                 <<unreserved<<" "<<demotions<<" "<<partial<<" "<<queuePressure<<" "<<nextId<<"\n";
    }
    void account(const Box& b,int sign){
        auto& u=use[b.w];
        auto t=now();
        ledger.observe(b.w,t,input.warm,input.end,u);
        if(!cfg.oven()){
            cache.observe(t,surplus());
            cache.add(b,sign);
        }
        u.add(b,sign);
        ledger.high[b.w]=std::max(ledger.high[b.w],u.total());
        locate(b,sign);
        require(u.busy>=0&&u.held>=0&&u.retiring>=0&&space(b.w)>=0&&u.live>=0&&
                u.pre>=0&&u.pre<=cfg.pre_node&&u.initial>=0&&u.initial<=cfg.max_create&&
                u.load>=0&&u.load<=cfg.max_load,"worker admission/accounting");
    }
    void meter(Time t){
        ++checks;
        decltype(use) check;
        Bytes held=0,departing=0;
        int active=0;
        std::vector<int> running(fs.size());
        for(const auto& [id,b]:slots){
            check[b.w].add(b,1);
            require(b.mb>0&&b.mb<=cfg.nodeBytes(),"invalid per-instance charge");
            if(b.dying()){departing+=b.lease;continue;}
            if(b.active()){
                ++active;++running[b.f];
                auto& r=requests[b.rid];
                require(b.mb==fs[b.f].execution(r.scale)&&b.rank==-1,"bad running reservation");
            }else{
                require(b.mb==fs[b.f].layerCost(b.layer,b.executed),"bad held reservation");
                if(!cfg.oven()){
                    require(b.lease==b.mb,"baseline cache mismatch");
                    if(b.revoked){
                        require(!b.idle(),"withdrawn lease still eligible");
                        departing+=b.lease;
                    }else held+=b.lease;
                }else if(!b.revoked){
                    auto q=plan.target[b.f];
                    require(b.rank>=0&&b.rank<q.n&&q.mode==b.mode&&rows[b.f].id[b.rank]==id&&
                        (!b.executed||q.mode==K),"unowned image");
                }else require(!b.idle()&&b.rank==-1,"revoked image remained live");
            }
        }
        if(cfg.oven()){
            for(const auto& f:fs){
                auto q=plan.target[f.id];
                const auto& row=rows[f.id];
                held+=q.n*f.cost(q.mode);
                require(row.running==running[f.id]&&row.waits(q)<=row.running&&(!row.waits(q)||q.mode==K),"K wait count");
                for(int j=0;j<q.n;++j)if(row.id[j]>0){
                    auto& b=slots.at(row.id[j]);
                    require(!b.active()&&!b.dying()&&!b.revoked&&b.f==f.id&&b.rank==j,"bad slot owner");
                }
                require(bool(shortage.count(f.id))==(row.first(q,SlotRow::open)>=0),"bad fill index");
            }
            require(held==plan.wanted&&held<=plan.available&&held<=surplus(),"quota exceeds trace budget");
        }else require(departing==cache.retiring,"retirement mismatch");
        require(held==cache.used,"cache mismatch");
        require(active+int(waiting.size())+completed==arrived,"request conservation");
        rusage ctl{};getrusage(RUSAGE_SELF,&ctl);
        for(int w=0;w<count;w++){
            auto& u=use[w];
            require(u.key()==check[w].key()&&space(w)>=0,"node conservation");
            log.ledger<<t<<','<<w+1<<','<<cfg.nodeBytes()<<','<<u.busy<<','<<u.held<<','<<u.retiring<<','
              <<u.preparing<<','<<u.load<<','<<waiting.size()<<','<<arrived<<','<<completed<<','<<u.live
              <<','<<cache.used<<','<<surplus()<<','<<usec(CLOCK_PROCESS_CPUTIME_ID)<<','<<ctl.ru_maxrss<<'\n';
        }
        (void)t;log.ledger.flush();log.responses.flush();
    }
    void note(Time t,const char* reason,const Box& b,double score=0,int other=-1){
        log.decisions<<t<<','<<reason<<','<<b.id<<','<<b.f<<','<<b.w+1<<','<<score<<','<<b.layer<<','<<other<<'\n';
    }
    void issue(Box& b,char op,const char* reason){
        b.op=op;
        cache.command(b,now());
        account(b,1);
        const auto& f=fs[b.f];auto& r=requests[b.rid];
        auto t=now();
        if(op=='R')r.send=t;
        auto& c=link[b.w];b.seq=++c.seq;
        auto& u=use[b.w];
        log.stream<<t<<",send,"<<b.id<<','<<b.w+1<<','<<b.seq<<'\n';
        log.commands<<t<<','<<b.w+1<<','<<b.seq<<','<<op<<','<<b.id<<','<<b.rid<<','<<b.f<<','
          <<label(b.mode)<<','<<b.mb<<','<<u.busy<<','<<u.held<<','<<u.retiring<<','<<u.preparing
          <<','<<u.load<<','<<reason<<','<<b.last<<'\n';
        std::ostringstream msg;
        msg<<b.seq<<' '<<op<<' '<<b.id<<' '<<b.rid<<' '<<b.f<<' '<<f.kind<<' '<<f.group
           <<' '<<f.base<<' '<<f.lang<<' '<<f.handlerMiB()<<' '<<f.scratch<<' '
           <<(b.rid?r.scale:1)<<' '<<r.input<<" 0 "<<f.bare<<' '<<f.runtime<<' '<<f.prewarm<<' '<<f.keep
           <<' '<<f.fixed<<' '<<f.perItem<<' '<<b.mb<<'\n';
        c.send(msg.str());
    }
    void retain(Box& b){
        require(b.idle(),"retain pending image");
        account(b,-1);
        issue(b,'K',"retain");
    }
    void baseline(Time t,const char* ev,const Box& b,Time ttl=0){
        log.baselines<<t<<','<<ev<<','<<b.id<<','<<b.w+1<<','<<b.f<<','<<b.layer<<','
          <<policy.clock<<','<<policy.stats[b.f].freq<<','<<fs[b.f].startup()<<','<<fs[b.f].keep
          <<','<<b.score<<','<<space(b.w)<<','<<use[b.w].retiring<<','<<ttl<<'\n';
    }
    void refreshShortage(int i){
        if(rows[i].first(plan.target[i],SlotRow::open)>=0)shortage.insert(i);
        else shortage.erase(i);
    }
    void retire(Box& b,const char* reason){
        require(b.idle()&&!b.rid,"retire active");
        if(cfg.oven()&&b.rank>=0){
            rows[b.f].evict(plan.target[b.f],b.rank,b.id);
            b.rank=-1;
            ++slotEvictions;refreshShortage(b.f);
        }
        account(b,-1);
        if(!deferredExpiry.empty())deferredExpiry.erase(b.id);
        if(cfg.policy=="fc")baseline(now(),"evict",b);
        policy.evicted(b,alive[b.f]);
        if(cfg.policy=="fc")baseline(now(),"clock",b);
        issue(b,'D',reason);
    }
    void resize(int i,Choice old,Choice q,Time t){
        ++updates;
        rows[i].resize(old,q,[&](long id){return !slots.at(id).executed;},
            [&](long id,int rank){
                auto& b=slots.at(id);
                require(!b.active()&&!b.dying()&&!b.revoked&&!b.executed,"bad adoption");
                b.mode=q.mode;b.rank=rank;
                ++adoptions;note(t,"adopt",b,0,q.mode);
            },[&](long id){
                auto& b=slots.at(id);
                require(!b.active()&&!b.dying()&&!b.revoked,"bad revocation");
                b.revoked=true;b.rank=-1;++canceled;note(t,"revoke",b);
                if(b.idle())retire(b,"trim");
            });
        refreshShortage(i);
    }
    int choose(Bytes need,bool pre,int function,uint32_t avoid=0)const{
        int best=-1;
        double score=INFINITY;
        for(int w=0;w<count;w++){
            auto& u=use[w];
            if((avoid&(1u<<w))||space(w)<need||u.load>=cfg.max_load||u.initial>=cfg.max_create||
               (pre&&u.pre>=cfg.pre_node))continue;
            double rank=u.load+.4*u.initial+double(u.total())/cfg.nodeBytes();
            if(cfg.spread>0)for(int j=copies[function][w];j>0;--j)rank+=cfg.spread;
            if(rank<score){best=w;score=rank;}
        }
        return best;
    }
    Box& spawn(int w,int i,int rid,int mode,Time t){
        Box b;
        b.id=++nextId;b.rid=rid;b.f=i;b.w=w;b.mode=mode;
        b.mb=rid?requests[rid].charge:fs[i].prewarm;
        b.lease=rid||cfg.oven()?0:b.mb;
        b.last=t;
        ++placements[w];
        return slots.emplace(b.id,std::move(b)).first->second;
    }
    // Never refill the worker being cleared for a queued request. Also
    // reserve directly feasible placements for later queued requests.
    uint32_t reserved()const{
        uint32_t mask=0;
        if(waiting.empty())return mask;
        if(protectedWorker>=0)mask|=1u<<protectedWorker;
        const auto all=(1u<<count)-1;
        for(int rid:waiting){
            auto& r=requests[rid];
            int w=-1;
            for(long id:idle[r.f]){
                auto& b=slots.at(id);
                if(!(mask&(1u<<b.w))&&space(b.w)+b.mb>=r.charge&&use[b.w].load<cfg.max_load){w=b.w;break;}
            }
            if(w<0)w=choose(r.charge,false,r.f,mask);
            if(w>=0)mask|=1u<<w;
            if(mask==all)break;
        }
        return mask;
    }
    bool preheat(int i,Time t,uint32_t avoid){
        if(t>=input.end||input.wake()<=t)return false;
        int rank=-1,m=P;
        if(cfg.oven()){
            auto q=plan.target[i];
            rank=rows[i].first(q,SlotRow::open);
            if(rank<0)return false;
            m=q.mode;
        }else if(cache.used+fs[i].prewarm>surplus())return false;
        int w=choose(fs[i].prewarm,true,i,avoid);
        if(w<0)return false;
        auto& b=spawn(w,i,0,m,t);
        if(cfg.oven()){
            b.rank=rank;rows[i].id[rank]=b.id;
            refreshShortage(i);++fills;
        }
        issue(b,'C',cfg.oven()?(m==K?"fillK":"fillP"):"poisson");
        return true;
    }
    double value(const Box& b)const{
        if(cfg.policy=="fc")return b.score;
        if(!cfg.oven())return double(b.last);
        auto q=plan.target[b.f];
        return q.n?plan.gradient(b.f,q.mode,q.n):0.;
    }
    // FC and RC are billed on the retained state only. Canceled images
    // immediately lose eligibility. Physical and worker capacity are not
    // released until their deletion is acknowledged.
    void recover(Time t){
        if(cfg.oven()||cache.used<=surplus())return;
        std::vector<std::tuple<double,Time,long>> candidates;
        for(auto& [id,b]:slots)if(b.idle())candidates.emplace_back(value(b),b.last,id);
        std::make_heap(candidates.begin(),candidates.end(),std::greater<>{});
        while(!candidates.empty()&&cache.used>surplus()){
            std::pop_heap(candidates.begin(),candidates.end(),std::greater<>{});
            auto [v,last,id]=candidates.back();candidates.pop_back();
            auto& b=slots.at(id);++cache.reclaimed;
            note(t,"evict",b,v);retire(b,"pressure");
        }
        if(cache.used<=surplus())return;
        // All idle leases have already been removed. A remaining
        // non-request command (retain/create/demote) can temporarily
        // block deletion. Irrevocably withdraw its cache entitlement,
        // retain the original worker charge and finish the command.
        // receive() issues D immediately on ACK, before reuse.
        for(const auto& [id,b]:slots)
            if(!b.active()&&!b.dying()&&!b.idle()&&!b.revoked)
                candidates.emplace_back(value(b),b.last,id);
        std::sort(candidates.begin(),candidates.end());
        for(auto [v,last,id]:candidates){
            if(cache.used<=surplus())break;
            auto& b=slots.at(id);
            cache.observe(now(),surplus());
            cache.add(b,-1);
            b.revoked=true;
            cache.add(b,1);
            ++cache.withdrawn;
            note(t,"revoke_pressure",b,v);
        }
        require(cache.used<=surplus(),"baseline over budget after withdrawal");
    }
    void adjust(Time t){
        cache.observe(t,surplus());
        plan.adjust(t,surplus(),zero);
        cache.used=plan.wanted;
        require(cache.used>=0&&cache.used<=std::max<Bytes>(0,surplus()-cfg.margin),"MO over budget");
    }
    bool updateBudget(Time t){
        if(input.budget.wake()>t)return false;
        cache.observe(t,surplus());
        const bool changed=input.budget.advance(t);
        if(changed&&!drain){
            if(cfg.oven()){
                if(cache.used>std::max<Bytes>(0,surplus()-cfg.margin))adjust(now());
            }else recover(t);
        }
        return changed;
    }
    // Forecast pending deletions without lending their bytes before ACK.
    bool makeRoom(Bytes need,Time t,const Box* protect=nullptr){
        int worker=-1;
        double best=INFINITY;
        std::vector<long> win;
        for(int w=0;w<count;w++){
            auto& u=use[w];
            if(protect&&protect->w!=w)continue;
            if(u.load>=cfg.max_load||((!protect||protect->layer<3)&&u.initial>=cfg.max_create))continue;
            Bytes free=space(w)+u.retiring;
            if(free>=need){protectedWorker=w;return true;}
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
            if(free>=need&&worst<best){worker=w;best=worst;win=std::move(victims);}
        }
        if(worker>=0)for(auto id:win){
            auto& b=slots.at(id);note(t,"evict",b,value(b));retire(b,"worker");
        }
        protectedWorker=worker;
        return worker>=0;
    }
    int match(const Box& b,int f)const{
        if(!b.idle()||b.revoked||(!deferredExpiry.empty()&&deferredExpiry.count(b.id)))return -1;
        if(cfg.oven()&&(b.rank<0||b.rank>=plan.target[b.f].n||
            rows[b.f].id[b.rank]!=b.id||b.mode!=plan.target[b.f].mode))return -1;
        if(b.layer==3&&b.f==f)return 3;
        if(cfg.rainbow()&&(b.layer==1||(b.layer==2&&fs[b.f].group==fs[f].group)))return b.layer;
        return -1;
    }
    bool dispatch(int rid,Time t){
        auto& r=requests[rid];const int i=r.f;
        const Bytes need=r.charge;
        int layer=0;
        Box* slot=nullptr;
        Box* blocked=nullptr;
        int blockedLayer=0;
        protectedWorker=-1;
        auto better=[&](const Box& b,int l,const Box* current,int rank){
            if(!current||l>rank)return true;
            if(l<rank)return false;
            if(cfg.oven())return b.rank<current->rank;
            return std::tie(use[b.w].load,current->last)<std::tie(use[current->w].load,b.last);
        };
        auto inspect=[&](Box& b){
            int l=match(b,i);
            if(l<1)return;
            auto& u=use[b.w];
            if(u.load>=cfg.max_load||(l<3&&u.initial>=cfg.max_create))return;
            if(space(b.w)+b.mb<need){
                if(better(b,l,blocked,blockedLayer)){blocked=&b;blockedLayer=l;}
                return;
            }
            if(better(b,l,slot,layer)){slot=&b;layer=l;}
        };
        for(auto id:idle[i])inspect(slots.at(id));
        if(!layer&&cfg.rainbow())for(auto id:language[fs[i].group])inspect(slots.at(id));
        if(!layer&&cfg.rainbow())for(auto id:bare)inspect(slots.at(id));
        int mode=cfg.oven()?plan.target[i].mode:K;
        if(!slot){
            int w=choose(need,false,i);
            if(w<0){
                ++queuePressure;
                if(!(blocked&&makeRoom(need-blocked->mb,t,blocked)))makeRoom(need,t);
                return false;
            }
            slot=&spawn(w,i,rid,mode,t);
            if(cfg.oven())++rows[i].running;
        }else{
            if(cfg.oven()){
                rows[i].hit(plan.target[i],slot->rank,slot->id);
                slot->rank=-1;
                refreshShortage(i);
            }
            account(*slot,-1);
            if(layer<3){note(t,"share",*slot,0,i);++partial;}
        }
        if(cache.used>=surplus())++unreserved;
        auto& b=*slot;
        ++ledger.dispatch[b.w];
        b.rid=rid;b.f=i;b.mb=need;b.layer=3;b.mode=mode;b.lease=0;
        r.dispatch=t;r.path=r.layer=layer;
        if(layer==3)r.ready=b.ready;
        policy.touched(b,t);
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
        r.charge=fs[r.f].execution(r.scale);
        require(r.charge<=cfg.nodeBytes(),"R exceeds one worker");
        log.stream<<t<<",arrival,"<<rid<<",0,0\n";
        if(cfg.oven())plan.arrive(t,rid,r);
        else if(cfg.rainbow())policy.arrival(r.f,t);
        for(auto id:idle[r.f])if(match(slots.at(id),r.f)==3){r.ready_at_arrival=1;break;}
        if(!waiting.empty()||!dispatch(rid,t))waiting.push_back(rid);
        if(cfg.oven())adjust(now());
    }
    void respond(Box& b,Time t,const Reply& ack){
        auto& r=requests[b.rid];auto& f=fs[b.f];
        require(r.response<0&&r.arrived>=r.at&&r.dispatch>=r.arrived&&r.send>=r.dispatch&&r.ready>=0&&
               r.ready<=r.send&&t>=r.send&&b.pid==ack.pid,"invalid response lifecycle");
        r.response=t;r.worker=b.w;completed++;++ledger.reply[b.w];
        log.responses<<b.rid<<','<<r.input<<','<<b.f<<','<<f.owner<<','<<f.kind<<','<<r.scale<<','
          <<r.at<<','<<r.arrived<<','<<r.dispatch<<','<<r.ready<<','<<r.send<<','<<t<<','<<b.w+1<<','
          <<b.id<<','<<ack.pid<<','<<label(b.mode)<<','<<r.layer<<','<<r.path<<','<<r.ready_at_arrival<<','
          <<ack.guest<<','<<ack.cpu<<','<<ack.hash<<'\n';
        if(cfg.oven())plan.complete(b.f,t);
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
        require(!a.rc,"invoker error "+std::to_string(w+1)+" "+line);
        auto& b=slots.at(a.id);
        require(b.seq==a.seq&&b.w==w&&b.rid==a.rid&&b.op==a.op,"stale reply");
        if(b.pid)require(b.pid==a.pid,"pid mismatch");
        else {require(a.pid>0&&a.boot>0,"unbooted guest");b.pid=a.pid;}
        account(b,-1);
        if(a.op=='D'){
            ++releases[w];
            slots.erase(a.id);
            return;
        }
        if(a.op=='R'){
            respond(b,t,a);
            b.mb=fs[b.f].keep;b.rid=0;b.executed=true;b.mode=K;
            if(cfg.oven()){
                // Any completion, including a cold overflow, restores the
                // first waiting K slot. Do not recompute from total busy.
                b.rank=rows[b.f].complete(plan.target[b.f],b.id);
                if(b.rank<0)b.revoked=true;
                else ++waitingFills;
            }else b.lease=b.mb;
        }else if(a.op=='L'||a.op=='B'){
            b.layer=a.op=='L'?2:1;b.executed=false;
            b.mb=b.lease=fs[b.f].layerCost(b.layer,false);
            ++demotions;
        }else if(b.rid){
            require(a.op=='C'||a.op=='I',"invalid initialization");
            requests[b.rid].ready=t;
            issue(b,'R',"execute");
            return;
        }
        b.op='.';b.ready=t;
        account(b,1);
        if(drain||b.revoked){retire(b,drain?"drain":cfg.oven()?"no_slot":"withdrawn");return;}
        if(!cfg.oven()){
            recover(now());
            if(b.dying())return;
        }
        if(a.op=='K'){
            if(cfg.rainbow())expiry.emplace(b.expires,b.id);
            return;
        }
        if(cfg.rainbow()){
            b.expires=t+policy.keep(b.f,b.layer,b.lease,t);
            baseline(t,"keep",b,b.expires-t);
        }
        retain(b);
    }
    void optimizeNow(Time t){
        adjust(t);
        if(!cfg.max_proactive||!cfg.pre_node||!cfg.rate||t<nextScan||t>=input.end||shortage.empty())return;
        const double elapsed=(t-lastToken)/1e6;
        if(cfg.fast_per_min>0)
            slowTokens=std::min(std::max(1.,cfg.slow_rate),slowTokens+elapsed*cfg.slow_rate);
        tokens=std::min(double(cfg.max_proactive),tokens+elapsed*cfg.rate);lastToken=t;
        int pending=0;
        for(int w=0;w<count;++w)pending+=use[w].pre;
        int n=std::min(int(tokens),cfg.max_proactive-pending);
        if(n<=0)return;
        using Candidate=std::tuple<double,int,int,int>;
        std::priority_queue<Candidate> todo;
        for(int i:shortage){
            auto q=plan.target[i];
            int rank=q.n-rows[i].vacancies(q)+1;
            if(rank<=q.n)todo.emplace(plan.gradient(i,q.mode,rank),-i,q.mode,rank);
        }
        auto avoid=reserved();
        while(n&&!todo.empty()){
            auto [v,neg,m,rank]=todo.top();todo.pop();
            int i=-neg;
            bool slow=cfg.fast_per_min>0&&plan.forecastRank(i,m,rank)*60e6<cfg.fast_per_min*cfg.bucket;
            if(slow&&slowTokens<1)continue;
            if(!preheat(i,t,avoid))continue;
            if(slow)--slowTokens;
            --n;--tokens;
            if(rank<plan.target[i].n)todo.emplace(plan.gradient(i,m,rank+1),neg,m,rank+1);
        }
        nextScan=t+cfg.refill_ms*1000LL;
    }
    void expire(Time t){
        if(!cfg.rainbow())return;
        std::vector<long> due;
        while(!expiry.empty()&&expiry.top().first<=t){
            auto [end,id]=expiry.top();expiry.pop();
            auto it=slots.find(id);
            if(it!=slots.end()&&it->second.idle()&&it->second.expires==end)due.push_back(id);
        }
        std::sort(due.begin(),due.end());
        // Reuse can schedule the same absolute deadline a second time.
        // Older and current heap entries can both compare equal to expires.
        // A single ready image may start only one transition per expiry.
        due.erase(std::unique(due.begin(),due.end()),due.end());
        for(long id:due){
            auto& b=slots.at(id);
            if(b.layer>1){
                if(use[b.w].load>=cfg.max_load){
                    if(!deferredExpiry.count(id)){
                        locate(b,-1);
                        deferredExpiry.insert(id);
                        locate(b,1);
                    }
                    expiry.emplace(b.expires,id);
                    continue;
                }
                account(b,-1);
                if(!deferredExpiry.empty())deferredExpiry.erase(id);
                issue(b,b.layer==3?'L':'B',"expire_layer");
            }else retire(b,"ttl");
        }
        while(!policy.timers.empty()&&policy.timers.top().due<=t){
            auto a=policy.timers.top();policy.timers.pop();
            if(prepared[a.f]||t>=input.end)continue;
            if(preheat(a.f,t,reserved()))continue;
            if(t<a.until){a.due=t+20000;policy.timers.push(a);}
        }
    }
    void cycle(){
        auto t=now();
        updateBudget(t);
        if(t>=input.end&&!drain&&arrived+1==int(requests.size())&&arrived==completed){
            drain=true;
            if(cfg.oven()){
                cache.observe(now(),surplus());
                for(auto& f:fs)plan.assign(f.id,K,0,t,"drain");
                plan.syncAll();
                cache.used=plan.wanted;
            }
            for(auto& [id,b]:slots)if(b.idle())retire(b,"drain");
        }
        if(drain)return;
        recover(now());
        while(!waiting.empty()&&dispatch(waiting.front(),now()))waiting.pop_front();
        if(cfg.oven())optimizeNow(now());
        else expire(now());
    }
public:
    Controller(const Params& params,Trace& data,int workers):
      cfg(params),input(data),fs(input.fs),requests(input.calls),count(workers),
      plan(cfg,fs,log),policy(cfg,fs),
      tokens(cfg.max_proactive){
        plan.changedQuota=[this](int i,Choice old,Choice q,Time t){resize(i,old,q,t);};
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
            require(t<=input.end+1800000000LL,"drain timeout after 30 minutes");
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
