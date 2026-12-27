#pragma once
// Each request holds a memory lease for its scheduled trace interval.
struct TraceBudget {
    static constexpr const char* format = "RRAE";
    using Wide=__int128_t;
    struct Bin {
        Wide raw=0,available=0;
        Time us=0,zero=0;
        int64_t lo=INT64_MAX,hi=0;
        void add(Time dt,int64_t m,int64_t b){
            us+=dt;
            raw+=Wide(dt)*m;
            available+=Wide(dt)*b;
            if(!b)zero+=dt;
            lo=std::min(lo,b);hi=std::max(hi,b);
        }
    };
    std::vector<Bin> bins;
    Bin total;
    static constexpr Time minute=60000000;
    static constexpr int64_t bytesPerKB=1000;
private:
    struct Expiration {
        Time at;
        uint32_t kb;
        uint64_t index;
        bool operator>(const Expiration& x)const {
            // Expirations at a tie use the stable order of the input file.
            if(at!=x.at)return at>x.at;
            return index>x.index;
        }
    };
    std::priority_queue<Expiration,std::vector<Expiration>,std::greater<Expiration>> until;
    std::ifstream source;
    Time begin=0,end=0,last=0,incoming=never;
    size_t records=0,readCount=0;
    int64_t raw=0,room=0,base=0,ppm=0,capacity=0;
    uint64_t digest=14695981039346656037ULL;
    int64_t peak=0;
    std::ifstream arrivals;
    size_t carry=0;
    Time zeroRun=0,longestZero=0;
    int64_t peakMeasured=0;
    Wide excess=0;
    Time maxLag=0;
    uint64_t events=0;
    void nextRecord(){
        if(readCount==records){incoming=never;return;}
        Time t;
        require(bool(source.read(reinterpret_cast<char*>(&t),8))&&t>=0&&t>=incoming&&t<end,
                "invalid pressure arrival");
        incoming=t;
    }
    void map(){
        room=std::max<int64_t>(capacity-raw,0);
    }
    void integrate(Time t){
        t=std::clamp(t,begin,end);
        require(last<=t,"pressure time regression");
        if(last==t)return;
        zeroRun=room?0:zeroRun+(t-last);
        longestZero=std::max(longestZero,zeroRun);
        peakMeasured=std::max(peakMeasured,raw);
        excess+=Wide(t-last)*std::max<int64_t>(0,raw-capacity);
        total.add(t-last,raw,room);
        while(last<t){
            auto b=(last-begin)/minute;
            auto to=std::min(t,begin+(b+1)*minute);
            bins.at(b).add(to-last,raw,room);
            last=to;
        }
    }
    void event(Time t,int64_t change,uint64_t index){
        require(change>=-raw&&change<=INT64_MAX-raw,"pressure charge overflow");
        raw+=change;
        peak=std::max(peak,raw);
        for(uint64_t v:{uint64_t(t),uint64_t(change),index})
            digest=(digest^v)*1099511628211ULL;
        ++events;
    }
public:
    void match(const std::string& path,std::streamoff first,size_t prefix){
        carry=prefix;
        arrivals.open(path,std::ios::binary);
        require(bool(arrivals.seekg(first)),"missing request timeline");
    }
    Bytes available()const{return room*bytesPerKB;}
    uint64_t hash()const{return digest;}
    Time wake()const{return until.empty()?incoming:std::min(incoming,until.top().at);}
    void open(const std::string& path,std::streamoff offset,size_t np,Time warm,Time finish,const Params& c,size_t stored){
        require(np>0&&np<=1000000000&&finish<=172800000000LL&&finish>warm&&warm>=0,"bad pressure dimensions");
        begin=last=warm;end=finish;records=np;
        bins.resize((end-begin+minute-1)/minute);
        base=c.pressure_base_kb;ppm=c.pressure_ppm;
        require(base==0&&ppm==1000000,"expected direct trace accounting");
        source.open(path,std::ios::binary|std::ios::ate);
        require(source&&source.tellg()==offset+std::streamoff(stored)*20,"pressure file length mismatch");
        source.seekg(offset);
        incoming=0;nextRecord();
    }
    void start(int count,const Params& cfg){
        capacity=cfg.capacity_kb*count;
        require(count>0&&count<=16&&capacity>base&&base>=0&&ppm>0,"invalid pressure mapping");
        map();
    }
    // Apply charges and releases at their scheduled times.
    bool advance(Time now){
        Bytes prior=available();
        for(Time t=wake();t<=now;t=wake()){
            if(t<end)maxLag=std::max(maxLag,now-t);
            integrate(t);
            while(!until.empty()&&until.top().at==t){
                auto e=until.top();until.pop();
                event(t,-int64_t(e.kb),e.index);
            }
            while(incoming==t){
                Time duration=0;
                uint32_t amount=0;
                source.read(reinterpret_cast<char*>(&duration),8);
                source.read(reinterpret_cast<char*>(&amount),4);
                require(source&&duration>0&&duration<never-t&&amount>0,"bad pressure lease");
                if(readCount<carry)require(!t,"late carry-in");
                else{
                    Time scheduled;
                    arrivals.read(reinterpret_cast<char*>(&scheduled),8);
                    arrivals.ignore(16); // Skip the payload key, function ID and batch size.
                    require(arrivals&&scheduled==t,"charge and request arrival differ");
                }
                event(t,int64_t(amount),readCount);
                until.push({t+duration,amount,readCount++});
                nextRecord();
            }
            map();
        }
        return available()!=prior;
    }
    // Drain remaining leases without extending the measurement window.
    void finish(){
        advance(end);
        require(readCount==records,"missing pressure arrivals");
        integrate(end);
        while(!until.empty())advance(until.top().at);
        require(raw==0&&events==2*records&&total.us==end-begin,"pressure conservation");
    }
    void print(std::ostream& out)const{
        out<<std::setprecision(17)<<"BUDGET "<<records<<' '<<digest<<' '<<capacity<<' '<<base<<' '<<ppm<<' '
           <<total.us<<' '<<double(total.raw)/total.us<<' '<<double(total.available)/total.us<<' '
           <<total.lo<<' '<<total.hi<<' '<<total.zero<<' '<<peak<<' '<<maxLag<<'\n';
        out<<"DIRECT "<<format<<' '<<carry<<' '<<peakMeasured<<' '
           <<std::max<int64_t>(0,peakMeasured-capacity)<<' '<<double(excess)/total.us<<' '
           <<longestZero<<'\n';
        size_t i=0;
        for(auto& b:bins){
            require(b.us>0,"missing minute");
            out<<"PRESSURE "<<i++<<' '<<b.us<<' '<<double(b.raw)/b.us<<' '
               <<double(b.available)/b.us<<' '<<b.lo<<' '<<b.hi<<' '<<b.zero<<'\n';
        }
    }
};
