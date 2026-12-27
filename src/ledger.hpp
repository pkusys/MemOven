// Included inside namespace cluster, after the Usage type.
// Integrate the actual piecewise constant state just before each mutation.
// At a tie, zero-length ledger intervals cannot change the time integral.
struct Ledger {
    std::array<Time,16> last{};
    std::array<Bytes,16> high{};
    std::array<long,16> dispatch{},reply{};
    struct Mean { double busy=0,held=0,preparing=0,retiring=0,us=0; };
    std::array<Mean,16> moments;
    template<class Usage>
    void observe(int node,Time t,Time from,Time to,const Usage& u){
        auto& q=moments.at(node);
        auto& a=last.at(node);
        Time b=std::clamp(t,from,to);
        const double dt=b-std::max(from,a);
        if(dt){
            require(dt>0,"nonmonotone ledger");
            q.us+=dt;q.busy+=dt*u.busy;q.held+=dt*u.held;
            q.retiring+=dt*u.retiring;q.preparing+=dt*u.preparing;
        }
        a=b;
    }
    void check(int workers,Bytes cap,const Trace& input,int released,int done,int plans,Time stop)const{
        const double duration=input.end-input.warm;
        long traffic=0;
        for(int w=0;w<workers;++w){
            auto& q=moments[w];
            require(q.us==duration&&high[w]<=cap&&dispatch[w]==reply[w],"per worker conservation");
            traffic+=dispatch[w];
            double b=q.busy/duration,h=q.held/duration,r=q.retiring/duration;
            std::cout<<std::setprecision(17)<<"NODE "<<w+1<<" "<<dispatch[w]<<" "<<reply[w]<<" "
                     <<b<<" "<<h<<" "<<r<<" "<<q.preparing/duration<<" "<<cap-b-h-r<<" "<<high[w]<<"\n";
        }
        require(traffic==done&&done==released&&size_t(done)+1==input.calls.size(),"incomplete run");
        std::cout<<"END "<<workers<<" "<<released<<" "<<done<<" "<<plans<<" "<<stop-input.end<<"\n";
    }
};
struct CacheLedger {
    Time last=0,start=0,end=0,over=0;
    Bytes used=0,retiring=0,debt=0,peak=0;
    double spaceUs=0,debtUs=0,retireUs=0;
    long reclaimed=0,pressureWait=0,withdrawn=0;
    uint64_t fingerprint=14695981039346656037ULL;
    void observe(Time t,Bytes limit){
        t=std::clamp(t,start,end);
        Time dt=t-std::max(start,last);
        require(dt>=0,"nonmonotone cache");
        last=t;
        Bytes excess=std::max<Bytes>(used-limit,0);
        if(excess)over+=dt;
        debt=std::max(excess,debt);
        peak=std::max(used,peak);
        spaceUs+=double(used)*dt;
        retireUs+=double(retiring)*dt;
        debtUs+=double(excess)*dt;
    }
    void command(const Box& b,Time t){
        for(long v:{long(t),b.id,b.rid,long(b.f),long(b.w),long(b.op),long(b.mode),long(b.mb),long(b.lease)})
            fingerprint=(fingerprint^uint64_t(v))*1099511628211ULL;
    }
    void add(const Box& b,int sign){
        if(!b.active()&&!b.dying()&&!b.revoked)used+=sign*b.lease;
        if(b.dying()||b.revoked)retiring+=sign*b.lease;
        require(used>=0&&retiring>=0,"negative cache ledger");
    }
    void print(){
        require(!used&&!retiring&&last==end,"cache did not drain");
        if(withdrawn)std::cout<<"WITHDRAWN "<<withdrawn<<"\n";
        double us=end-start;
        std::cout<<std::setprecision(17)<<"CACHE "<<spaceUs/us<<' '<<retireUs/us<<' '<<peak<<' '
                 <<debtUs/us<<' '<<over<<' '<<debt<<' '<<reclaimed<<' '<<pressureWait<<' '<<fingerprint<<"\n";
    }
};
