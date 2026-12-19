// Static OCI entrypoint. stdin is private to a single task. No network or file input.
#include "workload.hpp"
#include "common.hpp"
#include <iostream>
#include <memory>
#include <zlib.h>

using namespace oven;
using Bytes=std::vector<uint8_t>;

// A decoded runtime table, a dependency table for the selected family and
// per-request scratch retained by K. All bytes are materialised in the guest.
static void populate(Bytes &v,int mib,int key){
    require(mib>=0 && mib<=1024,"bad layer size");
    Bytes next(size_t(mib)<<20);
    uint32_t h=uint32_t(key)+1;
    for(auto &x:next){h=h*1664525u+1013904223u; x=h>>24;}
    next.swap(v);
}
static uint64_t checksum(const Bytes& v){
    return crc32(0,v.data(),v.size());
}
int main(){
    std::ios::sync_with_stdio(false);
    std::cin.tie(nullptr);
    std::unique_ptr<workload::Handler> handler;
    Bytes base,lib,scratch,donation;
    int group=-1, fid=-1, kind=-1;
    std::cout<<"BOOT "<<getpid()<<std::endl;
    std::string line;
    while(std::getline(std::cin,line)){
        std::istringstream row(line);
        char op; int f,k,g,b,l,d,s,scale,extra; uint64_t input;
        if(!(row>>op>>f>>k>>g>>b>>l>>d>>s>>scale>>input>>extra))return 10;
        if(op=='I'||op=='R')
            require(d>=1&&d<=1024&&scale>0&&scale<=20000,"invalid execution profile");
        auto t=usec(), cpu=usec(CLOCK_PROCESS_CPUTIME_ID);
        uint64_t result=0;
        if(op=='Q')return 0;
        if(op=='R'){
            require(handler && fid==f && kind==k && group==g,"unready guest");
            if(!donation.empty())Bytes().swap(donation);
            if(scratch.size()!=size_t(s)<<20)populate(scratch,s,f);
            result=handler->run(input,scale);
            // Include deterministic reads of actual shared tables and working set.
            for(auto v:{&base,&lib,&scratch})
                if(!v->empty())result=(result*1099511628211ull)^(*v)[input%v->size()];
        }else{
            require(op=='I'||op=='L'||op=='B'||op=='Z',"invalid state change");
            handler.reset(); Bytes().swap(scratch); Bytes().swap(donation);
            fid=kind=-1;
            if(base.size()!=size_t(b)<<20)populate(base,b,19);
            if(op=='B'){Bytes().swap(lib);group=-1;}
            else {
                if(group!=g || lib.size()!=size_t(l)<<20){populate(lib,l,g+30);group=g;}
                if(op=='I'){
                    handler=std::make_unique<workload::Handler>(k,f,d);
                    fid=f;kind=k;
                }else if(op=='Z'){
                    // A packed lender can itself serve the owner directly.
                    // A renter keeps only the compatible runtime and family.
                    if(input==1){
                        require(extra>=d+s,"insufficient lender reservation");
                        handler=std::make_unique<workload::Handler>(k,f,d);
                        fid=f;kind=k;
                        populate(scratch,s,f);
                        populate(donation,extra-d-s,g+61);
                    }else populate(donation,extra,g+61);
                }
            }
            result=checksum(base)^checksum(lib)^checksum(donation);
        }
        std::cout<<op<<' '<<result<<' '<<usec()-t<<' '<<usec(CLOCK_PROCESS_CPUTIME_ID)-cpu<<std::endl;
    }
}
