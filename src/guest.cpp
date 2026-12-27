// Static OCI entrypoint. stdin is private to a single task. No network or file input.
#include "workload.hpp"
#include "common.hpp"
#include <iostream>
#include <memory>
#include <zlib.h>
#include <sys/resource.h>
#include <fcntl.h>
#include <malloc.h>
#include <cstdio>

using namespace oven;
using Buffer=std::vector<uint8_t>;

// A decoded runtime table, a dependency table for the selected family and
// per-request scratch retained by K. All bytes are materialised in the guest.
static void populate(Buffer &v,int mib,int key){
    require(mib>=0 && mib<=1024,"bad layer size");
    Buffer next(size_t(mib)<<20);
    uint32_t h=uint32_t(key)+1;
    for(auto &x:next){h=h*1664525u+1013904223u; x=h>>24;}
    next.swap(v);
}
static uint64_t checksum(const Buffer& v){
    return crc32(0,v.data(),v.size());
}
// All threads and libraries of the single static guest share this upper
// bound. Check the actual mappings before lowering it after a demotion.
// The caller also records the independent RSS watermark for every phase.
static void bound(uint64_t bytes){
    require(bytes>=16*MiB&&bytes<=32000000000ull,"invalid address space limit");
    struct rlimit r{};
    os_check(!getrlimit(RLIMIT_AS,&r),"read AS");
    r.rlim_cur=bytes;
    os_check(!setrlimit(RLIMIT_AS,&r),"bound AS");
}
static void resetPeak(){
    int fd=open("/proc/self/clear_refs",O_WRONLY|O_CLOEXEC);
    os_check(fd>=0&&write(fd,"5",1)==1,"reset private RSS watermark");
    close(fd);
}
static uint64_t highWater(){
    char text[4096];
    int fd=open("/proc/self/status",O_RDONLY|O_CLOEXEC);
    os_check(fd>=0,"read private RSS watermark");
    auto n=read(fd,text,sizeof(text)-1);close(fd);
    require(n>0,"missing guest status");text[n]=0;
    auto h=std::strstr(text,"VmHWM:");
    require(h!=nullptr,"missing VmHWM");
    return 1024*std::strtoull(h+6,nullptr,10);
}
int main(){
    // Avoid a past large allocation becoming a permanently retained arena.
    mallopt(M_MMAP_THRESHOLD,1024*1024);
    bound(48*MiB);

    std::ios::sync_with_stdio(false);
    std::cin.tie(nullptr);
    std::unique_ptr<workload::Handler> handler;
    Buffer base,lib,scratch;
    int group=-1, fid=-1, kind=-1;
    std::cout<<"BOOT "<<getpid()<<std::endl;
    std::string line;
    while(std::getline(std::cin,line)){
        std::istringstream row(line);
        char op; int f,k,g,b,l,d,s,scale,reserved; uint64_t input;
        if(!(row>>op>>f>>k>>g>>b>>l>>d>>s>>scale>>input>>reserved)||reserved!=0)return 10;
        if(op=='I'||op=='R')
            require(d>=1&&d<=1024&&scale>0&&scale<=20000,"invalid execution profile");
        if(op=='Q')return 0;
        uint64_t during=0,after=0;
        require(bool(row>>during>>after)&&after<=during,"missing phase budget");
        bound(during);
        resetPeak();
        auto t=usec(), cpu=usec(CLOCK_PROCESS_CPUTIME_ID);
        uint64_t result=0;
        if(op=='R'){
            require(handler && fid==f && kind==k && group==g,"unready guest");
            if(scratch.size()!=size_t(s)<<20)populate(scratch,s,f);
            result=handler->run(input,scale);
            // Include deterministic reads of actual shared tables and working set.
            for(auto v:{&base,&lib,&scratch})
                if(!v->empty())result=(result*1099511628211ull)^(*v)[input%v->size()];
        }else{
            require(op=='I'||op=='L'||op=='B',"invalid state change");
            handler.reset(); Buffer().swap(scratch);
            fid=kind=-1;
            if(base.size()!=size_t(b)<<20)populate(base,b,19);
            if(op=='B'){Buffer().swap(lib);group=-1;}
            else {
                if(group!=g || lib.size()!=size_t(l)<<20){populate(lib,l,g+30);group=g;}
                if(op=='I'){
                    handler=std::make_unique<workload::Handler>(k,f,d);
                    fid=f;kind=k;
                }
            }
            result=checksum(base)^checksum(lib);
        }
        auto elapsed=usec()-t,used=usec(CLOCK_PROCESS_CPUTIME_ID)-cpu;
        if(op=='L'||op=='B')malloc_trim(0);
        auto peak=highWater();
        require(peak<=during,"operation exceeded its nominal phase");
        bound(after);
        resetPeak();
        std::cout<<op<<' '<<result<<' '<<elapsed<<' '<<used<<' '<<peak<<std::endl;
    }
}
