#pragma once
#include "common.hpp"
#include <poll.h>
#include <spawn.h>
#include <sys/socket.h>
#include <sys/wait.h>
#include <cstdlib>
#include <csignal>
#include <memory>

namespace cluster {
using namespace oven;
struct Reply {
    long seq=0,id=0,rid=0;
    char op=0;
    int rc=0,pid=0;
    Time begin=0,created=0,task=0,start=0,boot=0,end=0,guest=0,cpu=0;
    uint64_t hash=0,memory=0;
    explicit Reply(const std::string &text) {
        std::istringstream in(text);
        in>>seq>>op>>id>>rid>>rc>>pid>>begin>>created>>task>>start>>boot>>end>>guest>>cpu>>hash>>memory;
        require(in && in.peek()==EOF && seq>0 && end>=begin && cpu>=0 && guest>=0,"malformed reply: "+text);
    }
};
struct Channel {
    int fd=-1;
    pid_t bridge=-1;
    bool kafka()const{return bridge>0;}
    // Local monotonic bound includes time stuck in either socket buffer.
    std::map<long,Time> deadlines;
    void confirm(long id){
        auto it=deadlines.find(id);
        require(it!=deadlines.end()&&usec()<=it->second,"late or unmatched Kafka reply");
        deadlines.erase(it);
    }
    std::string pending;
    long seq=0;
    void connectBridge(int node,const std::string& run){
        char* script=std::getenv("MEMOVEN_BRIDGE");
        char* root=std::getenv("MEMOVEN_BROKER");
        require(script&&*script=='/'&&root&&*root=='/',"absolute MEMOVEN_BRIDGE and MEMOVEN_BROKER required");
        std::string worker=std::to_string(node+1),id=run;
        char* python=std::getenv("MEMOVEN_PYTHON");
        require(python&&*python=='/',"absolute MEMOVEN_PYTHON required");
        char flags[]="-BS";
        char* args[]={python,flags,script,root,id.data(),worker.data(),nullptr};
        int pair[2];
        os_check(socketpair(AF_UNIX,SOCK_STREAM|SOCK_CLOEXEC,0,pair)==0,"bridge socketpair");
        fd=pair[0];
        posix_spawn_file_actions_t actions;
        int rc=posix_spawn_file_actions_init(&actions);
        if(!rc){
            rc=posix_spawn_file_actions_adddup2(&actions,pair[1],3);
            pid_t pid;
            if(!rc)rc=posix_spawnp(&pid,python,&actions,nullptr,args,environ);
            if(!rc)bridge=pid;
            posix_spawn_file_actions_destroy(&actions);
        }
        close(pair[1]);
        require(!rc,std::string("spawn bridge: ")+strerror(rc));
        timeval receiveTimeout{70,0},sendTimeout{10,0};
        os_check(setsockopt(fd,SOL_SOCKET,SO_RCVTIMEO,&receiveTimeout,sizeof(receiveTimeout))==0 &&
                 setsockopt(fd,SOL_SOCKET,SO_SNDTIMEO,&sendTimeout,sizeof(sendTimeout))==0,"bridge timeout");
        require(line()=="KAFKA 1 "+run+" "+worker,"bridge identity");
    }
    void send(const std::string& s) {
        if(s!="STOP\n")deadlines.emplace(seq,usec()+60000000);
        os_check(::send(fd,s.data(),s.size(),MSG_NOSIGNAL)==ssize_t(s.size()),"bridge write");
    }
    bool buffered()const {return pending.find('\n')!=std::string::npos;}
    std::string line(){
        while(true) {
            auto i=pending.find('\n');
            if(i!=std::string::npos){auto s=pending.substr(0,i);pending.erase(0,i+1);return s;}
            char buf[4096];
            auto n=read(fd,buf,sizeof(buf));
            require(n>0,"invoker disconnected");
            pending.append(buf,n);
            require(pending.size()<8192,"oversize reply");
        }
    }
    void finish(){
        require(deadlines.empty(),"unacknowledged command");
        send("STOP\n");
        require(line()=="END","incomplete shutdown");
        if(kafka()){
            int status;
            pid_t pid;
            do{pid=waitpid(bridge,&status,0);}while(pid<0&&errno==EINTR);
            bridge=-1;
            require(pid>0&&WIFEXITED(status)&&!WEXITSTATUS(status),"bridge exit");
        }
    }
    ~Channel(){
        if(fd>=0)close(fd);
        if(kafka()){
            kill(bridge,SIGTERM);
            while(waitpid(bridge,nullptr,0)<0&&errno==EINTR){}
        }
    }
};
}
