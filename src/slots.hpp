#pragma once
#include "common.hpp"
namespace cluster {
using namespace oven;
// The row is a logical quota, independent of any one worker. Positive
// entries name a resident or an in-progress preparation. A negative entry
// can be satisfied only by a same-function completion.
struct SlotRow {
    static constexpr long open=0,waiting=-1;
    std::array<long,max_slots> id{};
    int running=0;
    int first(Choice q,long state) const {
        for(int j=0;j<q.n;++j)if(id[j]==state)return j;
        return -1;
    }
    int waits(Choice q)const{return std::count(id.begin(),id.begin()+q.n,waiting);}
    int vacancies(Choice q)const{return std::count(id.begin(),id.begin()+q.n,open);}
    void extend(Choice q,int start){
        int uncovered=q.mode==K?running-waits(q):0;
        require(uncovered>=0,"too many pending K completions");
        for(int j=start;j<q.n&&uncovered>0;++j)if(id[j]==open){id[j]=waiting;--uncovered;}
    }
    // A resize at fixed policy preserves the prefix. On a policy change,
    // only unexecuted images can migrate, including outstanding fills.
    template<class Compatible,class Retain,class Retire>
    void resize(Choice from,Choice to,Compatible fresh,Retain adopt,Retire drop){
        require(0<=to.n&&to.n<=max_slots,"slot count");
        int keep=from.mode==to.mode?std::min(from.n,to.n):0;
        auto old=id;
        for(int j=keep;j<max_slots;++j)id[j]=open;
        for(int j=keep;j<from.n;++j)if(old[j]>0){
            if(from.mode!=to.mode&&keep<to.n&&fresh(old[j])){
                id[keep]=old[j];
                adopt(old[j],keep++);
            }else drop(old[j]);
        }
        extend(to,keep);
    }
    void evict(Choice q,int rank,long instance){
        require(rank>=0&&rank<q.n&&id[rank]==instance,"bad quota eviction");
        id[rank]=q.mode==K&&running>waits(q)?waiting:open;
    }
    void hit(Choice q,int rank,long instance){
        require(rank>=0&&rank<q.n&&id[rank]==instance,"nonresident hit");
        id[rank]=q.mode==K?waiting:open;
        ++running;
    }
    int complete(Choice q,long instance){
        require(running>0,"completion without request");
        --running;
        int j=q.mode==K?first(q,waiting):-1;
        if(j>=0)id[j]=instance;
        require(waits(q)<=running,"lost completion");
        return j;
    }
};
}
