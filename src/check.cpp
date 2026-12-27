// Exercise the production trace reader and budget integrator without a broker.
#include "config.hpp"
int main(int argc,char** argv) {
    try {
        using oven::require;
        require(argc==5, "check POLICY WORKERS INPUT TOTAL_SECONDS");
        int n=std::stoi(argv[2]);
        require(1<=n&&n<=16,"need 1 to 16 workers");
        cluster::Params cfg;
        cfg.read(argv[1]);
        cluster::Trace tr;
        tr.load(cfg,argv[3],1000000LL*std::stoll(argv[4]));
        tr.budget.start(n,cfg);
        size_t measured=0;
        uint64_t prev=0;
        for(size_t i=1;i<tr.calls.size();i++){
            tr.release(i,tr.wake());
            const auto& x=tr.calls[i];
            require(i==1||x.at>tr.calls[i-1].at||x.input>prev,"unstable tie order");
            prev=x.input;
            measured+=x.at>=tr.warm;
        }
        tr.budget.finish();
        std::cout<<"CHECK "<<tr.warm<<" "<<tr.end<<" "<<tr.fs.size()<<" "
                 <<tr.calls.size()-1<<" "<<measured<<" "<<cfg.nodeBytes()<<" "<<cfg.margin<<"\n";
        tr.budget.print(std::cout);
    } catch(const std::exception& e) {
        std::cerr<<"CHECK FAILED "<<e.what()<<"\n";
        return 1;
    }
}
