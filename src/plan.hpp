#pragma once
#include "estimate.hpp"
namespace oven {
struct Account {
    int keep_busy=0,keep_held=0;
    int billable(int mode,int n) const {
        return mode==K?std::max(std::min(n,keep_held),n-keep_busy):n;
    }
};
struct Snapshot {
    int epoch=0;
    Time t=0, snapshot_us=0;
    int budget=0;
    std::vector<Curve> curves;
    std::vector<Choice> current;
    std::vector<Account> accounts;
    std::vector<bool> forbid_p;
    int count(int f,int mode,int n) const {
        return accounts.empty()?n:accounts[f].billable(mode,n);
    }
    std::map<int,double> demand;
    // Pseudocounts in the same units as demand and the two avoidance curves.
    double smooth_a=0, smooth_b=0;
};
struct Plan {
    Snapshot input;
    Time cpu=0, solve_us=0;
    long cells=0;
    double target=0;
    std::vector<Choice> next;
};
// Discrete multiple-choice optimization with a max-min guarantee. No access
// to controller mutable state or input arrivals in a planner thread.
Plan optimize(const Config& cfg, const std::vector<Function>& funcs, Snapshot snapshot);
} // namespace oven
