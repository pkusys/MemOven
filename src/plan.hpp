#pragma once
#include "estimate.hpp"
namespace oven {
struct Snapshot {
    Bytes budget=0;
    std::vector<Curve> curves;
    std::vector<Choice> current;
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
// The max-min dynamic program uses a snapshot of the controller state.
Plan optimize(const Config& cfg, const std::vector<Function>& funcs, Snapshot snapshot);
} // namespace oven
