#pragma once

#include <cstdint>
#include <memory>

namespace workload {

constexpr int count = 9;

const char* name(int kind);

class Handler {
public:
    Handler(int kind, std::uint32_t function_id, int data_mib);
    ~Handler();
    Handler(const Handler&) = delete;
    Handler& operator=(const Handler&) = delete;
    Handler(Handler&&) noexcept;
    Handler& operator=(Handler&&) noexcept;

    std::uint64_t run(std::uint64_t request_id, int scale);

private:
    struct Impl;
    std::unique_ptr<Impl> impl_;
};

}  // namespace workload
