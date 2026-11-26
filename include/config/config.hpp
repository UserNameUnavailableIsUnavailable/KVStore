#pragma once

#include <nbio/net.hpp>
#include <string_view>

namespace nb {

namespace detail {

struct Config {
    nbio::net::Address main_address;
    std::optional<nbio::net::Address> replication_address;
    std::optional<std::string> rdma_device_name;
    std::optional<std::string> aof;
    std::optional<std::string> rdb;
};
} // namespace detail

class ConfigManager {
public:
    ConfigManager();
    ~ConfigManager();
    void Load(std::string_view content);
private:
    detail::Config config_;
};

} // namespace nb

