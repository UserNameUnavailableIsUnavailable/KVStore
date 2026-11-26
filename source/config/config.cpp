#include  <config/config.hpp>

namespace nb {
ConfigManager::ConfigManager() {
    config_.main_address = *nbio::net::Address::FromIPv4("0.0.0.0", 6666);
}

ConfigManager::~ConfigManager() = default;

} // namespace nb