#pragma once

#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace nbkv::server {
class StoreService;
namespace snapshot {
using Entries = std::vector<std::pair<std::string, std::string>>;
std::string Encode(const StoreService& store);
Entries Decode(std::string_view bytes);
}  // namespace snapshot
}  // namespace nbkv::server
