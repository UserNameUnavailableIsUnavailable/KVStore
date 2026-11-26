#pragma once

#include <cstdint>
#include <span>

namespace nbkv::checksum {
std::uint32_t CRC32(std::span<const char> bytes);
std::uint64_t RedisCRC64(std::span<const char> bytes, std::uint64_t previous = 0);
std::uint64_t RedisCRC64(std::span<const std::uint8_t> bytes, std::uint64_t previous = 0);
}  // namespace nbkv::checksum
