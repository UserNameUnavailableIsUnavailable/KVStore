#pragma once

#include <cstddef>
#include <string_view>

namespace nbkv::detail {
constexpr char FoldAsciiCase(char character) noexcept {
    return character >= 'a' && character <= 'z' ? static_cast<char>(character - ('a' - 'A')) : character;
}

inline bool EqualAsciiIgnoreCase(std::string_view left, std::string_view right) noexcept {
    if (left.size() != right.size()) return false;
    for (std::size_t i = 0; i < left.size(); ++i)
        if (FoldAsciiCase(left[i]) != FoldAsciiCase(right[i])) return false;
    return true;
}
}  // namespace nbkv::detail
