#include <resp/command_parser.hpp>

#include <charconv>
#include <cstdint>
#include <limits>
#include <resp/resp.hpp>

namespace nbkv::resp {
namespace {
// No command that fits a 16 KiB receive buffer can hold more words than this:
// each one costs at least the six bytes of "$0\r\n\r\n". The limit exists so an
// absurd array header is refused instead of trusted.
constexpr std::size_t kMaxWords = 4096;

constexpr std::string_view kInvalidCommand = "ERR invalid RESP command";

// A decimal length with no sign, no space and no trailing byte. std::from_chars
// rejects a leading '+' and reports overflow, and the caller rejects the empty
// text before it gets here.
bool ParseLength(std::string_view text, std::size_t& value) {
    if (text.empty()) return false;
    std::uint64_t parsed = 0;
    const auto [end, error] = std::from_chars(text.data(), text.data() + text.size(), parsed);
    if (error != std::errc{} || end != text.data() + text.size()) return false;
    if (parsed > std::numeric_limits<std::size_t>::max()) return false;
    value = static_cast<std::size_t>(parsed);
    return true;
}

}  // namespace

CommandParseResult CommandParser::Parse(std::string_view input) {
    // A retry starts over, and a command that does not complete leaves nothing
    // behind for the caller to mistake for the words of a command.
    const auto incomplete = [this] {
        words_.clear();
        return CommandParseResult{};
    };
    const auto error = [this] {
        words_.clear();
        return CommandParseResult{CommandStatus::kError, 0, kInvalidCommand};
    };

    words_.clear();
    if (input.empty()) return incomplete();
    if (input.front() != static_cast<char>(Array::kMagic)) return error();

    // The header line says how many words follow.
    std::size_t cursor = 1;
    std::size_t count = 0;
    {
        const auto line_end = input.find("\r\n", cursor);
        if (line_end == std::string_view::npos) return incomplete();
        if (!ParseLength(input.substr(cursor, line_end - cursor), count) || count == 0 || count > kMaxWords)
            return error();
        cursor = line_end + 2;
    }

    for (std::size_t i = 0; i < count; ++i) {
        if (cursor >= input.size()) return incomplete();
        if (input[cursor] != static_cast<char>(BulkString::kMagic)) return error();

        // A null bulk string ("$-1") is not a command argument.
        const auto line_end = input.find("\r\n", cursor + 1);
        if (line_end == std::string_view::npos) return incomplete();
        std::size_t length = 0;
        if (!ParseLength(input.substr(cursor + 1, line_end - cursor - 1), length)) return error();

        const std::size_t payload = line_end + 2;
        if (length > input.size() - payload) return incomplete();
        const std::size_t after = payload + length;
        if (input.size() - after < 2) return incomplete();
        if (input[after] != '\r' || input[after + 1] != '\n') return error();

        words_.push_back(input.substr(payload, length));
        cursor = after + 2;
    }

    return {CommandStatus::kComplete, cursor, {}};
}
}  // namespace nbkv::resp
