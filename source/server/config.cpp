#include <charconv>
#include <chrono>
#include <cstdint>
#include <fstream>
#include <limits>
#include <nbio/net/address.hpp>
#include <server/config.hpp>
#include <server/execute.hpp>
#include <server/server.hpp>
#include <stdexcept>
#include <string>
#include <string_view>
#include <system_error>
#include <utility>
#include <vector>

#include "ascii.hpp"

namespace nbkv::config {
namespace {
using detail::EqualAsciiIgnoreCase;
constexpr std::string_view kWhitespace = " \t\r\v\f";

[[noreturn]] void Fail(const std::filesystem::path& path, std::size_t line, std::string message) {
    throw std::runtime_error(path.string() + ":" + std::to_string(line) + ": " + std::move(message));
}

std::vector<std::string> Split(std::string_view line, const std::filesystem::path& path, std::size_t number) {
    std::vector<std::string> words;
    std::string word;
    bool quoted = false;
    bool started = false;
    for (std::size_t i = 0; i < line.size(); ++i) {
        const char ch = line[i];
        if (quoted && ch == '\\') {
            if (++i == line.size()) Fail(path, number, "unfinished escape in quoted argument");
            word += line[i];
        } else if (ch == '"') {
            quoted = !quoted;
            started = true;
        } else if (!quoted && kWhitespace.find(ch) != std::string_view::npos) {
            if (started) {
                words.push_back(std::move(word));
                word.clear();
                started = false;
            }
        } else {
            word += ch;
            started = true;
        }
    }
    if (quoted) Fail(path, number, "unterminated quoted argument");
    if (started) words.push_back(std::move(word));
    return words;
}

std::vector<std::string_view> Arguments(const CommandFile& file, const Command& command) {
    const auto* array = std::get_if<resp::Array>(&command.object.value);
    if (!array || array->values.empty()) Fail(file.path, command.line, "expected a nonempty command array");
    std::vector<std::string_view> words;
    words.reserve(array->values.size());
    for (const auto& value : array->values) {
        if (const auto* bulk = std::get_if<resp::BulkString>(&value.value); bulk && bulk->value) {
            words.push_back(*bulk->value);
        } else if (const auto* simple = std::get_if<resp::SimpleString>(&value.value)) {
            words.push_back(simple->value);
        } else {
            Fail(file.path, command.line, "command arguments must be non-null strings");
        }
    }
    return words;
}

std::uint64_t Number(const CommandFile& file, const Command& command, std::string_view text, std::uint64_t maximum,
                     std::string_view setting) {
    if (text.empty()) Fail(file.path, command.line, std::string(setting) + " must be a nonnegative integer in range");
    std::uint64_t value = 0;
    const auto [end, error] = std::from_chars(text.data(), text.data() + text.size(), value);
    if (error != std::errc{} || end != text.data() + text.size() || value > maximum)
        Fail(file.path, command.line, std::string(setting) + " must be a nonnegative integer in range");
    return value;
}

bool YesNo(const CommandFile& file, const Command& command, std::string_view text, std::string_view setting) {
    if (EqualAsciiIgnoreCase(text, "YES")) return true;
    if (EqualAsciiIgnoreCase(text, "NO")) return false;
    Fail(file.path, command.line, std::string(setting) + " must be yes or no");
}

void Arity(const CommandFile& file, const Command& command, std::size_t actual, std::size_t expected,
           std::string_view setting) {
    if (actual != expected)
        Fail(file.path, command.line, "wrong number of values for CONFIG SET " + std::string(setting));
}

std::vector<std::string_view> SaveValues(const CommandFile& file, const Command& command,
                                         std::vector<std::string_view> values) {
    if (values.size() == 1) {
        const auto text = values.front();
        std::vector<std::string_view> words;
        auto start = text.find_first_not_of(kWhitespace);
        while (start != std::string_view::npos) {
            const auto end = text.find_first_of(kWhitespace, start);
            words.push_back(text.substr(start, end - start));
            start = end == std::string_view::npos ? end : text.find_first_not_of(kWhitespace, end);
        }
        if (words.empty() || words.size() == 2) return words;
    }
    Arity(file, command, values.size(), 2, "SAVE");
    return values;
}
}  // namespace

CommandFile Load(const std::filesystem::path& path) {
    std::ifstream input(path, std::ios::binary);
    if (!input) throw std::runtime_error("cannot open config file '" + path.string() + "'");
    CommandFile file{.path = path, .commands = {}};
    std::string line;
    std::size_t number = 0;
    while (std::getline(input, line)) {
        ++number;
        const auto first = line.find_first_not_of(kWhitespace);
        if (first == std::string::npos || line[first] == '#') continue;
        auto words = Split(line, path, number);
        file.commands.push_back(Command{.line = number, .object = resp::Command(words)});
    }
    if (input.bad()) throw std::runtime_error("failed reading config file '" + path.string() + "'");
    return file;
}

void Configure(CommandFile& file, server::ServerOptions& options, Multiplexer& multiplexer) {
    auto configured = options;
    auto selected = multiplexer;
    bool appendonly = !configured.aof.file.empty();
    auto aof_path = appendonly ? configured.aof.file : std::filesystem::path("appendonly.aof");
    std::vector<bool> retain;
    retain.reserve(file.commands.size());

    for (const auto& command : file.commands) {
        const auto words = Arguments(file, command);
        if (!EqualAsciiIgnoreCase(words[0], "CONFIG")) {
            if (const auto error = server::ExecuteService::Validate(command.object))
                Fail(file.path, command.line, *error);
            retain.push_back(true);
            continue;
        }
        retain.push_back(false);
        const std::size_t key = words.size() > 1 && EqualAsciiIgnoreCase(words[1], "SET") ? 2 : 1;
        if (words.size() <= key) Fail(file.path, command.line, "expected CONFIG SET <setting> <value>");
        const auto name = words[key];
        const std::vector<std::string_view> values(words.begin() + key + 1, words.end());

        if (EqualAsciiIgnoreCase(name, "SAVE")) {
            const auto save = SaveValues(file, command, values);
            if (save.empty()) {
                configured.snapshot.interval = std::chrono::seconds(0);
            } else {
                const auto seconds = Number(file, command, save[0],
                                            std::numeric_limits<std::chrono::seconds::rep>::max(), "SAVE seconds");
                const auto threshold =
                    Number(file, command, save[1], std::numeric_limits<std::size_t>::max(), "SAVE threshold");
                configured.snapshot.interval = std::chrono::seconds(seconds);
                configured.snapshot.threshold = static_cast<std::size_t>(threshold);
            }
            continue;
        }

        Arity(file, command, values.size(), 1, name);
        const auto value = values[0];
        if (EqualAsciiIgnoreCase(name, "PORT")) {
            configured.port = static_cast<std::uint16_t>(
                Number(file, command, value, std::numeric_limits<std::uint16_t>::max(), "PORT"));
        } else if (EqualAsciiIgnoreCase(name, "BIND")) {
            if (value.find('\0') != std::string_view::npos || !nbio::net::Address::FromUnknown(value, 0))
                Fail(file.path, command.line, "BIND must be an IP address");
            configured.bind = value;
        } else if (EqualAsciiIgnoreCase(name, "MAX_ENTRIES")) {
            configured.max_entries =
                static_cast<std::size_t>(Number(file, command, value, std::numeric_limits<std::size_t>::max(), name));
        } else if (EqualAsciiIgnoreCase(name, "MAXMEMORY-POLICY") ||
                   EqualAsciiIgnoreCase(name, "MAXMEMORY_POLICY")) {
            if (EqualAsciiIgnoreCase(value, "noeviction"))
                configured.maxmemory_policy = server::MaxmemoryPolicy::kNoEviction;
            else if (EqualAsciiIgnoreCase(value, "allkeys-lru"))
                configured.maxmemory_policy = server::MaxmemoryPolicy::kAllKeysLru;
            else
                Fail(file.path, command.line, "MAXMEMORY-POLICY must be noeviction or allkeys-lru");
        } else if (EqualAsciiIgnoreCase(name, "MAX_REQUEST_BYTES")) {
            configured.max_request_bytes =
                static_cast<std::size_t>(Number(file, command, value, std::numeric_limits<std::size_t>::max(), name));
            if (configured.max_request_bytes == 0) Fail(file.path, command.line, "MAX_REQUEST_BYTES must be positive");
        } else if (EqualAsciiIgnoreCase(name, "APPENDONLY")) {
            appendonly = YesNo(file, command, value, name);
        } else if (EqualAsciiIgnoreCase(name, "APPENDFILENAME") || EqualAsciiIgnoreCase(name, "AOF_FILE")) {
            if (value.empty() || value.find('\0') != std::string_view::npos)
                Fail(file.path, command.line, "AOF filename must be nonempty and contain no NUL bytes");
            aof_path = value;
        } else if (EqualAsciiIgnoreCase(name, "AOF_CHECKSUM")) {
            configured.aof.checksum = YesNo(file, command, value, name);
        } else if (EqualAsciiIgnoreCase(name, "DBFILENAME") || EqualAsciiIgnoreCase(name, "RDB_FILE")) {
            if (value.find('\0') != std::string_view::npos)
                Fail(file.path, command.line, "RDB filename must contain no NUL bytes");
            configured.snapshot.file = value;
        } else if (EqualAsciiIgnoreCase(name, "MULTIPLEXER")) {
            if (EqualAsciiIgnoreCase(value, "EPOLL"))
                selected = Multiplexer::kEpoll;
            else if (EqualAsciiIgnoreCase(value, "IO_URING"))
                selected = Multiplexer::kIoUring;
            else
                Fail(file.path, command.line, "MULTIPLEXER must be epoll or io_uring");
        } else {
            Fail(file.path, command.line, "unsupported CONFIG setting '" + std::string(name) + "'");
        }
    }

    configured.aof.file = appendonly ? aof_path : std::filesystem::path{};
    std::vector<Command> commands;
    commands.reserve(file.commands.size());
    for (std::size_t i = 0; i < file.commands.size(); ++i)
        if (retain[i]) commands.push_back(std::move(file.commands[i]));
    file.commands = std::move(commands);
    options = std::move(configured);
    multiplexer = selected;
}
}  // namespace nbkv::config
