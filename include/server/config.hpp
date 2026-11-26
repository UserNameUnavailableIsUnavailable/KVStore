#pragma once

#include <cstddef>
#include <filesystem>
#include <resp/resp.hpp>
#include <vector>

namespace nbkv::server {
struct ServerOptions;
}

namespace nbkv::config {
struct Command {
    std::size_t line;
    resp::Object object;
};

struct CommandFile {
    std::filesystem::path path;
    std::vector<Command> commands;
};

enum class Multiplexer { kEpoll, kIoUring };

CommandFile Load(const std::filesystem::path& path);

// Extract startup settings and validate the remaining commands before startup.
void Configure(CommandFile& file, server::ServerOptions& options, Multiplexer& multiplexer);
}  // namespace nbkv::config
