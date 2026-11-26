#include <spdlog/spdlog.h>

#include <CLI/CLI.hpp>
#include <memory>
#include <nbio/async.hpp>
#include <nbio/core/epoll_multiplexer.hpp>
#include <nbio/core/io_uring_multiplexer.hpp>
#include <server/config.hpp>
#include <server/server.hpp>
#include <string>
#include <utility>

int main(int argc, char* argv[]) {
    std::string config_path;
    CLI::App app{"nbkv basic SET/GET/DEL server"};
    app.add_option("-c,--config", config_path, "Path to startup command file")->required();
    try {
        app.parse(argc, argv);
    } catch (const CLI::ParseError& error) {
        return app.exit(error);
    }
    try {
        auto commands = nbkv::config::Load(config_path);
        nbkv::server::ServerOptions options;
        auto multiplexer = nbkv::config::Multiplexer::kEpoll;
        nbkv::config::Configure(commands, options, multiplexer);
        std::unique_ptr<nbio::core::Multiplexer> mux;
        if (multiplexer == nbkv::config::Multiplexer::kEpoll)
            mux = std::make_unique<nbio::core::EpollMultiplexer>();
        else
            mux = std::make_unique<nbio::core::IOURingMultiplexer>();
        nbio::runtime::Daemon::Initialize(std::move(mux));
        nbkv::server::Server server(std::move(options));
        nbio::async::Run(server.Run(std::move(commands)));
    } catch (const std::exception& error) {
        spdlog::error("server stopped: {}", error.what());
        return 1;
    }
    return 0;
}
