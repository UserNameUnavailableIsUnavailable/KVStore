#include <signal.h>
#include <spdlog/spdlog.h>

#include <algorithm>
#include <cerrno>
#include <nbio/async.hpp>
#include <nbio/time.hpp>
#include <server/server.hpp>
#include <server/session.hpp>
#include <stdexcept>
#include <utility>

namespace nbkv::server {
Server::Server(ServerOptions options) : options_(std::move(options)), store_(*this), backup_(*this), execute_(*this) {
    if (options_.max_request_bytes == 0) throw std::invalid_argument("request byte limit must be positive");
    if (options_.snapshot.interval.count() < 0) throw std::invalid_argument("snapshot interval cannot be negative");
    const auto aliases = [](const auto& left, const auto& right) {
        return !left.empty() && !right.empty() &&
               (std::filesystem::weakly_canonical(left) == std::filesystem::weakly_canonical(right) ||
                (std::filesystem::exists(left) && std::filesystem::exists(right) &&
                 std::filesystem::equivalent(left, right)));
    };
    const auto metadata = options_.aof.MetadataPath();
    const auto initializing = options_.aof.InitializationPath();
    const auto spare = options_.aof.SpareMetadataPath();
    if (aliases(options_.aof.file, metadata) || aliases(options_.aof.file, initializing) ||
        aliases(metadata, initializing) || aliases(options_.snapshot.file, options_.aof.file) ||
        aliases(options_.snapshot.file, metadata) || aliases(options_.snapshot.file, initializing) ||
        aliases(spare, options_.aof.file) || aliases(spare, metadata) || aliases(spare, initializing) ||
        aliases(spare, options_.snapshot.file))
        throw std::invalid_argument("AOF, metadata files, initialization marker, and RDB must use different files");
}

namespace {
class ShutdownSignals {
   public:
    ShutdownSignals() {
        // ignore broken pipe error
        ::signal(SIGPIPE, SIG_IGN);
        ::sigemptyset(&set);
        ::sigaddset(&set, SIGINT);
        ::sigaddset(&set, SIGTERM);
        if (::sigprocmask(SIG_BLOCK, &set, &previous_) != 0)
            throw std::system_error(errno, std::generic_category(), "blocking shutdown signals");
    }
    ~ShutdownSignals() {
        if (::sigprocmask(SIG_SETMASK, &previous_, nullptr) != 0) spdlog::error("restoring signal mask failed");
    }
    sigset_t set{};

   private:
    sigset_t previous_{};
};

struct Connections {
    std::vector<nbio::async::CoroutineJoinHandle> tasks;
    ~Connections() {
        for (auto& task : tasks) task.Cancel();
    }
};

nbio::async::Task<void> Serve(Server& server, std::shared_ptr<nbio::net::TcpSessionService> transport) {
    Session session(server, std::move(transport));
    co_await session.Run();
}

nbio::async::Task<void> Maintain(Server& server, sigset_t signals) {
    while (true) {
        co_await nbio::time::SystemTimeService{}.Sleep(std::chrono::seconds(1));
        server.CheckHealth();
        const timespec no_wait{};
        const int signal = ::sigtimedwait(&signals, nullptr, &no_wait);
        if (signal == SIGINT || signal == SIGTERM) co_return;
        if (signal < 0 && errno != EAGAIN && errno != EINTR)
            throw std::system_error(errno, std::generic_category(), "waiting for shutdown");
        server.backup().MaybeSave();
    }
}
}  // namespace

nbio::async::Task<void> Server::Accept(nbio::net::TcpListenService& listener) {
    Connections connections;
    while (true) {
        auto accepted = co_await listener.Accept();
        if (!accepted) throw std::system_error(accepted.error(), "accepting connection");
        std::erase_if(connections.tasks, [](const auto& task) { return task.is_dead(); });
        connections.tasks.push_back(nbio::async::Spawn(Serve(*this, std::move(accepted->first))));
    }
}

nbio::async::Task<void> Server::Run(config::CommandFile startup) {
    ShutdownSignals signals;
    const auto address = nbio::net::Address::FromUnknown(options_.bind, options_.port);
    if (!address) throw std::system_error(address.error(), "invalid bind address");
    nbio::net::TcpListenService listener(*address);
    if (!listener.listener().ToggleNoDelay(true)) {
        throw std::system_error(errno, std::generic_category(), "setting TCP_NODELAY");
    }
    co_await backup_.Load();
    for (const auto& command : startup.commands) {
        const auto result = co_await execute_.ExecuteAsync(command.object);
        if (const auto* error = std::get_if<resp::SimpleError>(&result.value))
            throw std::runtime_error(startup.path.string() + ":" + std::to_string(command.line) + ": " + error->value);
    }
    const auto local = listener.listener().GetLocalAddress();
    if (!local) throw std::system_error(local.error(), "querying listen address");
    const auto port = local->port();
    if (!port) throw std::system_error(port.error(), "querying listen port");
    spdlog::info("nbkv listening on {}:{}", options_.bind, *port);
    if (options_.aof.file.empty())
        co_await nbio::async::WhenAny(Accept(listener), Maintain(*this, signals.set));
    else
        co_await nbio::async::WhenAny(Accept(listener), Maintain(*this, signals.set), backup_.FlushLoop());
    CheckHealth();
    backup_.FlushMetadata();
    if (!options_.snapshot.file.empty()) backup_.Save();
}
}  // namespace nbkv::server
