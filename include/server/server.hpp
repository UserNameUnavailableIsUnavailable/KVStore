#pragma once

#include <cstddef>
#include <exception>
#include <nbio/async/task.hpp>
#include <nbio/net/tcp_listen_service.hpp>
#include <server/backup.hpp>
#include <server/config.hpp>
#include <server/execute.hpp>
#include <server/store.hpp>

namespace nbkv::server {
struct ServerOptions {
    std::size_t max_entries = 0;
    MaxmemoryPolicy maxmemory_policy = MaxmemoryPolicy::kNoEviction;
    AofConfig aof;
    SaveConfig snapshot;
    std::string bind = "127.0.0.1";
    std::uint16_t port = 6666;
    std::size_t max_request_bytes = 64U * 1024U * 1024U;
};

class Server {
   public:
    explicit Server(ServerOptions options = {});
    Server(const Server&) = delete;
    Server& operator=(const Server&) = delete;
    const ServerOptions& options() const noexcept { return options_; }
    StoreService& store() noexcept { return store_; }
    BackupService& backup() noexcept { return backup_; }
    ExecuteService& execute() noexcept { return execute_; }
    nbio::async::Task<void> Run(config::CommandFile startup = {});
    void Fail(std::exception_ptr error) noexcept {
        if (!failure_) failure_ = error;
    }
    void CheckHealth() const {
        if (failure_) std::rethrow_exception(failure_);
    }

   private:
    nbio::async::Task<void> Accept(nbio::net::TcpListenService& listener);
    ServerOptions options_;
    StoreService store_;
    BackupService backup_;
    ExecuteService execute_;
    std::exception_ptr failure_;
};
}  // namespace nbkv::server
