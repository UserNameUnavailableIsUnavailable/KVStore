#pragma once

#include <list>
#include <nbio/async/task.hpp>
#include <optional>
#include <resp/resp.hpp>
#include <span>
#include <string>
#include <string_view>

namespace nbkv::server {
class Server;

class ExecuteService {
   public:
    // A command as its words, in order, as the command parser produces them:
    // borrowed views that stay valid for the duration of the call.
    using Words = std::span<const std::string_view>;

    explicit ExecuteService(Server& server) : server_(server) {}

    static std::optional<std::string> Validate(Words words);
    resp::Object Execute(Words words);
    nbio::async::Task<resp::Object> ExecuteAsync(Words words);
    void Replay(Words words);

    // Commands that arrive already decoded, as startup files and AOF records do.
    static std::optional<std::string> Validate(const resp::Object& command);
    resp::Object Execute(const resp::Object& command);
    nbio::async::Task<resp::Object> ExecuteAsync(const resp::Object& command);
    void Replay(const resp::Object& command);

   private:
    struct LockAwaiter;
    struct LockGuard;
    class WordList;
    struct Flattened;
    void Unlock();
    static Flattened Flatten(const resp::Object& command);
    resp::Object Apply(Words words, bool replay);
    Server& server_;
    bool locked_ = false;
    std::list<LockAwaiter*> waiters_;
};
}  // namespace nbkv::server
