#include <server/execute.hpp>

#include <array>
#include <nbio/runtime/daemon.hpp>
#include <server/server.hpp>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "ascii.hpp"

namespace nbkv::server {
namespace {
class CommandError : public std::runtime_error {
   public:
    using std::runtime_error::runtime_error;
};

constexpr std::string_view kNotAnArray = "ERR expected a nonempty command array";
constexpr std::string_view kNullArgument = "ERR command arguments must be non-null strings";

enum class CommandType { kGet, kSet, kDel };

struct ParsedCommand {
    CommandType type;
    ExecuteService::Words words;
};

ParsedCommand Parse(ExecuteService::Words words) {
    if (words.empty()) throw CommandError(std::string(kNotAnArray));
    const auto name = words[0];
    if (detail::EqualAsciiIgnoreCase(name, "GET")) {
        if (words.size() != 2) throw CommandError("ERR GET expects one key");
        return {CommandType::kGet, words};
    }
    if (detail::EqualAsciiIgnoreCase(name, "SET")) {
        if (words.size() != 3) throw CommandError("ERR SET expects a key and value");
        return {CommandType::kSet, words};
    }
    if (detail::EqualAsciiIgnoreCase(name, "DEL")) {
        if (words.size() < 2) throw CommandError("ERR DEL expects at least one key");
        return {CommandType::kDel, words};
    }
    throw CommandError("ERR unknown command; supported commands are SET, GET and DEL");
}

resp::Object AofCommand(std::string_view name, ExecuteService::Words words) {
    resp::Array command;
    command.values.reserve(words.size());
    command.values.emplace_back(resp::BulkString{std::string(name)});
    for (std::size_t i = 1; i < words.size(); ++i)
        command.values.emplace_back(resp::BulkString{std::string(words[i])});
    return resp::Object(std::move(command));
}
}  // namespace

// A command decoded into the words the executor reads. Commands are short, so
// the first few words live in the object itself and the heap is used only for a
// DEL with more keys than that.
class ExecuteService::WordList {
   public:
    void push_back(std::string_view word) {
        ++size_;
        if (size_ <= kInline) {
            inline_[size_ - 1] = word;
            return;
        }
        if (overflow_.empty()) overflow_.assign(inline_.begin(), inline_.end());
        overflow_.push_back(word);
    }

    std::span<const std::string_view> words() const noexcept {
        if (!overflow_.empty()) return std::span<const std::string_view>(overflow_);
        return std::span<const std::string_view>(inline_.data(), size_);
    }

   private:
    static constexpr std::size_t kInline = 8;
    std::array<std::string_view, kInline> inline_{};
    std::vector<std::string_view> overflow_;
    std::size_t size_ = 0;
};

struct ExecuteService::Flattened {
    WordList words;
    std::string_view error;  // empty when the object is a usable command
};

ExecuteService::Flattened ExecuteService::Flatten(const resp::Object& command) {
    Flattened flattened;
    const auto* array = std::get_if<resp::Array>(&command.value);
    if (array == nullptr || array->values.empty()) {
        flattened.error = kNotAnArray;
        return flattened;
    }
    for (const auto& object : array->values) {
        if (const auto* bulk = std::get_if<resp::BulkString>(&object.value); bulk && bulk->value)
            flattened.words.push_back(*bulk->value);
        else if (const auto* simple = std::get_if<resp::SimpleString>(&object.value))
            flattened.words.push_back(simple->value);
        else {
            flattened.error = kNullArgument;
            return flattened;
        }
    }
    return flattened;
}

struct ExecuteService::LockAwaiter {
    ExecuteService& service;
    nbio::async::Coroutine waiter;
    bool queued = false;
    bool granted = false;

    ~LockAwaiter() {
        if (queued) service.waiters_.remove(this);
        else if (granted) service.Unlock();
    }
    bool await_ready() noexcept {
        if (service.locked_) return false;
        service.locked_ = true;
        granted = true;
        return true;
    }
    template <typename Promise>
    void await_suspend(std::coroutine_handle<Promise> handle) {
        waiter = nbio::async::Coroutine::FromHandle(handle);
        service.waiters_.push_back(this);
        queued = true;
    }
    void await_resume() noexcept { granted = false; }
};

struct ExecuteService::LockGuard {
    ExecuteService& service;
    ~LockGuard() { service.Unlock(); }
};

void ExecuteService::Unlock() {
    while (!waiters_.empty()) {
        auto* next = waiters_.front();
        waiters_.pop_front();
        next->queued = false;
        if (!next->waiter) continue;
        next->granted = true;
        nbio::runtime::Daemon::scheduler().Submit(std::move(next->waiter));
        return;
    }
    locked_ = false;
}

std::optional<std::string> ExecuteService::Validate(Words words) {
    try {
        Parse(words);
        return std::nullopt;
    } catch (const CommandError& error) {
        return error.what();
    }
}

std::optional<std::string> ExecuteService::Validate(const resp::Object& command) {
    const auto flattened = Flatten(command);
    if (!flattened.error.empty()) return std::string(flattened.error);
    return Validate(flattened.words.words());
}

resp::Object ExecuteService::Execute(Words words) {
    server_.CheckHealth();
    if (!server_.options().aof.file.empty())
        throw std::logic_error("AOF-enabled commands must use ExecuteAsync");
    try {
        return Apply(words, false);
    } catch (const CommandError& error) {
        return resp::Object(resp::SimpleError{error.what()});
    }
}

resp::Object ExecuteService::Execute(const resp::Object& command) {
    const auto flattened = Flatten(command);
    if (!flattened.error.empty()) return resp::Object(resp::SimpleError{std::string(flattened.error)});
    return Execute(flattened.words.words());
}

nbio::async::Task<resp::Object> ExecuteService::ExecuteAsync(Words words) {
    if (server_.options().aof.file.empty()) co_return Execute(words);
    co_await LockAwaiter{*this};
    LockGuard guard{*this};
    server_.CheckHealth();
    try {
        const auto parsed = Parse(words);
        if (parsed.type == CommandType::kSet) {
            std::string log;
            if (const auto evicted = server_.store().EvictionFor(words[1]))
                log = resp::Encode(resp::Command({"DEL", std::string(*evicted)}));
            log += resp::Encode(AofCommand("SET", words));
            co_await server_.backup().Append(log);
        } else if (parsed.type == CommandType::kDel) {
            const auto log = resp::Encode(AofCommand("DEL", words));
            co_await server_.backup().Append(log);
        }
        co_return Apply(words, false);
    } catch (const CommandError& error) {
        co_return resp::Object(resp::SimpleError{error.what()});
    }
}

nbio::async::Task<resp::Object> ExecuteService::ExecuteAsync(const resp::Object& command) {
    // The flattened words live in this frame, so they stay put while the
    // coroutine it hands them to suspends.
    const auto flattened = Flatten(command);
    if (!flattened.error.empty()) co_return resp::Object(resp::SimpleError{std::string(flattened.error)});
    co_return co_await ExecuteAsync(flattened.words.words());
}

void ExecuteService::Replay(Words words) { Apply(words, true); }

void ExecuteService::Replay(const resp::Object& command) {
    const auto flattened = Flatten(command);
    if (!flattened.error.empty()) throw CommandError(std::string(flattened.error));
    Replay(flattened.words.words());
}

resp::Object ExecuteService::Apply(Words words, bool replay) {
    const auto parsed = Parse(words);
    auto& store = server_.store();
    const auto key = words[1];
    if (parsed.type == CommandType::kGet) {
        if (replay) throw CommandError("GET is not valid in an AOF");
        const auto value = store.Get(key);
        return resp::Object(resp::BulkString{value ? std::optional(std::string(*value)) : std::nullopt});
    }
    if (parsed.type == CommandType::kSet) {
        store.Set(key, words[2]);
        if (!replay) server_.backup().Changed();
        return resp::Object(resp::SimpleString{"OK"});
    }
    std::int64_t count = 0;
    for (std::size_t i = 1; i < words.size(); ++i) count += store.Erase(words[i]);
    if (count && !replay) server_.backup().Changed();
    return resp::Object(resp::Integer{count});
}
}  // namespace nbkv::server
