#include <spdlog/spdlog.h>

#include <algorithm>
#include <array>
#include <cstring>
#include <limits>
#include <nbio/async.hpp>
#include <server/server.hpp>
#include <server/session.hpp>
#include <span>
#include <stdexcept>
#include <system_error>
#include <utility>

namespace nbkv::server {
namespace {
constexpr std::size_t kReplyBufferBytes = 64U * 1024U;
constexpr std::size_t kMaxReplyBufferBytes = static_cast<std::size_t>(std::numeric_limits<std::ptrdiff_t>::max());
constexpr std::string_view kRequestLimit = "ERR request exceeds byte limit";
constexpr std::string_view kTruncated = "ERR truncated RESP command";

class ProtocolError : public std::runtime_error {
   public:
    using std::runtime_error::runtime_error;
};

struct CancelFlush {
    nbio::async::CoroutineJoinHandle& task;
    ~CancelFlush() { task.Cancel(); }
};
}  // namespace

// Session state is confined to one scheduler thread; waking requires no kernel notifier.
struct Session::Writable {
    Session& session;
    ~Writable() { session.producer_ = {}; }
    bool await_ready() const noexcept {
        return session.send_failed_ || session.replies_.readable_size() < kReplyBufferBytes;
    }
    template <typename Promise>
    void await_suspend(std::coroutine_handle<Promise> handle) {
        session.producer_ = nbio::async::Coroutine::FromHandle(handle);
    }
    void await_resume() const noexcept {}
};

Session::Session(Server& server, std::shared_ptr<nbio::net::TcpSessionService> transport)
    : server_(server),
      transport_(std::move(transport)),
      replies_(kReplyBufferBytes, kMaxReplyBufferBytes),
      spare_(kReplyBufferBytes, kMaxReplyBufferBytes) {}

Session::~Session() { flusher_.Cancel(); }

nbio::async::Task<bool> Session::NextCommand() {
    while (true) {
        const auto parsed = parser_.Parse(std::string_view(input_.data() + begin_, end_ - begin_));
        if (parsed.status == resp::CommandStatus::kComplete) {
            begin_ += parsed.consumed;
            if (begin_ == end_) begin_ = end_ = 0;  // drained: the next read starts at the front
            co_return true;
        }
        if (parsed.status == resp::CommandStatus::kError) throw ProtocolError(std::string(parsed.error));

        // Everything from begin_ on is this one command, so its size is what the
        // limit has to hold.
        const std::size_t pending = end_ - begin_;
        if (pending >= std::min(server_.options().max_request_bytes, kReceiveBufferBytes))
            throw ProtocolError(std::string(kRequestLimit));
        if (kReceiveBufferBytes - end_ < kCompactThreshold) {
            std::memmove(input_.data(), input_.data() + begin_, pending);
            begin_ = 0;
            end_ = pending;
        }

        const auto read = co_await transport_->Receive(std::span<char>(input_).subspan(end_));
        if (!read) throw std::system_error(read.error(), "receiving RESP");
        if (*read == 0) {
            if (begin_ == end_) co_return false;
            throw ProtocolError(std::string(kTruncated));
        }
        end_ += *read;
    }
}

nbio::async::Task<bool> Session::Send(const resp::Object& object) {
    const std::string bytes = resp::Encode(object);
    co_return co_await SendBytes(*transport_, bytes);
}

nbio::async::Task<bool> Session::SendBytes(nbio::net::TcpSessionService& transport, std::string_view bytes) {
    std::span<const char> remaining(bytes);
    while (!remaining.empty()) {
        const auto sent = co_await transport.Send(remaining);
        if (!sent) {
            spdlog::warn("session {}: sending RESP: {}", transport.id(), sent.error().message());
            co_return false;
        }
        if (*sent == 0) {
            spdlog::warn("session {}: connection closed while sending RESP", transport.id());
            co_return false;
        }
        remaining = remaining.subspan(*sent);
    }
    co_return true;
}

void Session::QueueReply(const resp::Object& object) {
    auto written = resp::Encode(object, replies_.writable_span());
    while (written == 0) {
        const auto available = replies_.writable_size();
        if (available == kMaxReplyBufferBytes || !replies_.Reserve(available + 1))
            throw std::length_error("RESP reply exceeds maximum buffer size");
        written = resp::Encode(object, replies_.writable_span());
    }
    replies_.Commit(written);
    if (flusher_.is_dead()) flusher_ = nbio::async::Spawn(Flush(transport_, std::move(spare_)));
}

void Session::WakeProducer() {
    auto producer = std::exchange(producer_, {});
    if (producer) nbio::runtime::Daemon::scheduler().Submit(std::move(producer));
}

nbio::async::Task<void> Session::Flush(std::shared_ptr<nbio::net::TcpSessionService> transport,
                                       memory::Buffer sending) {
    // The frame retains the in-flight bytes and transport until cancellation has reclaimed its pending I/O.
    try {
        while (!replies_.is_empty()) {
            std::swap(sending, replies_);
            WakeProducer();
            if (!co_await SendBytes(*transport, sending.string_view())) {
                send_failed_ = true;
                break;
            }
            sending.Clear();
        }
    } catch (const std::exception& error) {
        spdlog::warn("session {}: flushing RESP: {}", transport->id(), error.what());
        send_failed_ = true;
    }
    spare_ = std::move(sending);
    if (send_failed_) {
        WakeProducer();
        transport->connector().Shutdown(nbio::net::Socket::ShutdownHow::kBoth);
    }
}

nbio::async::Task<void> Session::Run() {
    CancelFlush cancel{flusher_};
    try {
        while (true) {
            if (replies_.readable_size() >= kReplyBufferBytes) co_await Writable{*this};
            if (send_failed_) co_return;
            std::string protocol_error;
            bool have_command = false;
            try {
                have_command = co_await NextCommand();
            } catch (const ProtocolError& error) {
                protocol_error = error.what();
            }
            if (send_failed_) co_return;
            if (!protocol_error.empty()) {
                spdlog::warn("session {}: {}", transport_->id(), protocol_error);
                const resp::Object error(resp::SimpleError{std::move(protocol_error)});
                QueueReply(error);
                co_await flusher_;
                co_return;
            }
            if (!have_command) {
                co_await flusher_;
                co_return;
            }
            std::optional<resp::Object> reply;
            bool failed = false;
            try {
                if (server_.options().aof.file.empty())
                    reply = server_.execute().Execute(words());
                else
                    reply = co_await server_.execute().ExecuteAsync(words());
            } catch (const std::exception& error) {
                spdlog::error("command execution failed: {}", error.what());
                server_.Fail(std::current_exception());
                reply.emplace(resp::SimpleError{"ERR server storage failure"});
                failed = true;
            }
            QueueReply(*reply);
            if (failed) {
                co_await flusher_;
                co_return;
            }
        }
    } catch (const std::exception& error) {
        spdlog::warn("session {}: {}", transport_->id(), error.what());
    }
}
}  // namespace nbkv::server
