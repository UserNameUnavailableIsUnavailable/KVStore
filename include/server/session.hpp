#pragma once

#include <array>
#include <cstddef>
#include <memory>
#include <memory/buffer.hpp>
#include <nbio/net/tcp_session_service.hpp>
#include <optional>
#include <resp/command_parser.hpp>
#include <resp/resp.hpp>
#include <span>
#include <string>
#include <string_view>

namespace nbkv::server {
class Server;

class Session {
   public:
    Session(Server& server, std::shared_ptr<nbio::net::TcpSessionService> transport);
    ~Session();
    Session(const Session&) = delete;
    Session& operator=(const Session&) = delete;
    nbio::async::Task<void> Run();
    // Reads until one command has been parsed. False means the peer closed the
    // connection on a command boundary.
    nbio::async::Task<bool> NextCommand();
    // The words of the command NextCommand() returned. They point into the
    // receive buffer and are valid until the next NextCommand().
    std::span<const std::string_view> words() const noexcept { return parser_.words(); }
    nbio::async::Task<bool> Send(const resp::Object& object);

   private:
    struct Writable;
    void QueueReply(const resp::Object& object);
    void WakeProducer();
    nbio::async::Task<void> Flush(std::shared_ptr<nbio::net::TcpSessionService> transport,
                                  memory::Buffer sending);
    static nbio::async::Task<bool> SendBytes(nbio::net::TcpSessionService& transport, std::string_view bytes);

    // One command has to fit the receive buffer, so the buffer is also the limit.
    static constexpr std::size_t kReceiveBufferBytes = 16U * 1024U;
    // Compact the buffer once less room than this is left, so that a command
    // which still fits keeps the space it needs.
    static constexpr std::size_t kCompactThreshold = 256U;

    Server& server_;
    std::shared_ptr<nbio::net::TcpSessionService> transport_;
    resp::CommandParser parser_;
    std::array<char, kReceiveBufferBytes> input_{};
    std::size_t begin_ = 0;  // first unparsed byte
    std::size_t end_ = 0;    // end of the bytes read so far
    memory::Buffer replies_;
    memory::Buffer spare_;
    nbio::async::CoroutineJoinHandle flusher_;
    nbio::async::Coroutine producer_;
    bool send_failed_ = false;
};
}  // namespace nbkv::server
