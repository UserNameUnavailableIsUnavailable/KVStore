#include <gtest/gtest.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/uio.h>
#include <unistd.h>

#include <algorithm>
#include <array>
#include <cerrno>
#include <cstdlib>
#include <filesystem>
#include <limits>
#include <nbio/async.hpp>
#include <nbio/core/epoll_multiplexer.hpp>
#include <nbio/net/tcp_connect_service.hpp>
#include <nbio/net/tcp_listen_service.hpp>
#include <nbio/time.hpp>
#include <numeric>
#include <optional>
#include <server/server.hpp>
#include <server/session.hpp>
#include <span>
#include <string>
#include <utility>
#include <vector>

namespace {
struct Calls {
    int socket = -1;
    bool track_aof = false;
    dev_t device{};
    ino_t inode{};
    std::size_t writes = 0;
    std::size_t syncs = 0;
    std::vector<std::size_t> sends;
    std::vector<std::size_t> offered_at_send;
    std::vector<std::size_t> syncs_at_send;
    std::vector<std::size_t> metadata_at_send;
    std::vector<off_t> offsets;
    std::size_t send_limit = std::numeric_limits<std::size_t>::max();
    std::size_t write_limit = std::numeric_limits<std::size_t>::max();
    std::size_t fail_sync_after = std::numeric_limits<std::size_t>::max();
    std::size_t fail_metadata_after = std::numeric_limits<std::size_t>::max();
    std::size_t metadata_attempts = 0;
    std::size_t fail_send_after = std::numeric_limits<std::size_t>::max();
    std::size_t send_attempts = 0;
    bool direct_send = false;
    bool finish_sending = true;
    std::optional<bool> send_result;
    bool fail_write = false;
    bool fail_metadata_write = false;
    bool fail_metadata_sync = false;
    bool fail_directory_sync = false;
    std::vector<std::string> publication;
};

thread_local Calls* recording = nullptr;

class Record {
   public:
    explicit Record(Calls& calls) { recording = &calls; }
    ~Record() { recording = nullptr; }
};

bool IsAof(int fd) {
    if (!recording || !recording->track_aof) return false;
    struct stat file{};
    const auto error = errno;
    const bool match = ::fstat(fd, &file) == 0 && file.st_dev == recording->device && file.st_ino == recording->inode;
    errno = error;
    return match;
}
}  // namespace

// Observe durability and inject failures beneath NBIO; all network I/O below uses its async services.
extern "C" int __real_fsync(int fd);
extern "C" ssize_t __real_pwrite(int fd, const void* bytes, size_t count, off_t offset);
extern "C" ssize_t __real_pwritev(int fd, const iovec* vectors, int count, off_t offset);
extern "C" int __real_renameat2(int olddirfd, const char* oldpath, int newdirfd, const char* newpath, unsigned flags);
extern "C" ssize_t __real_sendmsg(int fd, const msghdr* message, int flags);

extern "C" int __wrap_fsync(int fd) {
    if (IsAof(fd)) {
        recording->publication.push_back("aof-sync");
        ++recording->syncs;
        if (recording->syncs > recording->fail_sync_after) {
            errno = EIO;
            return -1;
        }
    } else if (recording && recording->track_aof) {
        struct stat file{};
        if (::fstat(fd, &file) != 0) return -1;
        const bool directory = S_ISDIR(file.st_mode);
        recording->publication.push_back(directory ? "directory-sync" : "metadata-sync");
        if (directory ? recording->fail_directory_sync : recording->fail_metadata_sync) {
            errno = EIO;
            return -1;
        }
    }
    return __real_fsync(fd);
}

extern "C" ssize_t __wrap_pwrite(int fd, const void* bytes, size_t count, off_t offset) {
    if (recording && recording->track_aof && !IsAof(fd)) {
        recording->publication.push_back("metadata-write");
        if (recording->fail_metadata_write) {
            errno = EIO;
            return -1;
        }
    }
    return __real_pwrite(fd, bytes, count, offset);
}

extern "C" ssize_t __wrap_pwritev(int fd, const iovec* vectors, int count, off_t offset) {
    if (IsAof(fd)) {
        ++recording->writes;
        recording->offsets.push_back(offset);
        if (recording->fail_write) {
            errno = EIO;
            return -1;
        }
        std::vector<iovec> limited(vectors, vectors + count);
        auto remaining = recording->write_limit;
        for (auto& vector : limited) {
            vector.iov_len = std::min(vector.iov_len, remaining);
            remaining -= vector.iov_len;
        }
        return __real_pwritev(fd, limited.data(), count, offset);
    }
    return __real_pwritev(fd, vectors, count, offset);
}

extern "C" int __wrap_renameat2(int olddirfd, const char* oldpath, int newdirfd, const char* newpath, unsigned flags) {
    if (recording) recording->publication.push_back("exchange");
    if (recording && recording->metadata_attempts++ >= recording->fail_metadata_after) {
        errno = EIO;
        return -1;
    }
    return __real_renameat2(olddirfd, oldpath, newdirfd, newpath, flags);
}

extern "C" ssize_t __wrap_sendmsg(int fd, const msghdr* message, int flags) {
    if (!recording || fd != recording->socket) return __real_sendmsg(fd, message, flags);
    if (recording->send_attempts++ >= recording->fail_send_after) {
        errno = EPIPE;
        return -1;
    }
    auto limited = *message;
    std::vector<iovec> vectors(message->msg_iov, message->msg_iov + message->msg_iovlen);
    auto remaining = recording->send_limit;
    std::size_t offered = 0;
    for (auto& vector : vectors) {
        offered += vector.iov_len;
        vector.iov_len = std::min(vector.iov_len, remaining);
        remaining -= vector.iov_len;
    }
    limited.msg_iov = vectors.data();
    const auto count = __real_sendmsg(fd, &limited, flags);
    if (count >= 0) {
        recording->sends.push_back(static_cast<std::size_t>(count));
        recording->offered_at_send.push_back(offered);
        recording->syncs_at_send.push_back(recording->syncs);
        recording->metadata_at_send.push_back(recording->metadata_attempts);
    }
    return count;
}

namespace nbkv::server {
namespace {
class SessionIO : public testing::Test {
   protected:
    void SetUp() override {
        std::string pattern = (std::filesystem::temp_directory_path() / "nbkv-session-XXXXXX").string();
        ASSERT_NE(::mkdtemp(pattern.data()), nullptr);
        directory_ = pattern;
        options_.aof.file = directory_ / "append.aof";
        options_.snapshot.file = directory_ / "dump.rdb";
        if (!nbio::runtime::Daemon::is_initialized())
            nbio::runtime::Daemon::Initialize(std::make_unique<nbio::core::EpollMultiplexer>());
    }

    void TearDown() override {
        if (!directory_.empty()) {
            std::error_code error;
            std::filesystem::remove_all(directory_, error);
            EXPECT_FALSE(error) << error.message();
        }
    }

    static std::string Command(const std::vector<std::string>& words) { return resp::Encode(resp::Command(words)); }
    static void Load(Server& server) { nbio::async::Run(server.backup().Load()); }
    static nbio::async::Task<void> Execute(Server& server, std::string key) {
        const auto command = resp::Command({"SET", key, "value"});
        const auto result = co_await server.execute().ExecuteAsync(command);
        EXPECT_EQ(resp::Encode(result), "+OK\r\n");
    }
    static void TrackAof(const Server& server, Calls& calls) {
        struct stat file{};
        if (::stat(server.options().aof.file.c_str(), &file) != 0)
            throw std::system_error(errno, std::generic_category(), "test AOF identity");
        calls.track_aof = true;
        calls.device = file.st_dev;
        calls.inode = file.st_ino;
    }

    static nbio::async::Task<void> Serve(Server& server, nbio::net::TcpListenService& listener, Calls& calls) {
        auto accepted = co_await listener.Accept();
        if (!accepted) throw std::system_error(accepted.error(), "test accept");
        auto transport = std::move(accepted->first);
        calls.socket = static_cast<int>(transport->connector().native_handle());
        Session session(server, transport);
        if (calls.direct_send) {
            if (!co_await session.NextCommand()) throw std::runtime_error("test expected a command");
            const auto reply = co_await server.execute().ExecuteAsync(session.words());
            calls.send_result = co_await session.Send(reply);
        } else {
            co_await session.Run();
        }
    }

    static nbio::async::Task<void> Send(nbio::net::TcpSessionService& peer, std::string_view input, bool finish) {
        std::span<const char> request(input);
        while (!request.empty()) {
            const auto sent = co_await peer.Send(request);
            if (!sent) throw std::system_error(sent.error(), "test send");
            if (*sent == 0) throw std::runtime_error("test send made no progress");
            request = request.subspan(*sent);
        }
        if (finish) peer.connector().Shutdown(nbio::net::Socket::ShutdownHow::kWrite);
    }

    static nbio::async::Task<void> Receive(nbio::net::TcpSessionService& peer, std::string& reply) {
        std::array<char, 16384> bytes;
        while (true) {
            const auto received = co_await peer.Receive(bytes);
            if (!received) throw std::system_error(received.error(), "test receive");
            if (*received == 0) co_return;
            reply.append(bytes.data(), *received);
        }
    }

    static nbio::async::Task<void> Exchange(const nbio::net::Address& address, const std::string& input,
                                            std::string& reply, const Calls& calls) {
        nbio::net::TcpConnectService connector;
        auto peer = co_await connector.Connect(address);
        if (!peer) throw std::system_error(peer.error(), "test connect");
        co_await nbio::async::WhenAll<nbio::async::WhenAllPolicy::kAbortOnError>(
            Send(**peer, input, calls.finish_sending), Receive(**peer, reply));
    }

    static nbio::async::Task<void> Timeout() {
        co_await nbio::time::SystemTimeService{}.Sleep(std::chrono::seconds(5));
        throw std::runtime_error("session test timed out");
    }

    static nbio::async::Task<void> Drive(Server& server, nbio::net::TcpListenService& listener,
                                         const nbio::net::Address& address, const std::string& input, Calls& calls,
                                         std::string& reply) {
        co_await nbio::async::WhenAny(nbio::async::WhenAll<nbio::async::WhenAllPolicy::kAbortOnError>(
                                          Serve(server, listener, calls), Exchange(address, input, reply, calls)),
                                      Timeout(), server.backup().FlushLoop());
    }

    static std::string Run(Server& server, const std::string& input, Calls& calls) {
        if (!server.options().aof.file.empty()) {
            TrackAof(server, calls);
        }
        const auto bind = nbio::net::Address::FromIPv4("127.0.0.1", 0);
        if (!bind) throw std::system_error(bind.error(), "test address");
        nbio::net::TcpListenService listener(*bind);
        const auto address = listener.listener().GetLocalAddress();
        if (!address) throw std::system_error(address.error(), "test local address");
        std::string reply;
        Record record(calls);
        nbio::async::Run(Drive(server, listener, *address, input, calls, reply));
        server.backup().FlushMetadata();
        return reply;
    }

    std::filesystem::path directory_;
    ServerOptions options_;
};

TEST_F(SessionIO, FlusherBatchesCompletedWritesAndReusesMetadataInodes) {
    Server server(options_);
    Load(server);
    Calls calls;
    TrackAof(server, calls);
    Record record(calls);
    nbio::async::Run(Execute(server, "a"));
    nbio::async::Run(Execute(server, "b"));
    EXPECT_EQ(calls.writes, 2U);
    EXPECT_EQ(calls.syncs, 0U);
    EXPECT_EQ(calls.metadata_attempts, 0U);
    struct stat active{}, spare{}, swapped{};
    ASSERT_EQ(::stat(options_.aof.MetadataPath().c_str(), &active), 0);
    ASSERT_EQ(::stat(options_.aof.SpareMetadataPath().c_str(), &spare), 0);
    auto& scheduler = nbio::runtime::Daemon::scheduler();
    auto flusher = scheduler.Spawn(server.backup().FlushLoop());
    scheduler.Run();
    scheduler.Run();
    EXPECT_EQ(calls.syncs, 1U);
    EXPECT_EQ(calls.publication, (std::vector<std::string>{
        "aof-sync", "metadata-write", "metadata-sync", "exchange", "directory-sync"}));
    EXPECT_EQ(::stat(options_.aof.MetadataPath().c_str(), &swapped), 0);
    EXPECT_EQ(swapped.st_ino, spare.st_ino);
    calls.publication.clear();
    auto writer = scheduler.Spawn(Execute(server, "c"));
    for (int i = 0; i < 10 && !writer.is_dead(); ++i) scheduler.Run();
    EXPECT_TRUE(writer.is_dead());
    // The dirty notification wakes the parked flusher for the next batch.
    scheduler.Run();
    EXPECT_EQ(calls.syncs, 2U);
    EXPECT_EQ(::stat(options_.aof.MetadataPath().c_str(), &swapped), 0);
    EXPECT_EQ(swapped.st_ino, active.st_ino);
    server.backup().FlushMetadata();
    EXPECT_EQ(calls.syncs, 2U);
    flusher.Cancel();
    scheduler.Run();
    EXPECT_TRUE(scheduler.is_empty());
}

TEST_F(SessionIO, PublicationFailuresPreserveARecoverablePrefixAndLatchFailure) {
    for (int phase = 0; phase < 5; ++phase) {
        SCOPED_TRACE(phase);
        options_.aof.file = directory_ / ("failure-" + std::to_string(phase) + ".aof");
        {
            Server server(options_);
            Load(server);
            nbio::async::Run(Execute(server, "committed"));
            server.backup().FlushMetadata();
            Calls calls;
            TrackAof(server, calls);
            calls.fail_sync_after = phase == 0 ? 0 : std::numeric_limits<std::size_t>::max();
            calls.fail_metadata_write = phase == 1;
            calls.fail_metadata_sync = phase == 2;
            calls.fail_metadata_after = phase == 3 ? 0 : std::numeric_limits<std::size_t>::max();
            calls.fail_directory_sync = phase == 4;
            Record record(calls);
            nbio::async::Run(Execute(server, "pending"));
            EXPECT_EQ(calls.syncs, 0U);
            EXPECT_TRUE(server.store().Exists("pending"));
            EXPECT_THROW(server.backup().FlushMetadata(), std::system_error);
            const auto operations = calls.publication.size();
            EXPECT_THROW(server.backup().FlushMetadata(), std::system_error);
            EXPECT_EQ(calls.publication.size(), operations);
            EXPECT_THROW(nbio::async::Run(Execute(server, "rejected")), std::system_error);
        }
        Server recovered(options_);
        Load(recovered);
        EXPECT_TRUE(recovered.store().Exists("committed"));
        // A directory-sync failure follows the exchange: the live name already
        // refers to the new, valid prefix, though its crash persistence is uncertain.
        EXPECT_EQ(recovered.store().Exists("pending"), phase == 4);
        EXPECT_FALSE(recovered.store().Exists("rejected"));
    }
}

TEST_F(SessionIO, BufferedRepliesPreserveOrderingWithDeferredMetadata) {
    {
        Server server(options_);
        Load(server);
        Calls calls;
        const auto first = Command({"SET", "a", "1"});
        const auto input = first + Command({"GET", "a"}) + Command({"SET", "b", "2"}) + Command({"DEL", "a"}) +
                           Command({"GET", "a"}) + Command({"BOGUS"}) + Command({"SET", "c", "3"});
        const std::string error = "-ERR unknown command; supported commands are SET, GET and DEL\r\n";
        EXPECT_EQ(Run(server, input, calls), "+OK\r\n$1\r\n1\r\n+OK\r\n:1\r\n$-1\r\n" + error + "+OK\r\n");
        EXPECT_EQ(calls.writes, 4U);
        EXPECT_LE(calls.syncs, calls.writes);
        EXPECT_GT(calls.syncs, 0U);
        EXPECT_EQ(std::accumulate(calls.sends.begin(), calls.sends.end(), std::size_t{0}), 31 + error.size());
        ASSERT_FALSE(calls.syncs_at_send.empty());
        EXPECT_LE(calls.syncs_at_send.back(), calls.syncs);
        for (std::size_t i = 0; i < calls.sends.size(); ++i)
            EXPECT_GE(calls.metadata_at_send[i], calls.syncs_at_send[i]);
        ASSERT_EQ(calls.offsets.size(), 4U);
        EXPECT_EQ(calls.offsets[0], 0);
        EXPECT_EQ(calls.offsets[1], static_cast<off_t>(first.size()));
        EXPECT_NO_THROW(server.CheckHealth());
    }
    Server recovered(options_);
    Load(recovered);
    EXPECT_FALSE(recovered.store().Exists("a"));
    ASSERT_TRUE(recovered.store().Get("b").has_value());
    EXPECT_EQ(*recovered.store().Get("b"), "2");
    ASSERT_TRUE(recovered.store().Get("c").has_value());
    EXPECT_EQ(*recovered.store().Get("c"), "3");
}

TEST_F(SessionIO, ReadOnlyRepliesAreCoalescedWithoutSync) {
    Server server(options_);
    Load(server);
    server.store().Set("key", "value");
    Calls calls;
    EXPECT_EQ(Run(server, Command({"GET", "key"}) + Command({"GET", "key"}) + Command({"GET", "key"}), calls),
              "$5\r\nvalue\r\n$5\r\nvalue\r\n$5\r\nvalue\r\n");
    EXPECT_EQ(calls.sends, (std::vector<std::size_t>{33}));
    EXPECT_EQ(calls.writes, 0U);
    EXPECT_EQ(calls.syncs, 0U);
}

TEST_F(SessionIO, ExecutesCommandsWhileThePreviousBufferIsInFlight) {
    Server server(options_);
    Load(server);
    const std::string value(256 * 1024, 'x');
    server.store().Set("key", value);
    const auto reply = resp::Encode(resp::Object(resp::BulkString{value}));
    Calls calls;
    calls.send_limit = 4096;
    EXPECT_EQ(Run(server, Command({"GET", "key"}) + Command({"SET", "key", "new"}) + Command({"GET", "key"}), calls),
              reply + "+OK\r\n$3\r\nnew\r\n");
    std::size_t sent = 0;
    bool overlapped = false;
    for (std::size_t i = 0; i < calls.sends.size(); ++i) {
        if (sent < reply.size() && calls.syncs_at_send[i] == 1) overlapped = true;
        sent += calls.sends[i];
    }
    EXPECT_TRUE(overlapped);
    EXPECT_EQ(sent, reply.size() + 14);
    EXPECT_EQ(calls.syncs, 1U);
}

TEST_F(SessionIO, TwoFullBuffersApplyBackpressureBeforeAThirdBatch) {
    Server server(options_);
    Load(server);
    // Each encoded GET reply is 1024 bytes, so the first 64 exactly fill the buffer.
    const std::string value(1015, 'x');
    server.store().Set("key", value);
    const auto reply = resp::Encode(resp::Object(resp::BulkString{value}));
    ASSERT_EQ(reply.size(), 1024U);
    std::string input, expected;
    for (int i = 0; i < 128; ++i) {
        input += Command({"GET", "key"});
        expected += reply;
    }
    input += Command({"SET", "after", "value"});
    Calls calls;
    calls.send_limit = 4096;
    EXPECT_EQ(Run(server, input, calls), expected + "+OK\r\n");
    ASSERT_FALSE(calls.offered_at_send.empty());
    EXPECT_EQ(calls.offered_at_send.front(), 65536U);
    std::size_t sent = 0;
    bool overlapped = false;
    for (std::size_t i = 0; i < calls.sends.size(); ++i) {
        if (sent < 65536U) EXPECT_EQ(calls.syncs_at_send[i], 0U);
        if (sent == 65536U) EXPECT_EQ(calls.offered_at_send[i], 65536U);
        if (sent >= 65536U && sent < 131072U && calls.syncs_at_send[i] == 1) overlapped = true;
        sent += calls.sends[i];
    }
    EXPECT_TRUE(overlapped);
    EXPECT_EQ(sent, 131077U);
    EXPECT_EQ(calls.syncs, 1U);
}

TEST_F(SessionIO, SoftLimitIncludesTheWholeReplyThatCrossesIt) {
    Server server(options_);
    Load(server);
    server.store().Set("key", std::string(39990, 'x'));
    const auto reply = resp::Encode(resp::Object(resp::BulkString{std::string(*server.store().Get("key"))}));
    ASSERT_EQ(reply.size(), 40000U);
    Calls calls;
    EXPECT_EQ(
        Run(server, Command({"GET", "key"}) + Command({"GET", "key"}) + Command({"SET", "after", "value"}), calls),
        reply + reply + "+OK\r\n");
    ASSERT_FALSE(calls.offered_at_send.empty());
    EXPECT_EQ(calls.offered_at_send.front(), 80000U);
    std::size_t sent = 0;
    for (std::size_t i = 0; i < calls.sends.size(); ++i) {
        sent += calls.sends[i];
    }
    EXPECT_EQ(sent, 80005U);
    EXPECT_EQ(calls.syncs, 1U);
}

TEST_F(SessionIO, BufferGrowthPreservesEarlierRepliesAndLargeBinaryValues) {
    Server server(options_);
    Load(server);
    const std::string value(1024 * 1024 + 17, '\0');
    server.store().Set("small", "ok");
    server.store().Set("large", value);
    const auto expected = resp::Encode(resp::Object(resp::BulkString{std::string("ok")})) +
                          resp::Encode(resp::Object(resp::BulkString{value})) + "$-1\r\n";
    Calls calls;
    calls.send_limit = 4096;
    EXPECT_EQ(Run(server, Command({"GET", "small"}) + Command({"GET", "large"}) + Command({"GET", "missing"}), calls),
              expected);
    EXPECT_EQ(calls.writes, 0U);
    EXPECT_EQ(calls.syncs, 0U);
}

TEST_F(SessionIO, ShortSendsDoNotRepeatCommandsOrSync) {
    Server server(options_);
    Load(server);
    Calls calls;
    calls.send_limit = 3;
    EXPECT_EQ(Run(server, Command({"SET", "a", "1"}) + Command({"DEL", "a"}), calls), "+OK\r\n:1\r\n");
    EXPECT_EQ(std::accumulate(calls.sends.begin(), calls.sends.end(), std::size_t{0}), 9U);
    for (const auto sent : calls.sends) EXPECT_LE(sent, 3U);
    ASSERT_FALSE(calls.syncs_at_send.empty());
    EXPECT_GE(calls.syncs_at_send.front(), 1U);
    EXPECT_EQ(calls.syncs_at_send.back(), 2U);
    EXPECT_EQ(calls.writes, 2U);
    EXPECT_EQ(calls.syncs, 2U);
}

TEST_F(SessionIO, SendReturnsSuccessOrFailureWithoutThrowing) {
    Server server(options_);
    Load(server);
    Calls success;
    success.direct_send = true;
    EXPECT_EQ(Run(server, Command({"GET", "missing"}), success), "$-1\r\n");
    ASSERT_TRUE(success.send_result.has_value());
    EXPECT_TRUE(*success.send_result);

    Calls failure;
    failure.direct_send = true;
    failure.fail_send_after = 0;
    EXPECT_EQ(Run(server, Command({"GET", "missing"}), failure), "");
    ASSERT_TRUE(failure.send_result.has_value());
    EXPECT_FALSE(*failure.send_result);
    EXPECT_EQ(failure.send_attempts, 1U);
    EXPECT_NO_THROW(server.CheckHealth());
}

TEST_F(SessionIO, FailedFlushStopsBeforeExecutingMoreCommands) {
    Server server(options_);
    Load(server);
    server.store().Set("key", std::string(65536, 'x'));
    const auto reply = resp::Encode(resp::Object(resp::BulkString{std::string(*server.store().Get("key"))}));
    Calls calls;
    calls.send_limit = 3;
    calls.fail_send_after = 1;
    EXPECT_EQ(
        Run(server, Command({"GET", "key"}) + Command({"GET", "key"}) + Command({"SET", "after", "value"}), calls),
        reply.substr(0, 3));
    EXPECT_EQ(calls.send_attempts, 2U);
    EXPECT_FALSE(server.store().Exists("after"));
    EXPECT_EQ(calls.writes, 0U);
    EXPECT_NO_THROW(server.CheckHealth());
}

TEST_F(SessionIO, ZeroProgressSendStopsWithoutRetrying) {
    Server server(options_);
    Load(server);
    Calls calls;
    calls.send_limit = 0;
    EXPECT_EQ(Run(server, Command({"GET", "missing"}), calls), "");
    EXPECT_EQ(calls.send_attempts, 1U);
    EXPECT_NO_THROW(server.CheckHealth());
}

TEST_F(SessionIO, FailedFlushWakesReceiverWaitingForIncompleteInput) {
    const auto first = Command({"GET", "missing-key-that-is-long"});
    options_.max_request_bytes = first.size();
    Server server(options_);
    Load(server);
    Calls calls;
    calls.fail_send_after = 0;
    calls.finish_sending = false;
    try {
        EXPECT_EQ(Run(server, first + "*3\r\n$3\r\nSET\r\n", calls), "");
    } catch (const std::system_error& error) {
        // Closing with the next request still unread can reset the peer's TCP connection.
        EXPECT_EQ(error.code(), std::errc::connection_reset);
    }
    EXPECT_EQ(calls.send_attempts, 1U);
    EXPECT_FALSE(server.store().Exists("after"));
    EXPECT_EQ(calls.writes, 0U);
    EXPECT_NO_THROW(server.CheckHealth());
}

TEST_F(SessionIO, PartialFileWritesCompleteBeforeSyncAndReply) {
    Server server(options_);
    Load(server);
    Calls calls;
    calls.write_limit = 3;
    const auto input = Command({"SET", "a", "1"});
    EXPECT_EQ(Run(server, input, calls), "+OK\r\n");
    EXPECT_GT(calls.writes, 1U);
    EXPECT_EQ(calls.syncs, 1U);
    EXPECT_EQ(calls.syncs_at_send, (std::vector<std::size_t>{1}));
    EXPECT_EQ(std::filesystem::file_size(options_.aof.file), input.size());
}

TEST_F(SessionIO, ProtocolErrorFlushesTheCommittedPrefix) {
    Server server(options_);
    Load(server);
    Calls calls;
    const std::string expected = "+OK\r\n-ERR invalid RESP command\r\n";
    EXPECT_EQ(Run(server, Command({"SET", "a", "1"}) + "?bad\r\n" + Command({"SET", "b", "2"}), calls),
              expected);
    EXPECT_EQ(calls.syncs, 1U);
    EXPECT_EQ(std::accumulate(calls.sends.begin(), calls.sends.end(), std::size_t{0}), expected.size());
    EXPECT_TRUE(server.store().Exists("a"));
    EXPECT_FALSE(server.store().Exists("b"));
    EXPECT_NO_THROW(server.CheckHealth());
}

TEST_F(SessionIO, DeferredSyncFailureStopsTheServerAfterWriteCompletion) {
    Server server(options_);
    Load(server);
    Calls calls;
    calls.fail_sync_after = 1;
    EXPECT_THROW(Run(server, Command({"SET", "a", "1"}) + Command({"SET", "b", "2"}) +
                                 Command({"SET", "c", "3"}), calls), std::system_error);
    EXPECT_GE(calls.writes, 2U);
    EXPECT_EQ(calls.syncs, 2U);
    EXPECT_TRUE(server.store().Exists("a"));
    EXPECT_TRUE(server.store().Exists("b"));
    EXPECT_THROW(server.CheckHealth(), std::system_error);
    EXPECT_THROW(server.execute().Execute(resp::Command({"GET", "a"})), std::system_error);
    EXPECT_THROW(server.backup().Save(), std::system_error);
}

TEST_F(SessionIO, WriteFailureStopsBeforeMutation) {
    Server server(options_);
    Load(server);
    Calls calls;
    calls.fail_write = true;
    EXPECT_THROW(Run(server, Command({"SET", "a", "1"}) + Command({"SET", "b", "2"}), calls),
                 std::system_error);
    EXPECT_EQ(std::accumulate(calls.sends.begin(), calls.sends.end(), std::size_t{0}),
              std::string_view("-ERR server storage failure\r\n").size());
    EXPECT_EQ(calls.writes, 1U);
    EXPECT_EQ(calls.syncs, 0U);
    EXPECT_EQ(server.store().size(), 0U);
    EXPECT_THROW(server.CheckHealth(), std::system_error);
}

TEST_F(SessionIO, MetadataFailureKeepsThePreviousCommittedPrefix) {
    const auto first = Command({"SET", "a", "1"});
    const auto second = Command({"SET", "b", "2"});
    {
        Server server(options_);
        Load(server);
        Calls calls;
        calls.fail_metadata_after = 1;
        EXPECT_THROW(Run(server, first + second, calls), std::system_error);
        EXPECT_EQ(calls.writes, 2U);
        EXPECT_EQ(calls.syncs, 2U);
        EXPECT_EQ(calls.metadata_attempts, 2U);
        EXPECT_TRUE(server.store().Exists("a"));
        EXPECT_TRUE(server.store().Exists("b"));
        EXPECT_EQ(std::filesystem::file_size(options_.aof.file), first.size() + second.size());
        EXPECT_THROW(server.CheckHealth(), std::system_error);
    }
    Server recovered(options_);
    Load(recovered);
    EXPECT_TRUE(recovered.store().Exists("a"));
    EXPECT_FALSE(recovered.store().Exists("b"));
    EXPECT_EQ(std::filesystem::file_size(options_.aof.file), first.size());
}

TEST_F(SessionIO, ChecksumDisabledAndMemoryOnlyCommands) {
    options_.aof.checksum = false;
    const auto input = Command({"SET", "a", "1"}) + Command({"SET", "b", "2"});
    {
        Server server(options_);
        Load(server);
        Calls calls;
        EXPECT_EQ(Run(server, input, calls), "+OK\r\n+OK\r\n");
        EXPECT_EQ(calls.syncs, 2U);
        EXPECT_EQ(std::accumulate(calls.sends.begin(), calls.sends.end(), std::size_t{0}), 10U);
        EXPECT_EQ(std::filesystem::file_size(options_.aof.file), input.size());
    }
    {
        Server recovered(options_);
        Load(recovered);
        EXPECT_EQ(recovered.store().size(), 2U);
    }
    options_.aof.file.clear();
    Server memory(options_);
    Calls calls;
    EXPECT_EQ(Run(memory, input, calls), "+OK\r\n+OK\r\n");
    EXPECT_EQ(calls.sends, (std::vector<std::size_t>{10}));
    EXPECT_EQ(calls.writes, 0U);
    EXPECT_EQ(calls.syncs, 0U);
}
}  // namespace
}  // namespace nbkv::server
