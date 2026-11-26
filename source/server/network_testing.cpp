#include <arpa/inet.h>
#include <gtest/gtest.h>
#include <poll.h>
#include <signal.h>
#include <sys/socket.h>
#include <sys/wait.h>
#include <unistd.h>

#include <algorithm>
#include <array>
#include <chrono>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <resp/resp.hpp>
#include <stdexcept>
#include <string>
#include <string_view>
#include <thread>
#include <utility>
#include <vector>

namespace nbkv::server {
namespace {
class Connection {
   public:
    explicit Connection(std::uint16_t port) {
        fd_ = ::socket(AF_INET, SOCK_STREAM, 0);
        if (fd_ < 0) throw std::runtime_error("test socket failed");
        timeval timeout{3, 0};
        ::setsockopt(fd_, SOL_SOCKET, SO_RCVTIMEO, &timeout, sizeof(timeout));
        ::setsockopt(fd_, SOL_SOCKET, SO_SNDTIMEO, &timeout, sizeof(timeout));
        sockaddr_in address{};
        address.sin_family = AF_INET;
        address.sin_port = htons(port);
        address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
        if (::connect(fd_, reinterpret_cast<sockaddr*>(&address), sizeof(address)) != 0) {
            ::close(fd_);
            throw std::runtime_error("test connect failed");
        }
    }
    ~Connection() { ::close(fd_); }
    void Send(std::string_view bytes) {
        while (!bytes.empty()) {
            const auto count = ::send(fd_, bytes.data(), bytes.size(), MSG_NOSIGNAL);
            if (count <= 0) throw std::runtime_error("test send failed");
            bytes.remove_prefix(count);
        }
    }
    std::string Read(std::size_t size) {
        std::string bytes(size, '\0');
        std::size_t offset = 0;
        while (offset < size) {
            const auto count = ::recv(fd_, bytes.data() + offset, size - offset, 0);
            if (count <= 0) throw std::runtime_error("test receive failed or closed early");
            offset += count;
        }
        return bytes;
    }
    void Expect(std::string_view reply) { EXPECT_EQ(Read(reply.size()), reply); }
    void FinishSending() { ASSERT_EQ(::shutdown(fd_, SHUT_WR), 0); }
    bool Closed() {
        char byte;
        const auto count = ::recv(fd_, &byte, 1, 0);
        // A peer that closes while unread bytes are still queued shows up as a
        // reset rather than a clean end of stream.
        return count == 0 || (count < 0 && errno == ECONNRESET);
    }

   private:
    int fd_ = -1;
};

class Network : public testing::Test {
   protected:
    void SetUp() override {
        std::string pattern = (std::filesystem::temp_directory_path() / "nbkv-network-XXXXXX").string();
        ASSERT_NE(::mkdtemp(pattern.data()), nullptr);
        directory_ = pattern;
    }
    void TearDown() override {
        Stop();
        if (!directory_.empty()) {
            std::error_code error;
            std::filesystem::remove_all(directory_, error);
            EXPECT_FALSE(error) << error.message();
        }
    }
    static std::string Quote(std::string_view value) {
        std::string result = "\"";
        for (char ch : value) {
            if (ch == '\\' || ch == '"') result += '\\';
            result += ch;
        }
        return result + '"';
    }

    void WriteConfig(const std::vector<std::string>& extra) {
        std::ofstream file(directory_ / "server.conf", std::ios::binary | std::ios::trunc);
        file << "CONFIG SET PORT 0\n"
             << "CONFIG SET APPENDONLY YES\n"
             << "CONFIG SET APPENDFILENAME " << Quote((directory_ / "append.aof").string()) << "\n"
             << "CONFIG SET DBFILENAME " << Quote((directory_ / "dump.rdb").string()) << "\n";
        for (const auto& line : extra) file << line << '\n';
        file.close();
        ASSERT_TRUE(file);
    }

    void Start(const std::vector<std::string>& extra = {}, const std::string& flag = "--config") {
        ASSERT_NO_FATAL_FAILURE(WriteConfig(extra));
        std::vector<std::string> arguments{NBKV_SERVER_PATH, flag, (directory_ / "server.conf").string()};
        std::vector<char*> argv;
        for (auto& arg : arguments) argv.push_back(arg.data());
        argv.push_back(nullptr);
        int pipe[2];
        ASSERT_EQ(::pipe(pipe), 0);
        pid_ = ::fork();
        ASSERT_GE(pid_, 0);
        if (pid_ == 0) {
            ::dup2(pipe[1], STDOUT_FILENO);
            ::dup2(pipe[1], STDERR_FILENO);
            ::close(pipe[0]);
            ::close(pipe[1]);
            ::execv(argv[0], argv.data());
            ::_exit(127);
        }
        ::close(pipe[1]);
        output_ = pipe[0];
        logs_.clear();
        std::string line;
        const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
        while (std::chrono::steady_clock::now() < deadline) {
            pollfd descriptor{output_, POLLIN, 0};
            if (::poll(&descriptor, 1, 100) <= 0) continue;
            char byte;
            if (::read(output_, &byte, 1) != 1) break;
            line += byte;
            if (byte == '\n') {
                const std::string marker = "nbkv listening on 127.0.0.1:";
                if (const auto offset = line.find(marker); offset != std::string::npos) {
                    port_ = static_cast<std::uint16_t>(std::stoi(line.substr(offset + marker.size())));
                    return;
                }
                logs_ += line;
                line.clear();
            }
        }
        FAIL() << "server failed to become ready: " << logs_ << line;
    }
    void Stop() {
        if (pid_ > 0) {
            ::kill(pid_, SIGTERM);
            int status = 0;
            bool reaped = false;
            for (int i = 0; i < 100; ++i) {
                if (::waitpid(pid_, &status, WNOHANG) == pid_) {
                    reaped = true;
                    break;
                }
                std::this_thread::sleep_for(std::chrono::milliseconds(20));
            }
            if (!reaped) {
                ::kill(pid_, SIGKILL);
                ::waitpid(pid_, &status, 0);
                ADD_FAILURE() << "server did not shut down";
            } else {
                EXPECT_TRUE(WIFEXITED(status)) << status;
                if (WIFEXITED(status)) EXPECT_EQ(WEXITSTATUS(status), 0);
            }
            pid_ = -1;
        }
        if (output_ >= 0) ::close(std::exchange(output_, -1));
    }

    std::pair<int, std::string> RunToExit(std::vector<std::string> arguments) {
        arguments.insert(arguments.begin(), NBKV_SERVER_PATH);
        std::vector<char*> argv;
        for (auto& arg : arguments) argv.push_back(arg.data());
        argv.push_back(nullptr);
        int pipe[2];
        if (::pipe(pipe) != 0) throw std::runtime_error("test pipe failed");
        const pid_t child = ::fork();
        if (child < 0) {
            ::close(pipe[0]);
            ::close(pipe[1]);
            throw std::runtime_error("test fork failed");
        }
        if (child == 0) {
            ::dup2(pipe[1], STDOUT_FILENO);
            ::dup2(pipe[1], STDERR_FILENO);
            ::close(pipe[0]);
            ::close(pipe[1]);
            ::execv(argv[0], argv.data());
            ::_exit(127);
        }
        ::close(pipe[1]);
        int status = 0;
        bool reaped = false;
        for (int i = 0; i < 250; ++i) {
            if (::waitpid(child, &status, WNOHANG) == child) {
                reaped = true;
                break;
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(20));
        }
        if (!reaped) {
            ::kill(child, SIGKILL);
            ::waitpid(child, &status, 0);
            ::close(pipe[0]);
            throw std::runtime_error("server did not exit");
        }
        std::string output;
        std::array<char, 4096> bytes;
        ssize_t count;
        while ((count = ::read(pipe[0], bytes.data(), bytes.size())) > 0) output.append(bytes.data(), count);
        ::close(pipe[0]);
        return {status, output};
    }

    static std::string Command(const std::vector<std::string>& words) { return resp::Encode(resp::Command(words)); }
    std::filesystem::path directory_;
    pid_t pid_ = -1;
    int output_ = -1;
    std::uint16_t port_ = 0;
    std::string logs_;
};

TEST_F(Network, FragmentedPipelinedAndConcurrentSessions) {
    ASSERT_NO_FATAL_FAILURE(Start());
    Connection first(port_), second(port_);
    const std::string key("k\0y", 3), value("v\0l\r\n", 5);
    const auto set = Command({"sEt", key, value});
    for (const char byte : set) first.Send(std::string_view(&byte, 1));
    first.Expect("+OK\r\n");
    second.Send(Command({"gEt", key}) + Command({"dEl", key, key}) + Command({"GET", key}));
    second.Expect("$5\r\n" + value + "\r\n:1\r\n$-1\r\n");
    first.Send(Command({"PING"}) + Command({"SET", "a", "b"}));
    first.Expect("-ERR unknown command; supported commands are SET, GET and DEL\r\n+OK\r\n");
    first.FinishSending();
    EXPECT_TRUE(first.Closed());
}

TEST_F(Network, LargePayloadAndPendingSessionsAtShutdown) {
    ASSERT_NO_FATAL_FAILURE(Start());
    Connection connection(port_);
    // The largest value a command can carry: the receive buffer is 16 KiB minus
    // the bytes the command itself spends on "SET", the key and the length lines.
    const std::string value(8192, 'x');
    connection.Send(Command({"SET", "large", value}));
    connection.Expect("+OK\r\n");
    connection.Send(Command({"GET", "large"}));
    connection.Expect("$8192\r\n" + value + "\r\n");
    connection.Send("*2\r\n$3\r\nGET\r\n");
    Stop();
    EXPECT_TRUE(connection.Closed());
}

TEST_F(Network, CommandLargerThanTheReceiveBufferClosesOnlyOffendingSession) {
    ASSERT_NO_FATAL_FAILURE(Start());
    {
        Connection connection(port_);
        connection.Send(Command({"SET", "large", std::string(20 * 1024, 'x')}));
        connection.Expect("-ERR request exceeds byte limit\r\n");
        EXPECT_TRUE(connection.Closed());
    }
    Connection valid(port_);
    valid.Send(Command({"GET", "missing"}));
    valid.Expect("$-1\r\n");
}

TEST_F(Network, PipelineRepliesBeforeIncompleteTailAndResumesDecoding) {
    ASSERT_NO_FATAL_FAILURE(Start());
    Connection connection(port_);
    const auto tail = Command({"SET", "tail", "value"});
    const auto split = tail.size() - 4;
    connection.Send(Command({"SET", "first", "1"}) + Command({"GET", "first"}) + tail.substr(0, split));
    connection.Expect("+OK\r\n$1\r\n1\r\n");
    connection.Send(tail.substr(split) + Command({"GET", "tail"}) + Command({"DEL", "first"}));
    connection.Expect("+OK\r\n$5\r\nvalue\r\n:1\r\n");
    connection.FinishSending();
    EXPECT_TRUE(connection.Closed());
}

TEST_F(Network, PipelinesMoreCommandsThanFitInOneReceiveBuffer) {
    ASSERT_NO_FATAL_FAILURE(Start());
    Connection connection(port_);
    connection.Send(Command({"SET", "key", "value"}));
    connection.Expect("+OK\r\n");
    const auto get = Command({"GET", "key"});
    std::string input;
    std::string expected;
    for (int i = 0; i < 2000; ++i) {
        input += get;
        expected += "$5\r\nvalue\r\n";
    }
    ASSERT_GT(input.size(), 16U * 1024U);
    connection.Send(input);
    connection.Expect(expected);
    connection.FinishSending();
    EXPECT_TRUE(connection.Closed());
}

TEST_F(Network, PipelineCommitsPrefixBeforeTruncatedTailAtEof) {
    ASSERT_NO_FATAL_FAILURE(Start());
    Connection connection(port_);
    connection.Send(Command({"SET", "first", "1"}) + "*2\r\n$3\r\nGET\r\n$5\r\nfi");
    connection.FinishSending();
    connection.Expect("+OK\r\n-ERR truncated RESP command\r\n");
    EXPECT_TRUE(connection.Closed());
    Connection other(port_);
    other.Send(Command({"GET", "first"}));
    other.Expect("$1\r\n1\r\n");
}

TEST_F(Network, ProtocolErrorsAndRequestLimitCloseOnlyOffendingSession) {
    ASSERT_NO_FATAL_FAILURE(Start({"CONFIG SET MAX_REQUEST_BYTES 64"}));
    {
        Connection connection(port_);
        connection.Send("?bad\r\n");
        connection.Expect("-ERR invalid RESP command\r\n");
        EXPECT_TRUE(connection.Closed());
    }
    {
        Connection connection(port_);
        connection.Send("*2\r\n$3\r\nGET\r\n$1000\r\n" + std::string(57, 'x'));
        connection.Expect("-ERR request exceeds byte limit\r\n");
        EXPECT_TRUE(connection.Closed());
    }
    {
        Connection connection(port_);
        connection.Send("*1\r\n$3\r\nGE");
        connection.FinishSending();
        connection.Expect("-ERR truncated RESP command\r\n");
        EXPECT_TRUE(connection.Closed());
    }
    Connection valid(port_);
    valid.Send(Command({"GET", "missing"}));
    valid.Expect("$-1\r\n");
}

TEST_F(Network, RestartRestoresAofAndRdb) {
    ASSERT_NO_FATAL_FAILURE(Start({"CONFIG SET MAX_ENTRIES 2", "CONFIG SET MAXMEMORY-POLICY allkeys-lru"}));
    {
        Connection connection(port_);
        connection.Send(Command({"SET", "a", "1"}) + Command({"SET", "b", "2"}) + Command({"GET", "a"}) +
                        Command({"SET", "c", "3"}));
        connection.Expect("+OK\r\n+OK\r\n$1\r\n1\r\n+OK\r\n");
    }
    Stop();
    ASSERT_TRUE(std::filesystem::exists(directory_ / "dump.rdb"));
#ifdef NBKV_REDIS_CHECK_RDB
    const auto snapshot = (directory_ / "dump.rdb").string();
    const pid_t checker = ::fork();
    ASSERT_GE(checker, 0);
    if (checker == 0) {
        ::execl(NBKV_REDIS_CHECK_RDB, NBKV_REDIS_CHECK_RDB, snapshot.c_str(), nullptr);
        ::_exit(127);
    }
    int status = 0;
    ASSERT_EQ(::waitpid(checker, &status, 0), checker);
    ASSERT_TRUE(WIFEXITED(status));
    ASSERT_EQ(WEXITSTATUS(status), 0);
#endif
    ASSERT_NO_FATAL_FAILURE(Start());
    {
        Connection connection(port_);
        connection.Send(Command({"GET", "a"}) + Command({"GET", "b"}) + Command({"GET", "c"}));
        connection.Expect("$1\r\n1\r\n$-1\r\n$1\r\n3\r\n");
    }

    Stop();
    ASSERT_TRUE(std::filesystem::remove(directory_ / "append.aof"));
    ASSERT_TRUE(std::filesystem::remove(directory_ / "append.metadata.aof"));
    ASSERT_NO_FATAL_FAILURE(Start());
    Connection connection(port_);
    connection.Send(Command({"GET", "a"}) + Command({"GET", "b"}) + Command({"GET", "c"}));
    connection.Expect("$1\r\n1\r\n$-1\r\n$1\r\n3\r\n");
}

TEST_F(Network, DisabledLruIgnoresEntryLimitAcrossRestart) {
    const std::vector<std::string> settings{"CONFIG SET MAX_ENTRIES 1"};
    ASSERT_NO_FATAL_FAILURE(Start(settings));
    {
        Connection connection(port_);
        connection.Send(Command({"SET", "a", "1"}) + Command({"SET", "b", "2"}));
        connection.Expect("+OK\r\n+OK\r\n");
    }
    Stop();
    ASSERT_NO_FATAL_FAILURE(Start(settings));
    Connection connection(port_);
    connection.Send(Command({"GET", "a"}) + Command({"GET", "b"}));
    connection.Expect("$1\r\n1\r\n$1\r\n2\r\n");
}

TEST_F(Network, AutomaticSnapshotWithoutShutdown) {
    ASSERT_NO_FATAL_FAILURE(Start({"CONFIG SET SAVE 1 1"}));
    Connection connection(port_);
    connection.Send(Command({"SET", "key", "value"}));
    connection.Expect("+OK\r\n");
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(4);
    while (!std::filesystem::exists(directory_ / "dump.rdb") && std::chrono::steady_clock::now() < deadline)
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
    EXPECT_TRUE(std::filesystem::exists(directory_ / "dump.rdb"));
}

TEST_F(Network, ChecksumCanBeDisabledInConfig) {
    ASSERT_NO_FATAL_FAILURE(Start({"CONFIG SET AOF_CHECKSUM NO", "CONFIG SET DBFILENAME \"\""}));
    {
        Connection connection(port_);
        connection.Send(Command({"SET", "key", "value"}));
        connection.Expect("+OK\r\n");
    }
    Stop();
    EXPECT_FALSE(std::filesystem::exists(directory_ / "dump.rdb"));
    EXPECT_EQ(std::filesystem::file_size(directory_ / "append.aof"), Command({"SET", "key", "value"}).size());
    ASSERT_NO_FATAL_FAILURE(Start({"CONFIG SET AOF_CHECKSUM NO", "CONFIG SET DBFILENAME \"\""}));
    Connection connection(port_);
    connection.Send(Command({"GET", "key"}));
    connection.Expect("$5\r\nvalue\r\n");
}

TEST_F(Network, StartupCommandsRunAfterRecoveryAndAreLogged) {
    ASSERT_NO_FATAL_FAILURE(Start());
    {
        Connection connection(port_);
        connection.Send(Command({"SET", "keep", "old"}) + Command({"SET", "remove", "old"}));
        connection.Expect("+OK\r\n+OK\r\n");
    }
    Stop();

    ASSERT_NO_FATAL_FAILURE(Start({"sEt greeting \"hello world\"", "gEt keep", "dEl remove"}));
    {
        Connection connection(port_);
        connection.Send(Command({"GET", "keep"}) + Command({"GET", "greeting"}) + Command({"GET", "remove"}));
        connection.Expect("$3\r\nold\r\n$11\r\nhello world\r\n$-1\r\n");
    }
    Stop();

    ASSERT_NO_FATAL_FAILURE(Start());
    Connection connection(port_);
    connection.Send(Command({"GET", "keep"}) + Command({"GET", "greeting"}) + Command({"GET", "remove"}));
    connection.Expect("$3\r\nold\r\n$11\r\nhello world\r\n$-1\r\n");
}

TEST_F(Network, AllSettingsApplyBeforeStartupCommands) {
    ASSERT_NO_FATAL_FAILURE(
        Start({"SET first 1", "SET second 2", "CONFIG SET MAX_ENTRIES 1", "CONFIG SET MAXMEMORY-POLICY allkeys-lru"}, "-c"));
    Connection connection(port_);
    connection.Send(Command({"GET", "first"}) + Command({"GET", "second"}));
    connection.Expect("$-1\r\n$1\r\n2\r\n");
}

TEST_F(Network, InvalidConfigFailsBeforeExecutingOrCreatingAof) {
    const auto path = directory_ / "bad.conf";
    std::ofstream file(path);
    file << "CONFIG SET PORT 0\n"
         << "CONFIG SET APPENDONLY YES\n"
         << "CONFIG SET APPENDFILENAME " << Quote((directory_ / "append.aof").string()) << "\n"
         << "SET must-not-run value\n"
         << "SET missing-value\n";
    file.close();
    ASSERT_TRUE(file);
    const auto [status, output] = RunToExit({"--config", path.string()});
    ASSERT_TRUE(WIFEXITED(status));
    EXPECT_NE(WEXITSTATUS(status), 0);
    EXPECT_NE(output.find(path.string() + ":5:"), std::string::npos);
    EXPECT_FALSE(std::filesystem::exists(directory_ / "append.aof"));
}

TEST_F(Network, OnlyConfigPathIsAcceptedOnCommandLine) {
    ASSERT_NO_FATAL_FAILURE(WriteConfig({}));
    for (const auto& arguments :
         std::vector<std::vector<std::string>>{{},
                                               {"--config", (directory_ / "missing.conf").string()},
                                               {"--config", (directory_ / "server.conf").string(), "--port", "1234"}}) {
        SCOPED_TRACE(arguments.size());
        const auto [status, output] = RunToExit(arguments);
        ASSERT_TRUE(WIFEXITED(status));
        EXPECT_NE(WEXITSTATUS(status), 0);
        EXPECT_FALSE(output.empty());
        EXPECT_FALSE(std::filesystem::exists(directory_ / "append.aof"));
    }
}
}  // namespace
}  // namespace nbkv::server
