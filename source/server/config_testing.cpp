#include <gtest/gtest.h>

#include <chrono>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <server/config.hpp>
#include <server/server.hpp>
#include <string>
#include <string_view>
#include <variant>
#include <vector>

namespace nbkv::config {
namespace {
TEST(ConfigSample, ShippedConfigurationIsValid) {
    auto file = Load(NBKV_SAMPLE_CONFIG);
    server::ServerOptions options;
    auto multiplexer = Multiplexer::kEpoll;
    Configure(file, options, multiplexer);
    EXPECT_TRUE(file.commands.empty());
    EXPECT_EQ(options.port, 6666);
    EXPECT_TRUE(options.aof.file.empty());
    EXPECT_EQ(options.maxmemory_policy, server::MaxmemoryPolicy::kNoEviction);
    EXPECT_EQ(options.snapshot.file, "dump.rdb");
}

class ConfigTest : public testing::Test {
   protected:
    void SetUp() override {
        std::string pattern = (std::filesystem::temp_directory_path() / "nbkv-config-XXXXXX").string();
        ASSERT_NE(::mkdtemp(pattern.data()), nullptr);
        directory_ = pattern;
        path_ = directory_ / "server.conf";
    }

    void TearDown() override {
        if (!directory_.empty()) {
            std::error_code error;
            std::filesystem::remove_all(directory_, error);
            EXPECT_FALSE(error) << error.message();
        }
    }

    void Write(std::string_view text) {
        std::ofstream file(path_, std::ios::binary | std::ios::trunc);
        file.write(text.data(), static_cast<std::streamsize>(text.size()));
        ASSERT_TRUE(file);
    }

    static std::vector<std::string> Words(const Command& command) {
        std::vector<std::string> words;
        for (const auto& value : std::get<resp::Array>(command.object.value).values)
            words.push_back(*std::get<resp::BulkString>(value.value).value);
        return words;
    }

    std::filesystem::path directory_;
    std::filesystem::path path_;
};

TEST_F(ConfigTest, LoadsCommandsAsRespWithLocationsAndQuoting) {
    Write(
        "  # comment\r\n"
        "\r\n"
        "SET key \"hello \\\"Redis\\\"\"\n"
        "SET empty \"\"\n"
        "SET path C:\\logs\\today\n"
        "SET mixed pre\" two\"post\n"
        "GET key #not-a-comment\n");
    const auto file = Load(path_);
    EXPECT_EQ(file.path, path_);
    ASSERT_EQ(file.commands.size(), 5U);
    EXPECT_EQ(file.commands[0].line, 3U);
    EXPECT_EQ(Words(file.commands[0]), (std::vector<std::string>{"SET", "key", "hello \"Redis\""}));
    EXPECT_EQ(Words(file.commands[1]), (std::vector<std::string>{"SET", "empty", ""}));
    EXPECT_EQ(Words(file.commands[2]), (std::vector<std::string>{"SET", "path", "C:\\logs\\today"}));
    EXPECT_EQ(Words(file.commands[3]), (std::vector<std::string>{"SET", "mixed", "pre twopost"}));
    EXPECT_EQ(Words(file.commands[4]), (std::vector<std::string>{"GET", "key", "#not-a-comment"}));
}

TEST_F(ConfigTest, EmptyFileUsesExistingServerDefaults) {
    Write("# defaults\n");
    auto file = Load(path_);
    server::ServerOptions options;
    auto multiplexer = Multiplexer::kEpoll;
    Configure(file, options, multiplexer);
    EXPECT_TRUE(file.commands.empty());
    EXPECT_EQ(options.bind, "127.0.0.1");
    EXPECT_EQ(options.port, 6666);
    EXPECT_EQ(options.max_entries, 0U);
    EXPECT_EQ(options.maxmemory_policy, server::MaxmemoryPolicy::kNoEviction);
    EXPECT_EQ(options.max_request_bytes, 64U * 1024U * 1024U);
    EXPECT_TRUE(options.aof.file.empty());
    EXPECT_TRUE(options.aof.checksum);
    EXPECT_EQ(options.snapshot.file, "dump.rdb");
    EXPECT_EQ(options.snapshot.interval, std::chrono::seconds(60));
    EXPECT_EQ(options.snapshot.threshold, 100U);
    EXPECT_EQ(multiplexer, Multiplexer::kEpoll);
}

TEST_F(ConfigTest, AppliesSettingsAndRetainsStartupCommandsInOrder) {
    Write(
        "config set bind 127.0.0.2\n"
        "CONFIG SET PORT 0\n"
        "SET key \"hello world\"\n"
        "CONFIG PORT 12345\n"
        "CONFIG SET MAX_ENTRIES 4\n"
        "CONFIG SET mAxMeMoRy-PoLiCy ALLKEYS-LRU\n"
        "CONFIG SET MAX_REQUEST_BYTES 1024\n"
        "CONFIG SET AOF_FILE \"some Path/append.aof\"\n"
        "CONFIG SET APPENDONLY yEs\n"
        "CONFIG SET AOF_CHECKSUM no\n"
        "CONFIG SET RDB_FILE \"\"\n"
        "CONFIG SAVE \" 10  2 \"\n"
        "CONFIG SET MULTIPLEXER IO_URING\n"
        "GET key\n"
        "DEL key\n");
    auto file = Load(path_);
    server::ServerOptions options;
    auto multiplexer = Multiplexer::kEpoll;
    Configure(file, options, multiplexer);
    EXPECT_EQ(options.bind, "127.0.0.2");
    EXPECT_EQ(options.port, 12345);
    EXPECT_EQ(options.max_entries, 4U);
    EXPECT_EQ(options.maxmemory_policy, server::MaxmemoryPolicy::kAllKeysLru);
    EXPECT_EQ(options.max_request_bytes, 1024U);
    EXPECT_EQ(options.aof.file, "some Path/append.aof");
    EXPECT_FALSE(options.aof.checksum);
    EXPECT_TRUE(options.snapshot.file.empty());
    EXPECT_EQ(options.snapshot.interval, std::chrono::seconds(10));
    EXPECT_EQ(options.snapshot.threshold, 2U);
    EXPECT_EQ(multiplexer, Multiplexer::kIoUring);
    ASSERT_EQ(file.commands.size(), 3U);
    EXPECT_EQ(file.commands[0].line, 3U);
    EXPECT_EQ(Words(file.commands[0]), (std::vector<std::string>{"SET", "key", "hello world"}));
    EXPECT_EQ(Words(file.commands[1]), (std::vector<std::string>{"GET", "key"}));
    EXPECT_EQ(Words(file.commands[2]), (std::vector<std::string>{"DEL", "key"}));
}

TEST_F(ConfigTest, MaxmemoryPolicyDefaultsToNoEvictionAndLastOccurrenceWins) {
    Write("CONFIG SET MAXMEMORY-POLICY allkeys-lru\nCONFIG SET MAX_ENTRIES 3\nCONFIG SET MAXMEMORY-POLICY noeviction\n");
    auto file = Load(path_);
    server::ServerOptions options;
    auto multiplexer = Multiplexer::kEpoll;
    Configure(file, options, multiplexer);
    EXPECT_EQ(options.maxmemory_policy, server::MaxmemoryPolicy::kNoEviction);
    EXPECT_EQ(options.max_entries, 3U);
    Write("CONFIG SET MAXMEMORY_POLICY allkeys-lru\n");
    file = Load(path_);
    Configure(file, options, multiplexer);
    EXPECT_EQ(options.maxmemory_policy, server::MaxmemoryPolicy::kAllKeysLru);
}

TEST_F(ConfigTest, MaxmemoryPolicyRejectsAnUnknownValue) {
    Write("CONFIG SET MAXMEMORY-POLICY allkeys-random\n");
    auto file = Load(path_);
    server::ServerOptions options;
    auto multiplexer = Multiplexer::kEpoll;
    EXPECT_THROW(Configure(file, options, multiplexer), std::runtime_error);
}

TEST_F(ConfigTest, AppendOnlyAndSnapshotSettingsHaveExplicitDisableForms) {
    Write("CONFIG SET APPENDONLY YES\nCONFIG SET SAVE 2 3\n");
    auto file = Load(path_);
    server::ServerOptions options;
    auto multiplexer = Multiplexer::kEpoll;
    Configure(file, options, multiplexer);
    EXPECT_EQ(options.aof.file, "appendonly.aof");
    EXPECT_EQ(options.snapshot.interval, std::chrono::seconds(2));
    EXPECT_EQ(options.snapshot.threshold, 3U);

    Write(
        "CONFIG SET APPENDFILENAME another.aof\n"
        "CONFIG SET APPENDONLY NO\n"
        "CONFIG SET DBFILENAME \"\"\n"
        "CONFIG SET SAVE \"\"\n");
    file = Load(path_);
    Configure(file, options, multiplexer);
    EXPECT_TRUE(options.aof.file.empty());
    EXPECT_TRUE(options.snapshot.file.empty());
    EXPECT_EQ(options.snapshot.interval, std::chrono::seconds(0));
}

TEST_F(ConfigTest, AcceptsTheLargestSnapshotInterval) {
    const auto maximum = std::chrono::seconds::max();
    Write("CONFIG SET SAVE " + std::to_string(maximum.count()) + " 1\n");
    auto file = Load(path_);
    server::ServerOptions options;
    auto multiplexer = Multiplexer::kEpoll;
    Configure(file, options, multiplexer);
    EXPECT_EQ(options.snapshot.interval, maximum);
    EXPECT_EQ(options.snapshot.threshold, 1U);
}

TEST_F(ConfigTest, RejectsInvalidSettingsAndCommandsBeforeChangingOptions) {
    const std::vector<std::string> invalid = {
        "CONFIG SET PORT 65536",
        "CONFIG SET PORT -1",
        "CONFIG SET BIND localhost",
        "CONFIG SET MAX_ENTRIES 18446744073709551616",
        "CONFIG SET LRU maybe",
        "CONFIG SET MAX_REQUEST_BYTES 0",
        "CONFIG SET APPENDONLY true",
        "CONFIG SET AOF_FILE \"\"",
        "CONFIG SET AOF_CHECKSUM maybe",
        "CONFIG SET MULTIPLEXER io",
        "CONFIG SET SAVE -1 1",
        "CONFIG SET SAVE 1",
        "CONFIG SET SAVE \"1 2 3\"",
        "CONFIG SET RDMA_DEVICE x",
        "CONFIG GET PORT",
        "SET missing-value",
        "PING",
    };
    for (const auto& line : invalid) {
        SCOPED_TRACE(line);
        Write("CONFIG SET PORT 4321\n" + line + "\n");
        auto file = Load(path_);
        server::ServerOptions options;
        auto multiplexer = Multiplexer::kEpoll;
        try {
            Configure(file, options, multiplexer);
            FAIL() << "invalid configuration was accepted";
        } catch (const std::runtime_error& error) {
            EXPECT_NE(std::string(error.what()).find(path_.string() + ":2:"), std::string::npos);
        }
        EXPECT_EQ(options.port, 6666);
        EXPECT_EQ(file.commands.size(), 2U);
    }
}

TEST_F(ConfigTest, RejectsMissingFilesAndMalformedQuotedArguments) {
    EXPECT_THROW(Load(path_), std::runtime_error);
    for (const auto& text : {"# first line\nSET key \"unterminated\n", "# first line\nSET key \"unfinished\\"}) {
        Write(text);
        try {
            Load(path_);
            FAIL() << "malformed quote was accepted";
        } catch (const std::runtime_error& error) {
            EXPECT_NE(std::string(error.what()).find(path_.string() + ":2:"), std::string::npos);
        }
    }
}

TEST_F(ConfigTest, RejectsNulBytesInFilePathsAndBindAddress) {
    for (const auto& line : {"CONFIG SET AOF_FILE path", "CONFIG SET RDB_FILE path", "CONFIG SET BIND 127.0.0.1"}) {
        Write(std::string(line) + '\0' + "ignored\n");
        auto file = Load(path_);
        server::ServerOptions options;
        auto multiplexer = Multiplexer::kEpoll;
        EXPECT_THROW(Configure(file, options, multiplexer), std::runtime_error);
    }
}
}  // namespace
}  // namespace nbkv::config
