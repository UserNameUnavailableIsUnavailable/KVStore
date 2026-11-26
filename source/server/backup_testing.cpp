#include <gtest/gtest.h>

#include <checksum/checksum.hpp>
#include <cstdlib>
#include <fstream>
#include <nbio/async.hpp>
#include <nbio/core/epoll_multiplexer.hpp>
#include <optional>
#include <server/server.hpp>
#include <server/snapshot.hpp>

namespace nbkv::server {
namespace {
class BackupTest : public testing::Test {
   protected:
    void SetUp() override {
        if (!nbio::runtime::Daemon::is_initialized())
            nbio::runtime::Daemon::Initialize(std::make_unique<nbio::core::EpollMultiplexer>());
        std::string pattern = (std::filesystem::temp_directory_path() / "nbkv-tests-XXXXXX").string();
        ASSERT_NE(::mkdtemp(pattern.data()), nullptr);
        directory = pattern;
        options.aof.file = directory / "append.aof";
        options.snapshot.file = directory / "dump.rdb";
    }
    void TearDown() override {
        if (!directory.empty()) {
            std::error_code error;
            std::filesystem::remove_all(directory, error);
            EXPECT_FALSE(error) << error.message();
        }
    }
    static std::string Read(const std::filesystem::path& path) {
        std::ifstream file(path, std::ios::binary);
        return {std::istreambuf_iterator<char>(file), {}};
    }
    static void Write(const std::filesystem::path& path, std::string_view data) {
        std::ofstream file(path, std::ios::binary | std::ios::trunc);
        file.write(data.data(), data.size());
        ASSERT_TRUE(file);
    }
    static std::string Metadata(std::uint64_t checksum, std::uint64_t size) {
        std::string bytes(16, '\0');
        for (std::size_t i = 0; i < 8; ++i) {
            bytes[i] = static_cast<char>(checksum >> (56 - i * 8));
            bytes[8 + i] = static_cast<char>(size >> (56 - i * 8));
        }
        return bytes;
    }
    static void Load(Server& server) { nbio::async::Run(server.backup().Load()); }
    static nbio::async::Task<void> MarkRan(bool& ran) {
        ran = true;
        co_return;
    }
    static nbio::async::Task<void> ExecuteOnce(Server& server, resp::Object command,
                                               std::optional<resp::Object>& result) {
        result.emplace(co_await server.execute().ExecuteAsync(command));
    }
    static resp::Object ExecuteObject(Server& server, resp::Object command) {
        std::optional<resp::Object> result;
        nbio::async::Run(ExecuteOnce(server, std::move(command), result));
        if (!result) throw std::logic_error("command did not finish");
        server.backup().FlushMetadata();
        return std::move(*result);
    }
    static void Execute(Server& server, const std::vector<std::string>& command) {
        const auto result = ExecuteObject(server, resp::Command(command));
        ASSERT_FALSE(std::holds_alternative<resp::SimpleError>(result.value));
    }
    std::filesystem::path directory;
    ServerOptions options;
};

TEST_F(BackupTest, AppendsRawCommandsAndPublishesBigEndianMetadata) {
    const auto first = resp::Encode(resp::Command({"SET", "a", "1"}));
    const auto second = resp::Encode(resp::Command({"SET", "b", "2"}));
    {
        Server server(options);
        Load(server);
        EXPECT_EQ(Read(options.aof.file), "");
        EXPECT_EQ(Read(options.aof.MetadataPath()), Metadata(0, 0));
        Execute(server, {"SET", "a", "1"});
        EXPECT_EQ(Read(options.aof.file), first);
        EXPECT_EQ(Read(options.aof.MetadataPath()),
                  Metadata(checksum::RedisCRC64(std::span<const char>(first)), first.size()));
        Execute(server, {"SET", "b", "2"});
        const auto bytes = Read(options.aof.file);
        EXPECT_EQ(bytes, first + second);
        EXPECT_EQ(Read(options.aof.MetadataPath()),
                  Metadata(checksum::RedisCRC64(std::span<const char>(bytes)), bytes.size()));
    }
    {
        Server server(options);
        Load(server);
        EXPECT_EQ(*server.store().Get("a"), "1");
        Execute(server, {"DEL", "a"});
    }
    Server server(options);
    Load(server);
    EXPECT_FALSE(server.store().Exists("a"));
    EXPECT_EQ(*server.store().Get("b"), "2");
}

TEST_F(BackupTest, AcknowledgedWritesCanLagMetadataAndRecoveryDiscardsTheTail) {
    const auto committed = resp::Encode(resp::Command({"SET", "a", "1"}));
    {
        Server server(options);
        Load(server);
        Execute(server, {"SET", "a", "1"});
        const auto metadata = Read(options.aof.MetadataPath());
        std::optional<resp::Object> result;
        nbio::async::Run(ExecuteOnce(server, resp::Command({"SET", "b", "2"}), result));
        ASSERT_TRUE(result);
        EXPECT_EQ(resp::Encode(*result), "+OK\r\n");
        EXPECT_TRUE(server.store().Exists("b"));
        EXPECT_GT(std::filesystem::file_size(options.aof.file), committed.size());
        EXPECT_EQ(Read(options.aof.MetadataPath()), metadata);
    }
    Server recovered(options);
    Load(recovered);
    EXPECT_TRUE(recovered.store().Exists("a"));
    EXPECT_FALSE(recovered.store().Exists("b"));
    EXPECT_EQ(Read(options.aof.file), committed);
}

TEST_F(BackupTest, FlusherExchangesReusableFilesAndSleepsUntilDirty) {
    Server server(options);
    Load(server);
    std::optional<resp::Object> result;
    nbio::async::Run(ExecuteOnce(server, resp::Command({"SET", "a", "1"}), result));
    nbio::async::Run(ExecuteOnce(server, resp::Command({"SET", "b", "2"}), result));
    EXPECT_EQ(Read(options.aof.MetadataPath()), Metadata(0, 0));
    const auto bytes = Read(options.aof.file);
    const auto expected = Metadata(checksum::RedisCRC64(std::span<const char>(bytes)), bytes.size());
    auto& scheduler = nbio::runtime::Daemon::scheduler();
    auto flusher = scheduler.Spawn(server.backup().FlushLoop());
    scheduler.Run();
    EXPECT_EQ(Read(options.aof.MetadataPath()), Metadata(0, 0));
    scheduler.Run();
    EXPECT_EQ(Read(options.aof.MetadataPath()), expected);
    EXPECT_EQ(Read(options.aof.SpareMetadataPath()), Metadata(0, 0));

    // The resident coroutine is parked, not resubmitting itself while idle.
    bool ran = false;
    scheduler.Spawn(MarkRan(ran));
    scheduler.Run();
    EXPECT_TRUE(ran);
    EXPECT_EQ(Read(options.aof.SpareMetadataPath()), Metadata(0, 0));
    flusher.Cancel();
    scheduler.Run();
    EXPECT_TRUE(scheduler.is_empty());

    nbio::async::Run(ExecuteOnce(server, resp::Command({"SET", "c", "3"}), result));
    server.backup().FlushMetadata();
    EXPECT_EQ(Read(options.aof.SpareMetadataPath()), expected);
    EXPECT_EQ(Read(options.aof.MetadataPath()),
              Metadata(checksum::RedisCRC64(std::span<const char>(Read(options.aof.file))),
                       std::filesystem::file_size(options.aof.file)));
}

TEST_F(BackupTest, MixedCaseCommandsKeepCanonicalBinarySafeAofRecords) {
    const std::string key("Key\0Mixed", 9);
    const std::string value("Val\r\n\0ue", 8);
    const std::string missing("not\0here", 8);
    const auto expected =
        resp::Encode(resp::Command({"SET", key, value})) + resp::Encode(resp::Command({"DEL", missing}));
    {
        Server server(options);
        Load(server);
        resp::Array set;
        set.values.emplace_back(resp::SimpleString{"sEt"});
        set.values.emplace_back(resp::BulkString{key});
        set.values.emplace_back(resp::SimpleString{value});
        EXPECT_EQ(resp::Encode(ExecuteObject(server, resp::Object(std::move(set)))), "+OK\r\n");
        resp::Array del;
        del.values.emplace_back(resp::BulkString{"dEl"});
        del.values.emplace_back(resp::SimpleString{missing});
        EXPECT_EQ(resp::Encode(ExecuteObject(server, resp::Object(std::move(del)))), ":0\r\n");
        const auto bytes = Read(options.aof.file);
        EXPECT_EQ(bytes, expected);
    }
    Server recovered(options);
    Load(recovered);
    ASSERT_TRUE(recovered.store().Get(key).has_value());
    EXPECT_EQ(*recovered.store().Get(key), value);
}

TEST_F(BackupTest, ExplicitEvictionsSurviveReadsAndRestart) {
    options.max_entries = 2;
    options.maxmemory_policy = MaxmemoryPolicy::kAllKeysLru;
    {
        Server server(options);
        Load(server);
        Execute(server, {"SET", "a", "1"});
        Execute(server, {"SET", "b", "2"});
        Execute(server, {"GET", "a"});
        Execute(server, {"SET", "c", "3"});
        EXPECT_FALSE(server.store().Exists("b"));
    }
    options.max_entries = 0;
    Server server(options);
    Load(server);
    EXPECT_FALSE(server.store().Exists("b"));
    EXPECT_EQ(server.store().size(), 2U);
    EXPECT_EQ(*server.store().Get("a"), "1");
    EXPECT_EQ(*server.store().Get("c"), "3");
}

TEST_F(BackupTest, LoweringLimitPersistsEvictions) {
    options.maxmemory_policy = MaxmemoryPolicy::kAllKeysLru;
    {
        Server server(options);
        Load(server);
        Execute(server, {"SET", "a", "1"});
        Execute(server, {"SET", "b", "2"});
    }
    options.max_entries = 1;
    {
        Server server(options);
        Load(server);
        EXPECT_EQ(server.store().size(), 1U);
        EXPECT_TRUE(server.store().Exists("b"));
    }
    options.max_entries = 0;
    Server server(options);
    Load(server);
    EXPECT_FALSE(server.store().Exists("a"));
}

TEST_F(BackupTest, DisabledLruIsUnlimitedAndEnablingItReplaysSetRecency) {
    options.max_entries = 1;
    {
        Server server(options);
        Load(server);
        Execute(server, {"SET", "a", "1"});
        Execute(server, {"SET", "b", "2"});
        Execute(server, {"SET", "a", "3"});
        EXPECT_EQ(server.store().size(), 2U);
        const auto expected = resp::Encode(resp::Command({"SET", "a", "1"})) +
                              resp::Encode(resp::Command({"SET", "b", "2"})) +
                              resp::Encode(resp::Command({"SET", "a", "3"}));
        const auto bytes = Read(options.aof.file);
        EXPECT_EQ(bytes, expected);
    }
    {
        Server server(options);
        Load(server);
        EXPECT_EQ(server.store().size(), 2U);
        EXPECT_EQ(*server.store().Get("a"), "3");
        EXPECT_EQ(*server.store().Get("b"), "2");
    }
    options.maxmemory_policy = MaxmemoryPolicy::kAllKeysLru;
    {
        Server server(options);
        Load(server);
        EXPECT_EQ(server.store().size(), 1U);
        ASSERT_TRUE(server.store().Get("a").has_value());
        EXPECT_EQ(*server.store().Get("a"), "3");
        EXPECT_FALSE(server.store().Exists("b"));
    }
    options.maxmemory_policy = MaxmemoryPolicy::kNoEviction;
    {
        Server server(options);
        Load(server);
        EXPECT_EQ(server.store().size(), 1U);
        EXPECT_TRUE(server.store().Exists("a"));
        EXPECT_FALSE(server.store().Exists("b"));
    }
}

TEST_F(BackupTest, RdbRecoveryAppliesLimitUsingStoredLruOrder) {
    options.aof.file.clear();
    options.maxmemory_policy = MaxmemoryPolicy::kAllKeysLru;
    {
        Server server(options);
        server.store().Set("a", "1");
        server.store().Set("b", "2");
        server.store().Set("c", "3");
        ASSERT_TRUE(server.store().Get("a").has_value());
        server.backup().Save();
    }
    options.max_entries = 2;
    Server server(options);
    Load(server);
    EXPECT_EQ(server.store().size(), 2U);
    EXPECT_TRUE(server.store().Exists("a"));
    EXPECT_FALSE(server.store().Exists("b"));
    EXPECT_TRUE(server.store().Exists("c"));
}

TEST_F(BackupTest, RdbRecoveryIgnoresLimitWhenLruIsDisabled) {
    options.aof.file.clear();
    options.max_entries = 1;
    {
        Server server(options);
        server.store().Set("a", "1");
        server.store().Set("b", "2");
        server.backup().Save();
    }
    Server server(options);
    Load(server);
    EXPECT_EQ(server.store().size(), 2U);
    EXPECT_TRUE(server.store().Exists("a"));
    EXPECT_TRUE(server.store().Exists("b"));
}

TEST_F(BackupTest, CorruptionAndTruncationDoNotReplaceLiveStore) {
    {
        Server server(options);
        Load(server);
        Execute(server, {"SET", "key", "value"});
    }
    const auto original = Read(options.aof.file);
    for (std::size_t size = 0; size < original.size(); ++size) {
        Write(options.aof.file, std::string_view(original).substr(0, size));
        Server server(options);
        server.store().Set("sentinel", "safe");
        EXPECT_THROW(Load(server), std::runtime_error) << size;
        EXPECT_EQ(*server.store().Get("sentinel"), "safe");
    }
    auto corrupted = original;
    corrupted[15] ^= 1;
    Write(options.aof.file, corrupted);
    Server server(options);
    EXPECT_THROW(Load(server), std::runtime_error);
}

TEST_F(BackupTest, ChecksumDisabledAndInvalidReplay) {
    options.aof.checksum = false;
    {
        Server server(options);
        Load(server);
        Execute(server, {"SET", "key", "CHECKSUM"});
    }
    {
        Server server(options);
        Load(server);
        EXPECT_EQ(*server.store().Get("key"), "CHECKSUM");
    }
    const auto good = Read(options.aof.file);
    EXPECT_EQ(Read(options.aof.MetadataPath()), Metadata(0, good.size()));
    for (const auto& invalid : {"GET", "BOGUS"}) {
        const auto bytes = good + resp::Encode(resp::Command({invalid, "key"}));
        Write(options.aof.file, bytes);
        Write(options.aof.MetadataPath(), Metadata(0, bytes.size()));
        Server server(options);
        server.store().Set("old", "value");
        EXPECT_THROW(Load(server), std::runtime_error);
        EXPECT_FALSE(server.store().Exists("key"));
        EXPECT_TRUE(server.store().Exists("old"));
    }
}

TEST_F(BackupTest, ConcurrentWriterAndInvalidChecksumAreRejected) {
    {
        Server first(options);
        Load(first);
        Server second(options);
        EXPECT_THROW(Load(second), std::system_error);
    }
    options.aof.file = directory / "unchecked.aof";
    options.aof.checksum = false;
    {
        Server server(options);
        Load(server);
        Execute(server, {"SET", "a", "1"});
    }
    options.aof.checksum = true;
    Server checked(options);
    EXPECT_THROW(Load(checked), std::runtime_error);
}

TEST_F(BackupTest, RecoveryTruncatesOnlyTheUncommittedTail) {
    for (const bool checksum : {false, true}) {
        options.aof.checksum = checksum;
        options.aof.file = directory / (checksum ? "checked.aof" : "unchecked.aof");
        const auto committed = resp::Encode(resp::Command({"SET", "a", "1"}));
        const auto tail = resp::Encode(resp::Command({"SET", "b", "2"})) + "*2\r\n$3\r\nSET";
        {
            Server server(options);
            Load(server);
            Execute(server, {"SET", "a", "1"});
        }
        const auto metadata = Read(options.aof.MetadataPath());
        Write(options.aof.file, committed + tail);
        {
            Server recovered(options);
            Load(recovered);
            EXPECT_EQ(*recovered.store().Get("a"), "1");
            EXPECT_FALSE(recovered.store().Exists("b"));
            EXPECT_EQ(Read(options.aof.file), committed);
            EXPECT_EQ(Read(options.aof.MetadataPath()), metadata);
            Execute(recovered, {"SET", "c", "3"});
        }
        EXPECT_EQ(Read(options.aof.file), committed + resp::Encode(resp::Command({"SET", "c", "3"})));
    }
}

TEST_F(BackupTest, RejectsMissingMetadataAndLegacyFilesWithoutChangingThem) {
    const std::string legacy = "NBKVAOF1\x01" + resp::Encode(resp::Command({"SET", "a", "1"}));
    Write(options.aof.file, legacy);
    {
        Server server(options);
        EXPECT_THROW(Load(server), std::runtime_error);
    }
    EXPECT_EQ(Read(options.aof.file), legacy);
    EXPECT_FALSE(std::filesystem::exists(options.aof.MetadataPath()));
    ASSERT_TRUE(std::filesystem::remove(options.aof.file));
    Write(options.aof.MetadataPath(), Metadata(0, 10));
    Server server(options);
    EXPECT_THROW(Load(server), std::runtime_error);
    EXPECT_EQ(Read(options.aof.MetadataPath()), Metadata(0, 10));
}

TEST_F(BackupTest, InterruptedSnapshotSeedingResumesFromSnapshot) {
    auto snapshot_only = options;
    snapshot_only.aof.file.clear();
    {
        Server server(snapshot_only);
        server.store().Set("seed", "value");
        server.backup().Save();
    }
    Write(options.aof.file, "*3\r\n$3\r\nSET\r\n");
    Write(options.aof.MetadataPath(), Metadata(0, 0));
    Write(options.aof.InitializationPath(), "NBKV AOF initialization v1\n");
    {
        Server server(options);
        Load(server);
        ASSERT_TRUE(server.store().Get("seed").has_value());
        EXPECT_EQ(*server.store().Get("seed"), "value");
    }
    const auto expected = resp::Encode(resp::Command({"SET", "seed", "value"}));
    EXPECT_EQ(Read(options.aof.file), expected);
    EXPECT_EQ(Read(options.aof.MetadataPath()),
              Metadata(checksum::RedisCRC64(std::span<const char>(expected)), expected.size()));
    EXPECT_FALSE(std::filesystem::exists(options.aof.InitializationPath()));
}

TEST_F(BackupTest, RdbRoundTripAndSeedNewAof) {
    auto rdb_only = options;
    rdb_only.aof.file.clear();
    {
        Server server(rdb_only);
        server.store().Set(std::string("k\0y", 3), std::string("v\0l", 3));
        server.store().Set(std::string(64, 'k'), std::string(16384, 'v'));
        server.backup().Save();
        EXPECT_TRUE(Read(options.snapshot.file).starts_with("REDIS0006"));
    }
    {
        Server server(options);
        Load(server);
        EXPECT_EQ(server.store().size(), 2U);
        EXPECT_EQ(*server.store().Get(std::string("k\0y", 3)), std::string("v\0l", 3));
        Execute(server, {"SET", "new", "value"});
    }
    // Existing AOF is authoritative, even when the RDB is unreadable.
    Write(options.snapshot.file, "broken");
    Server server(options);
    Load(server);
    EXPECT_EQ(server.store().size(), 3U);
    EXPECT_EQ(*server.store().Get("new"), "value");
}

TEST_F(BackupTest, RejectsDamagedRdbAndMissingEof) {
    options.aof.file.clear();
    Server source(options);
    source.store().Set("a", "b");
    const auto good = snapshot::Encode(source.store());
    for (std::size_t size = 0; size < good.size(); ++size) {
        EXPECT_THROW(snapshot::Decode(std::string_view(good).substr(0, size)), std::runtime_error);
    }
    auto missing_eof = good.substr(0, good.size() - 9);
    const auto crc = checksum::RedisCRC64(std::span<const char>(missing_eof));
    for (int i = 0; i < 8; ++i) missing_eof += static_cast<char>(crc >> (i * 8));
    EXPECT_THROW(snapshot::Decode(missing_eof), std::runtime_error);
    Write(options.snapshot.file, "broken");
    Server target(options);
    target.store().Set("old", "safe");
    EXPECT_THROW(Load(target), std::runtime_error);
    EXPECT_TRUE(target.store().Exists("old"));
}

TEST_F(BackupTest, AutomaticSnapshotRequiresIntervalAndChanges) {
    options.aof.file.clear();
    options.snapshot.threshold = 2;
    Server server(options);
    Load(server);
    Execute(server, {"SET", "a", "1"});
    const auto later = std::chrono::steady_clock::now() + std::chrono::hours(1);
    server.backup().MaybeSave(later);
    EXPECT_FALSE(std::filesystem::exists(options.snapshot.file));
    Execute(server, {"SET", "b", "2"});
    server.backup().MaybeSave();
    EXPECT_FALSE(std::filesystem::exists(options.snapshot.file));
    server.backup().MaybeSave(later);
    EXPECT_EQ(snapshot::Decode(Read(options.snapshot.file)).size(), 2U);
}

TEST_F(BackupTest, LargeSnapshotIntervalDoesNotOverflow) {
    options.aof.file.clear();
    options.snapshot.interval = std::chrono::seconds::max();
    options.snapshot.threshold = 1;
    Server server(options);
    Load(server);
    Execute(server, {"SET", "a", "1"});
    server.backup().MaybeSave(std::chrono::steady_clock::now() + std::chrono::hours(1));
    EXPECT_FALSE(std::filesystem::exists(options.snapshot.file));
}

TEST_F(BackupTest, ReportsFileErrorsBeforeMutation) {
    options.aof.file = directory / "missing" / "append.aof";
    Server server(options);
    EXPECT_THROW(Load(server), std::system_error);
    EXPECT_THROW(ExecuteObject(server, resp::Command({"SET", "key", "value"})), std::logic_error);
    EXPECT_EQ(server.store().size(), 0U);
    options.aof.file.clear();
    options.snapshot.file = directory / "missing" / "dump.rdb";
    Server rdb(options);
    EXPECT_THROW(rdb.backup().Save(), std::system_error);
}

TEST_F(BackupTest, AofAndSnapshotCannotAlias) {
    options.snapshot.file = options.aof.file;
    EXPECT_THROW(Server{options}, std::invalid_argument);
    options.snapshot.file = directory / "link.rdb";
    Write(options.aof.file, "");
    std::filesystem::create_hard_link(options.aof.file, options.snapshot.file);
    EXPECT_THROW(Server{options}, std::invalid_argument);
    options.snapshot.file = options.aof.MetadataPath();
    EXPECT_THROW(Server{options}, std::invalid_argument);
    options.snapshot.file = options.aof.InitializationPath();
    EXPECT_THROW(Server{options}, std::invalid_argument);
}

TEST_F(BackupTest, ReadsLegacySnapshotMetadata) {
    // The previous writer used AUX fields and raw string entries in REDIS0006.
    std::string bytes = "REDIS0006";
    bytes += static_cast<char>(0xfa);
    bytes += "\x09redis-ver";
    bytes += "\x07KVStore";
    bytes += static_cast<char>(0xfe);
    bytes += '\0';
    bytes += static_cast<char>(0xfb);
    bytes += '\1';
    bytes += '\0';
    bytes += '\0';
    bytes += "\x03key\x05value";
    bytes += static_cast<char>(0xff);
    const auto crc = checksum::RedisCRC64(std::span<const char>(bytes));
    for (int i = 0; i < 8; ++i) bytes += static_cast<char>(crc >> (i * 8));
    const auto entries = snapshot::Decode(bytes);
    ASSERT_EQ(entries.size(), 1U);
    EXPECT_EQ(entries[0], (std::pair<std::string, std::string>{"key", "value"}));
}
}  // namespace
}  // namespace nbkv::server
