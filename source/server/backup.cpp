#include <fcntl.h>
#include <stdio.h>
#include <spdlog/spdlog.h>
#include <sys/file.h>
#include <sys/stat.h>
#include <unistd.h>

#include <array>
#include <cerrno>
#include <checksum/checksum.hpp>
#include <cstring>
#include <fstream>
#include <limits>
#include <server/backup.hpp>
#include <server/server.hpp>
#include <server/snapshot.hpp>
#include <span>
#include <stdexcept>
#include <system_error>
#include <utility>

namespace nbkv::server {
namespace {
constexpr std::string_view kLegacyAofMagic = "NBKVAOF1";
constexpr std::string_view kInitializingMagic = "NBKV AOF initialization v1\n";
constexpr std::size_t kMetadataSize = 16;

void SystemError(std::string_view action) {
    throw std::system_error(errno, std::generic_category(), std::string(action));
}

void Close(int fd) noexcept {
    if (fd >= 0 && ::close(fd) != 0) spdlog::error("backup close: {}", std::strerror(errno));
}

struct File {
    int fd = -1;
    ~File() { Close(fd); }
};

void CheckOffset(std::size_t size, std::uint64_t offset) {
    if (offset > static_cast<std::uint64_t>(std::numeric_limits<off_t>::max()) ||
        size > static_cast<std::uint64_t>(std::numeric_limits<off_t>::max()) - offset)
        throw std::length_error("backup exceeds file offset range");
}

void Write(int fd, std::string_view bytes, std::uint64_t offset) {
    CheckOffset(bytes.size(), offset);
    while (!bytes.empty()) {
        const auto count = ::pwrite(fd, bytes.data(), bytes.size(), static_cast<off_t>(offset));
        if (count < 0) {
            if (errno == EINTR) continue;
            SystemError("writing backup");
        }
        if (count == 0) throw std::runtime_error("backup write made no progress");
        bytes.remove_prefix(count);
        offset += count;
    }
}

void Sync(int fd) {
    while (::fsync(fd) != 0) {
        if (errno != EINTR) SystemError("syncing backup");
    }
}

std::unique_ptr<nbio::fs::File> OpenAofLock(const std::filesystem::path& path) {
    auto file = std::make_unique<nbio::fs::File>(path, nbio::fs::FileMode::kReadWrite);
    const auto fd = static_cast<int>(file->native_handle());
    if (::fcntl(fd, F_SETFD, FD_CLOEXEC) < 0) SystemError("setting AOF close-on-exec");
    if (::flock(fd, LOCK_EX | LOCK_NB) != 0) SystemError("locking AOF");
    return file;
}

std::string ReadPrefix(int fd, std::uint64_t size) {
    if (size > std::string{}.max_size() || size > static_cast<std::uint64_t>(std::numeric_limits<off_t>::max()))
        throw std::length_error("AOF exceeds file offset range");
    std::string bytes(static_cast<std::size_t>(size), '\0');
    std::size_t offset = 0;
    while (offset < bytes.size()) {
        const auto count = ::pread(fd, bytes.data() + offset, bytes.size() - offset, static_cast<off_t>(offset));
        if (count < 0) {
            if (errno == EINTR) continue;
            SystemError("reading AOF");
        }
        if (count == 0) throw std::runtime_error("AOF is shorter than its committed size");
        offset += static_cast<std::size_t>(count);
    }
    return bytes;
}

void SyncDirectory(const std::filesystem::path& path) {
    const auto directory = path.has_parent_path() ? path.parent_path() : std::filesystem::path(".");
    File file{::open(directory.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC)};
    if (file.fd < 0) SystemError("opening backup directory");
    Sync(file.fd);
}

std::string Read(const std::filesystem::path& path) {
    std::ifstream file;
    file.exceptions(std::ios::badbit | std::ios::failbit);
    file.open(path, std::ios::binary);
    file.seekg(0, std::ios::end);
    const auto size = file.tellg();
    file.seekg(0);
    std::string bytes(static_cast<std::size_t>(size), '\0');
    if (!bytes.empty()) file.read(bytes.data(), static_cast<std::streamsize>(bytes.size()));
    return bytes;
}

std::string MetadataBytes(std::uint64_t crc, std::uint64_t size) {
    std::string bytes(kMetadataSize, '\0');
    for (std::size_t i = 0; i < 8; ++i) {
        bytes[i] = static_cast<char>(crc >> (56 - i * 8));
        bytes[8 + i] = static_cast<char>(size >> (56 - i * 8));
    }
    return bytes;
}

struct Metadata {
    std::uint64_t checksum = 0;
    std::uint64_t size = 0;
};

Metadata ReadMetadata(const std::filesystem::path& path) {
    if (std::filesystem::file_size(path) != kMetadataSize)
        throw std::runtime_error("invalid AOF metadata size");
    const auto bytes = Read(path);
    Metadata metadata;
    for (std::size_t i = 0; i < 8; ++i) {
        metadata.checksum = (metadata.checksum << 8) | static_cast<unsigned char>(bytes[i]);
        metadata.size = (metadata.size << 8) | static_cast<unsigned char>(bytes[8 + i]);
    }
    return metadata;
}

void Replace(const std::filesystem::path& path, std::string_view bytes) {
    std::string temporary = path.string() + ".tmp.XXXXXX";
    File file{::mkstemp(temporary.data())};
    if (file.fd < 0) SystemError("creating backup temporary");
    try {
        Write(file.fd, bytes, 0);
        Sync(file.fd);
        std::filesystem::rename(temporary, path);
        SyncDirectory(path);
    } catch (...) {
        std::error_code error;
        std::filesystem::remove(temporary, error);
        if (error) spdlog::error("removing backup temporary: {}", error.message());
        throw;
    }
}

void CreateInitializationMarker(const std::filesystem::path& path) {
    File file{::open(path.c_str(), O_WRONLY | O_CREAT | O_EXCL | O_CLOEXEC, 0600)};
    if (file.fd < 0) SystemError("creating AOF initialization marker");
    try {
        Write(file.fd, kInitializingMagic, 0);
    } catch (...) {
        std::error_code error;
        std::filesystem::remove(path, error);
        if (error) spdlog::error("removing incomplete AOF initialization marker: {}", error.message());
        throw;
    }
    Sync(file.fd);
    SyncDirectory(path);
}

void ValidateInitializationMarker(const std::filesystem::path& path) {
    if (std::filesystem::file_size(path) != kInitializingMagic.size() || Read(path) != kInitializingMagic)
        throw std::runtime_error("invalid AOF initialization marker");
}

void RemoveInitializationMarker(const std::filesystem::path& path) {
    std::error_code error;
    const bool removed = std::filesystem::remove(path, error);
    if (error) throw std::filesystem::filesystem_error("removing AOF initialization marker", path, error);
    if (!removed) throw std::runtime_error("AOF initialization marker disappeared");
    SyncDirectory(path);
}

void Truncate(int fd, std::uint64_t size) {
    CheckOffset(0, size);
    while (::ftruncate(fd, static_cast<off_t>(size)) != 0) {
        if (errno != EINTR) SystemError("truncating uncommitted AOF tail");
    }
}

std::unique_ptr<nbio::fs::FileStreamService> OpenAofStream(const std::filesystem::path& path,
                                                           const nbio::fs::File& locked) {
    auto file = std::make_unique<nbio::fs::FileStreamService>(path, nbio::fs::FileMode::kReadWrite);
    const auto fd = static_cast<int>(file->stream().native_handle());
    if (::fcntl(fd, F_SETFD, FD_CLOEXEC) < 0) SystemError("setting AOF close-on-exec");
    struct stat expected{}, opened{};
    if (::fstat(static_cast<int>(locked.native_handle()), &expected) != 0 || ::fstat(fd, &opened) != 0)
        SystemError("checking AOF identity");
    if (expected.st_dev != opened.st_dev || expected.st_ino != opened.st_ino)
        throw std::runtime_error("AOF was replaced while opening it");
    return file;
}

struct PendingCommit {
    bool& failed;
    Server& server;
    std::exception_ptr cancelled;
    bool done = false;
    ~PendingCommit() {
        if (!done) {
            failed = true;
            server.Fail(cancelled);
        }
    }
};
}  // namespace

BackupService::~BackupService() noexcept = default;

struct BackupService::FlushReady {
    BackupService& backup;
    bool await_ready() const noexcept { return false; }
    template <typename Promise>
    void await_suspend(std::coroutine_handle<Promise> handle) {
        auto waiter = nbio::async::Coroutine::FromHandle(handle);
        if (backup.dirty_)
            nbio::runtime::Daemon::scheduler().Submit(std::move(waiter));
        else
            backup.flush_waiter_ = std::move(waiter);
    }
    void await_resume() const noexcept {}
};

void BackupService::ScheduleFlush() {
    dirty_ = true;
    auto waiter = std::exchange(flush_waiter_, {});
    if (waiter) nbio::runtime::Daemon::scheduler().Submit(std::move(waiter));
}

void BackupService::OpenMetadataFiles() {
    const auto& config = server_.options().aof;
    metadata_ = std::make_unique<nbio::fs::File>(config.MetadataPath(), nbio::fs::FileMode::kReadWrite);
    spare_metadata_ = std::make_unique<nbio::fs::File>(
        config.SpareMetadataPath(), nbio::fs::FileMode::kReadWrite | nbio::fs::FileMode::kCreate);
    for (const auto* file : {metadata_.get(), spare_metadata_.get()}) {
        if (::fcntl(static_cast<int>(file->native_handle()), F_SETFD, FD_CLOEXEC) < 0)
            SystemError("setting metadata close-on-exec");
    }
    if (std::filesystem::equivalent(config.MetadataPath(), config.SpareMetadataPath()) ||
        std::filesystem::equivalent(config.file, config.SpareMetadataPath()))
        throw std::runtime_error("AOF metadata files must be distinct");
}

void BackupService::FlushMetadata() {
    server_.CheckHealth();
    if (!dirty_) return;
    try {
        const auto size = data_end_;
        const auto bytes = MetadataBytes(checksum_, size);
        Sync(static_cast<int>(aof_->stream().native_handle()));
        const auto spare = static_cast<int>(spare_metadata_->native_handle());
        Write(spare, bytes, 0);
        Truncate(spare, bytes.size());
        Sync(spare);
        const auto& config = server_.options().aof;
        if (::renameat2(AT_FDCWD, config.MetadataPath().c_str(), AT_FDCWD,
                        config.SpareMetadataPath().c_str(), RENAME_EXCHANGE) != 0)
            SystemError("exchanging AOF metadata");
        std::swap(metadata_, spare_metadata_);
        SyncDirectory(config.MetadataPath());
        dirty_ = false;
    } catch (...) {
        failed_ = true;
        server_.Fail(std::current_exception());
        throw;
    }
}

nbio::async::Task<void> BackupService::FlushLoop() {
    while (true) {
        co_await FlushReady{*this};
        FlushMetadata();
    }
}

nbio::async::Task<void> BackupService::Load() {
    if (loaded_ || aof_lock_ || aof_) throw std::logic_error("backup already loaded");
    const auto& options = server_.options();
    ServerOptions staging_options;
    staging_options.maxmemory_policy = options.maxmemory_policy;
    Server staging(staging_options);
    const bool enabled = !options.aof.file.empty();
    const auto metadata_path = options.aof.MetadataPath();
    const auto initialization_path = options.aof.InitializationPath();
    const bool has_aof = enabled && std::filesystem::exists(options.aof.file);
    const bool has_metadata = enabled && std::filesystem::exists(metadata_path);
    bool initializing = enabled && std::filesystem::exists(initialization_path);
    bool initialize_aof = false;
    bool replay_aof = false;
    std::uint64_t actual_size = 0;
    Metadata metadata;

    if (enabled && !has_aof) {
        if (has_metadata || initializing) throw std::runtime_error("AOF data file is missing");
        File created{::open(options.aof.file.c_str(), O_RDWR | O_CREAT | O_EXCL | O_CLOEXEC, 0600)};
        if (created.fd < 0) SystemError("creating AOF");
        aof_lock_ = OpenAofLock(options.aof.file);
        struct stat reserved{}, opened{};
        if (::fstat(created.fd, &reserved) != 0 ||
            ::fstat(static_cast<int>(aof_lock_->native_handle()), &opened) != 0)
            SystemError("checking new AOF identity");
        if (reserved.st_dev != opened.st_dev || reserved.st_ino != opened.st_ino)
            throw std::runtime_error("AOF was replaced while creating it");
        initialize_aof = true;
    } else if (has_aof) {
        aof_lock_ = OpenAofLock(options.aof.file);
        const auto size = aof_lock_->Size();
        if (!size) throw std::system_error(size.error(), "querying AOF size");
        actual_size = *size;
        if (initializing) ValidateInitializationMarker(initialization_path);
        if (has_metadata) {
            metadata = ReadMetadata(metadata_path);
            CheckOffset(0, metadata.size);
            if (metadata.size > actual_size) throw std::runtime_error("AOF metadata exceeds file size");
            if (initializing && metadata.size == 0) {
                if (options.aof.checksum && metadata.checksum != 0)
                    throw std::runtime_error("AOF checksum mismatch");
                initialize_aof = true;
            } else {
                replay_aof = true;
            }
        } else if (actual_size != 0 && !initializing) {
            const auto prefix = ReadPrefix(static_cast<int>(aof_lock_->native_handle()),
                                           (std::min)(actual_size, static_cast<std::uint64_t>(kLegacyAofMagic.size())));
            if (prefix == kLegacyAofMagic)
                throw std::runtime_error("legacy AOF format is not supported; migrate it before starting");
            throw std::runtime_error("AOF metadata is missing");
        } else {
            initialize_aof = true;
        }
    }

    if (replay_aof) {
        const auto bytes = ReadPrefix(static_cast<int>(aof_lock_->native_handle()), metadata.size);
        std::string_view commands(bytes);
        if (options.aof.checksum) {
            checksum_ = checksum::RedisCRC64(std::span<const char>(commands));
            if (checksum_ != metadata.checksum) throw std::runtime_error("AOF checksum mismatch");
        }
        data_end_ = metadata.size;
        resp::Decoder decoder;
        while (!commands.empty()) {
            const auto result = decoder.Decode(commands);
            if (result.status() != resp::DecodeStatus::kComplete)
                throw std::runtime_error("invalid or truncated AOF command: " + result.error());
            staging.execute().Replay(*result.object());
            commands.remove_prefix(result.consumed());
        }
        if (actual_size > data_end_) Truncate(static_cast<int>(aof_lock_->native_handle()), data_end_);
    } else if (!options.snapshot.file.empty() && std::filesystem::exists(options.snapshot.file)) {
        for (auto& [key, value] : snapshot::Decode(Read(options.snapshot.file)))
            staging.store().Set(std::move(key), std::move(value));
    }

    // Replay without a cap first: GET-driven evictions are explicit DEL records,
    // and applying today's cap during historical replay could discard live keys.
    StoreService replacement(server_);
    staging.store().ForEach([&](const auto& key, const auto& value) { replacement.Set(key, value); });
    if (initialize_aof) {
        if (!initializing) {
            CreateInitializationMarker(initialization_path);
            initializing = true;
        }
        if (actual_size != 0) Truncate(static_cast<int>(aof_lock_->native_handle()), 0);
        if (!has_metadata) Replace(metadata_path, MetadataBytes(0, 0));
        aof_ = OpenAofStream(options.aof.file, *aof_lock_);
        OpenMetadataFiles();
        std::string bytes;
        replacement.ForEach(
            [&](const auto& key, const auto& value) {
                bytes += resp::Encode(resp::Command({"SET", std::string(key), std::string(value)}));
            });
        if (!bytes.empty()) co_await Append(bytes);
        FlushMetadata();
        RemoveInitializationMarker(initialization_path);
    } else if (replay_aof) {
        aof_ = OpenAofStream(options.aof.file, *aof_lock_);
        OpenMetadataFiles();
        if (initializing) RemoveInitializationMarker(initialization_path);
        std::string evictions;
        staging.store().ForEach([&](const auto& key, const auto&) {
            if (!replacement.Exists(key)) evictions += resp::Encode(resp::Command({"DEL", std::string(key)}));
        });
        if (!evictions.empty()) co_await Append(evictions);
        FlushMetadata();
    }
    server_.store().Swap(replacement);
    changes_ = 0;
    last_save_ = std::chrono::steady_clock::now();
    loaded_ = true;
}

nbio::async::Task<void> BackupService::Append(std::string_view commands) {
    if (failed_) throw std::runtime_error("AOF is failed; restart after repairing the file");
    if (server_.options().aof.file.empty()) co_return;
    if (!aof_) throw std::logic_error("AOF must be loaded before executing writes");
    if (commands.empty()) co_return;
    PendingCommit pending{failed_, server_,
                          std::make_exception_ptr(std::runtime_error("AOF append was cancelled"))};
    try {
        CheckOffset(commands.size(), data_end_);
        const auto expected = aof_->GetExpectedSize();
        if (!expected) throw std::system_error(expected.error(), "querying expected AOF size");
        if (*expected != data_end_) throw std::runtime_error("unexpected AOF write position");
        const auto crc = server_.options().aof.checksum
                             ? checksum::RedisCRC64(std::span<const char>(commands), checksum_)
                             : 0;
        const auto written = co_await aof_->Write(std::span<const char>(commands), data_end_);
        if (!written) throw std::system_error(written.error(), "writing AOF");
        if (*written != commands.size()) throw std::runtime_error("short AOF write");
        data_end_ += commands.size();
        checksum_ = crc;
        ScheduleFlush();
        pending.done = true;
    } catch (...) {
        failed_ = true;
        server_.Fail(std::current_exception());
        pending.done = true;
        throw;
    }
}

void BackupService::Save() {
    server_.CheckHealth();
    const auto& path = server_.options().snapshot.file;
    if (path.empty()) throw std::logic_error("RDB snapshots are disabled");
    Replace(path, snapshot::Encode(server_.store()));
    changes_ = 0;
    last_save_ = std::chrono::steady_clock::now();
}

void BackupService::MaybeSave(std::chrono::steady_clock::time_point now) {
    const auto& config = server_.options().snapshot;
    if (!config.file.empty() && config.interval.count() > 0 && changes_ > 0 && changes_ >= config.threshold &&
        std::chrono::duration_cast<std::chrono::seconds>(now - last_save_) >= config.interval)
        Save();
}
}  // namespace nbkv::server
