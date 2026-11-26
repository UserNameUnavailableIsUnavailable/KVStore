#pragma once

#include <chrono>
#include <cstdint>
#include <filesystem>
#include <memory>
#include <nbio/async/task.hpp>
#include <nbio/fs/file_stream_service.hpp>
#include <string_view>

namespace nbkv::server {
class Server;

struct AofConfig {
    std::filesystem::path file;
    bool checksum = true;

    std::filesystem::path MetadataPath() const {
        if (file.empty()) return {};
        return file.parent_path() / (file.stem().string() + ".metadata" + file.extension().string());
    }
    std::filesystem::path InitializationPath() const {
        return file.empty() ? std::filesystem::path{} : std::filesystem::path(file.string() + ".initializing");
    }
    std::filesystem::path SpareMetadataPath() const {
        return file.empty() ? std::filesystem::path{} : std::filesystem::path(MetadataPath().string() + ".spare");
    }
};

struct SaveConfig {
    std::filesystem::path file = "dump.rdb";
    std::chrono::seconds interval{60};
    std::size_t threshold = 100;
};

class BackupService {
   public:
    explicit BackupService(Server& server) : server_(server) {}
    ~BackupService() noexcept;
    BackupService(const BackupService&) = delete;
    BackupService& operator=(const BackupService&) = delete;

    nbio::async::Task<void> Load();
    nbio::async::Task<void> Append(std::string_view commands);
    nbio::async::Task<void> FlushLoop();
    void FlushMetadata();
    void Save();
    void Changed() noexcept { ++changes_; }
    void MaybeSave(std::chrono::steady_clock::time_point now = std::chrono::steady_clock::now());

   private:
    struct FlushReady;
    void OpenMetadataFiles();
    void ScheduleFlush();
    Server& server_;
    std::unique_ptr<nbio::fs::File> aof_lock_;
    std::unique_ptr<nbio::fs::FileStreamService> aof_;
    std::unique_ptr<nbio::fs::File> metadata_;
    std::unique_ptr<nbio::fs::File> spare_metadata_;
    nbio::async::Coroutine flush_waiter_;
    std::uint64_t checksum_ = 0;
    std::uint64_t data_end_ = 0;
    std::size_t changes_ = 0;
    std::chrono::steady_clock::time_point last_save_ = std::chrono::steady_clock::now();
    bool loaded_ = false;
    bool failed_ = false;
    bool dirty_ = false;
};
}  // namespace nbkv::server
