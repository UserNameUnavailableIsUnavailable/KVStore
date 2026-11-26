#include <checksum/checksum.hpp>
#include <chrono>
#include <cstdint>
#include <limits>
#include <server/snapshot.hpp>
#include <server/store.hpp>
#include <span>
#include <stdexcept>

namespace nbkv::server::snapshot {
namespace {
void Length(std::string& bytes, std::uint64_t size) {
    if (size < 64) {
        bytes += static_cast<char>(size);
    } else if (size < 16384) {
        bytes += static_cast<char>(0x40 | (size >> 8));
        bytes += static_cast<char>(size);
    } else {
        const int width = size <= UINT32_MAX ? 4 : 8;
        bytes += static_cast<char>(width == 4 ? 0x80 : 0x81);
        for (int i = width - 1; i >= 0; --i) bytes += static_cast<char>(size >> (i * 8));
    }
}

void String(std::string& bytes, std::string_view value) {
    Length(bytes, value.size());
    bytes += value;
}

class Reader {
   public:
    explicit Reader(std::string_view bytes) : bytes_(bytes) {}
    bool empty() const { return bytes_.empty(); }
    std::uint8_t Byte() {
        if (empty()) throw std::runtime_error("truncated RDB");
        const auto byte = static_cast<std::uint8_t>(bytes_.front());
        bytes_.remove_prefix(1);
        return byte;
    }
    std::uint64_t Number(int width, bool little_endian) {
        std::uint64_t value = 0;
        for (int i = 0; i < width; ++i) {
            const int shift = (little_endian ? i : width - i - 1) * 8;
            value |= static_cast<std::uint64_t>(Byte()) << shift;
        }
        return value;
    }
    std::uint64_t Length() {
        const auto header = Byte();
        if (header < 0x40) return header;
        if (header < 0x80) return (static_cast<std::uint64_t>(header & 0x3f) << 8) | Byte();
        if (header == 0x80 || header == 0x81) return Number(header == 0x80 ? 4 : 8, false);
        throw std::runtime_error("unsupported RDB length encoding");
    }
    std::string String() {
        const auto size = Length();
        if (size > bytes_.size()) throw std::runtime_error("truncated RDB string");
        std::string result(bytes_.substr(0, size));
        bytes_.remove_prefix(size);
        return result;
    }

   private:
    std::string_view bytes_;
};
}  // namespace

std::string Encode(const StoreService& store) {
    std::string bytes = "REDIS0006";
    bytes += static_cast<char>(0xfe);
    Length(bytes, 0);
    bytes += static_cast<char>(0xfb);
    Length(bytes, store.size());
    Length(bytes, 0);
    store.ForEach([&](const auto& key, const auto& value) {
        bytes += '\0';
        String(bytes, key);
        String(bytes, value);
    });
    bytes += static_cast<char>(0xff);
    const auto crc = checksum::RedisCRC64(std::span<const char>(bytes));
    for (int i = 0; i < 8; ++i) bytes += static_cast<char>(crc >> (i * 8));
    return bytes;
}

Entries Decode(std::string_view bytes) {
    if (bytes.size() < 18 || !bytes.starts_with("REDIS0006"))
        throw std::runtime_error("unsupported or truncated RDB header (expected REDIS0006)");
    Reader footer(bytes.substr(bytes.size() - 8));
    const auto stored = footer.Number(8, true);
    bytes.remove_suffix(8);
    if (stored != checksum::RedisCRC64(std::span<const char>(bytes))) throw std::runtime_error("RDB checksum mismatch");
    Reader reader(bytes.substr(9));
    Entries entries;
    while (!reader.empty()) {
        auto op = reader.Byte();
        if (op == 0xff) {
            if (!reader.empty()) throw std::runtime_error("trailing RDB data");
            return entries;
        }
        if (op == 0xfa) {
            reader.String();
            reader.String();
            continue;
        }
        if (op == 0xfe) {
            if (reader.Length() != 0) throw std::runtime_error("only RDB database 0 is supported");
            continue;
        }
        if (op == 0xfb) {
            reader.Length();
            reader.Length();
            continue;
        }
        bool expired = false;
        if (op == 0xfc || op == 0xfd) {
            const auto deadline = reader.Number(op == 0xfc ? 8 : 4, true);
            const auto now = std::chrono::system_clock::now().time_since_epoch();
            const auto now_count = op == 0xfc ? std::chrono::duration_cast<std::chrono::milliseconds>(now).count()
                                              : std::chrono::duration_cast<std::chrono::seconds>(now).count();
            expired = deadline <= static_cast<std::uint64_t>(now_count);
            if (!expired) throw std::runtime_error("live expiring RDB entries require TTL support");
            op = reader.Byte();
        }
        if (op != 0) throw std::runtime_error("only RDB string entries are supported");
        auto key = reader.String();
        auto value = reader.String();
        if (!expired) entries.emplace_back(std::move(key), std::move(value));
    }
    throw std::runtime_error("RDB EOF marker is missing");
}
}  // namespace nbkv::server::snapshot
