#include <server/server.hpp>
#include <server/store.hpp>

#include <cstring>
#include <limits>
#include <new>
#include <stdexcept>
#include <utility>

namespace nbkv::server {
namespace store {
namespace {
// Doubling from here keeps the bucket count a power of two, so a lookup masks
// instead of dividing.
constexpr std::size_t kInitialBuckets = 64;
}  // namespace

std::uint64_t Table::Hash(std::string_view key) noexcept { return std::hash<std::string_view>{}(key); }

Table::Record* Table::Record::Create(std::string_view key, std::string_view value, std::uint64_t hash,
                                     bool ordered) {
    if (key.size() > std::numeric_limits<std::uint32_t>::max() ||
        value.size() > std::numeric_limits<std::uint32_t>::max())
        throw std::length_error("store record is too large");
    const std::size_t payload = (key.size() + value.size() + 7) & ~std::size_t{7};
    auto* record = static_cast<Record*>(::operator new(sizeof(Record) + payload + (ordered ? sizeof(Links) : 0)));
    record->bucket_next_ = nullptr;
    record->hash_ = hash;
    record->key_size_ = static_cast<std::uint32_t>(key.size());
    record->value_size_ = static_cast<std::uint32_t>(value.size());
    if (!key.empty()) std::memcpy(record->data(), key.data(), key.size());
    if (!value.empty()) std::memcpy(record->data() + key.size(), value.data(), value.size());
    return record;
}

void Table::Record::Destroy(Record* record) noexcept { ::operator delete(record); }

Table::Record* Table::Find(std::string_view key, std::uint64_t hash) const {
    if (buckets_.empty()) return nullptr;
    for (Record* record = buckets_[hash & (buckets_.size() - 1)]; record != nullptr; record = record->bucket_next_)
        if (record->hash_ == hash && record->key_size_ == key.size() &&
            (key.empty() || std::memcmp(record->data(), key.data(), key.size()) == 0))
            return record;
    return nullptr;
}

bool Table::Overwrite(Record* record, std::string_view value) {
    if (record->value_size_ != value.size()) return false;
    if (!value.empty()) std::memcpy(record->data() + record->key_size_, value.data(), value.size());
    return true;
}

Table::Record* Table::Replace(Record* record, std::string_view value) {
    Record* const replacement = Record::Create(record->key(), value, record->hash_, ordered_);
    Record** link = &buckets_[record->hash_ & (buckets_.size() - 1)];
    while (*link != record) link = &(*link)->bucket_next_;
    replacement->bucket_next_ = record->bucket_next_;
    *link = replacement;
    Record::Destroy(record);
    return replacement;
}

Table::Record* Table::Insert(std::string_view key, std::string_view value, std::uint64_t hash) {
    Record* const record = Record::Create(key, value, hash, ordered_);
    if (buckets_.empty()) Grow(kInitialBuckets);
    Record*& chain = buckets_[hash & (buckets_.size() - 1)];
    record->bucket_next_ = chain;
    chain = record;
    if (++size_ > buckets_.size()) Grow(buckets_.size() * 2);
    return record;
}

void Table::Remove(Record* record) noexcept {
    Record** link = &buckets_[record->hash_ & (buckets_.size() - 1)];
    while (*link != record) link = &(*link)->bucket_next_;
    *link = record->bucket_next_;
    Record::Destroy(record);
    --size_;
}

void Table::Grow(std::size_t buckets) {
    std::vector<Record*> table(buckets, nullptr);
    for (Record* head : buckets_) {
        while (head != nullptr) {
            Record* const next = head->bucket_next_;
            Record*& chain = table[head->hash_ & (buckets - 1)];
            head->bucket_next_ = chain;
            chain = head;
            head = next;
        }
    }
    buckets_.swap(table);
}

void Table::Clear() noexcept {
    for (Record* head : buckets_) {
        while (head != nullptr) {
            Record* const next = head->bucket_next_;
            Record::Destroy(head);
            head = next;
        }
    }
    buckets_.clear();
    size_ = 0;
}

void Table::SwapTable(Table& other) noexcept {
    buckets_.swap(other.buckets_);
    std::swap(size_, other.size_);
}

// -------- NoEvictionStore --------

std::optional<std::string_view> NoEvictionStore::Get(std::string_view key) {
    Record* const record = Find(key);
    return record != nullptr ? std::optional(record->value()) : std::nullopt;
}

bool NoEvictionStore::Exists(std::string_view key) const { return Find(key) != nullptr; }

void NoEvictionStore::Set(std::string_view key, std::string_view value) {
    const auto hash = Hash(key);
    if (Record* const record = Find(key, hash)) {
        if (!Overwrite(record, value)) Replace(record, value);
        return;
    }
    Insert(key, value, hash);
}

bool NoEvictionStore::Erase(std::string_view key) {
    Record* const record = Find(key);
    if (record == nullptr) return false;
    Remove(record);
    return true;
}

std::optional<std::string_view> NoEvictionStore::Victim(std::string_view) const { return std::nullopt; }

void NoEvictionStore::Swap(Store& other) {
    if (auto* typed = dynamic_cast<NoEvictionStore*>(&other)) SwapTable(*typed);
}

void NoEvictionStore::ForEach(const Visitor& visit) const {
    VisitRecords([&visit](const Record& record) { visit(record.key(), record.value()); });
}

// -------- LRUStore --------

void LRUStore::PushNewest(Record* record) noexcept {
    auto& links = record->links();
    links.older = newest_;
    links.newer = nullptr;
    if (newest_ != nullptr) newest_->links().newer = record; else oldest_ = record;
    newest_ = record;
}

void LRUStore::Unlink(Record* record) noexcept {
    auto& links = record->links();
    if (links.older != nullptr) links.older->links().newer = links.newer; else oldest_ = links.newer;
    if (links.newer != nullptr) links.newer->links().older = links.older; else newest_ = links.older;
}

void LRUStore::Promote(Record* record) noexcept {
    if (record == newest_) return;
    Unlink(record);
    PushNewest(record);
}

std::optional<std::string_view> LRUStore::Get(std::string_view key) {
    Record* const record = Find(key);
    if (record == nullptr) return std::nullopt;
    Promote(record);
    return record->value();
}

bool LRUStore::Exists(std::string_view key) const { return Find(key) != nullptr; }

void LRUStore::Set(std::string_view key, std::string_view value) {
    const auto hash = Hash(key);
    if (Record* record = Find(key, hash)) {
        if (Overwrite(record, value)) {
            Promote(record);
        } else {
            Unlink(record);
            record = Replace(record, value);
            PushNewest(record);
        }
        return;
    }
    // Records never move, so the victim's key stays valid until the insertion
    // has linked the new record.
    const std::optional<std::string_view> victim =
        capacity_ != 0 && size_ >= capacity_ ? std::optional(oldest_->key()) : std::nullopt;
    PushNewest(Insert(key, value, hash));
    if (victim) Erase(*victim);
}

bool LRUStore::Erase(std::string_view key) {
    Record* const record = Find(key);
    if (record == nullptr) return false;
    Unlink(record);
    Remove(record);
    return true;
}

std::optional<std::string_view> LRUStore::Victim(std::string_view key) const {
    if (capacity_ == 0 || size_ < capacity_ || Exists(key)) return std::nullopt;
    return oldest_->key();
}

void LRUStore::Swap(Store& other) {
    if (auto* typed = dynamic_cast<LRUStore*>(&other)) {
        SwapTable(*typed);
        std::swap(newest_, typed->newest_);
        std::swap(oldest_, typed->oldest_);
        std::swap(capacity_, typed->capacity_);
    }
}

void LRUStore::ForEach(const Visitor& visit) const {
    for (const Record* record = oldest_; record != nullptr; record = record->links().newer)
        visit(record->key(), record->value());
}
}  // namespace store

StoreService::StoreService(Server& server) {
    const auto& options = server.options();
    if (options.maxmemory_policy == MaxmemoryPolicy::kAllKeysLru)
        policy_ = std::make_unique<store::LRUStore>(options.max_entries);
    else
        policy_ = std::make_unique<store::NoEvictionStore>();
}
}  // namespace nbkv::server
