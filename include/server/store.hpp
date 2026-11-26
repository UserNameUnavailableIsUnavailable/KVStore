#pragma once

#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <optional>
#include <string_view>
#include <vector>

namespace nbkv::server {

// What the store does once MAX_ENTRIES is reached. Only the LRU policy keeps an
// order of its records, and only it ever evicts.
enum class MaxmemoryPolicy {
    kNoEviction,
    kAllKeysLru,
};

class Server;

// The stores the server's StoreService delegates to, one per eviction policy.
namespace store {

// What a caller needs from a store, whatever it does about capacity.
class Store {
   public:
    using Visitor = std::function<void(std::string_view key, std::string_view value)>;

    Store() = default;
    Store(const Store&) = delete;
    Store& operator=(const Store&) = delete;
    virtual ~Store() = default;

    // The value of `key`, or nothing. The view stays valid until that record is
    // overwritten with a differently sized value, evicted, or erased.
    virtual std::optional<std::string_view> Get(std::string_view key) = 0;
    virtual bool Exists(std::string_view key) const = 0;
    virtual void Set(std::string_view key, std::string_view value) = 0;
    virtual bool Erase(std::string_view key) = 0;
    // The key inserting `key` would evict, if this policy evicts at all.
    virtual std::optional<std::string_view> Victim(std::string_view key) const = 0;
    virtual std::size_t size() const noexcept = 0;
    // Exchanges the contents of two stores that share a policy.
    virtual void Swap(Store& other) = 0;
    // The order is the policy's; see each store.
    virtual void ForEach(const Visitor& visit) const = 0;
};

// The hash table both policies build on.
//
// A record is one allocation: a header, the key bytes, the value bytes and --
// only for a policy that keeps an order -- the two links that order needs. The
// buckets chain records directly, so a lookup is two dependent memory accesses,
// and for records small enough the bucket's hash, the key comparison and the
// value all arrive in the same cache line.
class Table : public Store {
   public:
    std::size_t size() const noexcept override { return size_; }

   protected:
    class Record;

    explicit Table(bool ordered) noexcept : ordered_(ordered) {}
    ~Table() = default;  // a policy frees its records before this runs

    // Visits every record in bucket order, which changes on a rehash. Policies
    // that keep an order visit through it instead.
    template <typename F>
    void VisitRecords(F&& visit) const {
        for (const Record* head : buckets_)
            for (const Record* record = head; record != nullptr; record = record->bucket_next_) visit(*record);
    }

    static std::uint64_t Hash(std::string_view key) noexcept;
    Record* Find(std::string_view key, std::uint64_t hash) const;
    Record* Find(std::string_view key) const { return Find(key, Hash(key)); }
    // Overwrites in place; false when the value no longer fits the record.
    static bool Overwrite(Record* record, std::string_view value);
    // Swaps `record` for a fresh one holding `value`, keeping the bucket chain
    // intact, and returns the new record. The old one is destroyed, so the
    // caller must have taken it out of its order structure first.
    Record* Replace(Record* record, std::string_view value);
    // Adds a record for a key that is not in the table yet.
    Record* Insert(std::string_view key, std::string_view value, std::uint64_t hash);
    // Unlinks from its bucket and frees; the caller has dealt with any order.
    void Remove(Record* record) noexcept;
    void Grow(std::size_t buckets);
    void Clear() noexcept;
    void SwapTable(Table& other) noexcept;

    bool ordered_;
    std::vector<Record*> buckets_;  // power-of-two length; empty until the first insert
    std::size_t size_ = 0;

    class Record {
       public:
        struct Links {
            Record* newer;
            Record* older;
        };

        std::string_view key() const noexcept { return {data(), key_size_}; }
        std::string_view value() const noexcept { return {data() + key_size_, value_size_}; }

        // Only a record created by an ordered table owns these.
        Links& links() noexcept {
            return *reinterpret_cast<Links*>(const_cast<char*>(data()) + padded_payload());
        }
        const Links& links() const noexcept {
            return *reinterpret_cast<const Links*>(data() + padded_payload());
        }

       private:
        friend class Table;

        static Record* Create(std::string_view key, std::string_view value, std::uint64_t hash, bool ordered);
        static void Destroy(Record* record) noexcept;
        // The links start at an eight-byte boundary past the key and value.
        std::size_t padded_payload() const noexcept {
            return (static_cast<std::size_t>(key_size_) + value_size_ + 7) & ~std::size_t{7};
        }
        const char* data() const noexcept { return reinterpret_cast<const char*>(this + 1); }
        char* data() noexcept { return reinterpret_cast<char*>(this + 1); }

        Record* bucket_next_ = nullptr;
        std::uint64_t hash_ = 0;
        std::uint32_t key_size_ = 0;
        std::uint32_t value_size_ = 0;
    };
};

// Keeps everything that is inserted: no cap, no order, no links in its records.
class NoEvictionStore final : public Table {
   public:
    NoEvictionStore() noexcept : Table(/*ordered=*/false) {}
    ~NoEvictionStore() override { Clear(); }

    std::optional<std::string_view> Get(std::string_view key) override;
    bool Exists(std::string_view key) const override;
    void Set(std::string_view key, std::string_view value) override;
    bool Erase(std::string_view key) override;
    std::optional<std::string_view> Victim(std::string_view key) const override;
    void Swap(Store& other) override;
    // Bucket order, which is not an order the caller can rely on.
    void ForEach(const Visitor& visit) const override;
};

// Evicts the least recently used key once `capacity` keys are held; a capacity
// of 0 tracks recency but never evicts.
class LRUStore final : public Table {
   public:
    explicit LRUStore(std::size_t capacity) noexcept : Table(/*ordered=*/true), capacity_(capacity) {}
    ~LRUStore() override { Clear(); }

    std::optional<std::string_view> Get(std::string_view key) override;
    bool Exists(std::string_view key) const override;
    void Set(std::string_view key, std::string_view value) override;
    bool Erase(std::string_view key) override;
    std::optional<std::string_view> Victim(std::string_view key) const override;
    void Swap(Store& other) override;
    // Least recently used first.
    void ForEach(const Visitor& visit) const override;

   private:
    void PushNewest(Record* record) noexcept;
    void Unlink(Record* record) noexcept;
    void Promote(Record* record) noexcept;

    Record* newest_ = nullptr;
    Record* oldest_ = nullptr;
    std::size_t capacity_ = 0;
};
}  // namespace store

// What the server talks to: forwards to the store the configuration selected.
class StoreService {
   public:
    explicit StoreService(Server& server);
    StoreService(const StoreService&) = delete;
    StoreService& operator=(const StoreService&) = delete;

    std::optional<std::string_view> Get(std::string_view key) { return policy_->Get(key); }
    bool Exists(std::string_view key) const { return policy_->Exists(key); }
    void Set(std::string_view key, std::string_view value) { policy_->Set(key, value); }
    bool Erase(std::string_view key) { return policy_->Erase(key); }
    std::optional<std::string_view> EvictionFor(std::string_view key) const { return policy_->Victim(key); }
    std::size_t size() const noexcept { return policy_->size(); }
    void Swap(StoreService& other) { policy_->Swap(*other.policy_); }

    template <typename F>
    void ForEach(F&& f) const {
        policy_->ForEach([&f](std::string_view key, std::string_view value) { f(key, value); });
    }

   private:
    std::unique_ptr<store::Store> policy_;
};
}  // namespace nbkv::server
