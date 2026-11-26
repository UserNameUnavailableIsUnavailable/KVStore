#include <gtest/gtest.h>

#include <algorithm>
#include <server/server.hpp>
#include <vector>

using namespace nbkv::server;

TEST(Store, UnlimitedByDefaultAndBinarySafe) {
    Server server;
    for (int i = 0; i < 1000; ++i) server.store().Set(std::to_string(i), "value");
    const std::string key("k\0y", 3), value("v\0l", 3);
    server.store().Set(key, value);
    ASSERT_TRUE(server.store().Get(key).has_value());
    EXPECT_EQ(*server.store().Get(key), value);
    EXPECT_EQ(server.store().size(), 1001U);
    EXPECT_TRUE(server.store().Erase(key));
    EXPECT_FALSE(server.store().Erase(key));
    EXPECT_FALSE(server.store().Get(key).has_value());
}

TEST(Store, GetAndSetRefreshRecency) {
    Server server({.max_entries = 2, .maxmemory_policy = MaxmemoryPolicy::kAllKeysLru});
    auto& store = server.store();
    store.Set("a", "1");
    store.Set("b", "2");
    ASSERT_TRUE(store.Get("a").has_value());
    EXPECT_EQ(store.EvictionFor("c"), "b");
    store.Set("c", "3");
    EXPECT_FALSE(store.Exists("b"));
    store.Set("a", "updated");
    store.Set("d", "4");
    EXPECT_FALSE(store.Exists("c"));
    EXPECT_EQ(*store.Get("a"), "updated");
    EXPECT_EQ(store.size(), 2U);
}

TEST(Store, VisitingAndCheckingDoNotTouchRecency) {
    Server server({.max_entries = 2, .maxmemory_policy = MaxmemoryPolicy::kAllKeysLru});
    server.store().Set("a", "1");
    server.store().Set("b", "2");
    EXPECT_TRUE(server.store().Exists("a"));
    std::vector<std::string> keys;
    server.store().ForEach([&](const auto& key, const auto&) { keys.emplace_back(key); });
    EXPECT_EQ(keys, (std::vector<std::string>{"a", "b"}));
    server.store().Set("c", "3");
    EXPECT_FALSE(server.store().Exists("a"));
    EXPECT_EQ(server.store().size(), 2U);
}

TEST(Store, NoEvictionIgnoresEntryLimitAndKeepsEverything) {
    Server server({.max_entries = 2});
    auto& store = server.store();
    store.Set("a", "1");
    store.Set("b", "2");
    ASSERT_TRUE(store.Get("a").has_value());
    store.Set("a", "updated");
    EXPECT_FALSE(store.EvictionFor("c"));
    store.Set("c", "3");
    EXPECT_EQ(store.size(), 3U);
    // This policy keeps no order, so only membership is promised.
    std::vector<std::string> keys;
    store.ForEach([&](const auto& key, const auto&) { keys.emplace_back(key); });
    std::sort(keys.begin(), keys.end());
    EXPECT_EQ(keys, (std::vector<std::string>{"a", "b", "c"}));
    EXPECT_EQ(*store.Get("a"), "updated");
    EXPECT_TRUE(store.Exists("b"));
    EXPECT_TRUE(store.Exists("c"));
}

TEST(Store, EnabledLruWithZeroLimitIsUnlimitedAndTracksRecency) {
    Server server({.maxmemory_policy = MaxmemoryPolicy::kAllKeysLru});
    auto& store = server.store();
    store.Set("a", "1");
    store.Set("b", "2");
    ASSERT_TRUE(store.Get("a").has_value());
    store.Set("c", "3");
    EXPECT_FALSE(store.EvictionFor("d"));
    EXPECT_EQ(store.size(), 3U);
    std::vector<std::string> keys;
    store.ForEach([&](const auto& key, const auto&) { keys.emplace_back(key); });
    EXPECT_EQ(keys, (std::vector<std::string>{"b", "a", "c"}));
}

TEST(Store, EveryInsertedKeyStaysFindableAcrossRehashes) {
    Server server;
    auto& store = server.store();
    constexpr int kKeys = 5000;
    for (int i = 0; i < kKeys; ++i) store.Set("key:" + std::to_string(i), std::to_string(i));
    EXPECT_EQ(store.size(), static_cast<std::size_t>(kKeys));
    for (int i = 0; i < kKeys; ++i) {
        const auto value = store.Get("key:" + std::to_string(i));
        ASSERT_TRUE(value.has_value()) << i;
        EXPECT_EQ(*value, std::to_string(i));
    }
    // Every other key goes; the survivors must still be reachable.
    for (int i = 0; i < kKeys; i += 2) EXPECT_TRUE(store.Erase("key:" + std::to_string(i)));
    EXPECT_EQ(store.size(), static_cast<std::size_t>(kKeys / 2));
    for (int i = 0; i < kKeys; ++i) {
        ASSERT_EQ(store.Get("key:" + std::to_string(i)).has_value(), i % 2 == 1) << i;
    }
    std::vector<std::string> keys;
    store.ForEach([&](const auto& key, const auto&) { keys.emplace_back(key); });
    std::vector<std::string> expected;
    for (int i = 1; i < kKeys; i += 2) expected.push_back("key:" + std::to_string(i));
    std::sort(keys.begin(), keys.end());
    std::sort(expected.begin(), expected.end());
    EXPECT_EQ(keys, expected);
}

TEST(Store, OverwritingWithADifferentSizeKeepsTheRecordInPlace) {
    Server server({.max_entries = 3, .maxmemory_policy = MaxmemoryPolicy::kAllKeysLru});
    auto& store = server.store();
    store.Set("a", "1");
    store.Set("b", "2");
    store.Set("c", "3");
    // Growing and shrinking both rebuild the record; neither may disturb the
    // order list the cap depends on.
    store.Set("a", std::string(4096, 'x'));
    EXPECT_EQ(*store.Get("a"), std::string(4096, 'x'));
    store.Set("b", "");
    EXPECT_EQ(*store.Get("b"), "");
    // "a" was just written, "b" too, so "c" is now the victim.
    EXPECT_EQ(store.EvictionFor("d"), "c");
    store.Set("d", "4");
    EXPECT_FALSE(store.Exists("c"));
    EXPECT_EQ(*store.Get("a"), std::string(4096, 'x'));
    EXPECT_EQ(*store.Get("b"), "");
    EXPECT_EQ(*store.Get("d"), "4");
    std::vector<std::string> keys;
    store.ForEach([&](const auto& key, const auto&) { keys.emplace_back(key); });
    EXPECT_EQ(keys, (std::vector<std::string>{"a", "b", "d"}));
}

TEST(Store, SwapExchangesBothSides) {
    Server server;
    auto& first = server.store();
    first.Set("a", "1");
    first.Set("b", "2");
    StoreService second(server);
    second.Set("c", "3");
    first.Swap(second);
    EXPECT_EQ(first.size(), 1U);
    EXPECT_EQ(*first.Get("c"), "3");
    EXPECT_FALSE(first.Exists("a"));
    EXPECT_EQ(second.size(), 2U);
    EXPECT_EQ(*second.Get("a"), "1");
    EXPECT_EQ(*second.Get("b"), "2");
    std::vector<std::string> keys;
    second.ForEach([&](const auto& key, const auto&) { keys.emplace_back(key); });
    std::sort(keys.begin(), keys.end());
    EXPECT_EQ(keys, (std::vector<std::string>{"a", "b"}));
}
