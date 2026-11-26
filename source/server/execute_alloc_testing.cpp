#include <gtest/gtest.h>

#include <cstddef>
#include <optional>
#include <server/execute.hpp>
#include <server/server.hpp>
#include <string>
#include <utility>

namespace {
thread_local bool recording = false;
thread_local std::size_t allocations = 0;

struct RecordAllocations {
    RecordAllocations() {
        allocations = 0;
        recording = true;
    }
    ~RecordAllocations() { recording = false; }
};
}  // namespace

extern "C" void* __real__Znwm(std::size_t size);
extern "C" void* __wrap__Znwm(std::size_t size) {
    if (recording) ++allocations;
    return __real__Znwm(size);
}

namespace nbkv::server {
namespace {
TEST(ExecuteAllocations, ValidatingCommandsDoesNotCopyOrAllocateArguments) {
    const std::string key(4096, 'K');
    const std::string value(4096, 'V');
    const auto get = resp::Command({"gEt", key});
    const auto set = resp::Command({"sEt", key, value});
    const auto del = resp::Command({"dEl", key, key});
    resp::Array simple;
    simple.values.emplace_back(resp::SimpleString{"GeT"});
    simple.values.emplace_back(resp::SimpleString{key});
    const resp::Object simple_get(std::move(simple));

    for (const auto* command : {&get, &set, &del, &simple_get}) {
        std::optional<std::string> error;
        std::size_t count;
        {
            RecordAllocations record;
            error = ExecuteService::Validate(*command);
            count = allocations;
        }
        EXPECT_FALSE(error);
        EXPECT_EQ(count, 0U);
    }
}

TEST(ExecuteAllocations, MissingGetAndMemoryOnlyDeleteDoNotAllocate) {
    Server server;
    const std::string key(4096, 'K');
    const auto get = resp::Command({"gEt", key});
    const auto del = resp::Command({"dEl", key});
    auto execute = [&](const resp::Object& command, std::size_t& count) {
        std::optional<resp::Object> result;
        {
            RecordAllocations record;
            result.emplace(server.execute().Execute(command));
            count = allocations;
        }
        return std::move(*result);
    };

    std::size_t count;
    const auto missing = execute(get, count);
    EXPECT_EQ(count, 0U);
    const auto* bulk = std::get_if<resp::BulkString>(&missing.value);
    ASSERT_NE(bulk, nullptr);
    EXPECT_FALSE(bulk->value);

    server.store().Set(key, "value");
    const auto removed = execute(del, count);
    EXPECT_EQ(count, 0U);
    const auto* integer = std::get_if<resp::Integer>(&removed.value);
    ASSERT_NE(integer, nullptr);
    EXPECT_EQ(integer->value, 1);
}

TEST(ExecuteAllocations, MemoryOnlySetAllocatesOnceWhenTheKeyIsNew) {
    Server server;
    // Size the index first so the count below is about the command, not about
    // the bucket array the first insertion allocates.
    server.store().Set("warmup", "1");
    const std::string key(4096, 'K');
    const std::string value(4096, 'V');
    const auto set = resp::Command({"sEt", key, value});
    std::optional<resp::Object> result;
    std::size_t creating;
    {
        RecordAllocations record;
        result.emplace(server.execute().Execute(set));
        creating = allocations;
    }
    // One record: its header, the key and the value.
    EXPECT_EQ(creating, 1U);
    ASSERT_TRUE(result);
    EXPECT_TRUE(std::holds_alternative<resp::SimpleString>(result->value));
    ASSERT_TRUE(server.store().Get(key).has_value());
    EXPECT_EQ(*server.store().Get(key), value);

    std::size_t overwriting;
    {
        RecordAllocations record;
        result.emplace(server.execute().Execute(set));
        overwriting = allocations;
    }
    EXPECT_EQ(overwriting, 0U);  // the record already holds the bytes
}
}  // namespace
}  // namespace nbkv::server
