#include <gtest/gtest.h>

#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <optional>
#include <resp/resp.hpp>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace {
using namespace nbkv::resp;

void ExpectEncodings(const Object& object, std::string_view expected) {
    ASSERT_FALSE(expected.empty());
    EXPECT_EQ(Encode(object), expected);

    std::vector<char> exact(expected.size() + 2, '#');
    const auto exact_size = Encode(object, std::span(exact).subspan(1, expected.size()));
    ASSERT_EQ(exact_size, expected.size());
    EXPECT_EQ(std::string_view(exact.data() + 1, exact_size), expected);
    EXPECT_EQ(exact.front(), '#');
    EXPECT_EQ(exact.back(), '#');

    std::vector<char> larger(expected.size() + 8, '#');
    const auto larger_size = Encode(object, std::span(larger).subspan(1));
    ASSERT_EQ(larger_size, expected.size());
    EXPECT_EQ(std::string_view(larger.data() + 1, larger_size), expected);
    EXPECT_EQ(larger.front(), '#');
    EXPECT_TRUE(std::all_of(larger.begin() + 1 + larger_size, larger.end(), [](char ch) { return ch == '#'; }));

    for (std::size_t capacity = 0; capacity < expected.size(); ++capacity) {
        SCOPED_TRACE(capacity);
        std::vector<char> short_buffer(expected.size() + 2, '#');
        EXPECT_EQ(Encode(object, std::span(short_buffer).subspan(1, capacity)), 0U);
        EXPECT_EQ(short_buffer.front(), '#');
        EXPECT_TRUE(
            std::all_of(short_buffer.begin() + 1 + capacity, short_buffer.end(), [](char ch) { return ch == '#'; }));
    }
}

Object NestedArrays(std::size_t depth) {
    Object object(SimpleString{"x"});
    while (depth > 0) {
        --depth;
        Array array;
        array.values.push_back(std::move(object));
        object = Object(std::move(array));
    }
    return object;
}

TEST(RespEncoder, EncodesStringsErrorsAndNulls) {
    ExpectEncodings(Object(SimpleString{"OK"}), "+OK\r\n");
    ExpectEncodings(Object(SimpleString{""}), "+\r\n");
    ExpectEncodings(Object(SimpleError{"ERR nope"}), "-ERR nope\r\n");
    ExpectEncodings(Object(BulkString{std::nullopt}), "$-1\r\n");
    ExpectEncodings(Object(BulkString{std::string{}}), "$0\r\n\r\n");
    ExpectEncodings(Object(BulkError{"ERR"}), "!3\r\nERR\r\n");
    ExpectEncodings(Object(Null{}), "*-1\r\n");

    const std::string binary("a\0b\r\nc", 6);
    ExpectEncodings(Object(BulkString{binary}), "$6\r\n" + binary + "\r\n");
    ExpectEncodings(Object(BulkError{binary}), "!6\r\n" + binary + "\r\n");
    const std::string value(128, 'x');
    ExpectEncodings(Object(BulkString{value}), "$128\r\n" + value + "\r\n");
}

TEST(RespEncoder, EncodesIntegerLimitsAndNestedArrays) {
    ExpectEncodings(Object(Integer{0}), ":0\r\n");
    ExpectEncodings(Object(Integer{-42}), ":-42\r\n");
    ExpectEncodings(Object(Integer{std::numeric_limits<std::int64_t>::min()}), ":-9223372036854775808\r\n");
    ExpectEncodings(Object(Integer{std::numeric_limits<std::int64_t>::max()}), ":9223372036854775807\r\n");
    ExpectEncodings(Object(Array{}), "*0\r\n");

    Array inner;
    inner.values.emplace_back(SimpleString{"OK"});
    inner.values.emplace_back(BulkString{std::string("a\0b", 3)});
    Array outer;
    outer.values.emplace_back(std::move(inner));
    outer.values.emplace_back(Integer{-3});
    ExpectEncodings(Object(std::move(outer)), std::string("*2\r\n*2\r\n+OK\r\n$3\r\na\0b\r\n:-3\r\n", 27));

    Array many;
    for (int i = 0; i < 10; ++i) many.values.emplace_back(SimpleString{""});
    ExpectEncodings(Object(std::move(many)), "*10\r\n+\r\n+\r\n+\r\n+\r\n+\r\n+\r\n+\r\n+\r\n+\r\n+\r\n");
}

TEST(RespEncoder, EmptyAndUndersizedBuffersReturnZero) {
    const Object object(SimpleString{"OK"});
    EXPECT_EQ(Encode(object, std::span<char>{}), 0U);
    std::array<char, 4> buffer{};
    EXPECT_EQ(Encode(object, buffer), 0U);
}

TEST(RespEncoder, WritesMultipleObjectsIntoSuccessiveSubspans) {
    std::array<char, 32> buffer;
    buffer.fill('#');
    std::size_t written = Encode(Object(SimpleString{"OK"}), std::span(buffer).subspan(1));
    ASSERT_EQ(written, 5U);
    written += Encode(Object(Integer{42}), std::span(buffer).subspan(1 + written));
    ASSERT_EQ(written, 10U);
    written += Encode(Object(BulkString{std::nullopt}), std::span(buffer).subspan(1 + written));
    ASSERT_EQ(written, 15U);
    EXPECT_EQ(std::string_view(buffer.data() + 1, written), "+OK\r\n:42\r\n$-1\r\n");
    EXPECT_EQ(buffer.front(), '#');
    EXPECT_TRUE(std::all_of(buffer.begin() + 1 + written, buffer.end(), [](char ch) { return ch == '#'; }));
}

TEST(RespEncoder, InvalidObjectsThrowEvenWhenTheBufferIsTooSmall) {
    const Object invalid_line(SimpleString{"bad\r\nline"});
    const Object unsupported(Boolean{true});
    Array array;
    array.values.emplace_back(SimpleString{"prefix"});
    array.values.emplace_back(Boolean{true});
    const Object invalid_nested(std::move(array));
    std::array<char, 64> buffer{};
    for (const Object* object : {&invalid_line, &unsupported, &invalid_nested}) {
        EXPECT_THROW(Encode(*object), std::invalid_argument);
        EXPECT_THROW(Encode(*object, std::span(buffer)), std::invalid_argument);
        EXPECT_THROW(Encode(*object, std::span<char>{}), std::invalid_argument);
    }
}

TEST(RespEncoder, RetainsTheExistingNestingLimit) {
    std::string expected;
    for (int i = 0; i < 128; ++i) expected += "*1\r\n";
    expected += "+x\r\n";
    ExpectEncodings(NestedArrays(128), expected);

    const auto too_deep = NestedArrays(129);
    std::array<char, 1024> buffer{};
    EXPECT_THROW(Encode(too_deep), std::invalid_argument);
    EXPECT_THROW(Encode(too_deep, std::span(buffer)), std::invalid_argument);
    EXPECT_THROW(Encode(too_deep, std::span<char>{}), std::invalid_argument);
}
}  // namespace
