#include <gtest/gtest.h>

#include <cstddef>
#include <optional>
#include <resp/resp.hpp>
#include <string>
#include <string_view>
#include <variant>

namespace {
using namespace nbkv::resp;

// Hands the decoder a message one byte at a time, always passing the whole
// buffer as its contract requires, so every fragmentation boundary is tried.
std::optional<Object> DecodeEveryPrefix(std::string_view wire) {
    Decoder decoder;
    for (std::size_t size = 0; size <= wire.size(); ++size) {
        const DecodeResult result = decoder.Decode(wire.substr(0, size));
        if (result.status() == DecodeStatus::kComplete) {
            EXPECT_EQ(size, wire.size()) << "completed before the message ended";
            EXPECT_EQ(result.consumed(), size);
            return result.object();
        }
        EXPECT_EQ(result.status(), DecodeStatus::kInComplete) << "wire=" << wire << " prefix=" << size;
        EXPECT_EQ(result.consumed(), 0U);
        EXPECT_FALSE(result.object().has_value());
    }
    return std::nullopt;
}

const std::string& StringOf(const Object& object) { return std::get<SimpleString>(object.value).value; }

const std::string& ErrorOf(const Object& object) { return std::get<SimpleError>(object.value).value; }

TEST(RespDecoder, ReadsSimpleStrings) {
    Decoder decoder;
    DecodeResult result = decoder.Decode("+OK\r\n");
    ASSERT_EQ(result.status(), DecodeStatus::kComplete);
    ASSERT_TRUE(result.object().has_value());
    EXPECT_EQ(StringOf(*result.object()), "OK");
    EXPECT_EQ(result.consumed(), 5U);

    // A finished message leaves the decoder ready for the next one.
    result = decoder.Decode("+\r\n");
    ASSERT_EQ(result.status(), DecodeStatus::kComplete);
    EXPECT_EQ(StringOf(*result.object()), "");
}

TEST(RespDecoder, ReadsSimpleErrors) {
    Decoder decoder;
    const DecodeResult result = decoder.Decode("-ERR unknown command 'get'\r\n");
    ASSERT_EQ(result.status(), DecodeStatus::kComplete);
    EXPECT_EQ(ErrorOf(*result.object()), "ERR unknown command 'get'");
}

TEST(RespDecoder, ReadsBulkStrings) {
    Decoder decoder;
    DecodeResult result = decoder.Decode("$5\r\nhello\r\n");
    ASSERT_EQ(result.status(), DecodeStatus::kComplete);
    EXPECT_EQ(std::get<BulkString>(result.object()->value).value, std::optional<std::string>{"hello"});
    EXPECT_EQ(result.consumed(), 11U);

    result = decoder.Decode("$0\r\n\r\n");
    ASSERT_EQ(result.status(), DecodeStatus::kComplete);
    EXPECT_EQ(std::get<BulkString>(result.object()->value).value, std::optional<std::string>{""});

    result = decoder.Decode("$-1\r\n");
    ASSERT_EQ(result.status(), DecodeStatus::kComplete);
    EXPECT_EQ(std::get<BulkString>(result.object()->value).value, std::nullopt);

    result = decoder.Decode(std::string_view{"$6\r\na\0b\r\nc\r\n", 12});
    ASSERT_EQ(result.status(), DecodeStatus::kComplete);
    EXPECT_EQ(std::get<BulkString>(result.object()->value).value, std::string("a\0b\r\nc", 6));
}

TEST(RespDecoder, ReadsBulkErrors) {
    Decoder decoder;
    const DecodeResult result = decoder.Decode("!3\r\nERR\r\n");
    ASSERT_EQ(result.status(), DecodeStatus::kComplete);
    EXPECT_EQ(std::get<BulkError>(result.object()->value).value, "ERR");
}

TEST(RespDecoder, ReadsArrays) {
    Decoder decoder;

    DecodeResult result = decoder.Decode("*0\r\n");
    ASSERT_EQ(result.status(), DecodeStatus::kComplete);
    EXPECT_TRUE(std::get<Array>(result.object()->value).values.empty());

    result = decoder.Decode("*3\r\n$3\r\nfoo\r\n-ERR nope\r\n+OK\r\n");
    ASSERT_EQ(result.status(), DecodeStatus::kComplete);
    const Array& array = std::get<Array>(result.object()->value);
    ASSERT_EQ(array.values.size(), 3U);
    EXPECT_EQ(std::get<BulkString>(array.values[0].value).value, std::optional<std::string>{"foo"});
    EXPECT_EQ(ErrorOf(array.values[1]), "ERR nope");
    EXPECT_EQ(StringOf(array.values[2]), "OK");

    result = decoder.Decode("*2\r\n*1\r\n+OK\r\n*0\r\n");
    ASSERT_EQ(result.status(), DecodeStatus::kComplete);
    const Array& nested = std::get<Array>(result.object()->value);
    ASSERT_EQ(nested.values.size(), 2U);
    ASSERT_TRUE(std::holds_alternative<Array>(nested.values[0].value));
    EXPECT_EQ(StringOf(std::get<Array>(nested.values[0].value).values.at(0)), "OK");
    EXPECT_TRUE(std::get<Array>(nested.values[1].value).values.empty());

    result = decoder.Decode("*-1\r\n");
    ASSERT_EQ(result.status(), DecodeStatus::kComplete);
    EXPECT_TRUE(std::holds_alternative<Null>(result.object()->value));
}

TEST(RespDecoder, ReadsEveryPrefixOfAMessage) {
    const std::string_view wires[] = {
        "+OK\r\n",
        "-ERR nope\r\n",
        "$5\r\nhello\r\n",
        "$-1\r\n",
        "!3\r\nERR\r\n",
        "*0\r\n",
        "*3\r\n$3\r\nfoo\r\n-ERR nope\r\n+OK\r\n",
        "*2\r\n*1\r\n+OK\r\n*0\r\n",
        "*-1\r\n",
    };
    for (const std::string_view wire : wires) {
        SCOPED_TRACE(wire);
        EXPECT_TRUE(DecodeEveryPrefix(wire).has_value());
    }
}

TEST(RespDecoder, StopsExactlyAtTheEndOfEachMessage) {
    const std::string input = "*1\r\n+OK\r\n+second\r\n";
    Decoder decoder;

    DecodeResult result = decoder.Decode(input);
    ASSERT_EQ(result.status(), DecodeStatus::kComplete);
    EXPECT_EQ(result.consumed(), 9U);
    EXPECT_EQ(StringOf(std::get<Array>(result.object()->value).values.at(0)), "OK");

    result = decoder.Decode(std::string_view{input}.substr(9));
    ASSERT_EQ(result.status(), DecodeStatus::kComplete);
    EXPECT_EQ(result.consumed(), 9U);
    EXPECT_EQ(StringOf(*result.object()), "second");
}

TEST(RespDecoder, KeepsItsPlaceUntilABulkStringArrives) {
    Decoder decoder;

    DecodeResult result = decoder.Decode("$3\r\nab");
    EXPECT_EQ(result.status(), DecodeStatus::kInComplete);
    EXPECT_EQ(result.consumed(), 0U);

    result = decoder.Decode("$3\r\nabc\r");
    EXPECT_EQ(result.status(), DecodeStatus::kInComplete);

    result = decoder.Decode("$3\r\nabc\r\n");
    ASSERT_EQ(result.status(), DecodeStatus::kComplete);
    EXPECT_EQ(std::get<BulkString>(result.object()->value).value, std::optional<std::string>{"abc"});
}

TEST(RespDecoder, RejectsWhatItDoesNotReadYet) {
    const std::string_view wires[] = {
        ":1\r\n",           // integers are not implemented yet
        "?bad\r\n",         // no such type marker
        "*x\r\n",           // array length is not a number
        "$x\r\n",           // bulk length is not a number
        "!-1\r\n",          // a bulk error cannot be null
        "*-2\r\n",          // only -1 means null
        "$3\r\nabcde\r\n",  // payload is not followed by CRLF
    };
    for (const std::string_view wire : wires) {
        SCOPED_TRACE(wire);
        Decoder decoder;
        const DecodeResult result = decoder.Decode(wire);
        EXPECT_EQ(result.status(), DecodeStatus::kError);
        EXPECT_FALSE(result.error().empty());
        EXPECT_FALSE(result.object().has_value());
    }
}

TEST(RespDecoder, RefusesAnArrayNestedTooDeeply) {
    std::string deep;
    for (int depth = 0; depth < 200; ++depth) {
        deep += "*1\r\n";
    }
    deep += "+x\r\n";

    Decoder decoder;
    const DecodeResult result = decoder.Decode(deep);
    EXPECT_EQ(result.status(), DecodeStatus::kError);
    EXPECT_NE(result.error().find("too deep"), std::string::npos);
}

TEST(RespDecoder, StartsOverAfterAnError) {
    Decoder decoder;
    EXPECT_EQ(decoder.Decode("*x\r\n").status(), DecodeStatus::kError);

    const DecodeResult result = decoder.Decode("+OK\r\n");
    ASSERT_EQ(result.status(), DecodeStatus::kComplete);
    EXPECT_EQ(StringOf(*result.object()), "OK");
}
}  // namespace
