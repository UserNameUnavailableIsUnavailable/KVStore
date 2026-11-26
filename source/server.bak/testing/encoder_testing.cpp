// Writing a reply is the hottest thing the server does: a benchmark at a
// hundred connections spends more time turning answers into bytes than it does
// answering. So there are two writers for one format -- the coroutine that can
// stop half way through a reply when the writer it feeds has to flush (the AOF
// filling a buffer on its way to the file), and the direct one that has nowhere
// to flush to and grows the buffer instead (the reply batch, which goes to a
// socket and has no other way out).
//
// Two writers of one format is two chances to disagree about it, and a reply
// that differs by one byte is a client that hangs. These tests hold them to the
// same bytes: whatever the streaming one writes, the direct one writes, for
// every reply the protocol has.
#include <gtest/gtest.h>

#include <resp/resp.hpp>
#include <memory/buffer.hpp>
#include <cstdint>
#include <optional>
#include <string>
#include <utility>
#include <variant>
#include <vector>

namespace {
// The bytes the coroutine writer produces, growing the buffer the way the AOF
// does when it has nowhere to flush yet.
std::string Streamed(const resp::Object& object, std::size_t capacity = 16, std::size_t max_capacity = 1U << 20) {
    memory::Buffer buffer(capacity, max_capacity);
    auto encoder = RESP::Encode(object, buffer);
    while (encoder.poll() == RESP::EncodeStatus::kNeedFlush) {
        if (!buffer.Reserve(buffer.capacity())) {
            return "<will not fit>";
        }
    }
    return std::string(buffer.string_view());
}

// The bytes the direct writer produces, which has to agree with them.
std::string Direct(const resp::Object& object, std::size_t capacity = 16, std::size_t max_capacity = 1U << 20) {
    memory::Buffer buffer(capacity, max_capacity);
    if (!RESP::AppendObject(object, buffer)) {
        return "<will not fit>";
    }
    return std::string(buffer.string_view());
}

void ExpectSameBytes(const resp::Object& object) { EXPECT_EQ(Direct(object), Streamed(object)); }

// A reply of every type the protocol has, and of every shape the server builds:
// the nested ones matter because a writer that recurses and a writer that walks a
// list of pieces are two different ways to get the order of a reply wrong.
std::vector<resp::Object> EveryReply() {
    const std::string long_value(4096, 'v');
    return {
        resp::Object(RESP::SimpleString{.value = "OK"}),
        resp::Object(RESP::SimpleString{.value = {}}),
        resp::Object(RESP::SimpleError{.value = "ERR unknown command 'nope'"}),
        resp::Object(RESP::Integer{.value = 0}),
        resp::Object(RESP::Integer{.value = -9223372036854775807LL - 1}),
        resp::Object(RESP::Integer{.value = 9223372036854775807LL}),
        resp::Object(RESP::BulkString{.value = std::string{"value"}}),
        resp::Object(RESP::BulkString{.value = long_value}),
        resp::Object(RESP::BulkString{.value = std::nullopt}),
        resp::Object(RESP::Null{}),
        resp::Object(RESP::Boolean{.value = true}),
        resp::Object(RESP::Boolean{.value = false}),
        resp::Object(RESP::Double{.value = 3.5}),
        resp::Object(RESP::BigNumber{.value = "3492890328409238509324850943850943825024385"}),
        resp::Object(RESP::BulkError{.value = "SYNTAX invalid syntax"}),
        resp::Object(RESP::VerbatimString{.format = "txt", .value = "Some string"}),
        resp::Object(RESP::Array{}),
        resp::Object(RESP::Array{.values = {resp::Object(RESP::Integer{.value = 1}),
                                            resp::Object(RESP::BulkString{.value = std::string{"two"}}),
                                            resp::Object(RESP::Null{})}}),
        resp::Object(RESP::Set{.values = {resp::Object(RESP::SimpleString{.value = "a"})}}),
        resp::Object(RESP::Push{.values = {resp::Object(RESP::SimpleString{.value = "message"})}}),
        resp::Object(RESP::Map{
            .values = {{resp::Object(RESP::SimpleString{.value = "key"}), resp::Object(RESP::Integer{.value = 7})}}}),
        resp::Object(RESP::Attribute{
            .values = {{resp::Object(RESP::SimpleString{.value = "ttl"}), resp::Object(RESP::Integer{.value = 60})}}}),
        // An array of arrays, which is what EXEC answers with.
        resp::Object(
            RESP::Array{.values =
                            {
                                resp::Object(
                                    RESP::Array{.values = {resp::Object(RESP::BulkString{.value = std::string{"a"}})}}),
                                resp::Object(RESP::Array{.values = {resp::Object(RESP::Integer{.value = 1}),
                                                                    resp::Object(RESP::Array{})}}),
                                resp::Object(RESP::SimpleError{.value = "ERR wrong number of arguments"}),
                            }}),
    };
}
}  // namespace

TEST(RESPEncoding, EveryReplyIsTheSameBytesWrittenDirectlyAsStreamed) {
    for (const resp::Object& object : EveryReply()) {
        ExpectSameBytes(object);
    }
}

// The common reply is a handful of bytes, but a store holds values of any size,
// so the writer has to be right about the ones that do not fit in the buffer it
// was given: it grows, and the bytes that come out are the same either way. A
// writer that grows by moving data would produce the right answer here only by
// accident, which is why this is asked of both.
TEST(RESPEncoding, AReplyLargerThanTheBufferIsTheSameBytesEitherWay) {
    for (const std::size_t length : {1U, 15U, 16U, 17U, 63U, 64U, 65U, 1024U, 70000U}) {
        const resp::Object object(RESP::BulkString{.value = std::string(length, 'x')});
        EXPECT_EQ(Direct(object, 8, 1U << 20), Streamed(object, 8, 1U << 20)) << "bulk of " << length << " bytes";
    }
}

// A reply the buffer cannot hold is refused rather than truncated: half a reply
// is a client waiting for the rest of it forever.
TEST(RESPEncoding, AReplyTooLargeForTheBufferIsRefused) {
    memory::Buffer buffer(16, 64);
    EXPECT_FALSE(RESP::AppendObject(resp::Object(RESP::BulkString{.value = std::string(1024, 'x')}), buffer));
}

TEST(RESPEncoding, BorrowedBulkMatchesOwnedEncodingAndCopiesBeforeReturning) {
    for (std::string value : {std::string{}, std::string("a\0b\r\nc", 6), std::string(70000, 'x')}) {
        memory::Buffer buffer(16, 1U << 20);
        const std::string expected = Direct(resp::Object(RESP::BulkString{.value = value}));
        ASSERT_TRUE(RESP::AppendBulkString(std::string_view(value), buffer));
        value.assign("changed");
        EXPECT_EQ(buffer.string_view(), expected);
    }
    memory::Buffer buffer(16, 64);
    ASSERT_TRUE(RESP::AppendBulkString(std::nullopt, buffer));
    EXPECT_EQ(buffer.string_view(), "$-1\r\n");
    buffer.Clear();
    EXPECT_FALSE(RESP::AppendBulkString(std::string(1024, 'x'), buffer));
}

// A reply nested deeper than the encoder will follow is refused, not walked
// until the stack runs out.
TEST(RESPEncoding, AReplyNestedPastTheLimitIsRefused) {
    auto nested = [](std::size_t depth) {
        resp::Object object(RESP::SimpleString{.value = "bottom"});
        for (std::size_t level = 0; level < depth; ++level) {
            object = resp::Object(RESP::Array{.values = {std::move(object)}});
        }
        return object;
    };

    memory::Buffer roomy(16, 1U << 20);
    EXPECT_TRUE(RESP::AppendObject(nested(100), roomy));
    EXPECT_EQ(Direct(nested(100)), Streamed(nested(100)));

    memory::Buffer buffer(16, 1U << 20);
    EXPECT_FALSE(RESP::AppendObject(nested(200), buffer));
}
