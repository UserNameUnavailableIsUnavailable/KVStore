#include <gtest/gtest.h>

#include <resp/command_parser.hpp>
#include <resp/resp.hpp>
#include <string>
#include <vector>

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

namespace nbkv::resp {
namespace {

using Words = std::vector<std::string>;

Words WordsOf(const CommandParser& parser) {
    Words words;
    for (const auto word : parser.words()) words.emplace_back(word);
    return words;
}

TEST(CommandParser, ReadsAnArrayOfBulkStrings) {
    const std::string input = "*3\r\n$3\r\nSET\r\n$3\r\nkey\r\n$5\r\nvalue\r\n";
    CommandParser parser;
    const auto result = parser.Parse(input);
    ASSERT_EQ(result.status, CommandStatus::kComplete);
    EXPECT_EQ(result.consumed, input.size());
    EXPECT_EQ(WordsOf(parser), (Words{"SET", "key", "value"}));
}

TEST(CommandParser, WordsPointIntoTheCallersBuffer) {
    const std::string input = "*2\r\n$3\r\nGET\r\n$3\r\nkey\r\n";
    CommandParser parser;
    ASSERT_EQ(parser.Parse(input).status, CommandStatus::kComplete);
    ASSERT_EQ(parser.words().size(), 2U);
    EXPECT_EQ(parser.words()[1].data(), input.data() + 17);
}

TEST(CommandParser, StopsAtTheEndOfTheFirstCommandInAPipeline) {
    const std::string first = "*2\r\n$3\r\nGET\r\n$1\r\nk\r\n";
    const std::string input = first + "*1\r\n$4\r\nPING\r\n";
    CommandParser parser;
    const auto result = parser.Parse(input);
    ASSERT_EQ(result.status, CommandStatus::kComplete);
    EXPECT_EQ(result.consumed, first.size());
    EXPECT_EQ(WordsOf(parser), (Words{"GET", "k"}));

    const auto next = parser.Parse(std::string_view(input).substr(result.consumed));
    ASSERT_EQ(next.status, CommandStatus::kComplete);
    EXPECT_EQ(next.consumed, input.size() - first.size());
    EXPECT_EQ(WordsOf(parser), (Words{"PING"}));
}

TEST(CommandParser, EveryPrefixOfACommandIsIncomplete) {
    const std::string input = "*3\r\n$3\r\nSET\r\n$3\r\nkey\r\n$5\r\nvalue\r\n";
    for (std::size_t length = 0; length < input.size(); ++length) {
        CommandParser parser;
        EXPECT_EQ(parser.Parse(std::string_view(input).substr(0, length)).status, CommandStatus::kIncomplete)
            << "prefix of " << length << " bytes";
        EXPECT_TRUE(parser.words().empty());
    }
    CommandParser parser;
    EXPECT_EQ(parser.Parse(input).status, CommandStatus::kComplete);
}

TEST(CommandParser, KeepsBinaryWords) {
    const std::string key("k\0ey", 4);
    const std::string value("v\r\na\0lue", 8);
    const auto input = Encode(Command({"SET", key, value}));
    CommandParser parser;
    ASSERT_EQ(parser.Parse(input).status, CommandStatus::kComplete);
    EXPECT_EQ(WordsOf(parser), (Words{"SET", key, value}));
}

TEST(CommandParser, AcceptsEmptyWords) {
    const std::string input = "*3\r\n$3\r\nSET\r\n$0\r\n\r\n$1\r\nv\r\n";
    CommandParser parser;
    ASSERT_EQ(parser.Parse(input).status, CommandStatus::kComplete);
    EXPECT_EQ(WordsOf(parser), (Words{"SET", "", "v"}));
}

TEST(CommandParser, RejectsWhatIsNotACommand) {
    CommandParser parser;
    ASSERT_EQ(parser.Parse("?bad\r\n").status, CommandStatus::kError);
    ASSERT_EQ(parser.Parse("$3\r\nGET\r\n").status, CommandStatus::kError);
    ASSERT_EQ(parser.Parse("+OK\r\n").status, CommandStatus::kError);
    ASSERT_EQ(parser.Parse("*0\r\n").status, CommandStatus::kError);
    ASSERT_EQ(parser.Parse("*-1\r\n").status, CommandStatus::kError);
    ASSERT_EQ(parser.Parse("*1\r\n*1\r\n$3\r\nGET\r\n").status, CommandStatus::kError);
    ASSERT_EQ(parser.Parse("*1\r\n$-1\r\n").status, CommandStatus::kError);
    ASSERT_EQ(parser.Parse("*1\r\n+GET\r\n").status, CommandStatus::kError);
    ASSERT_EQ(parser.Parse("*1\r\n$3\r\nGET\rX").status, CommandStatus::kError);
    ASSERT_EQ(parser.Parse("*1\r\n$3\r\nGETX\r\n").status, CommandStatus::kError);
}

TEST(CommandParser, RejectsMalformedLengths) {
    CommandParser parser;
    ASSERT_EQ(parser.Parse("*x\r\n$3\r\nGET\r\n").status, CommandStatus::kError);
    ASSERT_EQ(parser.Parse("*+1\r\n$3\r\nGET\r\n").status, CommandStatus::kError);
    ASSERT_EQ(parser.Parse("*2\r\n$-1\r\n").status, CommandStatus::kError);
    ASSERT_EQ(parser.Parse("*2\r\n$+3\r\nGET\r\n").status, CommandStatus::kError);
    ASSERT_EQ(parser.Parse("*2\r\n$3x\r\nGET\r\n").status, CommandStatus::kError);
    ASSERT_EQ(parser.Parse("*2\r\n$999999999999999999999999\r\n").status, CommandStatus::kError);
}

TEST(CommandParser, AnAbsurdWordCountIsRefusedWithoutTrustingIt) {
    CommandParser parser;
    EXPECT_EQ(parser.Parse("*100000000\r\n").status, CommandStatus::kError);
}

TEST(CommandParser, ParsingDoesNotAllocateOnceTheWordsHaveGrown) {
    const std::string input = "*3\r\n$3\r\nSET\r\n$3\r\nkey\r\n$5\r\nvalue\r\n";
    CommandParser parser;
    ASSERT_EQ(parser.Parse(input).status, CommandStatus::kComplete);  // grows the word vector
    bool completed = true;
    std::size_t count;
    {
        RecordAllocations record;
        for (int i = 0; i < 100; ++i) completed = completed && parser.Parse(input).status == CommandStatus::kComplete;
        count = allocations;
    }
    EXPECT_TRUE(completed);
    EXPECT_EQ(count, 0U);
}

TEST(CommandParser, ForgetsThePreviousCommandWhenReparsing) {
    CommandParser parser;
    ASSERT_EQ(parser.Parse("*2\r\n$3\r\nGET\r\n$3\r\nkey\r\n").status, CommandStatus::kComplete);
    ASSERT_EQ(parser.words().size(), 2U);
    EXPECT_EQ(parser.Parse("*2\r\n$3\r\nGET\r\n$3\r\nk").status, CommandStatus::kIncomplete);
    EXPECT_TRUE(parser.words().empty());
}
}  // namespace
}  // namespace nbkv::resp
