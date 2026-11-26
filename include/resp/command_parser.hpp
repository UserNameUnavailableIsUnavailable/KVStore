#pragma once

#include <cstddef>
#include <string_view>
#include <vector>

namespace nbkv::resp {

// What one call to CommandParser::Parse() found.
enum class CommandStatus {
    kComplete,    // a whole command; `consumed` bytes of the input make it up
    kIncomplete,  // the input ends inside the command; parse again with more bytes
    kError,       // the bytes cannot be a command; `error` says why
};

struct CommandParseResult {
    CommandStatus status = CommandStatus::kIncomplete;
    std::size_t consumed = 0;
    std::string_view error;
};

// Parses the command dialect of RESP: exactly one non-empty array of non-null
// bulk strings, with no nesting and no other value types anywhere.
//
// The command is read straight out of the caller's buffer and the words point
// into it, so nothing is copied and nothing is allocated once the word vector
// has grown to the widest command seen. The caller must keep those bytes alive
// and unmoved until it is done with the command, and must drop the words before
// parsing again.
//
// A parser keeps no partial state: an incomplete command is parsed again from
// its first byte when more arrive. That is what lets the caller compact its
// buffer without telling the parser anything.
class CommandParser {
   public:
    CommandParseResult Parse(std::string_view input);

    // The words of the last command Parse() completed, in command order. Empty
    // when the last parse did not complete.
    const std::vector<std::string_view>& words() const noexcept { return words_; }

   private:
    std::vector<std::string_view> words_;
};
}  // namespace nbkv::resp
