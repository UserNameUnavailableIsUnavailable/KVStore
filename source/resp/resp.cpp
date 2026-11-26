#include <algorithm>
#include <array>
#include <cassert>
#include <charconv>
#include <cstring>
#include <limits>
#include <resp/resp.hpp>
#include <stdexcept>
#include <type_traits>
#include <utility>

namespace nbkv::resp {
namespace {
// A message nested deeper than this is refused rather than allowed to exhaust
// the stack of arrays the decoder is building.
constexpr std::size_t kMaxArrayDepth = 128;

// A RESP length: a decimal integer, with -1 meaning "null" where the type
// allows it. std::from_chars rejects a leading '+' and reports overflow.
bool ParseLength(std::string_view text, std::int64_t& value) {
    if (text.empty()) {
        return false;
    }
    const auto [end, error] = std::from_chars(text.data(), text.data() + text.size(), value);
    return error == std::errc{} && end == text.data() + text.size();
}

bool FitsSize(std::int64_t count) {
    return static_cast<std::uint64_t>(count) <= std::numeric_limits<std::size_t>::max();
}
}  // namespace

DecodeResult Decoder::Decode(std::string_view input) {
    assert(input.size() >= cursor_ && "input must be the whole outstanding buffer");
    DecodeResult result;
    if (expected_stack_.empty()) {
        expected_stack_.push_back(Frame{});
    }
    need_more_ = false;

    while (!expected_stack_.empty() && !need_more_ && error_.empty()) {
        if (expected_stack_.back().state == DecodeState::kObject) {
            ParseObject(input);
        } else {
            ParseArrayElement();
        }
    }

    if (!error_.empty()) {
        result.status_ = DecodeStatus::kError;
        result.error_ = std::move(error_);
        result.consumed_ = cursor_;
        Reset();
        return result;
    }

    if (expected_stack_.empty() && root_) {
        result.status_ = DecodeStatus::kComplete;
        result.object_ = std::move(root_);
        result.consumed_ = cursor_;
        Reset();
        return result;
    }

    // Whatever was parsed is remembered: the next call passes the same bytes and
    // the decoder resumes at the cursor instead of starting over.
    result.status_ = DecodeStatus::kInComplete;
    return result;
}

void Decoder::Reset() noexcept {
    expected_stack_.clear();
    root_.reset();
    cursor_ = 0;
    need_more_ = false;
    error_.clear();
}

void Decoder::ParseObject(std::string_view input) {
    assert(!expected_stack_.empty());
    assert(expected_stack_.back().state == DecodeState::kObject);
    if (cursor_ >= input.size()) {
        need_more_ = true;
        return;
    }

    switch (input[cursor_]) {
        case SimpleString::kMagic:
            ParseString(input, /*is_error=*/false);
            break;
        case SimpleError::kMagic:
            ParseString(input, /*is_error=*/true);
            break;
        case BulkString::kMagic:
            ParseBulk(input, /*is_error=*/false);
            break;
        case BulkError::kMagic:
            ParseBulk(input, /*is_error=*/true);
            break;
        case Array::kMagic:
            ParseArrayHeader(input);
            break;
        default:
            Fail("unsupported type marker '" + std::string(1, input[cursor_]) + "'");
    }
}

void Decoder::ParseArrayHeader(std::string_view input) {
    std::string_view line;
    if (!ReadLine(input, line)) {
        need_more_ = true;
        return;
    }
    std::int64_t count = 0;
    if (!ParseLength(line.substr(1), count)) {
        Fail("invalid array length");
        return;
    }
    if (count < -1 || (count >= 0 && !FitsSize(count))) {
        Fail("array length out of range");
        return;
    }

    cursor_ += line.size() + 2;
    PopObject();
    if (count == -1) {
        // A null array: RESP2 spells it as an array of -1 elements, and there is
        // no Array to hold it, so it becomes the protocol's null value.
        Commit(Object(Null{}));
        return;
    }
    if (expected_stack_.size() >= kMaxArrayDepth) {
        Fail("array nesting is too deep");
        return;
    }
    Frame frame;
    frame.state = DecodeState::kArray;
    frame.remaining = static_cast<std::size_t>(count);
    expected_stack_.push_back(std::move(frame));
}

void Decoder::ParseArrayElement() {
    assert(!expected_stack_.empty());
    assert(expected_stack_.back().state == DecodeState::kArray);
    Frame& frame = expected_stack_.back();
    if (frame.remaining != 0) {
        --frame.remaining;
        expected_stack_.push_back(Frame{});
        return;
    }

    // Every element is here, so the array is an object in its own right: it
    // belongs to the array that encloses it, or is the message.
    Frame array = std::move(frame);
    expected_stack_.pop_back();
    Commit(Object(Array{std::move(array.array.values)}));
}

void Decoder::ParseString(std::string_view input, bool is_error) {
    std::string_view line;
    if (!ReadLine(input, line)) {
        need_more_ = true;
        return;
    }
    if (line.find_first_of("\r\n") != std::string_view::npos) {
        Fail("invalid line ending");
        return;
    }
    std::string value{line.substr(1)};
    cursor_ += line.size() + 2;
    PopObject();
    if (is_error) {
        Commit(Object(SimpleError{std::move(value)}));
    } else {
        Commit(Object(SimpleString{std::move(value)}));
    }
}

void Decoder::ParseBulk(std::string_view input, bool is_error) {
    std::string_view line;
    if (!ReadLine(input, line)) {
        need_more_ = true;
        return;
    }
    std::int64_t length = 0;
    if (!ParseLength(line.substr(1), length)) {
        Fail("invalid bulk length");
        return;
    }

    // Nothing is consumed until the whole bulk is here: the length line is read
    // again by the next call rather than remembered, which keeps every parse
    // function a step that either completes or leaves the decoder untouched.
    const std::size_t payload_start = cursor_ + line.size() + 2;
    if (length == -1) {
        if (is_error) {
            Fail("bulk error cannot be null");
            return;
        }
        cursor_ = payload_start;
        PopObject();
        Commit(Object(BulkString{std::nullopt}));
        return;
    }
    if (length < 0 || !FitsSize(length)) {
        Fail("bulk length out of range");
        return;
    }

    const std::size_t size = static_cast<std::size_t>(length);
    if (size > input.size() - payload_start) {
        need_more_ = true;
        return;
    }
    const std::size_t payload_end = payload_start + size;
    if (input.size() - payload_end < 2) {
        need_more_ = true;
        return;
    }
    if (input[payload_end] != '\r' || input[payload_end + 1] != '\n') {
        Fail("bulk payload is not followed by CRLF");
        return;
    }

    std::string value{input.substr(payload_start, size)};
    cursor_ = payload_end + 2;
    PopObject();
    if (is_error) {
        Commit(Object(BulkError{std::move(value)}));
    } else {
        Commit(Object(BulkString{std::move(value)}));
    }
}

bool Decoder::ReadLine(std::string_view input, std::string_view& line) const {
    const std::size_t end = input.find("\r\n", cursor_);
    if (end == std::string_view::npos) {
        return false;
    }
    line = input.substr(cursor_, end - cursor_);
    return true;
}

void Decoder::PopObject() {
    assert(!expected_stack_.empty());
    assert(expected_stack_.back().state == DecodeState::kObject);
    expected_stack_.pop_back();
}

void Decoder::Commit(Object&& object) {
    if (expected_stack_.empty()) {
        root_ = std::move(object);
        return;
    }
    assert(expected_stack_.back().state == DecodeState::kArray);
    expected_stack_.back().array.values.push_back(std::move(object));
}

void Decoder::Fail(std::string message) { error_ = std::move(message) + " at byte " + std::to_string(cursor_); }

namespace {
class SpanOutput {
   public:
    explicit SpanOutput(std::span<char> buffer) : remaining_(buffer) {}

    void append(std::string_view bytes) {
        const auto count = std::min(bytes.size(), remaining_.size());
        if (count != 0) {
            std::memcpy(remaining_.data(), bytes.data(), count);
            remaining_ = remaining_.subspan(count);
            written_ += count;
        }
        if (count != bytes.size()) complete_ = false;
    }

    void push_back(char byte) { append(std::string_view(&byte, 1)); }

    std::size_t written() const noexcept { return complete_ ? written_ : 0; }

   private:
    std::span<char> remaining_;
    std::size_t written_ = 0;
    bool complete_ = true;
};

template <typename Output, typename Number>
void AppendNumber(Output& output, Number number) {
    std::array<char, std::numeric_limits<Number>::digits10 + 3> bytes;
    const auto [end, error] = std::to_chars(bytes.data(), bytes.data() + bytes.size(), number);
    if (error != std::errc{}) throw std::runtime_error("failed to encode RESP number");
    output.append(std::string_view(bytes.data(), static_cast<std::size_t>(end - bytes.data())));
}

template <typename Output>
void EncodeInto(const Object& object, Output& output, std::size_t depth) {
    if (depth > kMaxArrayDepth) throw std::invalid_argument("RESP nesting is too deep");
    std::visit(
        [&](const auto& value) {
            using T = std::decay_t<decltype(value)>;
            if constexpr (std::is_same_v<T, SimpleString> || std::is_same_v<T, SimpleError>) {
                if (value.value.find_first_of("\r\n") != std::string::npos)
                    throw std::invalid_argument("RESP simple strings cannot contain CR or LF");
                output.push_back(static_cast<char>(T::kMagic));
                output.append(value.value);
                output.append("\r\n");
            } else if constexpr (std::is_same_v<T, BulkString>) {
                if (!value.value) {
                    output.append("$-1\r\n");
                } else {
                    output.push_back('$');
                    AppendNumber(output, value.value->size());
                    output.append("\r\n");
                    output.append(*value.value);
                    output.append("\r\n");
                }
            } else if constexpr (std::is_same_v<T, BulkError>) {
                output.push_back('!');
                AppendNumber(output, value.value.size());
                output.append("\r\n");
                output.append(value.value);
                output.append("\r\n");
            } else if constexpr (std::is_same_v<T, Integer>) {
                output.push_back(':');
                AppendNumber(output, value.value);
                output.append("\r\n");
            } else if constexpr (std::is_same_v<T, Null>) {
                output.append("*-1\r\n");
            } else if constexpr (std::is_same_v<T, Array>) {
                output.push_back('*');
                AppendNumber(output, value.values.size());
                output.append("\r\n");
                for (const auto& element : value.values) EncodeInto(element, output, depth + 1);
            } else {
                throw std::invalid_argument("unsupported RESP output type");
            }
        },
        object.value);
}
}  // namespace

std::string Encode(const Object& object) {
    std::string output;
    EncodeInto(object, output, 0);
    return output;
}

std::size_t Encode(const Object& object, std::span<char> buffer) {
    SpanOutput output(buffer);
    EncodeInto(object, output, 0);
    return output.written();
}

Object Command(const std::vector<std::string>& words) {
    Array array;
    for (const auto& word : words) array.values.emplace_back(BulkString{word});
    return Object(std::move(array));
}
}  // namespace nbkv::resp
