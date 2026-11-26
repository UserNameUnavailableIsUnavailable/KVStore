#pragma once

#include <concepts>
#include <cstddef>
#include <cstdint>
#include <expected>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <variant>
#include <vector>

namespace nbkv::resp {

struct SimpleString {
    static constexpr int kMagic = '+';
    std::string value;
};

struct SimpleError {
    static constexpr int kMagic = '-';
    std::string value;
};

struct Integer {
    static constexpr int kMagic = ':';
    std::int64_t value;
};
struct BulkString {
    static constexpr int kMagic = '$';
    std::optional<std::string> value;
};
struct Null {
    static constexpr int kMagic = '_';
};
struct Boolean {
    static constexpr int kMagic = '#';
    bool value;
};
struct Double {
    static constexpr int kMagic = ',';
    double value;
};
struct BigNumber {
    static constexpr int kMagic = '(';
    std::string value;
};
struct BulkError {
    static constexpr int kMagic = '!';
    std::string value;
};
struct VerbatimString {
    static constexpr int kMagic = '=';
    std::string format;
    std::string value;
};

struct Object;
struct Array {
    static constexpr int kMagic = '*';
    std::vector<Object> values;
};
struct Set {
    static constexpr int kMagic = '-';
    std::vector<Object> values;
};
struct Map {
    static constexpr int kMagic = '%';
    std::vector<std::pair<Object, Object>> values;
};
struct Attribute {
    static constexpr int kMagic = '|';
    std::vector<std::pair<Object, Object>> values;
};
struct Push {
    static constexpr int kMagic = '>';
    std::vector<Object> values;
};

struct Object {
    using Value = std::variant<SimpleString, SimpleError, Integer, BulkString, Null, Boolean, Double, BigNumber,
                               BulkError, VerbatimString, Array, Set, Map, Attribute, Push>;

    Value value;

    // Object MUST be explicitly constructed.
    // Sender & Receiver may hold references to objects, implicit construction can cause dangling references.
    template <typename T>
        requires(!std::same_as<std::remove_cvref_t<T>, Object>)
    explicit Object(T&& object) : value(std::forward<T>(object)) {}
};

enum class DecodeStatus {
    kInComplete,
    kComplete,
    kError,
};

enum class EncodeStatus {
    kComplete,
    kNeedFlush,
};

class DecodeResult {
    friend class Decoder;

   public:
    const std::optional<Object>& object() const noexcept { return object_; }
    std::optional<Object>& object() noexcept { return object_; }
    // How many bytes of the input the message occupies. Only a complete message
    // has a length: an incomplete call consumes nothing, and an error consumes
    // the bytes it had read when it gave up.
    std::size_t consumed() const noexcept { return consumed_; }
    DecodeStatus status() const noexcept { return status_; }
    const std::string& error() const noexcept { return error_; }

   private:
    DecodeStatus status_ = DecodeStatus::kInComplete;
    std::optional<Object> object_;
    std::string error_;
    std::size_t consumed_ = 0;
};

class Decoder {
   public:
    // Decodes one message out of `input`, which is the whole outstanding buffer
    // of the connection -- the bytes from the start of this message through what
    // has arrived so far -- not just the bytes that arrived since the last call.
    // The decoder keeps the cursor and the stack between calls, so a message that
    // is only half here is resumed rather than read again from its start.
    //
    // The caller consumes exactly consumed() bytes once a message completes, and
    // drops the bytes it had handed over when one fails. The decoder copies
    // nothing: strings are built from the bytes, and nothing else is retained.
    DecodeResult Decode(std::string_view input);

    // Forgets a message decoded half way. Done automatically when a message
    // completes or fails; public for a caller that gives up on a connection.
    void Reset() noexcept;

   private:
    enum class DecodeState {
        kObject,  // a value is expected: the root, or one element of the array on top
        kArray,   // the array on top accepts its remaining elements
    };

    struct Frame {
        DecodeState state = DecodeState::kObject;
        std::size_t remaining = 0;  // elements still expected, kArray only
        Array array;                // the values read so far, kArray only
    };

    void ParseObject(std::string_view input);
    void ParseArrayHeader(std::string_view input);
    void ParseArrayElement();
    void ParseString(std::string_view input, bool is_error);
    void ParseBulk(std::string_view input, bool is_error);

    // The complete line at the cursor, without its CRLF. False when the line has
    // not fully arrived, which leaves the cursor where it is.
    bool ReadLine(std::string_view input, std::string_view& line) const;
    // Removes the expectation a parsed value satisfies.
    void PopObject();
    // Hands a parsed value to the enclosing array, or to the caller when there is
    // none. The value may itself be an array that has just been closed.
    void Commit(Object&& object);
    void Fail(std::string message);

    std::vector<Frame> expected_stack_;  // the parse functions clean what they satisfy
    std::optional<Object> root_;
    std::size_t cursor_ = 0;
    bool need_more_ = false;
    std::string error_;
};

// Encodes an object into the RESP format.
std::string Encode(const Object& object);
// Returns the bytes written, or 0 if the buffer is too small; in that case it
// may contain a partial encoding. The buffer must not overlap the object's data.
// Invalid or unsupported objects throw, as with the string-returning overload.
std::size_t Encode(const Object& object, std::span<char> buffer);
Object Command(const std::vector<std::string>& words);

}  // namespace nbkv::resp