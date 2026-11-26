#include <gtest/gtest.h>

#include <server/server.hpp>

namespace nbkv::server {
TEST(Execute, SetGetAndMultiKeyDelete) {
    Server server;
    auto run = [&](const std::vector<std::string>& words) {
        return resp::Encode(server.execute().Execute(resp::Command(words)));
    };
    EXPECT_EQ(run({"GET", "missing"}), "$-1\r\n");
    EXPECT_EQ(run({"sEt", "key", ""}), "+OK\r\n");
    EXPECT_EQ(run({"get", "key"}), "$0\r\n\r\n");
    EXPECT_EQ(run({"SET", "other", "value"}), "+OK\r\n");
    EXPECT_EQ(run({"DEL", "key", "key", "missing", "other"}), ":2\r\n");
    EXPECT_EQ(run({"DEL", "key"}), ":0\r\n");
}

TEST(Execute, AllCommandNameCasingsPreserveBinaryArguments) {
    Server server;
    const std::string key("MiX\0Key", 7);
    const std::string value("VaL\0ue\r\n", 8);
    auto casing = [](std::string name, int mask) {
        for (std::size_t i = 0; i < name.size(); ++i)
            if (mask & (1 << i)) name[i] += 'a' - 'A';
        return name;
    };
    for (int mask = 0; mask < 8; ++mask) {
        const auto set = resp::Command({casing("SET", mask), key, value});
        const auto before = resp::Encode(set);
        EXPECT_FALSE(ExecuteService::Validate(set));
        EXPECT_EQ(resp::Encode(server.execute().Execute(set)), "+OK\r\n");
        EXPECT_EQ(resp::Encode(set), before);
        EXPECT_EQ(resp::Encode(server.execute().Execute(resp::Command({casing("GET", mask), key}))),
                  "$8\r\n" + value + "\r\n");
        EXPECT_EQ(resp::Encode(server.execute().Execute(resp::Command({"GET", std::string("mix\0key", 7)}))),
                  "$-1\r\n");
        EXPECT_EQ(resp::Encode(server.execute().Execute(resp::Command({casing("DEL", mask), key}))), ":1\r\n");
    }
}

TEST(Execute, RejectsInvalidArgumentsBeforeCheckingCommandArityOrName) {
    Server server;
    for (const auto& name : {std::string("GET"), std::string("unknown")}) {
        resp::Array command;
        command.values.emplace_back(resp::SimpleString{name});
        command.values.emplace_back(resp::Integer{1});
        command.values.emplace_back(resp::BulkString{"extra"});
        const resp::Object object(std::move(command));
        const auto expected = std::optional<std::string>("ERR command arguments must be non-null strings");
        EXPECT_EQ(ExecuteService::Validate(object), expected);
        EXPECT_EQ(resp::Encode(server.execute().Execute(object)), "-" + *expected + "\r\n");
    }
    for (const auto& name : {std::string("gEt\0", 4), std::string({static_cast<char>(0xff), 'E', 'T'})}) {
        const auto command = resp::Command({name, "key"});
        EXPECT_EQ(ExecuteService::Validate(command),
                  std::optional<std::string>("ERR unknown command; supported commands are SET, GET and DEL"));
    }
}

TEST(Execute, InvalidCommandsDoNotMutate) {
    Server server;
    for (const auto& words : std::vector<std::vector<std::string>>{{},
                                                                   {"SET"},
                                                                   {"SET", "key"},
                                                                   {"SET", "key", "value", "NX"},
                                                                   {"GET"},
                                                                   {"DEL"},
                                                                   {"PING"},
                                                                   {"CONFIG", "SET", "PORT", "9000"}}) {
        const auto reply = server.execute().Execute(resp::Command(words));
        ASSERT_TRUE(std::holds_alternative<resp::SimpleError>(reply.value));
        EXPECT_EQ(ExecuteService::Validate(resp::Command(words)),
                  std::optional(std::get<resp::SimpleError>(reply.value).value));
        EXPECT_EQ(server.store().size(), 0U);
    }
    resp::Array command;
    command.values.emplace_back(resp::BulkString{"SET"});
    command.values.emplace_back(resp::BulkString{"key"});
    command.values.emplace_back(resp::BulkString{std::nullopt});
    EXPECT_TRUE(
        std::holds_alternative<resp::SimpleError>(server.execute().Execute(resp::Object(std::move(command))).value));
}

TEST(Execute, SimpleStringsAreAcceptedAndFailedServerRejectsWork) {
    Server server;
    resp::Array command;
    command.values.emplace_back(resp::SimpleString{"SET"});
    command.values.emplace_back(resp::SimpleString{"key"});
    command.values.emplace_back(resp::SimpleString{"value"});
    EXPECT_EQ(resp::Encode(server.execute().Execute(resp::Object(std::move(command)))), "+OK\r\n");
    server.Fail(std::make_exception_ptr(std::runtime_error("failed storage")));
    EXPECT_THROW(server.execute().Execute(resp::Command({"GET", "key"})), std::runtime_error);
}
}  // namespace nbkv::server
