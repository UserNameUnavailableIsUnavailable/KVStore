#include <server/server.hpp>
#include <CLI/CLI.hpp>

int main(int argc, char* argv[]) {
    CLI::App app{"Server"};
    app.add_option("-c,--config", "Path to configuration file");
    CLI11_PARSE(app, argc, argv);
}