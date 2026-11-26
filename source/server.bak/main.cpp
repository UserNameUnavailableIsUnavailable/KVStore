#include <CLI/CLI.hpp>
#include <iostream>

int main(int argc, char* argv[]) {
    CLI::App app{"Server application"};
    app.add_flag("--config", "Path to configuration file");
}