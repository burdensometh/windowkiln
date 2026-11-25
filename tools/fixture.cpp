#include "tools/workload.hpp"

#include <iostream>

int main(int argc, char** argv) {
    using namespace wk;
    if (argc != 2) {
        std::cerr << "usage: wk_fixture NEW_INPUT_PATH\n";
        return 2;
    }
    try {
        const fs::path path(argv[1]);
        workload::write(path, workload::Shape::sample, 641, 136641);
        const auto description = BatchReader(path).describe();
        std::cout << "rows=" << description.rows << " batches=" << description.batches
                  << " empty_batches=" << description.empty_batches
                  << " input_sha256=" << hex(description.digest) << '\n';
    } catch (const std::exception& error) {
        std::cerr << "wk_fixture: " << error.what() << '\n';
        return 1;
    }
}
