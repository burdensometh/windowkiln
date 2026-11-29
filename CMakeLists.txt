cmake_minimum_required(VERSION 3.22)
project(WindowKiln VERSION 1.0.0 LANGUAGES CXX)

find_package(OpenSSL 3 REQUIRED COMPONENTS Crypto)
include(CTest)

add_library(windowkiln
    batch/column.cpp
    batch/file.cpp
    batch/scan.cpp
    bind/spec.cpp
    sort/order.cpp
    sort/assembly.cpp
    spill/codec.cpp
    spill/io.cpp
    spill/page.cpp
    spill/vector.cpp
    spill/catalog.cpp
    spill/job.cpp
    spill/audit.cpp
    frame/cursor.cpp
    execute/result.cpp
    execute/engine.cpp)
target_compile_features(windowkiln PUBLIC cxx_std_20)
target_include_directories(windowkiln PUBLIC ${CMAKE_CURRENT_SOURCE_DIR})
target_link_libraries(windowkiln PRIVATE OpenSSL::Crypto)
target_compile_options(windowkiln PRIVATE -Wall -Wextra -Wconversion -Wshadow)

add_executable(wk execute/main.cpp)
target_link_libraries(wk PRIVATE windowkiln)
target_compile_options(wk PRIVATE -Wall -Wextra -Wconversion -Wshadow)

add_executable(wk_fixture tools/fixture.cpp)
target_link_libraries(wk_fixture PRIVATE windowkiln)
add_executable(wk_bench tools/bench.cpp)
target_link_libraries(wk_bench PRIVATE windowkiln)
add_executable(wk_sort_budget tools/sort_budget.cpp)
target_link_libraries(wk_sort_budget PRIVATE windowkiln)

if(BUILD_TESTING)
    add_executable(wk_tests tests/main.cpp)
    target_link_libraries(wk_tests PRIVATE windowkiln)
    add_test(NAME windowkiln-native COMMAND wk_tests)
endif()
