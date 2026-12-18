cmake_minimum_required(VERSION 3.20)
project(kestrel LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)
set(CMAKE_EXPORT_COMPILE_COMMANDS ON)

if(NOT CMAKE_BUILD_TYPE)
  set(CMAKE_BUILD_TYPE RelWithDebInfo)
endif()

option(KESTREL_SANITIZE "build with ASan + UBSan" OFF)
option(KESTREL_NATIVE "tune for the build machine (-march=native)" OFF)

add_compile_options(-Wall -Wextra -Wpedantic -Wshadow -Wno-unused-parameter)
if(KESTREL_SANITIZE)
  add_compile_options(-fsanitize=address,undefined -fno-omit-frame-pointer)
  add_link_options(-fsanitize=address,undefined)
endif()
if(KESTREL_NATIVE)
  add_compile_options(-march=native)
endif()

add_library(kestrel
  src/kestrel/engine/order_book.cpp
  src/kestrel/engine/reference_book.cpp
  src/kestrel/engine/exchange.cpp
  src/kestrel/raft/node.cpp
)
target_include_directories(kestrel PUBLIC src)

add_executable(kestrel-bench tools/bench_main.cpp)
target_link_libraries(kestrel-bench PRIVATE kestrel)

enable_testing()
add_executable(kestrel-tests
  tests/test_main.cpp
  tests/bitmap_test.cpp
  tests/id_map_test.cpp
  tests/order_book_test.cpp
  tests/book_fuzz_test.cpp
  tests/exchange_test.cpp
  tests/raft_test.cpp
)
target_link_libraries(kestrel-tests PRIVATE kestrel)
add_test(NAME unit COMMAND kestrel-tests)
