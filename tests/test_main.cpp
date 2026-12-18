#include <cstring>

#include "test.hpp"

int main(int argc, char** argv) {
  const char* filter = argc > 1 ? argv[1] : nullptr;
  int ran = 0;
  int failed_cases = 0;
  for (auto& c : test::registry()) {
    if (filter && !std::strstr(c.name, filter)) continue;
    const int before = test::failures();
    std::fprintf(stderr, "[ run  ] %s\n", c.name);
    try {
      c.fn();
    } catch (const test::Fatal&) {
    }
    ++ran;
    if (test::failures() != before) {
      ++failed_cases;
      std::fprintf(stderr, "[ FAIL ] %s\n", c.name);
    }
  }
  std::fprintf(stderr, "%d tests, %d failed\n", ran, failed_cases);
  return failed_cases == 0 ? 0 : 1;
}
