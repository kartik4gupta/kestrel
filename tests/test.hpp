#pragma once

// Deliberately tiny test harness so the project builds with nothing but a
// compiler. TEST registers a function, EXPECT/ASSERT report file:line.

#include <cstdio>
#include <functional>
#include <sstream>
#include <string>
#include <vector>

namespace test {

struct Case {
  const char* name;
  std::function<void()> fn;
};

inline std::vector<Case>& registry() {
  static std::vector<Case> r;
  return r;
}

inline int& failures() {
  static int f = 0;
  return f;
}

struct Fatal {};

struct Registrar {
  Registrar(const char* name, std::function<void()> fn) { registry().push_back({name, std::move(fn)}); }
};

template <class A, class B>
std::string show(const A& a, const B& b) {
  std::ostringstream os;
  os << a << " vs " << b;
  return os.str();
}

}  // namespace test

#define TEST_CAT2(a, b) a##b
#define TEST_CAT(a, b) TEST_CAT2(a, b)
#define TEST(name)                                                           \
  static void name();                                                        \
  static ::test::Registrar TEST_CAT(reg_, name)(#name, name);                \
  static void name()

#define EXPECT(cond)                                                         \
  do {                                                                       \
    if (!(cond)) {                                                           \
      std::fprintf(stderr, "  %s:%d: expected %s\n", __FILE__, __LINE__, #cond); \
      ++::test::failures();                                                  \
    }                                                                        \
  } while (0)

#define ASSERT(cond)                                                         \
  do {                                                                       \
    if (!(cond)) {                                                           \
      std::fprintf(stderr, "  %s:%d: assertion %s\n", __FILE__, __LINE__, #cond); \
      ++::test::failures();                                                  \
      throw ::test::Fatal{};                                                 \
    }                                                                        \
  } while (0)

#define EXPECT_EQ(a, b)                                                      \
  do {                                                                       \
    const auto va_ = (a);                                                   \
    const auto vb_ = (b);                                                   \
    if (!(va_ == vb_)) {                                                     \
      std::fprintf(stderr, "  %s:%d: %s == %s (%s)\n", __FILE__, __LINE__, #a, #b, \
                   ::test::show(va_, vb_).c_str());                          \
      ++::test::failures();                                                  \
    }                                                                        \
  } while (0)
