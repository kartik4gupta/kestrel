#pragma once

#include <cstdio>
#include <cstdlib>

// KESTREL_CHECK stays on in release builds. it guards invariants whose
// violation means replicas could silently diverge, and I'd much rather crash.
#define KESTREL_CHECK(cond)                                                      \
  do {                                                                           \
    if (!(cond)) [[unlikely]] {                                                  \
      std::fprintf(stderr, "%s:%d: check failed: %s\n", __FILE__, __LINE__, #cond); \
      std::abort();                                                              \
    }                                                                            \
  } while (0)

#ifdef NDEBUG
#define KESTREL_DCHECK(cond) ((void)0)
#else
#define KESTREL_DCHECK(cond) KESTREL_CHECK(cond)
#endif
