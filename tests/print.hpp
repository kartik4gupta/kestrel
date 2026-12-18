#pragma once

#include <optional>
#include <ostream>

#include "kestrel/engine/types.hpp"

namespace kestrel {

inline std::ostream& operator<<(std::ostream& os, const Event& e) {
  static const char* types[] = {"ACK", "REJ", "FILL", "CXL", "RED"};
  os << types[static_cast<int>(e.type)] << "{id=" << e.order << " side=" << (e.side == Side::Buy ? 'B' : 'S')
     << " px=" << e.price << " qty=" << e.qty;
  if (e.type == EventType::Fill) os << " maker=" << e.maker << " leaves=" << e.leaves << " mleaves=" << e.maker_leaves;
  if (e.type == EventType::Rejected) os << " why=" << static_cast<int>(e.reject);
  if (e.type == EventType::Cancelled) os << " why=" << static_cast<int>(e.reason);
  return os << "}";
}

inline std::ostream& operator<<(std::ostream& os, const Events& es) {
  os << "[";
  for (size_t i = 0; i < es.size(); ++i) os << (i ? ", " : "") << es[i];
  return os << "]";
}

}  // namespace kestrel

namespace std {
inline ostream& operator<<(ostream& os, const optional<long>& p) {
  if (p) return os << *p;
  return os << "none";
}
}  // namespace std
