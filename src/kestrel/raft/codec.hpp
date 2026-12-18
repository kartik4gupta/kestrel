#pragma once

#include <optional>
#include <string>
#include <string_view>

#include "kestrel/raft/types.hpp"

namespace kestrel::raft {

// Binary encoding of raft::Message for the TCP transport. Little-endian, all
// fields fixed width, entries and snapshot payloads length-prefixed.
std::string encode_message(const Message& m);
std::optional<Message> decode_message(std::string_view bytes);

}  // namespace kestrel::raft
