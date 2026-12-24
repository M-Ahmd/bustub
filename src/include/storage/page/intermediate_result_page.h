#pragma once

#include <cstddef>
#include <cstdint>
#include <cstring>
#include <memory>
#include <utility>
#include <vector>

#include "common/config.h"
#include "storage/table/tuple.h"

namespace bustub {

/**
 * Page to hold the intermediate data for external merge sort and hash join.
 * Supports variable-length tuples.
 *
 * Layout (Slotted Page):
 *  - Header: num_tuples_ (4B) + free_space_offset_ (4B)
 *  - Slots (grows forward): array of uint32_t offsets relative to data_
 *  - Tuples (grows backward): 4-byte aligned serialized Tuple payloads
 */
class IntermediateResultPage {
 public:
  void Init() {
    num_tuples_ = 0;
    free_space_offset_ = DATA_SIZE;
  }

  auto InsertTuple(const Tuple &tuple) -> bool {
    const uint32_t tuple_size = sizeof(int32_t) + tuple.GetLength();
    const uint32_t aligned_size = (tuple_size + 3U) & ~3U;
    const uint32_t slot_end = (num_tuples_ + 1) * sizeof(uint32_t);

    if (free_space_offset_ < slot_end || free_space_offset_ - slot_end < aligned_size) {
      return false;
    }

    free_space_offset_ -= aligned_size;
    tuple.SerializeTo(data_ + free_space_offset_);
    std::memcpy(data_ + (num_tuples_ * sizeof(uint32_t)), &free_space_offset_, sizeof(uint32_t));
    num_tuples_++;
    return true;
  }

  auto GetTuple(uint32_t idx, Tuple *tuple) const -> bool {
    if (idx >= num_tuples_) {
      return false;
    }
    uint32_t offset = 0;
    std::memcpy(&offset, data_ + (idx * sizeof(uint32_t)), sizeof(uint32_t));
    tuple->DeserializeFrom(data_ + offset);
    return true;
  }

  auto GetNumTuples() const -> uint32_t { return num_tuples_; }

  auto IsEmpty() const -> bool { return num_tuples_ == 0; }

  static constexpr uint32_t HEADER_SIZE = sizeof(uint32_t) * 2;
  static constexpr uint32_t DATA_SIZE = BUSTUB_PAGE_SIZE - HEADER_SIZE;

 private:
  uint32_t num_tuples_;
  uint32_t free_space_offset_;
  char data_[DATA_SIZE];
};

static_assert(sizeof(IntermediateResultPage) == BUSTUB_PAGE_SIZE);

}  // namespace bustub