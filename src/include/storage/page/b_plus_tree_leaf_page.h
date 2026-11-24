//===----------------------------------------------------------------------===//
//
//                         BusTub
//
// b_plus_tree_leaf_page.h
//
// Identification: src/include/storage/page/b_plus_tree_leaf_page.h
//
// Copyright (c) 2015-2025, Carnegie Mellon University Database Group
//
//===----------------------------------------------------------------------===//

#pragma once

#include <cstddef>
#include <string>
#include <utility>
#include <vector>

#include "storage/page/b_plus_tree_page.h"

namespace bustub {

#define B_PLUS_TREE_LEAF_PAGE_TYPE BPlusTreeLeafPage<KeyType, ValueType, KeyComparator, NumTombs>
#define LEAF_PAGE_HEADER_SIZE 16
#define LEAF_PAGE_DEFAULT_TOMB_CNT 0
#define LEAF_PAGE_TOMB_CNT ((NumTombs < 0) ? LEAF_PAGE_DEFAULT_TOMB_CNT : NumTombs)
#define LEAF_PAGE_SLOT_CNT                                                                               \
  ((BUSTUB_PAGE_SIZE - LEAF_PAGE_HEADER_SIZE - sizeof(size_t) - (LEAF_PAGE_TOMB_CNT * sizeof(size_t))) / \
   (sizeof(KeyType) + sizeof(ValueType)))  // NOLINT

/**
 * Store indexed key and record id(record id = page id combined with slot id,
 * see include/common/rid.h for detailed implementation) together within leaf
 * page. Only support unique key.
 *
 * Leaf pages also contain a fixed buffer of "tombstone" indexes for entries
 * that have been deleted.
 *
 * Leaf page format (keys are stored in order, tomb order is up to you):
 *  --------------------
 * | HEADER | TOMB_SIZE | (where TOMB_SIZE is num_tombstones_)
 *  --------------------
 *  -----------------------------------
 * | TOMB(0) | TOMB(1) | ... | TOMB(k) |
 *  -----------------------------------
 *  ---------------------------------
 * | KEY(1) | KEY(2) | ... | KEY(n) |
 *  ---------------------------------
 *  ---------------------------------
 * | RID(1) | RID(2) | ... | RID(n) |
 *  ---------------------------------
 *
 *  Header format (size in byte, 16 bytes in total):
 *  -----------------------------------------------
 * | PageType (4) | CurrentSize (4) | MaxSize (4) |
 *  -----------------------------------------------
 *  -----------------
 * | NextPageId (4) |
 *  -----------------
 */
FULL_INDEX_TEMPLATE_ARGUMENTS_DEFN
class BPlusTreeLeafPage : public BPlusTreePage {
 public:
  // Delete all constructor / destructor to ensure memory safety
  BPlusTreeLeafPage() = delete;
  BPlusTreeLeafPage(const BPlusTreeLeafPage &other) = delete;

  void Init(int max_size = LEAF_PAGE_SLOT_CNT);

  auto GetTombstones() const -> std::vector<KeyType>;

  // Helper methods
  auto GetNextPageId() const -> page_id_t;
  void SetNextPageId(page_id_t next_page_id);
  auto KeyAt(int index) const -> KeyType;
  void SetKeyAt(int index, const KeyType &key);
  void SetValueAt(int index, const ValueType &value);
  auto ValueAt(int index) const -> ValueType;
  void PushTombstone(size_t key_indx);
  auto TomestoneSize() const -> size_t;
  auto IsTombstone(int index) const -> bool {
    for (size_t i = 0; i < num_tombstones_; ++i) {
      if (tombstones_[i] == static_cast<size_t>(index)) {
        return true;
      }
    }
    return false;
  }

  void RemoveAt(int index) {
    if (index < 0 || index >= GetSize()) {
      return;
    }
    for (int i = index; i < GetSize() - 1; i++) {
      key_array_[i] = key_array_[i + 1];
      rid_array_[i] = rid_array_[i + 1];
    }
    ChangeSizeBy(-1);
    for (size_t i = 0; i < num_tombstones_; ++i) {
      if (tombstones_[i] > static_cast<size_t>(index)) {
        tombstones_[i]--;
      }
    }
  }

  auto PopFrontTombstone() -> size_t {
    if (num_tombstones_ == 0) {
      return 0;
    }
    size_t oldest = tombstones_[0];
    for (size_t i = 0; i + 1 < num_tombstones_; ++i) {
      tombstones_[i] = tombstones_[i + 1];
    }
    --num_tombstones_;
    return oldest;
  }

  
  auto RemoveTombstone(int index) -> bool {
    for (size_t i = 0; i < num_tombstones_; ++i) {
      if (tombstones_[i] == static_cast<size_t>(index)) {
        for (size_t j = i; j + 1 < num_tombstones_; ++j) {
          tombstones_[j] = tombstones_[j + 1];
        }
        --num_tombstones_;
        return true;
      }
    }
    return false;
  }


  auto KeyRefAt(int index) const -> const KeyType & { return key_array_[index]; }
  auto ValueRefAt(int index) const -> const ValueType & { return rid_array_[index]; }

  void ShiftTombstones(int insert_index) {
    for (size_t i = 0; i < num_tombstones_; ++i) {
      if (tombstones_[i] >= static_cast<size_t>(insert_index)) {
        tombstones_[i]++;
      }
    }
  }

  void SplitTombstones(BPlusTreeLeafPage *recipient, int mid_index) {
    size_t remaining_count = 0;
    for (size_t i = 0; i < num_tombstones_; ++i) {
      if (tombstones_[i] >= static_cast<size_t>(mid_index)) {
        recipient->tombstones_[recipient->num_tombstones_++] = tombstones_[i] - mid_index;
      } else {
        tombstones_[remaining_count++] = tombstones_[i];
      }
    }
    num_tombstones_ = remaining_count;
  }

  void CoalesceTombstones(BPlusTreeLeafPage *from_right, int left_start_size) {
    if (num_tombstones_ == 0) {
      for (size_t i = 0; i < from_right->num_tombstones_; ++i) {
        tombstones_[num_tombstones_++] = from_right->tombstones_[i] + left_start_size;
      }
    }
  }
  /**
   * @brief for test only return a string representing all keys in
   * this leaf page formatted as "(tombkey1, tombkey2, ...|key1,key2,key3,...)"
   *
   * @return std::string
   */
  auto ToString() const -> std::string {
    std::string kstr = "(";
    bool first = true;

    auto tombs = GetTombstones();
    for (size_t i = 0; i < tombs.size(); i++) {
      kstr.append(std::to_string(tombs[i].ToString()));
      if ((i + 1) < tombs.size()) {
        kstr.append(",");
      }
    }

    kstr.append("|");

    for (int i = 0; i < GetSize(); i++) {
      KeyType key = KeyAt(i);
      if (first) {
        first = false;
      } else {
        kstr.append(",");
      }

      kstr.append(std::to_string(key.ToString()));
    }
    kstr.append(")");

    return kstr;
  }

 private:
  page_id_t next_page_id_;
  size_t num_tombstones_;
  // Fixed-size tombstone buffer (indexes into key_array_ / rid_array_).
  size_t tombstones_[LEAF_PAGE_TOMB_CNT];
  // Array members for page data.
  KeyType key_array_[LEAF_PAGE_SLOT_CNT];
  ValueType rid_array_[LEAF_PAGE_SLOT_CNT];
  // Feel free to add more fields and helper functions below if needed
};

}  // namespace bustub
