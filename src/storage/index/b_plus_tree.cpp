//===----------------------------------------------------------------------===//
//
//                         BusTub
//
// b_plus_tree.cpp
//
// Identification: src/storage/index/b_plus_tree.cpp
//
// Copyright (c) 2015-2025, Carnegie Mellon University Database Group
//
//===----------------------------------------------------------------------===//

#include "storage/index/b_plus_tree.h"
#include <exception>
#include "buffer/traced_buffer_pool_manager.h"
#include "common/config.h"
#include "common/rid.h"
#include "storage/index/b_plus_tree_debug.h"
#include "storage/index/generic_key.h"
#include "storage/page/b_plus_tree_internal_page.h"
#include "storage/page/b_plus_tree_leaf_page.h"
#include "storage/page/b_plus_tree_page.h"
#include "storage/page/page_guard.h"

namespace bustub {

FULL_INDEX_TEMPLATE_ARGUMENTS
BPLUSTREE_TYPE::BPlusTree(std::string name, page_id_t header_page_id, BufferPoolManager *buffer_pool_manager,
                          const KeyComparator &comparator, int leaf_max_size, int internal_max_size)
    : bpm_(std::make_shared<TracedBufferPoolManager>(buffer_pool_manager)),
      index_name_(std::move(name)),
      comparator_(std::move(comparator)),
      leaf_max_size_(leaf_max_size),
      internal_max_size_(internal_max_size),
      header_page_id_(header_page_id) {
  WritePageGuard guard = bpm_->WritePage(header_page_id_);
  auto root_page = guard.AsMut<BPlusTreeHeaderPage>();
  root_page->root_page_id_ = INVALID_PAGE_ID;
}

/**
 * @brief Helper function to decide whether current b+tree is empty
 * @return Returns true if this B+ tree has no keys and values.
 */
FULL_INDEX_TEMPLATE_ARGUMENTS
auto BPLUSTREE_TYPE::IsEmpty() const -> bool {
  ReadPageGuard guard = bpm_->ReadPage(header_page_id_);
  auto header_page = guard.As<BPlusTreeHeaderPage>();
  return header_page->root_page_id_ == INVALID_PAGE_ID;
}

FULL_INDEX_TEMPLATE_ARGUMENTS
auto BPLUSTREE_TYPE::GetRootPageId() -> page_id_t {
  ReadPageGuard guard = bpm_->ReadPage(header_page_id_);
  auto header_page = guard.As<BPlusTreeHeaderPage>();
  return header_page->root_page_id_;
}

/*****************************************************************************
 * SEARCH
 *****************************************************************************/
/**
 * @brief Return the only value that associated with input key
 *
 * This method is used for point query
 *
 * @param key input key
 * @param[out] result vector that stores the only value that associated with input key, if the value exists
 * @return : true means key exists
 */
FULL_INDEX_TEMPLATE_ARGUMENTS
auto BPLUSTREE_TYPE::GetValue(const KeyType &key, std::vector<ValueType> *result) -> bool {
  // UNIMPLEMENTED("TODO(P2): Add implementation.");
  //  Declaration of context instance. Using the Context is not necessary but advised.

  // page_id_t root_page_id = GetRootPageId();
  ReadPageGuard root_head_guard = bpm_->ReadPage(header_page_id_);
  auto header_page = root_head_guard.As<BPlusTreeHeaderPage>();
  auto root_page_id = header_page->root_page_id_;

  if (root_page_id == INVALID_PAGE_ID) return false;
  ReadPageGuard page_guard = bpm_->ReadPage(root_page_id);
  root_head_guard.Drop();

  auto current = page_guard.As<BPlusTreePage>();
  while (!current->IsLeafPage()) {
    auto *internal_node = page_guard.As<InternalPage>();

    int left_idx = 1;
    int right_idx = internal_node->GetSize();
    while (left_idx < right_idx) {
      int mid = left_idx + (right_idx - left_idx) / 2;
      if (comparator_(internal_node->KeyAt(mid), key) <= 0) {
        left_idx = mid + 1;
      } else {
        right_idx = mid;
      }
    }
    page_id_t child_page_id = internal_node->ValueAt(left_idx - 1);

    // ctx.read_set_.push_back(std::move(page_guard));we don't need the context here task4

    page_guard = bpm_->ReadPage(child_page_id);
    current = page_guard.As<BPlusTreePage>();
  }
  auto *leaf_node = page_guard.As<LeafPage>();
  int size = leaf_node->GetSize();

  int left_idx = 0;
  int right_idx = size;
  while (left_idx < right_idx) {
    int mid = left_idx + (right_idx - left_idx) / 2;
    if (comparator_(leaf_node->KeyAt(mid), key) < 0) {
      left_idx = mid + 1;
    } else {
      right_idx = mid;
    }
  }
  int insert_index = left_idx;

  if (insert_index < size && comparator_(leaf_node->KeyAt(insert_index), key) == 0) {
    if (leaf_node->IsTombstone(insert_index)) {
      return false;
    }
    result->push_back(leaf_node->ValueAt(insert_index));
    return true;
  }

  return false;
}

/**
 * @brief Helper function to create a new root internal page when a split node has no parent.
 *
 * @param mid_key The middle key to place in the new parent
 * @param left The page_id of the left child node
 * @param right The page_id of the right child node
 */
FULL_INDEX_TEMPLATE_ARGUMENTS
auto BPLUSTREE_TYPE::InsertInFatherNotExist(const KeyType &mid_key, page_id_t left, page_id_t right) -> WritePageGuard {
  auto new_father_page_id = bpm_->NewPage();
  auto new_father_page_guard = bpm_->WritePage(new_father_page_id);
  auto *new_father_internal_page = new_father_page_guard.AsMut<InternalPage>();
  new_father_internal_page->Init(internal_max_size_);
  new_father_internal_page->SetKeyAt(1, mid_key);
  new_father_internal_page->SetValueAt(0, left);
  new_father_internal_page->SetValueAt(1, right);
  new_father_internal_page->SetSize(2);

  return new_father_page_guard;
}

/**
 * @brief Helper function to insert a promoted key and right child into an existing parent,
 * splitting recursively if the parent overflows.
 *
 * @param mid_key The promoted middle key to insert into the parent
 * @param right The page_id of the new right child node
 * @param ctx The context tracking the write guard path
 */
FULL_INDEX_TEMPLATE_ARGUMENTS
void BPLUSTREE_TYPE::InsertInFatherThatExist(const KeyType &mid_key, page_id_t right, Context &ctx) {
  auto father_guard = std::move(ctx.write_set_.back());
  ctx.write_set_.pop_back();

  auto *father_page = father_guard.AsMut<InternalPage>();
  int max = father_page->GetSize();

  int left_idx = 1;
  int right_idx = max;
  while (left_idx < right_idx) {
    int mid = left_idx + (right_idx - left_idx) / 2;
    if (comparator_(father_page->KeyAt(mid), mid_key) < 0) {
      left_idx = mid + 1;
    } else {
      right_idx = mid;
    }
  }
  int index = left_idx;

  for (int i = max; i > index; --i) {
    father_page->SetKeyAt(i, father_page->KeyAt(i - 1));
    father_page->SetValueAt(i, father_page->ValueAt(i - 1));
  }

  father_page->SetKeyAt(index, mid_key);
  father_page->SetValueAt(index, right);
  father_page->SetSize(father_page->GetSize() + 1);

  if (father_page->GetSize() > father_page->GetMaxSize()) {
    auto new_internal_page_id = bpm_->NewPage();
    auto new_internal_guard = bpm_->WritePage(new_internal_page_id);
    auto *new_internal_page = new_internal_guard.AsMut<InternalPage>();
    new_internal_page->Init(internal_max_size_);

    int mid_index = new_internal_page->GetMinSize();
    int j = 0;
    auto up_key = father_page->KeyAt(mid_index);

    for (int i = mid_index; i < father_page->GetSize(); i++) {
      new_internal_page->SetKeyAt(j, father_page->KeyAt(i));
      new_internal_page->SetValueAt(j, father_page->ValueAt(i));
      j++;
    }

    new_internal_page->ChangeSizeBy(j);
    father_page->ChangeSizeBy(-1 * j);

    if (ctx.write_set_.empty()) {
      auto father = InsertInFatherNotExist(up_key, father_guard.GetPageId(), new_internal_page_id);
      auto *header_node = ctx.header_page_->AsMut<BPlusTreeHeaderPage>();
      header_node->root_page_id_ = father.GetPageId();
    } else {
      InsertInFatherThatExist(up_key, new_internal_page_id, ctx);
    }
  }
}

/*****************************************************************************
 * INSERTION
 *****************************************************************************/
/**
 * @brief Insert constant key & value pair into b+ tree
 *
 * if current tree is empty, start new tree, update root page id and insert
 * entry; otherwise, insert into leaf page.
 *
 * @param key the key to insert
 * @param value the value associated with key
 * @return: since we only support unique key, if user try to insert duplicate
 * keys return false; otherwise, return true.
 */
FULL_INDEX_TEMPLATE_ARGUMENTS
auto BPLUSTREE_TYPE::Insert(const KeyType &key, const ValueType &value) -> bool {
  // =========================================================================
  // PASS 1: Optimistic Latch Crabbing (Read latches down, Write latch on leaf)
  // =========================================================================
  {
    ReadPageGuard parent_guard = bpm_->ReadPage(header_page_id_);
    page_id_t child_id = parent_guard.As<BPlusTreeHeaderPage>()->root_page_id_;

    if (child_id != INVALID_PAGE_ID) {
      WritePageGuard leaf_guard;

      while (true) {
        ReadPageGuard child_guard = bpm_->ReadPage(child_id);
        const auto *child_page = child_guard.As<BPlusTreePage>();

        if (!child_page->IsLeafPage()) {
          const auto *internal_node = child_guard.As<InternalPage>();
          int left_idx = 1;
          int right_idx = internal_node->GetSize();
          while (left_idx < right_idx) {
            int mid = left_idx + (right_idx - left_idx) / 2;
            if (comparator_(internal_node->KeyAt(mid), key) <= 0) {
              left_idx = mid + 1;
            } else {
              right_idx = mid;
            }
          }
          child_id = internal_node->ValueAt(left_idx - 1);
          parent_guard = std::move(child_guard);  
        } else {
          child_guard.Drop();
          leaf_guard = bpm_->WritePage(child_id);
          parent_guard.Drop();
          break;
        }
      }

      const auto *leaf_read = leaf_guard.As<LeafPage>();
      int size = leaf_read->GetSize();

      int left_idx = 0;
      int right_idx = size;
      while (left_idx < right_idx) {
        int mid = left_idx + (right_idx - left_idx) / 2;
        if (comparator_(leaf_read->KeyAt(mid), key) < 0) {
          left_idx = mid + 1;
        } else {
          right_idx = mid;
        }
      }
      int insert_index = left_idx;

      if (insert_index < size && comparator_(leaf_read->KeyAt(insert_index), key) == 0) {
        if (leaf_read->IsTombstone(insert_index)) {
          auto *leaf_node = leaf_guard.AsMut<LeafPage>();
          leaf_node->RemoveTombstone(insert_index);
          leaf_node->SetValueAt(insert_index, value);
          return true;
        }
        return false;
      }

      if (size + 1 < leaf_read->GetMaxSize()) {
        auto *leaf_node = leaf_guard.AsMut<LeafPage>();
        for (int i = size; i > insert_index; --i) {
          leaf_node->SetKeyAt(i, leaf_node->KeyAt(i - 1));
          leaf_node->SetValueAt(i, leaf_node->ValueAt(i - 1));
        }
        leaf_node->ShiftTombstones(insert_index);
        leaf_node->SetKeyAt(insert_index, key);
        leaf_node->SetValueAt(insert_index, value);
        leaf_node->SetSize(size + 1);
        return true;
      }
    }
  }

  // =========================================================================
  // PASS 2: Pessimistic Latch Crabbing (Empty tree OR Leaf needs Split)
  // =========================================================================
  Context ctx;
  ctx.header_page_ = bpm_->WritePage(header_page_id_);
  auto *header_node = ctx.header_page_->AsMut<BPlusTreeHeaderPage>();
  ctx.root_page_id_ = header_node->root_page_id_;

  if (ctx.root_page_id_ == INVALID_PAGE_ID) {
    auto new_root_page_id = bpm_->NewPage();
    ctx.root_page_id_ = new_root_page_id;
    auto root_guard = bpm_->WritePage(new_root_page_id);

    auto *leaf_node = root_guard.AsMut<LeafPage>();
    leaf_node->Init(leaf_max_size_);
    leaf_node->SetKeyAt(0, key);
    leaf_node->SetValueAt(0, value);
    leaf_node->SetSize(1);

    header_node->root_page_id_ = new_root_page_id;
    return true;
  }

  WritePageGuard current_guard = bpm_->WritePage(ctx.root_page_id_);
  auto *current_page = current_guard.As<BPlusTreePage>();

  while (!current_page->IsLeafPage()) {
    const auto *internal_node = current_guard.As<InternalPage>();

    if (internal_node->GetSize() < internal_node->GetMaxSize()) {
      ctx.write_set_.clear();
      if (ctx.header_page_.has_value()) {
        ctx.header_page_.reset();
      }
    }

    int left_idx = 1;
    int right_idx = internal_node->GetSize();
    while (left_idx < right_idx) {
      int mid = left_idx + (right_idx - left_idx) / 2;
      if (comparator_(internal_node->KeyAt(mid), key) <= 0) {
        left_idx = mid + 1;
      } else {
        right_idx = mid;
      }
    }
    page_id_t child_page_id = internal_node->ValueAt(left_idx - 1);

    ctx.write_set_.push_back(std::move(current_guard));
    current_guard = bpm_->WritePage(child_page_id);
    current_page = current_guard.As<BPlusTreePage>();
  }

  auto *leaf_node = current_guard.AsMut<LeafPage>();
  int size = leaf_node->GetSize();

  int left_idx = 0;
  int right_idx = size;
  while (left_idx < right_idx) {
    int mid = left_idx + (right_idx - left_idx) / 2;
    if (comparator_(leaf_node->KeyAt(mid), key) < 0) {
      left_idx = mid + 1;
    } else {
      right_idx = mid;
    }
  }
  int insert_index = left_idx;

  if (insert_index < size && comparator_(leaf_node->KeyAt(insert_index), key) == 0) {
    if (leaf_node->IsTombstone(insert_index)) {
      leaf_node->RemoveTombstone(insert_index);
      leaf_node->SetValueAt(insert_index, value);
      return true;
    }
    return false;
  }

  if (size + 1 < leaf_node->GetMaxSize()) {
    ctx.write_set_.clear();
    if (ctx.header_page_.has_value()) {
      ctx.header_page_.reset();
    }
    for (int i = size; i > insert_index; --i) {
      leaf_node->SetKeyAt(i, leaf_node->KeyAt(i - 1));
      leaf_node->SetValueAt(i, leaf_node->ValueAt(i - 1));
    }
    leaf_node->ShiftTombstones(insert_index);
    leaf_node->SetKeyAt(insert_index, key);
    leaf_node->SetValueAt(insert_index, value);
    leaf_node->SetSize(size + 1);
    return true;
  }

  for (int i = size; i > insert_index; --i) {
    leaf_node->SetKeyAt(i, leaf_node->KeyAt(i - 1));
    leaf_node->SetValueAt(i, leaf_node->ValueAt(i - 1));
  }
  leaf_node->ShiftTombstones(insert_index);
  leaf_node->SetKeyAt(insert_index, key);
  leaf_node->SetValueAt(insert_index, value);
  leaf_node->SetSize(size + 1);

  auto new_leaf_page_id = bpm_->NewPage();
  auto new_leaf_page_guard = bpm_->WritePage(new_leaf_page_id);
  auto *new_leaf_page = new_leaf_page_guard.AsMut<LeafPage>();
  new_leaf_page->Init(leaf_max_size_);

  int mid_index = leaf_node->GetMinSize();
  int j = 0;

  for (int i = mid_index; i < leaf_node->GetMaxSize(); i++) {
    new_leaf_page->SetKeyAt(j, leaf_node->KeyAt(i));
    new_leaf_page->SetValueAt(j, leaf_node->ValueAt(i));
    j++;
  }

  new_leaf_page->ChangeSizeBy(j);
  leaf_node->ChangeSizeBy(-1 * j);

  leaf_node->SplitTombstones(new_leaf_page, mid_index);

  page_id_t next_before_split = leaf_node->GetNextPageId();
  new_leaf_page->SetNextPageId(next_before_split);
  leaf_node->SetNextPageId(new_leaf_page_guard.GetPageId());

  if (ctx.write_set_.empty()) {
    auto father =
        InsertInFatherNotExist(new_leaf_page->KeyAt(0), current_guard.GetPageId(), new_leaf_page_guard.GetPageId());
    header_node->root_page_id_ = father.GetPageId();
  } else {
    InsertInFatherThatExist(new_leaf_page->KeyAt(0), new_leaf_page_guard.GetPageId(), ctx);
  }

  return true;
}
/*****************************************************************************
 * REMOVE
 *****************************************************************************/
/**
 * @brief Delete key & value pair associated with input key
 * If current tree is empty, return immediately.
 * If not, User needs to first find the right leaf page as deletion target, then
 * delete entry from leaf page. Remember to deal with redistribute or merge if
 * necessary.
 *
 * @param key input key
 */
FULL_INDEX_TEMPLATE_ARGUMENTS
auto BPLUSTREE_TYPE::RemoveEntryFromLeaf(LeafPage *leaf_node, const KeyType &key) -> bool {
  int size = leaf_node->GetSize();
  int left_idx = 0;
  int right_idx = size;
  while (left_idx < right_idx) {
    int mid = left_idx + (right_idx - left_idx) / 2;
    if (comparator_(leaf_node->KeyAt(mid), key) < 0) {
      left_idx = mid + 1;
    } else {
      right_idx = mid;
    }
  }
  int key_idx = left_idx;

  if (key_idx >= size || comparator_(leaf_node->KeyAt(key_idx), key) != 0 || leaf_node->IsTombstone(key_idx)) {
    return false;
  }

  if (static_cast<size_t>(LEAF_PAGE_TOMB_CNT) > leaf_node->TomestoneSize()) {
    leaf_node->PushTombstone(static_cast<size_t>(key_idx));
    return true;
  }

  if (LEAF_PAGE_TOMB_CNT == 0) {
    leaf_node->RemoveAt(key_idx);
  } else {
    size_t oldest_idx = leaf_node->PopFrontTombstone();
    leaf_node->RemoveAt(static_cast<int>(oldest_idx));
    if (static_cast<size_t>(key_idx) > oldest_idx) {
      key_idx--;
    }
    leaf_node->PushTombstone(static_cast<size_t>(key_idx));
  }
  return true;
}

FULL_INDEX_TEMPLATE_ARGUMENTS
void BPLUSTREE_TYPE::HandleInternalUnderflow(WritePageGuard child_guard, Context &ctx) {

  while (child_guard.GetPageId() != ctx.root_page_id_) {
    auto *child_internal = child_guard.AsMut<InternalPage>();
    if (child_internal->GetSize() >= child_internal->GetMinSize()) {
      return;
    }

    WritePageGuard grand_parent_guard = std::move(ctx.write_set_.back());
    ctx.write_set_.pop_back();
    auto *grand_parent = grand_parent_guard.AsMut<InternalPage>();

    int child_idx = -1;
    for (int i = 0; i < grand_parent->GetSize(); i++) {
      if (grand_parent->ValueAt(i) == child_guard.GetPageId()) {
        child_idx = i;
        break;
      }
    }

    page_id_t left_id = (child_idx > 0) ? grand_parent->ValueAt(child_idx - 1) : INVALID_PAGE_ID;
    page_id_t right_id =
        (child_idx + 1 < grand_parent->GetSize()) ? grand_parent->ValueAt(child_idx + 1) : INVALID_PAGE_ID;

    // 1. Borrow from left internal sibling
    if (left_id != INVALID_PAGE_ID) {
      WritePageGuard left_guard = bpm_->WritePage(left_id);
      auto *left_internal = left_guard.AsMut<InternalPage>();
      if (left_internal->GetSize() > left_internal->GetMinSize()) {
        int last_idx = left_internal->GetSize() - 1;
        for (int i = child_internal->GetSize(); i > 1; --i) {
          child_internal->SetKeyAt(i, child_internal->KeyAt(i - 1));
        }
        for (int i = child_internal->GetSize(); i > 0; --i) {
          child_internal->SetValueAt(i, child_internal->ValueAt(i - 1));
        }
        child_internal->SetKeyAt(1, grand_parent->KeyAt(child_idx));
        child_internal->SetValueAt(0, left_internal->ValueAt(last_idx));
        child_internal->ChangeSizeBy(1);

        grand_parent->SetKeyAt(child_idx, left_internal->KeyAt(last_idx));
        left_internal->ChangeSizeBy(-1);
        return;
      }
    }

    // 2. Borrow from right internal sibling
    if (right_id != INVALID_PAGE_ID) {
      WritePageGuard right_guard = bpm_->WritePage(right_id);
      auto *right_internal = right_guard.AsMut<InternalPage>();
      if (right_internal->GetSize() > right_internal->GetMinSize()) {
        int end_idx = child_internal->GetSize();
        child_internal->SetKeyAt(end_idx, grand_parent->KeyAt(child_idx + 1));
        child_internal->SetValueAt(end_idx, right_internal->ValueAt(0));
        child_internal->ChangeSizeBy(1);

        grand_parent->SetKeyAt(child_idx + 1, right_internal->KeyAt(1));
        for (int i = 1; i < right_internal->GetSize() - 1; ++i) {
          right_internal->SetKeyAt(i, right_internal->KeyAt(i + 1));
        }
        for (int i = 0; i < right_internal->GetSize() - 1; ++i) {
          right_internal->SetValueAt(i, right_internal->ValueAt(i + 1));
        }
        right_internal->ChangeSizeBy(-1);
        return;
      }
    }

    // 3. Merge with left internal sibling
    if (left_id != INVALID_PAGE_ID) {
      WritePageGuard left_guard = bpm_->WritePage(left_id);
      auto *left_internal = left_guard.AsMut<InternalPage>();
      int left_start = left_internal->GetSize();
      left_internal->SetKeyAt(left_start, grand_parent->KeyAt(child_idx));
      left_internal->SetValueAt(left_start, child_internal->ValueAt(0));
      for (int i = 1; i < child_internal->GetSize(); ++i) {
        left_internal->SetKeyAt(left_start + i, child_internal->KeyAt(i));
        left_internal->SetValueAt(left_start + i, child_internal->ValueAt(i));
      }
      left_internal->ChangeSizeBy(child_internal->GetSize());

      page_id_t dead_id = child_guard.GetPageId();
      child_guard.Drop();
      bpm_->DeletePage(dead_id);

      grand_parent->RemoveAt(child_idx);
    } else if (right_id != INVALID_PAGE_ID) {
      // 4. Merge with right internal sibling
      WritePageGuard right_guard = bpm_->WritePage(right_id);
      auto *right_internal = right_guard.AsMut<InternalPage>();
      int child_start = child_internal->GetSize();
      child_internal->SetKeyAt(child_start, grand_parent->KeyAt(child_idx + 1));
      child_internal->SetValueAt(child_start, right_internal->ValueAt(0));
      for (int i = 1; i < right_internal->GetSize(); ++i) {
        child_internal->SetKeyAt(child_start + i, right_internal->KeyAt(i));
        child_internal->SetValueAt(child_start + i, right_internal->ValueAt(i));
      }
      child_internal->ChangeSizeBy(right_internal->GetSize());

      page_id_t dead_id = right_id;
      right_guard.Drop();
      bpm_->DeletePage(dead_id);

      grand_parent->RemoveAt(child_idx + 1);
    }

    child_guard = std::move(grand_parent_guard);
  }

  // 5. Shrink root if it has only 1 child pointer left
  auto *root_internal = child_guard.AsMut<InternalPage>();
  if (root_internal->GetSize() == 1) {
  auto *header_node = ctx.header_page_->AsMut<BPlusTreeHeaderPage>();
    header_node->root_page_id_ = root_internal->ValueAt(0);
    child_guard.Drop();
    bpm_->DeletePage(ctx.root_page_id_);
  }
}

FULL_INDEX_TEMPLATE_ARGUMENTS
void BPLUSTREE_TYPE::HandleLeafUnderflow(WritePageGuard &leaf_guard, Context &ctx) {
  auto *leaf_node = leaf_guard.AsMut<LeafPage>();
  WritePageGuard parent = std::move(ctx.write_set_.back());
  ctx.write_set_.pop_back();
  auto *parent_page = parent.AsMut<InternalPage>();

  int my_idx = -1;
  for (int i = 0; i < parent_page->GetSize(); i++) {
    if (parent_page->ValueAt(i) == leaf_guard.GetPageId()) {
      my_idx = i;
      break;
    }
  }

  page_id_t left_sibling_id = (my_idx > 0) ? parent_page->ValueAt(my_idx - 1) : INVALID_PAGE_ID;
  page_id_t right_sibling_id =
      (my_idx + 1 < parent_page->GetSize()) ? parent_page->ValueAt(my_idx + 1) : INVALID_PAGE_ID;

  // 1. Try borrowing from left leaf sibling
  if (left_sibling_id != INVALID_PAGE_ID) {
    WritePageGuard left = bpm_->WritePage(left_sibling_id);
    LeafPage *left_leaf_node = left.AsMut<LeafPage>();
    while (leaf_node->GetSize() < leaf_node->GetMinSize() &&
           left_leaf_node->GetSize() > left_leaf_node->GetMinSize()) {
      int last_idx = left_leaf_node->GetSize() - 1;
      KeyType max_key = left_leaf_node->KeyAt(last_idx);
      ValueType max_value = left_leaf_node->ValueAt(last_idx);
      bool was_tombstone = left_leaf_node->IsTombstone(last_idx);

      for (int i = leaf_node->GetSize(); i > 0; --i) {
        leaf_node->SetKeyAt(i, leaf_node->KeyAt(i - 1));
        leaf_node->SetValueAt(i, leaf_node->ValueAt(i - 1));
      }
      leaf_node->ShiftTombstones(0);
      leaf_node->SetKeyAt(0, max_key);
      leaf_node->SetValueAt(0, max_value);
      leaf_node->ChangeSizeBy(1);

      if (was_tombstone) {
        if (LEAF_PAGE_TOMB_CNT == 0) {
          leaf_node->RemoveAt(0);
        } else if (static_cast<size_t>(LEAF_PAGE_TOMB_CNT) <= leaf_node->TomestoneSize()) {
          size_t oldest_idx = leaf_node->PopFrontTombstone();
          leaf_node->RemoveAt(static_cast<int>(oldest_idx));
          leaf_node->PushTombstone(0);
        } else {
          leaf_node->PushTombstone(0);
        }
      }

      left_leaf_node->RemoveAt(last_idx);
      parent_page->SetKeyAt(my_idx, leaf_node->KeyAt(0));
    }
    if (leaf_node->GetSize() >= leaf_node->GetMinSize()) {
      return;
    }
  }

  // 2. Try borrowing from right leaf sibling
  if (right_sibling_id != INVALID_PAGE_ID) {
    WritePageGuard right = bpm_->WritePage(right_sibling_id);
    LeafPage *right_leaf_node = right.AsMut<LeafPage>();
    while (leaf_node->GetSize() < leaf_node->GetMinSize() &&
           right_leaf_node->GetSize() > right_leaf_node->GetMinSize()) {
      KeyType min_key = right_leaf_node->KeyAt(0);
      ValueType min_value = right_leaf_node->ValueAt(0);
      bool was_tombstone = right_leaf_node->IsTombstone(0);

      int my_last = leaf_node->GetSize();
      leaf_node->SetKeyAt(my_last, min_key);
      leaf_node->SetValueAt(my_last, min_value);
      leaf_node->ChangeSizeBy(1);

      if (was_tombstone) {
        if (LEAF_PAGE_TOMB_CNT == 0) {
          leaf_node->RemoveAt(my_last);
        } else if (static_cast<size_t>(LEAF_PAGE_TOMB_CNT) <= leaf_node->TomestoneSize()) {
          size_t oldest_idx = leaf_node->PopFrontTombstone();
          leaf_node->RemoveAt(static_cast<int>(oldest_idx));
          if (static_cast<size_t>(my_last) > oldest_idx) {
            my_last--;
          }
          leaf_node->PushTombstone(static_cast<size_t>(my_last));
        } else {
          leaf_node->PushTombstone(static_cast<size_t>(my_last));
        }
      }

      right_leaf_node->RemoveAt(0);
      parent_page->SetKeyAt(my_idx + 1, right_leaf_node->KeyAt(0));
    }
    if (leaf_node->GetSize() >= leaf_node->GetMinSize()) {
      return;
    }
  }

  // 3. Leaf Merge (Coalesce)
  if (left_sibling_id != INVALID_PAGE_ID) {
    WritePageGuard left_guard = bpm_->WritePage(left_sibling_id);
    auto *left_page = left_guard.AsMut<LeafPage>();

    int left_start_size = left_page->GetSize();
    for (int i = 0; i < leaf_node->GetSize(); i++) {
      left_page->SetKeyAt(left_start_size + i, leaf_node->KeyAt(i));
      left_page->SetValueAt(left_start_size + i, leaf_node->ValueAt(i));
    }
    left_page->ChangeSizeBy(leaf_node->GetSize());
    left_page->CoalesceTombstones(leaf_node, left_start_size);
    left_page->SetNextPageId(leaf_node->GetNextPageId());

    page_id_t dead_page_id = leaf_guard.GetPageId();
    leaf_guard.Drop();
    bpm_->DeletePage(dead_page_id);

    parent_page->RemoveAt(my_idx);
  } else if (right_sibling_id != INVALID_PAGE_ID) {
    WritePageGuard right_guard = bpm_->WritePage(right_sibling_id);
    auto *right_page = right_guard.AsMut<LeafPage>();

    int left_start_size = leaf_node->GetSize();
    for (int i = 0; i < right_page->GetSize(); i++) {
      leaf_node->SetKeyAt(left_start_size + i, right_page->KeyAt(i));
      leaf_node->SetValueAt(left_start_size + i, right_page->ValueAt(i));
    }
    leaf_node->ChangeSizeBy(right_page->GetSize());
    leaf_node->CoalesceTombstones(right_page, left_start_size);
    leaf_node->SetNextPageId(right_page->GetNextPageId());

    page_id_t dead_page_id = right_sibling_id;
    right_guard.Drop();
    bpm_->DeletePage(dead_page_id);

    parent_page->RemoveAt(my_idx + 1);
  }

  // 4. Propagate Underflow Upwards through Internal Nodes
  HandleInternalUnderflow(std::move(parent), ctx);
}

FULL_INDEX_TEMPLATE_ARGUMENTS
void BPLUSTREE_TYPE::Remove(const KeyType &key) {
  // =========================================================================
  // PASS 1: Optimistic Latch Crabbing (Read latches down, Write latch on leaf)
  // =========================================================================
  {
    ReadPageGuard parent_guard = bpm_->ReadPage(header_page_id_);
    page_id_t child_id = parent_guard.As<BPlusTreeHeaderPage>()->root_page_id_;

    if (child_id == INVALID_PAGE_ID) {
      return;
    }

    WritePageGuard leaf_guard;
    while (true) {
      ReadPageGuard child_guard = bpm_->ReadPage(child_id);
      const auto *child_page = child_guard.As<BPlusTreePage>();

      if (!child_page->IsLeafPage()) {
        const auto *internal_node = child_guard.As<InternalPage>();
        int left_idx = 1;
        int right_idx = internal_node->GetSize();
        while (left_idx < right_idx) {
          int mid = left_idx + (right_idx - left_idx) / 2;
          if (comparator_(internal_node->KeyAt(mid), key) <= 0) {
            left_idx = mid + 1;
          } else {
            right_idx = mid;
          }
        }
        child_id = internal_node->ValueAt(left_idx - 1);
        parent_guard = std::move(child_guard);
      } else {
        child_guard.Drop();
        leaf_guard = bpm_->WritePage(child_id);
        parent_guard.Drop();
        break;
      }
    }

    const auto *leaf_read = leaf_guard.As<LeafPage>();
    int size = leaf_read->GetSize();

    int left_idx = 0;
    int right_idx = size;
    while (left_idx < right_idx) {
      int mid = left_idx + (right_idx - left_idx) / 2;
      if (comparator_(leaf_read->KeyAt(mid), key) < 0) {
        left_idx = mid + 1;
      } else {
        right_idx = mid;
      }
    }
    int key_idx = left_idx;

    if (key_idx >= size || comparator_(leaf_read->KeyAt(key_idx), key) != 0 || leaf_read->IsTombstone(key_idx)) {
      return;
    }

    bool can_use_tombstone = static_cast<size_t>(LEAF_PAGE_TOMB_CNT) > leaf_read->TomestoneSize();
    bool safe_physical_delete = (size - 1 >= leaf_read->GetMinSize()) && (size > 1);

    if (can_use_tombstone || safe_physical_delete) {
      RemoveEntryFromLeaf(leaf_guard.AsMut<LeafPage>(), key);
      return;
    }
  }

  // =========================================================================
  // PASS 2: Pessimistic Latch Crabbing (Underflow or Root becomes empty)
  // =========================================================================
  Context ctx;
  ctx.header_page_ = bpm_->WritePage(header_page_id_);
  auto *header_node = ctx.header_page_->AsMut<BPlusTreeHeaderPage>();
  ctx.root_page_id_ = header_node->root_page_id_;
  if (ctx.root_page_id_ == INVALID_PAGE_ID) {
    return;
  }

  WritePageGuard current_node = bpm_->WritePage(ctx.root_page_id_);
  auto *current = current_node.As<BPlusTreePage>();
  while (!current->IsLeafPage()) {
    const auto *internal_node = current_node.As<InternalPage>();

    bool is_safe = (current_node.GetPageId() == ctx.root_page_id_)
                       ? (internal_node->GetSize() > 2)
                       : (internal_node->GetSize() > internal_node->GetMinSize());
    if (is_safe) {
      ctx.write_set_.clear();
      if (ctx.header_page_.has_value()) {
        ctx.header_page_.reset();
      }
    }

    int left_idx = 1;
    int right_idx = internal_node->GetSize();
    while (left_idx < right_idx) {
      int mid = left_idx + (right_idx - left_idx) / 2;
      if (comparator_(internal_node->KeyAt(mid), key) <= 0) {
        left_idx = mid + 1;
      } else {
        right_idx = mid;
      }
    }
    page_id_t child_page_id = internal_node->ValueAt(left_idx - 1);
    ctx.write_set_.push_back(std::move(current_node));

    current_node = bpm_->WritePage(child_page_id);
    current = current_node.As<BPlusTreePage>();
  }

  LeafPage *leaf_node = current_node.AsMut<LeafPage>();

  if (current_node.GetPageId() != ctx.root_page_id_ &&
      (static_cast<size_t>(LEAF_PAGE_TOMB_CNT) > leaf_node->TomestoneSize() ||
       leaf_node->GetSize() - 1 >= leaf_node->GetMinSize())) {
    ctx.write_set_.clear();
    if (ctx.header_page_.has_value()) {
      ctx.header_page_.reset();
    }
  }

  // 1. Remove entry from leaf (Tombstone or Physical)
  if (!RemoveEntryFromLeaf(leaf_node, key)) {
    return;
  }

  // 2. Check if leaf is root
  if (current_node.GetPageId() == ctx.root_page_id_) {
    if (leaf_node->GetSize() == 0) {
      header_node->root_page_id_ = INVALID_PAGE_ID;
      current_node.Drop();
      bpm_->DeletePage(ctx.root_page_id_);
    }
    return;
  }

  // 3. Return early if no underflow
  if (leaf_node->GetSize() >= leaf_node->GetMinSize()) {
    return;
  }

  // 4. Handle underflow on leaf and propagate upwards
  HandleLeafUnderflow(current_node, ctx);
}

/*****************************************************************************
 * INDEX ITERATOR
 *****************************************************************************/
/**
 * @brief Input parameter is void, find the leftmost leaf page first, then construct
 * index iterator
 *
 * You may want to implement this while implementing Task #3.
 *
 * @return : index iterator
 */
FULL_INDEX_TEMPLATE_ARGUMENTS
auto BPLUSTREE_TYPE::Begin() -> INDEXITERATOR_TYPE {
  ReadPageGuard header_guard = bpm_->ReadPage(header_page_id_);
  const auto *header = header_guard.As<BPlusTreeHeaderPage>();
  if (header->root_page_id_ == INVALID_PAGE_ID) {
    return End();
  }

  ReadPageGuard current_guard = bpm_->ReadPage(header->root_page_id_);
  header_guard.Drop();

  while (!current_guard.As<BPlusTreePage>()->IsLeafPage()) {
    const auto *internal = current_guard.As<InternalPage>();
    page_id_t leftmost_child_id = internal->ValueAt(0);
    current_guard = bpm_->ReadPage(leftmost_child_id);
  }

  page_id_t leaf_page_id = current_guard.GetPageId();
  return INDEXITERATOR_TYPE(bpm_.get(), std::move(current_guard), leaf_page_id, 0);
}

/**
 * @brief Input parameter is low key, find the leaf page that contains the input key
 * first, then construct index iterator
 * @return : index iterator
 */
FULL_INDEX_TEMPLATE_ARGUMENTS
auto BPLUSTREE_TYPE::Begin(const KeyType &key) -> INDEXITERATOR_TYPE {
  ReadPageGuard header_guard = bpm_->ReadPage(header_page_id_);
  const auto *header = header_guard.As<BPlusTreeHeaderPage>();
  if (header->root_page_id_ == INVALID_PAGE_ID) {
    return End();
  }

  ReadPageGuard current_guard = bpm_->ReadPage(header->root_page_id_);
  header_guard.Drop();

  while (!current_guard.As<BPlusTreePage>()->IsLeafPage()) {
    const auto *internal = current_guard.As<InternalPage>();
    int left = 1;
    int right = internal->GetSize();
    while (left < right) {
      int mid = left + (right - left) / 2;
      if (comparator_(internal->KeyAt(mid), key) <= 0) {
        left = mid + 1;
      } else {
        right = mid;
      }
    }
    page_id_t child_id = internal->ValueAt(left - 1);
    current_guard = bpm_->ReadPage(child_id);
  }

  const auto *leaf = current_guard.As<LeafPage>();
  int left = 0;
  int right = leaf->GetSize();
  while (left < right) {
    int mid = left + (right - left) / 2;
    if (comparator_(leaf->KeyAt(mid), key) < 0) {
      left = mid + 1;
    } else {
      right = mid;
    }
  }

  page_id_t leaf_page_id = current_guard.GetPageId();
  return INDEXITERATOR_TYPE(bpm_.get(), std::move(current_guard), leaf_page_id, left);
}

/**
 * @brief Input parameter is void, construct an index iterator representing the end
 * of the key/value pair in the leaf node
 * @return : index iterator
 */
FULL_INDEX_TEMPLATE_ARGUMENTS
auto BPLUSTREE_TYPE::End() -> INDEXITERATOR_TYPE { return INDEXITERATOR_TYPE(); }

// Explicit instantiations for all used template combinations
template class BPlusTree<GenericKey<4>, RID, GenericComparator<4>>;

template class BPlusTree<GenericKey<8>, RID, GenericComparator<8>>;
template class BPlusTree<GenericKey<8>, RID, GenericComparator<8>, 1>;
template class BPlusTree<GenericKey<8>, RID, GenericComparator<8>, 2>;
template class BPlusTree<GenericKey<8>, RID, GenericComparator<8>, 3>;
template class BPlusTree<GenericKey<8>, RID, GenericComparator<8>, -1>;

template class BPlusTree<GenericKey<16>, RID, GenericComparator<16>>;

template class BPlusTree<GenericKey<32>, RID, GenericComparator<32>>;

template class BPlusTree<GenericKey<64>, RID, GenericComparator<64>>;

}  // namespace bustub