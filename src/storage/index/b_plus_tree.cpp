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
#include "buffer/traced_buffer_pool_manager.h"
#include "storage/index/b_plus_tree_debug.h"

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
auto BPLUSTREE_TYPE::IsEmpty() const -> bool { UNIMPLEMENTED("TODO(P2): Add implementation."); }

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
  UNIMPLEMENTED("TODO(P2): Add implementation.");
  // Declaration of context instance. Using the Context is not necessary but advised.
  Context ctx;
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
  //UNIMPLEMENTED("TODO(P2): Add implementation.");
  // Declaration of context instance. Using the Context is not necessary but advised.
  Context ctx;
  ctx.root_page_id_ = GetRootPageId(); 
  if(ctx.root_page_id_ == INVALID_PAGE_ID){
    auto root_page_ = bpm_->NewPage();
    ctx.root_page_id_ = root_page_;
    auto root_ = bpm_->WritePage(root_page_);
    // i cannot contunue ???? i allocated a page i have a look for the root page
    // how to write to this page_guard ?
    auto leaf_node = root_.AsMut<LeafPage>();
    leaf_node->Init(leaf_max_size_);
    leaf_node->SetKeyAt(0, key);
    leaf_node->SetValueAt(0, value);
    leaf_node->SetSize(1);

    auto header_gaurd = bpm_->WritePage(header_page_id_);
    auto header_node = header_gaurd.AsMut<BPlusTreeHeaderPage>();
    header_node->root_page_id_ = root_page_;
    return true;
  } else {
    WritePageGuard current_guard = bpm_->WritePage(ctx.root_page_id_);
    
    auto current_page = current_guard.AsMut<BPlusTreePage>();

    while (!current_page->IsLeafPage()) {
      auto internal_node = current_guard.AsMut<InternalPage>();

      int child_index = 1;
      int internal_size = internal_node->GetSize();
      while(child_index < internal_size && comparator_(internal_node->KeyAt(child_index), key) <= 0){
        child_index++;
      }
      page_id_t child_page_id = internal_node->ValueAt(child_index - 1);

      ctx.write_set_.push_back(std::move(current_guard));

      current_guard = bpm_->WritePage(child_page_id);
      current_page = current_guard.AsMut<BPlusTreePage>();
    }

    auto leaf_node = current_guard.AsMut<LeafPage>();
    int size = leaf_node->GetSize();

    if(size < leaf_node->GetMaxSize()){
      int insert_index = 0;
      while (insert_index < size && comparator_(leaf_node->KeyAt(insert_index), key) < 0) {
        insert_index++;
      }

      if (insert_index < size && comparator_(leaf_node->KeyAt(insert_index), key) == 0) {
        return false; 
      }

      for (int i = size; i > insert_index; --i) {
        leaf_node->SetKeyAt(i, leaf_node->KeyAt(i - 1));
        leaf_node->SetValueAt(i, leaf_node->ValueAt(i - 1));
      }

      leaf_node->SetKeyAt(insert_index, key);
      leaf_node->SetValueAt(insert_index, value);
    
      leaf_node->SetSize(size + 1);
      return true;
    }else{// if the leaf are full we will do the split logic 

    }
    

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
void BPLUSTREE_TYPE::Remove(const KeyType &key) {
  // Declaration of context instance.
  Context ctx;
  UNIMPLEMENTED("TODO(P2): Add implementation.");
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
auto BPLUSTREE_TYPE::Begin() -> INDEXITERATOR_TYPE { UNIMPLEMENTED("TODO(P2): Add implementation."); }

/**
 * @brief Input parameter is low key, find the leaf page that contains the input key
 * first, then construct index iterator
 * @return : index iterator
 */
FULL_INDEX_TEMPLATE_ARGUMENTS
auto BPLUSTREE_TYPE::Begin(const KeyType &key) -> INDEXITERATOR_TYPE { UNIMPLEMENTED("TODO(P2): Add implementation."); }

/**
 * @brief Input parameter is void, construct an index iterator representing the end
 * of the key/value pair in the leaf node
 * @return : index iterator
 */
FULL_INDEX_TEMPLATE_ARGUMENTS
auto BPLUSTREE_TYPE::End() -> INDEXITERATOR_TYPE { UNIMPLEMENTED("TODO(P2): Add implementation."); }

/**
 * @return Page id of the root of this tree
 *
 * You may want to implement this while implementing Task #3.
 */
FULL_INDEX_TEMPLATE_ARGUMENTS
auto BPLUSTREE_TYPE::GetRootPageId() -> page_id_t { 
  ReadPageGuard guard = bpm_->ReadPage(header_page_id_);
  
  auto header_page = guard.As<BPlusTreeHeaderPage>();

  return header_page->root_page_id_;
}

template class BPlusTree<GenericKey<4>, RID, GenericComparator<4>>;

template class BPlusTree<GenericKey<8>, RID, GenericComparator<8>>;
template class BPlusTree<GenericKey<8>, RID, GenericComparator<8>, 3>;
template class BPlusTree<GenericKey<8>, RID, GenericComparator<8>, 2>;
template class BPlusTree<GenericKey<8>, RID, GenericComparator<8>, 1>;
template class BPlusTree<GenericKey<8>, RID, GenericComparator<8>, -1>;

template class BPlusTree<GenericKey<16>, RID, GenericComparator<16>>;

template class BPlusTree<GenericKey<32>, RID, GenericComparator<32>>;

template class BPlusTree<GenericKey<64>, RID, GenericComparator<64>>;

}  // namespace bustub
