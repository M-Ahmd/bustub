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
auto BPLUSTREE_TYPE::IsEmpty() const -> bool {
  ReadPageGuard guard = bpm_->ReadPage(header_page_id_);
  auto header_page = guard.As<BPlusTreeHeaderPage>();
  return header_page->root_page_id_ == INVALID_PAGE_ID;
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
  UNIMPLEMENTED("TODO(P2): Add implementation.");
  // Declaration of context instance. Using the Context is not necessary but advised.
  Context ctx;
}

/**
 * insert_in_father_not_exist is 
 * helping function that will help us 
 * in the implemention the case will overflow and not have a father 
 * @param midd : is the middle that we will put it in the new father
 * @param left : is the page_id of left node
 * @param right : is the page_id of right node
 */
FULL_INDEX_TEMPLATE_ARGUMENTS
auto BPLUSTREE_TYPE::insert_in_father_not_exist(const KeyType midd, page_id_t left, page_id_t right) ->WritePageGuard{
  auto new_father_page_id = bpm_->NewPage();
  auto new_father_page_guard = bpm_->WritePage(new_father_page_id);
  InternalPage* new_father_internal_page = new_father_page_guard.AsMut<InternalPage>();
  new_father_internal_page->Init(internal_max_size_);
  new_father_internal_page->SetKeyAt(1, midd);
  new_father_internal_page->SetValueAt(0, left);
  new_father_internal_page->SetValueAt(1, right);
  new_father_internal_page->SetSize(2);//why 2 i just has one key ??


  return new_father_page_guard;
}

/**
 * insert_in_father_that_exsit - is a function that i do it to insert at exist
 * father and if this father full recursvily will handle the case
 * @param midd: is the middle that the father will carry
 * @param father: is the father it self
 * @param left : is the left node
 * @param right : is the right node 
 * @param Context: context that will use to help us
 */
FULL_INDEX_TEMPLATE_ARGUMENTS
void BPLUSTREE_TYPE::insert_in_father_that_exsit(KeyType midd, page_id_t left, page_id_t right, Context & ctx)
{
  //take father of father 
  auto father_guard = std::move(ctx.write_set_.back());
  ctx.write_set_.pop_back();

  //get father page
  auto father_page = father_guard.AsMut<InternalPage>();

  int index = 1;
  int max = father_page->GetSize();
  

  //get the slot 
  for(int i = 1; i < max; i++){
    if(comparator_(midd, father_page->KeyAt(i)) > 0)
    {
      index++;
    }
  }

  //shift all the element
  while(max != index){
    father_page->SetKeyAt(max, father_page->KeyAt(max - 1));
    father_page->SetValueAt(max, father_page->ValueAt(max - 1));
    max--;
  }

  //place our element and update the left and right for it 
  father_page->SetKeyAt(index, midd);
  father_page->SetValueAt(index, right);
  father_page->SetSize(father_page->GetSize() + 1);

  if(father_page->GetSize() > father_page->GetMaxSize()){
    // make a neighboor 
    auto new_internal_page_id = bpm_->NewPage();
    auto new_internal_guard = bpm_->WritePage(new_internal_page_id);
    InternalPage* new_internal_page = new_internal_guard.AsMut<InternalPage>();
    new_internal_page->Init(internal_max_size_);

    // we need to move the middle and the data after it
    int midd_indx = new_internal_page->GetMinSize();
    int j = 0;

    // i have a convotion here becuase the <= equal sigh is 
    // allow because in max we can place size + 1 
    // to make the b+tree easly????????
    auto midd_val = father_page->KeyAt(midd_indx);

    for(int i = midd_indx; i < father_page->GetSize(); i++){
      new_internal_page->SetKeyAt(j, father_page->KeyAt(i));
      new_internal_page->SetValueAt(j, father_page->ValueAt(i));
      j++;
    }
    
    //now update sizes
    new_internal_page->ChangeSizeBy(j);
    father_page->ChangeSizeBy(-1 * j);
    

    if(ctx.write_set_.empty()){
      auto father = insert_in_father_not_exist(midd_val, father_guard.GetPageId(), new_internal_page_id);
      auto header_node = ctx.header_page_->AsMut<BPlusTreeHeaderPage>();
      header_node->root_page_id_ = father.GetPageId();
    }
    else{
      insert_in_father_that_exsit(midd_val, father_guard.GetPageId(), new_internal_page_id, ctx);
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
  // Declaration of context instance. Using the Context is not necessary but advised.
  Context ctx;
  ctx.header_page_ = bpm_->WritePage(header_page_id_);
  auto header_node = ctx.header_page_->AsMut<BPlusTreeHeaderPage>();
  ctx.root_page_id_ = header_node->root_page_id_;

  if (ctx.root_page_id_ == INVALID_PAGE_ID) {
    auto root_page_ = bpm_->NewPage();
    ctx.root_page_id_ = root_page_;
    auto root_ = bpm_->WritePage(root_page_);

    auto leaf_node = root_.AsMut<LeafPage>();
    leaf_node->Init(leaf_max_size_);
    leaf_node->SetKeyAt(0, key);
    leaf_node->SetValueAt(0, value);
    leaf_node->SetSize(1);

    header_node->root_page_id_ = root_page_;
    return true;
  } else {
    WritePageGuard current_guard = bpm_->WritePage(ctx.root_page_id_);
    auto current_page = current_guard.AsMut<BPlusTreePage>();

    while (!current_page->IsLeafPage()) {
      auto internal_node = current_guard.AsMut<InternalPage>();

      int child_index = 1;
      int internal_size = internal_node->GetSize();
      while (child_index < internal_size && comparator_(internal_node->KeyAt(child_index), key) <= 0) {
        child_index++;
      }
      page_id_t child_page_id = internal_node->ValueAt(child_index - 1);

      ctx.write_set_.push_back(std::move(current_guard));

      current_guard = bpm_->WritePage(child_page_id);
      current_page = current_guard.AsMut<BPlusTreePage>();
    }

    auto leaf_node = current_guard.AsMut<LeafPage>();
    int size = leaf_node->GetSize();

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

    if (leaf_node->GetSize() < leaf_node->GetMaxSize()) {
      return true;
    } else {
      // make a neighboor 
      auto new_leaf_page_id = bpm_->NewPage();
      auto new_leaf_page_guard = bpm_->WritePage(new_leaf_page_id);
      auto new_leaf_page = new_leaf_page_guard.AsMut<LeafPage>();
      new_leaf_page->Init(leaf_max_size_);

      // we need to move the middle and the data after it
      int midd_indx = leaf_node->GetMinSize();
      int j = 0;

      for(int i = midd_indx; i < leaf_node->GetMaxSize(); i++){
        new_leaf_page->SetKeyAt(j, leaf_node->KeyAt(i));
        new_leaf_page->SetValueAt(j, leaf_node->ValueAt(i));
        j++;
      }
      
      //now update sizes
      new_leaf_page->ChangeSizeBy(j);
      leaf_node->ChangeSizeBy(-1 * j);
      
      //update pointers
      page_id_t next_prefore_split = leaf_node->GetNextPageId();
      new_leaf_page->SetNextPageId(next_prefore_split);
      leaf_node->SetNextPageId(new_leaf_page_guard.GetPageId());


      //if we dont have a father call insert_in_father_not_exist()
      if(ctx.write_set_.empty()){
        //pass middle , page_id of left, page_id of the right
        auto father = insert_in_father_not_exist(new_leaf_page->KeyAt(0), current_guard.GetPageId(), new_leaf_page_guard.GetPageId());
        // make it root
        header_node->root_page_id_ = father.GetPageId();
        return true;
      }
      //else insert_in_father_that_exsit()
      else{
        insert_in_father_that_exsit(new_leaf_page->KeyAt(0),current_guard.GetPageId(), new_leaf_page_guard.GetPageId(), ctx);
      }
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
