//===----------------------------------------------------------------------===//
//
//                         BusTub
//
// insert_executor.cpp
//
// Identification: src/execution/insert_executor.cpp
//
// Copyright (c) 2015-2025, Carnegie Mellon University Database Group
//
//===----------------------------------------------------------------------===//

#include <memory>
#include "common/macros.h"

#include "execution/executors/insert_executor.h"

namespace bustub {

/**
 * Construct a new InsertExecutor instance.
 * @param exec_ctx The executor context
 * @param plan The insert plan to be executed
 * @param child_executor The child executor from which inserted tuples are pulled
 */
InsertExecutor::InsertExecutor(ExecutorContext *exec_ctx, const InsertPlanNode *plan,
                               std::unique_ptr<AbstractExecutor> &&child_executor)
    : AbstractExecutor(exec_ctx), plan_(plan), child_(std::move(child_executor)) {}

/** Initialize the insert */
void InsertExecutor::Init() {
  child_.get()->Init();
  is_inserted_ = false;
}

/**
 * Yield the number of rows inserted into the table.
 * @param[out] tuple_batch The tuple batch with one integer indicating the number of rows inserted into the table
 * @param[out] rid_batch The next tuple RID batch produced by the insert (ignore, not used)
 * @param batch_size The number of tuples to be included in the batch (default: BUSTUB_BATCH_SIZE)
 * @return `true` if a tuple was produced, `false` if there are no more tuples
 *
 * NOTE: InsertExecutor::Next() does not use the `rid_batch` out-parameter.
 * NOTE: InsertExecutor::Next() returns true with the number of inserted rows produced only once.
 */
auto InsertExecutor::Next(std::vector<bustub::Tuple> *tuple_batch, std::vector<bustub::RID> *rid_batch,
                          size_t batch_size) -> bool {
  if(is_inserted_){
    return false;
  }
  auto table_info = exec_ctx_->GetCatalog()->GetTable(plan_->GetTableOid());
  auto indexes = exec_ctx_->GetCatalog()->GetTableIndexes(table_info->name_);
  int32_t count = 0;
  std::vector<RID> tuble_rid;
  std::vector<Tuple> child_tuples;
  while(child_->Next(&child_tuples, &tuble_rid, batch_size)){
    for(auto &tuple : child_tuples){
      auto rid = table_info->table_->InsertTuple(TupleMeta{0, false}, tuple);
      if(rid.has_value()){
        for(auto &index : indexes){
          auto key = tuple.KeyFromTuple(table_info->schema_, index->key_schema_, index->index_->GetKeyAttrs());
          index->index_->InsertEntry(key, rid.value(), exec_ctx_->GetTransaction());
        }
      }
      count++;
    }
    child_tuples.clear();
    tuble_rid.clear();
  }
  rid_batch->clear();
  tuple_batch->clear();
  std::vector<Value> values{Value(TypeId::INTEGER, count)};
  tuple_batch->emplace_back(values, &GetOutputSchema());
  is_inserted_ = true;
  return true;
}

}  // namespace bustub
