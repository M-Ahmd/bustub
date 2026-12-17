//===----------------------------------------------------------------------===//
//
//                         BusTub
//
// delete_executor.cpp
//
// Identification: src/execution/delete_executor.cpp
//
// Copyright (c) 2015-2025, Carnegie Mellon University Database Group
//
//===----------------------------------------------------------------------===//

#include <memory>
#include "common/macros.h"

#include "execution/executors/delete_executor.h"

namespace bustub {

/**
 * Construct a new DeleteExecutor instance.
 * @param exec_ctx The executor context
 * @param plan The delete plan to be executed
 * @param child_executor The child executor that feeds the delete
 */
DeleteExecutor::DeleteExecutor(ExecutorContext *exec_ctx, const DeletePlanNode *plan,
                               std::unique_ptr<AbstractExecutor> &&child_executor)
    : AbstractExecutor(exec_ctx), plan_(plan), child_executor_(std::move(child_executor)), is_deleted_(false) {}

/** Initialize the delete */
void DeleteExecutor::Init() { 
  child_executor_->Init();
  is_deleted_ = false;
}

/**
 * Yield the number of rows deleted from the table.
 * @param[out] tuple_batch The tuple batch with one integer indicating the number of rows deleted from the table
 * @param[out] rid_batch The next tuple RID batch produced by the delete (ignore, not used)
 * @param batch_size The number of tuples to be included in the batch (default: BUSTUB_BATCH_SIZE)
 * @return `true` if a tuple was produced, `false` if there are no more tuples
 *
 * NOTE: DeleteExecutor::Next() does not use the `rid_batch` out-parameter.
 * NOTE: DeleteExecutor::Next() returns true with the number of deleted rows produced only once.
 */
auto DeleteExecutor::Next(std::vector<bustub::Tuple> *tuple_batch, std::vector<bustub::RID> *rid_batch,
                          size_t batch_size) -> bool {

  if(is_deleted_)return false;
  auto table_info = exec_ctx_->GetCatalog()->GetTable(plan_->GetTableOid());
  auto table_indexes = exec_ctx_->GetCatalog()->GetTableIndexes(table_info->name_);
  
  std::vector<Tuple> tuples;
  std::vector<RID> rids;

  int32_t count = 0;
  while(child_executor_->Next(&tuples, &rids, batch_size)){
    for(size_t i = 0; i < tuples.size(); i++){
      auto &tuple = tuples[i];
      auto &rid = rids[i];
      //remove them from tables
      table_info->table_->UpdateTupleMeta(TupleMeta{0, true}, rid);
      //remove them from indexes
      count++;
      for(auto &index : table_indexes){
        index->index_->DeleteEntry(tuple.KeyFromTuple(table_info->schema_, index->key_schema_, index->index_->GetKeyAttrs()), rid, exec_ctx_->GetTransaction());
      }
    }
    tuples.clear();
    rids.clear();
  }
  tuple_batch->clear();
  rid_batch->clear();
  std::vector<Value> values{Value(TypeId::INTEGER, count)};
  tuple_batch->emplace_back(values, &GetOutputSchema());
  is_deleted_ = true;

  return true;
}

}  // namespace bustub
