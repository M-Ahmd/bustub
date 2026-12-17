//===----------------------------------------------------------------------===//
//
//                         BusTub
//
// update_executor.cpp
//
// Identification: src/execution/update_executor.cpp
//
// Copyright (c) 2015-2025, Carnegie Mellon University Database Group
//
//===----------------------------------------------------------------------===//

#include <memory>
#include "common/macros.h"

#include "execution/executors/update_executor.h"

namespace bustub {

/**
 * Construct a new UpdateExecutor instance.
 * @param exec_ctx The executor context
 * @param plan The update plan to be executed
 * @param child_executor The child executor that feeds the update
 */
UpdateExecutor::UpdateExecutor(ExecutorContext *exec_ctx, const UpdatePlanNode *plan,
                               std::unique_ptr<AbstractExecutor> &&child_executor)
    : AbstractExecutor(exec_ctx), plan_(plan), child_executor_(std::move(child_executor)){
  
}

/** Initialize the update */
void UpdateExecutor::Init() { 
  child_executor_->Init();
  table_info_ = exec_ctx_->GetCatalog()->GetTable(plan_->GetTableOid()).get();
  is_updated_ = false;
}

/**
 * Yield the number of rows updated in the table.
 * @param[out] tuple_batch The tuple batch with one integer indicating the number of rows updated in the table
 * @param[out] rid_batch The next tuple RID batch produced by the update (ignore, not used)
 * @param batch_size The number of tuples to be included in the batch (default: BUSTUB_BATCH_SIZE)
 * @return `true` if a tuple was produced, `false` if there are no more tuples
 *
 * NOTE: UpdateExecutor::Next() does not use the `rid_batch` out-parameter.
 * NOTE: UpdateExecutor::Next() returns true with the number of updated rows produced only once.
 */
auto UpdateExecutor::Next(std::vector<bustub::Tuple> *tuple_batch, std::vector<bustub::RID> *rid_batch,
                          size_t batch_size) -> bool {
  if(is_updated_){
    return false;
  }
  std::vector<std::pair<bustub::Tuple, bustub::RID>> memo;

  //table heap
  auto table_info = exec_ctx_->GetCatalog()->GetTable(plan_->GetTableOid());
  auto table_indexes = exec_ctx_->GetCatalog()->GetTableIndexes(table_info->name_);
  std::vector<bustub::Tuple> tuples;
  std::vector<bustub::RID> rids;

  while(child_executor_->Next(&tuples, &rids, batch_size)){
    for(size_t i = 0; i < tuples.size(); i++){
      auto &tuple = tuples[i];
      auto &rid = rids[i];
      memo.push_back({tuple, rid});
    }
    
    tuples.clear();
    rids.clear();
  }
  int32_t count{0};

  for(auto &[old_tuple, old_rid] : memo){
    std::vector<Value> values;

    for(auto &exptr : plan_->target_expressions_)
    {
      values.push_back(exptr->Evaluate(&old_tuple, table_info->schema_));
    }
    Tuple new_tuple{values, &table_info->schema_};
    table_info->table_->UpdateTupleMeta(TupleMeta{0, true}, old_rid);
    auto rid = table_info->table_->InsertTuple(TupleMeta{0, false}, new_tuple);
    if(rid.has_value()){
      count++;
      for(auto &index : table_indexes){
        index->index_->DeleteEntry(old_tuple.KeyFromTuple(table_info->schema_, index->key_schema_, index->index_->GetKeyAttrs()), old_rid, exec_ctx_->GetTransaction());
        index->index_->InsertEntry(new_tuple.KeyFromTuple(table_info->schema_, index->key_schema_, index->index_->GetKeyAttrs()), rid.value(), exec_ctx_->GetTransaction());
      }
    }
  }
  tuple_batch->clear();
  rid_batch->clear();
  std::vector<Value> values{Value(TypeId::INTEGER, count)};
  tuple_batch->emplace_back(values, &GetOutputSchema());
  is_updated_ = true;
  return true;
}

}  // namespace bustub
