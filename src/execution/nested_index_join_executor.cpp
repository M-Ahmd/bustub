//===----------------------------------------------------------------------===//
//
//                         BusTub
//
// nested_index_join_executor.cpp
//
// Identification: src/execution/nested_index_join_executor.cpp
//
// Copyright (c) 2015-2025, Carnegie Mellon University Database Group
//
//===----------------------------------------------------------------------===//

#include "execution/executors/nested_index_join_executor.h"
#include "common/macros.h"
#include "type/value_factory.h"
namespace bustub {

/**
 * Creates a new nested index join executor.
 * @param exec_ctx the context that the nested index join should be performed in
 * @param plan the nested index join plan to be executed
 * @param child_executor the outer table
 */
NestedIndexJoinExecutor::NestedIndexJoinExecutor(ExecutorContext *exec_ctx, const NestedIndexJoinPlanNode *plan,
                                                 std::unique_ptr<AbstractExecutor> &&child_executor)
    : AbstractExecutor(exec_ctx), plan_(plan), child_executor_(std::move(child_executor)) {
  if (plan->GetJoinType() != JoinType::LEFT && plan->GetJoinType() != JoinType::INNER) {
    // Note for Spring 2025: You ONLY need to implement left join and inner join.
    throw bustub::NotImplementedException(fmt::format("join type {} not supported", plan->GetJoinType()));
  }
}

void NestedIndexJoinExecutor::Init() {
  child_executor_->Init();
  outer_batch_.clear();
  outer_rids_.clear();
  outer_idx_ = 0;
  match_rids_.clear();
  match_idx_ = 0;
  rids_fetched_ = false;
  outer_matched_ = false;
  outer_done_ = false;
}

auto NestedIndexJoinExecutor::Next(std::vector<bustub::Tuple> *tuple_batch, std::vector<bustub::RID> *rid_batch,
                                   size_t batch_size) -> bool {
  tuple_batch->clear();
  rid_batch->clear();

  if (outer_done_) {
    return false;
  }

  auto inner_table_info = exec_ctx_->GetCatalog()->GetTable(plan_->GetInnerTableOid());
  auto index_info = exec_ctx_->GetCatalog()->GetIndex(plan_->GetIndexOid());
  const auto &outer_schema = child_executor_->GetOutputSchema();
  const auto &inner_schema = inner_table_info->schema_;

  auto emit_tuple = [&](const Tuple &outer_tuple, const Tuple *inner_tuple) {
    std::vector<Value> values;
    values.reserve(outer_schema.GetColumnCount() + inner_schema.GetColumnCount());
    for (uint32_t i = 0; i < outer_schema.GetColumnCount(); i++) {
      values.push_back(outer_tuple.GetValue(&outer_schema, i));
    }
    if (inner_tuple != nullptr) {
      for (uint32_t i = 0; i < inner_schema.GetColumnCount(); i++) {
        values.push_back(inner_tuple->GetValue(&inner_schema, i));
      }
    } else {
      for (uint32_t i = 0; i < inner_schema.GetColumnCount(); i++) {
        values.push_back(ValueFactory::GetNullValueByType(inner_schema.GetColumn(i).GetType()));
      }
    }
    tuple_batch->emplace_back(values, &GetOutputSchema());
    rid_batch->emplace_back();
  };

  while (tuple_batch->size() < batch_size) {
    if (outer_idx_ >= outer_batch_.size()) {
      outer_batch_.clear();
      outer_rids_.clear();
      outer_idx_ = 0;
      if (!child_executor_->Next(&outer_batch_, &outer_rids_, batch_size)) {
        outer_done_ = true;
        return !tuple_batch->empty();
      }
      if (outer_batch_.empty()) {
        continue;
      }
      match_rids_.clear();
      match_idx_ = 0;
      rids_fetched_ = false;
      outer_matched_ = false;
    }

    const auto &outer_tuple = outer_batch_[outer_idx_];

    if (!rids_fetched_) {
      match_rids_.clear();
      match_idx_ = 0;
      outer_matched_ = false;
      rids_fetched_ = true;

      Value key_val = plan_->KeyPredicate()->Evaluate(&outer_tuple, outer_schema);
      if (!key_val.IsNull()) {
        std::vector<Value> key_values;
        key_values.push_back(key_val);
        Tuple key_tuple{key_values, &index_info->key_schema_};
        index_info->index_->ScanKey(key_tuple, &match_rids_, exec_ctx_->GetTransaction());
      }
    }

    if (match_idx_ < match_rids_.size()) {
      RID rid = match_rids_[match_idx_++];
      auto [meta, inner_tuple] = inner_table_info->table_->GetTuple(rid);
      if (!meta.is_deleted_) {
        emit_tuple(outer_tuple, &inner_tuple);
        outer_matched_ = true;
      }
      continue;
    }

    if (plan_->GetJoinType() == JoinType::LEFT && !outer_matched_) {
      emit_tuple(outer_tuple, nullptr);
    }
    outer_idx_++;
    match_rids_.clear();
    match_idx_ = 0;
    rids_fetched_ = false;
    outer_matched_ = false;
  }

  return true;
}

}  // namespace bustub