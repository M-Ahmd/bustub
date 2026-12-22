//===----------------------------------------------------------------------===//
//
//                         BusTub
//
// nested_loop_join_executor.cpp
//
// Identification: src/execution/nested_loop_join_executor.cpp
//
// Copyright (c) 2015-2025, Carnegie Mellon University Database Group
//
//===----------------------------------------------------------------------===//

#include "execution/executors/nested_loop_join_executor.h"
#include "binder/table_ref/bound_join_ref.h"
#include "common/exception.h"
#include "common/macros.h"
#include "type/value_factory.h"

namespace bustub {

/**
 * Construct a new NestedLoopJoinExecutor instance.
 * @param exec_ctx The executor context
 * @param plan The nested loop join plan to be executed
 * @param left_executor The child executor that produces tuple for the left side of join
 * @param right_executor The child executor that produces tuple for the right side of join
 */
NestedLoopJoinExecutor::NestedLoopJoinExecutor(ExecutorContext *exec_ctx, const NestedLoopJoinPlanNode *plan,
                                               std::unique_ptr<AbstractExecutor> &&left_executor,
                                               std::unique_ptr<AbstractExecutor> &&right_executor)
    : AbstractExecutor(exec_ctx),
      plan_(plan),
      left_executor_(std::move(left_executor)),
      right_executor_(std::move(right_executor)) {
  if (plan->GetJoinType() != JoinType::LEFT && plan->GetJoinType() != JoinType::INNER) {
    // Note for Spring 2025: You ONLY need to implement left join and inner join.
    throw bustub::NotImplementedException(fmt::format("join type {} not supported", plan->GetJoinType()));
  }
}
/** Initialize the join */
void NestedLoopJoinExecutor::Init() {
  left_executor_->Init();
  right_executor_->Init();

  right_tuples_.clear();
  left_batch_.clear();
  left_rids_.clear();
  left_idx_ = 0;
  right_idx_ = 0;
  left_matched_ = false;
  left_done_ = false;

  std::vector<Tuple> tmp_tuples;
  std::vector<RID> tmp_rids;
  while (right_executor_->Next(&tmp_tuples, &tmp_rids, BUSTUB_BATCH_SIZE)) {
    for (auto &tuple : tmp_tuples) {
      right_tuples_.push_back(std::move(tuple));
    }
    tmp_tuples.clear();
    tmp_rids.clear();
  }
}
auto NestedLoopJoinExecutor::Next(std::vector<bustub::Tuple> *tuple_batch, std::vector<bustub::RID> *rid_batch,
                                  size_t batch_size) -> bool {
  tuple_batch->clear();
  rid_batch->clear();

  if (left_done_) {
    return false;
  }

  const auto &left_schema = left_executor_->GetOutputSchema();
  const auto &right_schema = right_executor_->GetOutputSchema();
  const auto &predicate = plan_->Predicate();

  auto emit_tuple = [&](const Tuple &left_tuple, const Tuple *right_tuple) {
    std::vector<Value> values;
    values.reserve(left_schema.GetColumnCount() + right_schema.GetColumnCount());
    for (uint32_t i = 0; i < left_schema.GetColumnCount(); ++i) {
      values.push_back(left_tuple.GetValue(&left_schema, i));
    }
    for (uint32_t i = 0; i < right_schema.GetColumnCount(); ++i) {
      if (right_tuple != nullptr) {
        values.push_back(right_tuple->GetValue(&right_schema, i));
      } else {
        values.push_back(ValueFactory::GetNullValueByType(right_schema.GetColumn(i).GetType()));
      }
    }
    tuple_batch->emplace_back(Tuple{values, &GetOutputSchema()});
    rid_batch->emplace_back(RID{});
  };

  while (tuple_batch->size() < batch_size) {
    if (left_idx_ >= left_batch_.size()) {
      left_batch_.clear();
      left_rids_.clear();
      if (!left_executor_->Next(&left_batch_, &left_rids_, BUSTUB_BATCH_SIZE)) {
        left_done_ = true;
        return !tuple_batch->empty();
      }
      left_idx_ = 0;
      right_idx_ = 0;
      left_matched_ = false;
      right_executor_->Init();
      if (left_batch_.empty()) {
        continue;
      }
    }

    const auto &left_tuple = left_batch_[left_idx_];

    if (right_idx_ < right_tuples_.size()) {
      const auto &right_tuple = right_tuples_[right_idx_];
      right_idx_++;

      bool matched = predicate == nullptr;
      if (!matched) {
        auto val = predicate->EvaluateJoin(&left_tuple, left_schema, &right_tuple, right_schema);
        matched = !val.IsNull() && val.GetAs<bool>();
      }

      if (matched) {
        emit_tuple(left_tuple, &right_tuple);
        left_matched_ = true;
      }
    } else {
      if (plan_->GetJoinType() == JoinType::LEFT && !left_matched_) {
        emit_tuple(left_tuple, nullptr);
      }
      left_idx_++;
      right_idx_ = 0;
      left_matched_ = false;
    }
  }

  return !tuple_batch->empty();
}
}  // namespace bustub
