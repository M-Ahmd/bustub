//===----------------------------------------------------------------------===//
//
//                         BusTub
//
// window_function_executor.cpp
//
// Identification: src/execution/window_function_executor.cpp
//
// Copyright (c) 2015-2025, Carnegie Mellon University Database Group
//
//===----------------------------------------------------------------------===//

#include "execution/executors/window_function_executor.h"
#include <algorithm>
#include <unordered_map>
#include "common/util/hash_util.h"
#include "execution/execution_common.h"
#include "execution/plans/window_plan.h"
#include "storage/table/tuple.h"
#include "type/value_factory.h"

namespace bustub {

/**
 * Construct a new WindowFunctionExecutor instance.
 * @param exec_ctx The executor context
 * @param plan The window aggregation plan to be executed
 */
WindowFunctionExecutor::WindowFunctionExecutor(ExecutorContext *exec_ctx, const WindowFunctionPlanNode *plan,
                                               std::unique_ptr<AbstractExecutor> &&child_executor)
    : AbstractExecutor(exec_ctx), plan_(plan), child_executor_(std::move(child_executor)) {}

/** Initialize the window aggregation */
void WindowFunctionExecutor::Init() {
  output_tuples_.clear();
  cur_idx_ = 0;
  child_executor_->Init();

  const auto &child_schema = child_executor_->GetOutputSchema();
  std::vector<Tuple> tuples;
  std::vector<Tuple> batch;
  std::vector<RID> rids;
  while (child_executor_->Next(&batch, &rids, BUSTUB_BATCH_SIZE)) {
    for (auto &t : batch) {
      tuples.emplace_back(std::move(t));
    }
    batch.clear();
    rids.clear();
  }
  if (tuples.empty()) {
    return;
  }

  std::vector<OrderBy> order_by;
  for (const auto &[col_idx, wf] : plan_->window_functions_) {
    if (!wf.order_by_.empty()) {
      order_by = wf.order_by_;
      break;
    }
  }
  if (!order_by.empty()) {
    std::vector<SortEntry> entries;
    entries.reserve(tuples.size());
    for (auto &t : tuples) {
      auto key = GenerateSortKey(t, order_by, child_schema);
      entries.emplace_back(std::move(key), std::move(t));
    }
    std::sort(entries.begin(), entries.end(), TupleComparator(order_by));
    for (size_t i = 0; i < entries.size(); i++) {
      tuples[i] = std::move(entries[i].second);
    }
  }

  const size_t n = tuples.size();
  const size_t num_cols = plan_->columns_.size();
  std::vector<std::vector<Value>> results(n, std::vector<Value>(num_cols));

  for (size_t col_idx = 0; col_idx < num_cols; col_idx++) {
    if (plan_->window_functions_.count(col_idx) == 0) {
      for (size_t i = 0; i < n; i++) {
        results[i][col_idx] = plan_->columns_[col_idx]->Evaluate(&tuples[i], child_schema);
      }
    }
  }

  auto keys_equal = [](const std::vector<Value> &a, const std::vector<Value> &b) -> bool {
    if (a.size() != b.size()) {
      return false;
    }
    for (size_t i = 0; i < a.size(); i++) {
      if (a[i].IsNull() && b[i].IsNull()) {
        continue;
      }
      if (a[i].IsNull() || b[i].IsNull() || a[i].CompareEquals(b[i]) != CmpBool::CmpTrue) {
        return false;
      }
    }
    return true;
  };

  auto hash_key = [](const std::vector<Value> &key) -> size_t {
    size_t h = 0;
    for (const auto &v : key) {
      size_t vh = v.IsNull() ? 0x9e3779b9U : HashUtil::HashValue(&v);
      h = HashUtil::CombineHashes(h, vh);
    }
    return h;
  };

  for (const auto &[col_idx, wf] : plan_->window_functions_) {
    std::vector<std::vector<Value>> part_keys;
    std::unordered_map<size_t, std::vector<size_t>> buckets;
    std::vector<size_t> row_part_ids(n);

    auto get_part_id = [&](const std::vector<Value> &key) -> size_t {
      size_t h = hash_key(key);
      auto &ids = buckets[h];
      for (size_t id : ids) {
        if (keys_equal(part_keys[id], key)) {
          return id;
        }
      }
      size_t new_id = part_keys.size();
      part_keys.push_back(key);
      ids.push_back(new_id);
      return new_id;
    };

    for (size_t i = 0; i < n; i++) {
      std::vector<Value> key;
      key.reserve(wf.partition_by_.size());
      for (const auto &expr : wf.partition_by_) {
        key.emplace_back(expr->Evaluate(&tuples[i], child_schema));
      }
      row_part_ids[i] = get_part_id(key);
    }

    const size_t num_parts = part_keys.size();
    if (wf.type_ == WindowFunctionType::Rank) {
      std::vector<size_t> part_count(num_parts, 0);
      std::vector<int32_t> part_rank(num_parts, 0);
      std::vector<SortKey> part_last_key(num_parts);

      for (size_t i = 0; i < n; i++) {
        size_t pid = row_part_ids[i];
        SortKey cur_key = GenerateSortKey(tuples[i], wf.order_by_, child_schema);
        part_count[pid]++;
        if (part_count[pid] == 1 || !keys_equal(part_last_key[pid], cur_key)) {
          part_rank[pid] = static_cast<int32_t>(part_count[pid]);
          part_last_key[pid] = std::move(cur_key);
        }
        results[i][col_idx] = ValueFactory::GetIntegerValue(part_rank[pid]);
      }
      continue;
    }

    const TypeId out_type = GetOutputSchema().GetColumn(col_idx).GetType();
    const bool is_count = (wf.type_ == WindowFunctionType::CountStarAggregate ||
                           wf.type_ == WindowFunctionType::CountAggregate);
    std::vector<Value> part_vals(num_parts, is_count ? ValueFactory::GetIntegerValue(0)
                                                     : ValueFactory::GetNullValueByType(out_type));

    for (size_t i = 0; i < n; i++) {
      size_t pid = row_part_ids[i];
      Value &cur = part_vals[pid];

      if (wf.type_ == WindowFunctionType::CountStarAggregate) {
        cur = cur.Add(ValueFactory::GetIntegerValue(1));
      } else {
        Value input = wf.function_->Evaluate(&tuples[i], child_schema);
        if (!input.IsNull()) {
          if (wf.type_ == WindowFunctionType::CountAggregate) {
            cur = cur.Add(ValueFactory::GetIntegerValue(1));
          } else if (wf.type_ == WindowFunctionType::SumAggregate) {
            cur = cur.IsNull() ? input : cur.Add(input);
          } else if (wf.type_ == WindowFunctionType::MinAggregate) {
            if (cur.IsNull() || input.CompareLessThan(cur) == CmpBool::CmpTrue) {
              cur = input;
            }
          } else if (wf.type_ == WindowFunctionType::MaxAggregate) {
            if (cur.IsNull() || input.CompareGreaterThan(cur) == CmpBool::CmpTrue) {
              cur = input;
            }
          }
        }
      }

      if (!wf.order_by_.empty()) {
        results[i][col_idx] = cur;
      }
    }

    if (wf.order_by_.empty()) {
      for (size_t i = 0; i < n; i++) {
        results[i][col_idx] = part_vals[row_part_ids[i]];
      }
    }
  }

  output_tuples_.reserve(n);
  for (size_t i = 0; i < n; i++) {
    output_tuples_.emplace_back(results[i], &GetOutputSchema());
  }
}

/**
 * Yield the next tuple batch from the window aggregation.
 * @param[out] tuple_batch The next tuple batch produced by the window aggregation
 * @param[out] rid_batch The next tuple RID batch produced by the window aggregation
 * @param batch_size The number of tuples to be included in the batch (default: BUSTUB_BATCH_SIZE)
 * @return `true` if a tuple was produced, `false` if there are no more tuples
 */
auto WindowFunctionExecutor::Next(std::vector<bustub::Tuple> *tuple_batch, std::vector<bustub::RID> *rid_batch,
                                  size_t batch_size) -> bool {
  tuple_batch->clear();
  rid_batch->clear();
  while (cur_idx_ < output_tuples_.size() && tuple_batch->size() < batch_size) {
    tuple_batch->emplace_back(output_tuples_[cur_idx_++]);
    rid_batch->emplace_back(RID{});
  }
  return !tuple_batch->empty();
}
}  // namespace bustub