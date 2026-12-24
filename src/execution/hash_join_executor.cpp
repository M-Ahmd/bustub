//===----------------------------------------------------------------------===//
//
//                         BusTub
//
// hash_join_executor.cpp
//
// Identification: src/execution/hash_join_executor.cpp
//
// Copyright (c) 2015-2025, Carnegie Mellon University Database Group
//
//===----------------------------------------------------------------------===//

#include "execution/executors/hash_join_executor.h"
#include "common/macros.h"
#include "common/util/hash_util.h"
#include "storage/page/intermediate_result_page.h"
#include "type/value_factory.h"

namespace bustub {

/**
 * Construct a new HashJoinExecutor instance.
 * @param exec_ctx The executor context
 * @param plan The HashJoin join plan to be executed
 * @param left_child The child executor that produces tuples for the left side of join
 * @param right_child The child executor that produces tuples for the right side of join
 */
HashJoinExecutor::HashJoinExecutor(ExecutorContext *exec_ctx, const HashJoinPlanNode *plan,
                                   std::unique_ptr<AbstractExecutor> &&left_child,
                                   std::unique_ptr<AbstractExecutor> &&right_child)
    : AbstractExecutor(exec_ctx),
      plan_(plan),
      left_child_(std::move(left_child)),
      right_child_(std::move(right_child)) {
  if (plan->GetJoinType() != JoinType::LEFT && plan->GetJoinType() != JoinType::INNER) {
    // Note for Spring 2025: You ONLY need to implement left join and inner join.
    throw bustub::NotImplementedException(fmt::format("join type {} not supported", plan->GetJoinType()));
  }
}

/** Initialize the join */
void HashJoinExecutor::Init() {
  auto *bpm = exec_ctx_->GetBufferPoolManager();
  constexpr size_t num_partitions = 64;

  for (auto &part : left_parts_) {
    for (page_id_t pid : part) {
      bpm->DeletePage(pid);
    }
  }
  for (auto &part : right_parts_) {
    for (page_id_t pid : part) {
      bpm->DeletePage(pid);
    }
  }
  left_parts_.assign(num_partitions, {});
  right_parts_.assign(num_partitions, {});
  ht_.clear();
  cur_left_tuples_.clear();
  part_idx_ = 0;
  left_page_idx_ = 0;
  left_tuple_idx_ = 0;
  match_idx_ = 0;
  left_matched_ = false;

  left_child_->Init();
  right_child_->Init();

  auto append_tuple = [&](std::vector<page_id_t> &part, const Tuple &t) {
    if (!part.empty()) {
      auto guard = bpm->WritePage(part.back());
      if (guard.AsMut<IntermediateResultPage>()->InsertTuple(t)) {
        return;
      }
    }
    page_id_t pid = bpm->NewPage();
    BUSTUB_ASSERT(pid != INVALID_PAGE_ID, "Failed to allocate page");
    auto guard = bpm->WritePage(pid);
    auto *page = guard.AsMut<IntermediateResultPage>();
    page->Init();
    [[maybe_unused]] bool ok = page->InsertTuple(t);
    BUSTUB_ASSERT(ok, "Tuple exceeds IntermediateResultPage size");
    part.push_back(pid);
  };

  const auto &left_schema = left_child_->GetOutputSchema();
  const auto &right_schema = right_child_->GetOutputSchema();
  const auto &left_exprs = plan_->LeftJoinKeyExpressions();
  const auto &right_exprs = plan_->RightJoinKeyExpressions();
  std::vector<Tuple> tuples;
  std::vector<RID> rids;

  while (left_child_->Next(&tuples, &rids, BUSTUB_BATCH_SIZE)) {
    for (const auto &t : tuples) {
      size_t h = 0;
      bool has_null = false;
      for (const auto &expr : left_exprs) {
        auto v = expr->Evaluate(&t, left_schema);
        if (v.IsNull()) {
          has_null = true;
          break;
        }
        h = HashUtil::CombineHashes(h, HashUtil::HashValue(&v));
      }
      if (has_null) {
        if (plan_->GetJoinType() == JoinType::LEFT) {
          append_tuple(left_parts_[0], t);
        }
        continue;
      }
      append_tuple(left_parts_[(h ^ (h >> 16)) % num_partitions], t);
    }
    tuples.clear();
    rids.clear();
  }

  while (right_child_->Next(&tuples, &rids, BUSTUB_BATCH_SIZE)) {
    for (const auto &t : tuples) {
      size_t h = 0;
      bool has_null = false;
      for (const auto &expr : right_exprs) {
        auto v = expr->Evaluate(&t, right_schema);
        if (v.IsNull()) {
          has_null = true;
          break;
        }
        h = HashUtil::CombineHashes(h, HashUtil::HashValue(&v));
      }
      if (!has_null) {
        append_tuple(right_parts_[(h ^ (h >> 16)) % num_partitions], t);
      }
    }
    tuples.clear();
    rids.clear();
  }
}

/**
 * Yield the next tuple batch from the hash join.
 * @param[out] tuple_batch The next tuple batch produced by the hash join
 * @param[out] rid_batch The next tuple RID batch produced by the hash join
 * @param batch_size The number of tuples to be included in the batch (default: BUSTUB_BATCH_SIZE)
 * @return `true` if a tuple was produced, `false` if there are no more tuples
 */
auto HashJoinExecutor::Next(std::vector<bustub::Tuple> *tuple_batch, std::vector<bustub::RID> *rid_batch,
                            size_t batch_size) -> bool {
  tuple_batch->clear();
  rid_batch->clear();
  if (batch_size == 0) {
    return false;
  }

  auto *bpm = exec_ctx_->GetBufferPoolManager();
  const auto &left_schema = left_child_->GetOutputSchema();
  const auto &right_schema = right_child_->GetOutputSchema();
  const auto &left_exprs = plan_->LeftJoinKeyExpressions();
  const auto &right_exprs = plan_->RightJoinKeyExpressions();
  const bool is_left = (plan_->GetJoinType() == JoinType::LEFT);

  auto emit = [&](const Tuple &left, const Tuple *right) {
    std::vector<Value> vals;
    vals.reserve(left_schema.GetColumnCount() + right_schema.GetColumnCount());
    for (uint32_t i = 0; i < left_schema.GetColumnCount(); i++) {
      vals.emplace_back(left.GetValue(&left_schema, i));
    }
    for (uint32_t j = 0; j < right_schema.GetColumnCount(); j++) {
      vals.emplace_back(right != nullptr ? right->GetValue(&right_schema, j)
                                         : ValueFactory::GetNullValueByType(right_schema.GetColumn(j).GetType()));
    }
    tuple_batch->emplace_back(vals, &GetOutputSchema());
    rid_batch->emplace_back(RID{});
  };

  while (tuple_batch->size() < batch_size) {
    if (left_tuple_idx_ >= cur_left_tuples_.size()) {
      cur_left_tuples_.clear();
      left_tuple_idx_ = 0;
      match_idx_ = 0;
      left_matched_ = false;

      while (part_idx_ < left_parts_.size() &&
             (left_page_idx_ >= left_parts_[part_idx_].size() ||
              (left_page_idx_ == 0 && !is_left && right_parts_[part_idx_].empty()))) {
        for (page_id_t pid : left_parts_[part_idx_]) {
          bpm->DeletePage(pid);
        }
        for (page_id_t pid : right_parts_[part_idx_]) {
          bpm->DeletePage(pid);
        }
        left_parts_[part_idx_].clear();
        right_parts_[part_idx_].clear();
        ht_.clear();
        part_idx_++;
        left_page_idx_ = 0;
      }

      if (part_idx_ >= left_parts_.size()) {
        break;
      }

      if (left_page_idx_ == 0) {
        ht_.clear();
        for (page_id_t pid : right_parts_[part_idx_]) {
          auto guard = bpm->ReadPage(pid);
          const auto *page = guard.As<IntermediateResultPage>();
          for (uint32_t i = 0; i < page->GetNumTuples(); i++) {
            Tuple rt;
            page->GetTuple(i, &rt);
            size_t h = 0;
            for (const auto &expr : right_exprs) {
              auto v = expr->Evaluate(&rt, right_schema);
              h = HashUtil::CombineHashes(h, HashUtil::HashValue(&v));
            }
            ht_[h].emplace_back(std::move(rt));
          }
        }
      }

      {
        auto guard = bpm->ReadPage(left_parts_[part_idx_][left_page_idx_++]);
        const auto *page = guard.As<IntermediateResultPage>();
        for (uint32_t i = 0; i < page->GetNumTuples(); i++) {
          Tuple lt;
          page->GetTuple(i, &lt);
          cur_left_tuples_.emplace_back(std::move(lt));
        }
      }
      continue;
    }

    const auto &left_tuple = cur_left_tuples_[left_tuple_idx_];
    std::vector<Value> left_key;
    left_key.reserve(left_exprs.size());
    size_t left_hash = 0;
    bool has_null = false;
    for (const auto &expr : left_exprs) {
      auto v = expr->Evaluate(&left_tuple, left_schema);
      if (v.IsNull()) {
        has_null = true;
        break;
      }
      left_hash = HashUtil::CombineHashes(left_hash, HashUtil::HashValue(&v));
      left_key.emplace_back(std::move(v));
    }

    bool emitted = false;
    if (!has_null) {
      auto it = ht_.find(left_hash);
      if (it != ht_.end()) {
        while (match_idx_ < it->second.size()) {
          const auto &rt = it->second[match_idx_++];
          bool eq = true;
          for (size_t i = 0; i < left_key.size(); i++) {
            auto rv = right_exprs[i]->Evaluate(&rt, right_schema);
            if (rv.IsNull() || left_key[i].CompareEquals(rv) != CmpBool::CmpTrue) {
              eq = false;
              break;
            }
          }
          if (eq) {
            left_matched_ = true;
            emit(left_tuple, &rt);
            emitted = true;
            break;
          }
        }
        if (emitted) {
          continue;
        }
      }
    }

    if (!left_matched_ && is_left) {
      emit(left_tuple, nullptr);
    }
    left_tuple_idx_++;
    match_idx_ = 0;
    left_matched_ = false;
  }

  return !tuple_batch->empty();
}

}  // namespace bustub