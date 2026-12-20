//===----------------------------------------------------------------------===//
//
//                         BusTub
//
// seqscan_as_indexscan.cpp
//
// Identification: src/optimizer/seqscan_as_indexscan.cpp
//
// Copyright (c) 2015-2025, Carnegie Mellon University Database Group
//
//===----------------------------------------------------------------------===//

#include <cstddef>
#include <cstdint>
#include <memory>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include "catalog/catalog.h"
#include "common/util/hash_util.h"
#include "execution/expressions/column_value_expression.h"
#include "execution/expressions/comparison_expression.h"
#include "execution/expressions/constant_value_expression.h"
#include "execution/expressions/logic_expression.h"
#include "execution/plans/index_scan_plan.h"
#include "execution/plans/seq_scan_plan.h"
#include "optimizer/optimizer.h"

namespace bustub {

namespace {

using EqualityMap = std::unordered_map<uint32_t, AbstractExpressionRef>;

auto ExtractOrBranches(const AbstractExpressionRef &expr, std::vector<AbstractExpressionRef> &branches) -> void {
  if (const auto *logic = dynamic_cast<const LogicExpression *>(expr.get());
      logic != nullptr && logic->logic_type_ == LogicType::Or) {
    ExtractOrBranches(logic->GetChildAt(0), branches);
    ExtractOrBranches(logic->GetChildAt(1), branches);
    return;
  }
  branches.push_back(expr);
}

auto ExtractAndEqualities(const AbstractExpressionRef &expr, EqualityMap &eq_map) -> bool {
  if (const auto *logic = dynamic_cast<const LogicExpression *>(expr.get());
      logic != nullptr && logic->logic_type_ == LogicType::And) {
    return ExtractAndEqualities(logic->GetChildAt(0), eq_map) &&
           ExtractAndEqualities(logic->GetChildAt(1), eq_map);
  }

  const auto *cmp = dynamic_cast<const ComparisonExpression *>(expr.get());
  if (cmp == nullptr || cmp->comp_type_ != ComparisonType::Equal) {
    return false;
  }

  AbstractExpressionRef left = cmp->GetChildAt(0);
  AbstractExpressionRef right = cmp->GetChildAt(1);
  const auto *col = dynamic_cast<const ColumnValueExpression *>(left.get());
  const auto *val = dynamic_cast<const ConstantValueExpression *>(right.get());

  // Handle flipped equality (e.g., 1 = v1)
  if (col == nullptr || val == nullptr) {
    std::swap(left, right);
    col = dynamic_cast<const ColumnValueExpression *>(left.get());
    val = dynamic_cast<const ConstantValueExpression *>(right.get());
  }

  if (col == nullptr || val == nullptr || col->GetTupleIdx() != 0 || val->val_.IsNull()) {
    return false;
  }

  const uint32_t col_idx = col->GetColIdx();
  if (auto it = eq_map.find(col_idx); it != eq_map.end()) {
    const auto *prev = dynamic_cast<const ConstantValueExpression *>(it->second.get());
    return prev->val_.CompareEquals(val->val_) == CmpBool::CmpTrue;
  }

  eq_map.emplace(col_idx, std::move(right));
  return true;
}

struct PredKey {
  std::vector<Value> values_;

  auto operator==(const PredKey &other) const -> bool {
    if (values_.size() != other.values_.size()) {
      return false;
    }
    for (size_t i = 0; i < values_.size(); ++i) {
      if (values_[i].CompareEquals(other.values_[i]) != CmpBool::CmpTrue) {
        return false;
      }
    }
    return true;
  }
};

struct PredKeyHash {
  auto operator()(const PredKey &key) const -> size_t {
    size_t hash = 0;
    for (const auto &v : key.values_) {
      hash = HashUtil::CombineHashes(hash, HashUtil::HashValue(&v));
    }
    return hash;
  }
};

}  // namespace

auto Optimizer::OptimizeSeqScanAsIndexScan(const bustub::AbstractPlanNodeRef &plan) -> AbstractPlanNodeRef {
  std::vector<AbstractPlanNodeRef> children;
  for (const auto &child : plan->GetChildren()) {
    children.emplace_back(OptimizeSeqScanAsIndexScan(child));
  }
  auto optimized_plan = plan->CloneWithChildren(std::move(children));

  if (optimized_plan->GetType() != PlanType::SeqScan) {
    return optimized_plan;
  }
  const auto &seq_scan = dynamic_cast<const SeqScanPlanNode &>(*optimized_plan);
  if (seq_scan.filter_predicate_ == nullptr) {
    return optimized_plan;
  }

  const auto table_info = catalog_.GetTable(seq_scan.GetTableOid());
  if (table_info == nullptr) {
    return optimized_plan;
  }
  const auto indices = catalog_.GetTableIndexes(table_info->name_);
  if (indices.empty()) {
    return optimized_plan;
  }

  // Split OR branches and extract AND equalities per branch
  std::vector<AbstractExpressionRef> or_branches;
  ExtractOrBranches(seq_scan.filter_predicate_, or_branches);

  std::vector<EqualityMap> branch_maps;
  branch_maps.reserve(or_branches.size());
  for (const auto &branch : or_branches) {
    EqualityMap eq_map;
    if (!ExtractAndEqualities(branch, eq_map) || eq_map.empty()) {
      return optimized_plan;
    }
    branch_maps.push_back(std::move(eq_map));
  }

  // Pick the valid index with the longest matching prefix (tie-break by smaller index key)
  std::shared_ptr<IndexInfo> best_index = nullptr;
  size_t best_prefix = 0;
  size_t best_key_size = 0;

  for (const auto &index_info : indices) {
    const auto &key_attrs = index_info->index_->GetKeyAttrs();
    if (key_attrs.empty()) {
      continue;
    }

    size_t prefix_len = 0;
    bool valid = true;

    for (size_t i = 0; i < branch_maps.size(); ++i) {
      const auto &eq_map = branch_maps[i];
      size_t cur = 0;
      while (cur < key_attrs.size() && eq_map.count(key_attrs[cur]) > 0) {
        ++cur;
      }

      if (cur == 0 || cur != eq_map.size() || (i > 0 && cur != prefix_len)) {
        valid = false;
        break;
      }
      prefix_len = cur;
    }

    if (!valid) {
      continue;
    }

    if (best_index == nullptr || prefix_len > best_prefix ||
        (prefix_len == best_prefix && key_attrs.size() < best_key_size)) {
      best_index = index_info;
      best_prefix = prefix_len;
      best_key_size = key_attrs.size();
    }
  }

  if (best_index == nullptr) {
    return optimized_plan;
  }

  // Order key expressions by index column order and deduplicate keys
  const auto &best_attrs = best_index->index_->GetKeyAttrs();
  std::unordered_set<PredKey, PredKeyHash> seen;
  std::vector<std::vector<AbstractExpressionRef>> pred_keys;

  for (const auto &eq_map : branch_maps) {
    PredKey pk;
    std::vector<AbstractExpressionRef> exprs;
    pk.values_.reserve(best_prefix);
    exprs.reserve(best_prefix);

    for (size_t i = 0; i < best_prefix; ++i) {
      const auto &expr = eq_map.at(best_attrs[i]);
      pk.values_.push_back(dynamic_cast<const ConstantValueExpression *>(expr.get())->val_);
      exprs.push_back(expr);
    }

    if (seen.insert(std::move(pk)).second) {
      pred_keys.push_back(std::move(exprs));
    }
  }

  return std::make_shared<IndexScanPlanNode>(seq_scan.output_schema_, table_info->oid_, best_index->index_oid_,
                                             seq_scan.filter_predicate_, std::move(pred_keys));
}

}  // namespace bustub