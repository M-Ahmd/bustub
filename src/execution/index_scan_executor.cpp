//===----------------------------------------------------------------------===//
//
//                         BusTub
//
// index_scan_executor.cpp
//
// Identification: src/execution/index_scan_executor.cpp
//
// Copyright (c) 2015-2025, Carnegie Mellon University Database Group
//
//===----------------------------------------------------------------------===//

#include "execution/executors/index_scan_executor.h"

#include <cstddef>
#include <cstdint>
#include <limits>
#include <memory>
#include <string>
#include <unordered_set>
#include <utility>
#include <vector>

#include "common/exception.h"
#include "common/rid.h"
#include "storage/index/b_plus_tree_index.h"
#include "storage/index/generic_key.h"
#include "storage/table/tuple.h"
#include "type/type_id.h"
#include "type/value_factory.h"

namespace bustub {

namespace {

auto MakeMinValue(TypeId type_id) -> Value {
  switch (type_id) {
    case TypeId::BOOLEAN:
      return ValueFactory::GetBooleanValue(false);
    case TypeId::TINYINT:
      return ValueFactory::GetTinyIntValue(std::numeric_limits<int8_t>::min() + 1);
    case TypeId::SMALLINT:
      return ValueFactory::GetSmallIntValue(std::numeric_limits<int16_t>::min() + 1);
    case TypeId::INTEGER:
      return ValueFactory::GetIntegerValue(std::numeric_limits<int32_t>::min() + 1);
    case TypeId::BIGINT:
      return ValueFactory::GetBigIntValue(std::numeric_limits<int64_t>::min() + 1);
    case TypeId::DECIMAL:
      return ValueFactory::GetDecimalValue(-std::numeric_limits<double>::max() / 2.0);
    case TypeId::TIMESTAMP:
      return ValueFactory::GetTimestampValue(0);
    case TypeId::VARCHAR:
      return ValueFactory::GetVarcharValue(std::string{});
    default:
      throw NotImplementedException("Unsupported type for index prefix scan");
  }
}

template <size_t KeySize>
auto TryFullScan(Index *index, std::vector<RID> *rids) -> bool {
  using KeyType = GenericKey<KeySize>;
  using CompType = GenericComparator<KeySize>;
  auto *tree = dynamic_cast<BPlusTreeIndex<KeyType, RID, CompType> *>(index);
  if (tree == nullptr) {
    return false;
  }
  auto end = tree->GetEndIterator();
  for (auto iter = tree->GetBeginIterator(); iter != end; ++iter) {
    rids->push_back((*iter).second);
  }
  return true;
}

template <size_t KeySize>
auto TryPrefixScan(Index *index, const TableInfo *table_info, const IndexInfo *index_info,
                   const std::vector<Value> &prefix_vals, std::unordered_set<int64_t> *seen, std::vector<RID> *rids)
    -> bool {
  using KeyType = GenericKey<KeySize>;
  using CompType = GenericComparator<KeySize>;
  auto *tree = dynamic_cast<BPlusTreeIndex<KeyType, RID, CompType> *>(index);
  if (tree == nullptr) {
    return false;
  }

  const auto &key_attrs = index_info->index_->GetKeyAttrs();
  const auto &key_schema = index_info->key_schema_;

  std::vector<Value> start_vals;
  start_vals.reserve(key_attrs.size());
  for (size_t i = 0; i < key_attrs.size(); ++i) {
    if (i < prefix_vals.size()) {
      start_vals.push_back(prefix_vals[i]);
    } else {
      start_vals.push_back(MakeMinValue(key_schema.GetColumn(static_cast<uint32_t>(i)).GetType()));
    }
  }

  Tuple start_tuple{start_vals, &key_schema};
  KeyType start_key;
  start_key.SetFromKey(start_tuple);

  auto end = tree->GetEndIterator();
  for (auto iter = tree->GetBeginIterator(start_key); iter != end; ++iter) {
    const RID rid = (*iter).second;
    auto [meta, tuple] = table_info->table_->GetTuple(rid);

    bool match = true;
    bool past_prefix = false;
    for (size_t i = 0; i < prefix_vals.size(); ++i) {
      Value col_val = tuple.GetValue(&table_info->schema_, key_attrs[i]);
      if (col_val.CompareEquals(prefix_vals[i]) == CmpBool::CmpTrue) {
        continue;
      }
      if (col_val.CompareGreaterThan(prefix_vals[i]) == CmpBool::CmpTrue) {
        past_prefix = true;
        break;
      }
      match = false;
      break;
    }

    if (past_prefix) {
      break;
    }
    if (!match || meta.is_deleted_) {
      continue;
    }
    if (seen == nullptr || seen->insert(rid.Get()).second) {
      rids->push_back(rid);
    }
  }
  return true;
}

}  // namespace

/**
 * Creates a new index scan executor.
 * @param exec_ctx the executor context
 * @param plan the index scan plan to be executed
 */
IndexScanExecutor::IndexScanExecutor(ExecutorContext *exec_ctx, const IndexScanPlanNode *plan)
    : AbstractExecutor(exec_ctx), plan_(plan) {
  auto *catalog = exec_ctx_->GetCatalog();
  table_info_ = catalog->GetTable(plan_->table_oid_);
  index_info_ = catalog->GetIndex(plan_->index_oid_);
}

void IndexScanExecutor::Init() {
  rids_.clear();
  cursor_ = 0;

  if (plan_->pred_keys_.empty()) {
    const bool ok =
        TryFullScan<4>(index_info_->index_.get(), &rids_) || TryFullScan<8>(index_info_->index_.get(), &rids_) ||
        TryFullScan<16>(index_info_->index_.get(), &rids_) || TryFullScan<32>(index_info_->index_.get(), &rids_) ||
        TryFullScan<64>(index_info_->index_.get(), &rids_);
    if (!ok) {
      throw NotImplementedException("Unsupported B+Tree index key size for full scan");
    }
    return;
  }

  const auto &key_attrs = index_info_->index_->GetKeyAttrs();
  const auto &key_schema = index_info_->key_schema_;
  const bool need_dedup = plan_->pred_keys_.size() > 1;
  std::unordered_set<int64_t> seen;
  Tuple dummy_tuple{};

  for (const auto &key_exprs : plan_->pred_keys_) {
    std::vector<Value> values;
    values.reserve(key_exprs.size());
    bool has_null = false;

    for (size_t i = 0; i < key_exprs.size(); ++i) {
      Value v = key_exprs[i]->Evaluate(&dummy_tuple, table_info_->schema_);
      if (v.IsNull()) {
        has_null = true;
        break;
      }
      const TypeId target_type = key_schema.GetColumn(static_cast<uint32_t>(i)).GetType();
      if (v.GetTypeId() != target_type) {
        v = v.CastAs(target_type);
      }
      values.push_back(std::move(v));
    }

    if (has_null || values.empty()) {
      continue;
    }

    if (values.size() == key_attrs.size()) {
      Tuple index_key{values, &key_schema};
      std::vector<RID> tmp_rids;
      index_info_->index_->ScanKey(index_key, &tmp_rids, exec_ctx_->GetTransaction());
      for (const RID &rid : tmp_rids) {
        if (!need_dedup || seen.insert(rid.Get()).second) {
          rids_.push_back(rid);
        }
      }
    } else if (values.size() < key_attrs.size()) {
      const bool ok = TryPrefixScan<4>(index_info_->index_.get(), table_info_.get(), index_info_.get(), values,
                                       need_dedup ? &seen : nullptr, &rids_) ||
                      TryPrefixScan<8>(index_info_->index_.get(), table_info_.get(), index_info_.get(), values,
                                       need_dedup ? &seen : nullptr, &rids_) ||
                      TryPrefixScan<16>(index_info_->index_.get(), table_info_.get(), index_info_.get(), values,
                                        need_dedup ? &seen : nullptr, &rids_) ||
                      TryPrefixScan<32>(index_info_->index_.get(), table_info_.get(), index_info_.get(), values,
                                        need_dedup ? &seen : nullptr, &rids_) ||
                      TryPrefixScan<64>(index_info_->index_.get(), table_info_.get(), index_info_.get(), values,
                                        need_dedup ? &seen : nullptr, &rids_);
      if (!ok) {
        throw NotImplementedException("Unsupported B+Tree index key size for prefix scan");
      }
    }
  }
}

auto IndexScanExecutor::Next(std::vector<bustub::Tuple> *tuple_batch, std::vector<bustub::RID> *rid_batch,
                             size_t batch_size) -> bool {
  tuple_batch->clear();
  rid_batch->clear();

  while (tuple_batch->size() < batch_size && cursor_ < rids_.size()) {
    const RID rid = rids_[cursor_++];
    auto [meta, tuple] = table_info_->table_->GetTuple(rid);
    if (meta.is_deleted_) {
      continue;
    }
    if (plan_->filter_predicate_ != nullptr) {
      auto value = plan_->filter_predicate_->Evaluate(&tuple, GetOutputSchema());
      if (value.IsNull() || !value.GetAs<bool>()) {
        continue;
      }
    }
    tuple_batch->push_back(std::move(tuple));
    rid_batch->push_back(rid);
  }

  return !tuple_batch->empty();
}

}  // namespace bustub