//===----------------------------------------------------------------------===//
//
//                         BusTub
//
// nlj_as_hash_join.cpp
//
// Identification: src/optimizer/nlj_as_hash_join.cpp
//
// Copyright (c) 2015-2025, Carnegie Mellon University Database Group
//
//===----------------------------------------------------------------------===//

#include <algorithm>
#include <memory>
#include <vector>
#include "catalog/column.h"
#include "catalog/schema.h"
#include "common/exception.h"
#include "common/macros.h"
#include "execution/expressions/column_value_expression.h"
#include "execution/expressions/comparison_expression.h"
#include "execution/expressions/constant_value_expression.h"
#include "execution/expressions/logic_expression.h"
#include "execution/plans/abstract_plan.h"
#include "execution/plans/filter_plan.h"
#include "execution/plans/hash_join_plan.h"
#include "execution/plans/nested_loop_join_plan.h"
#include "execution/plans/projection_plan.h"
#include "optimizer/optimizer.h"
#include "type/type_id.h"

namespace bustub {

/**
 * @brief optimize nested loop join into hash join.
 * In the starter code, we will check NLJs with exactly one equal condition. You can further support optimizing joins
 * with multiple eq conditions.
 */
auto Optimizer::OptimizeNLJAsHashJoin(const AbstractPlanNodeRef &plan) -> AbstractPlanNodeRef {
  std::vector<AbstractPlanNodeRef> children;
  for (const auto &child : plan->GetChildren()) {
    children.emplace_back(OptimizeNLJAsHashJoin(child));
  }
  auto optimized_plan = plan->CloneWithChildren(std::move(children));

  if (optimized_plan->GetType() != PlanType::NestedLoopJoin) {
    return optimized_plan;
  }

  const auto &nlj_plan = dynamic_cast<const NestedLoopJoinPlanNode &>(*optimized_plan);
  if (nlj_plan.Predicate() == nullptr ||
      (nlj_plan.GetJoinType() != JoinType::INNER && nlj_plan.GetJoinType() != JoinType::LEFT)) {
    return optimized_plan;
  }

  std::vector<AbstractExpressionRef> left_key_exprs;
  std::vector<AbstractExpressionRef> right_key_exprs;
  std::vector<AbstractExpressionRef> stack{nlj_plan.Predicate()};

  while (!stack.empty()) {
    auto expr = stack.back();
    stack.pop_back();

    if (const auto *logic = dynamic_cast<const LogicExpression *>(expr.get()); logic != nullptr) {
      if (logic->logic_type_ != LogicType::And) {
        return optimized_plan;
      }
      stack.push_back(logic->GetChildAt(1));
      stack.push_back(logic->GetChildAt(0));
    } else if (const auto *comp = dynamic_cast<const ComparisonExpression *>(expr.get()); comp != nullptr) {
      if (comp->comp_type_ != ComparisonType::Equal) {
        return optimized_plan;
      }
      const auto *lcol = dynamic_cast<const ColumnValueExpression *>(comp->GetChildAt(0).get());
      const auto *rcol = dynamic_cast<const ColumnValueExpression *>(comp->GetChildAt(1).get());
      if (lcol == nullptr || rcol == nullptr) {
        return optimized_plan;
      }
      if (lcol->GetTupleIdx() == 0 && rcol->GetTupleIdx() == 1) {
        left_key_exprs.emplace_back(
            std::make_shared<ColumnValueExpression>(0, lcol->GetColIdx(), lcol->GetReturnType()));
        right_key_exprs.emplace_back(
            std::make_shared<ColumnValueExpression>(0, rcol->GetColIdx(), rcol->GetReturnType()));
      } else if (lcol->GetTupleIdx() == 1 && rcol->GetTupleIdx() == 0) {
        left_key_exprs.emplace_back(
            std::make_shared<ColumnValueExpression>(0, rcol->GetColIdx(), rcol->GetReturnType()));
        right_key_exprs.emplace_back(
            std::make_shared<ColumnValueExpression>(0, lcol->GetColIdx(), lcol->GetReturnType()));
      } else {
        return optimized_plan;
      }
    } else {
      return optimized_plan;
    }
  }

  return std::make_shared<HashJoinPlanNode>(nlj_plan.output_schema_, nlj_plan.GetLeftPlan(), nlj_plan.GetRightPlan(),
                                            std::move(left_key_exprs), std::move(right_key_exprs),
                                            nlj_plan.GetJoinType());
}

}  // namespace bustub