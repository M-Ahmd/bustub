//===----------------------------------------------------------------------===//
//
//                         BusTub
//
// external_merge_sort_executor.cpp
//
// Identification: src/execution/external_merge_sort_executor.cpp
//
// Copyright (c) 2015-2025, Carnegie Mellon University Database Group
//
//===----------------------------------------------------------------------===//

#include "execution/executors/external_merge_sort_executor.h"
#include <algorithm>
#include <vector>
#include "common/macros.h"
#include "execution/plans/sort_plan.h"

namespace bustub {

template <size_t K>
ExternalMergeSortExecutor<K>::ExternalMergeSortExecutor(ExecutorContext *exec_ctx, const SortPlanNode *plan,
                                                        std::unique_ptr<AbstractExecutor> &&child_executor)
    : AbstractExecutor(exec_ctx),
      plan_(plan),
      cmp_(plan->GetOrderBy()),
      child_executor_(std::move(child_executor)) {}

template <size_t K>
ExternalMergeSortExecutor<K>::~ExternalMergeSortExecutor() {
  iter_ = MergeSortRun::Iterator{};
  final_run_.DeletePages();
}

/** Initialize the external merge sort */
template <size_t K>
void ExternalMergeSortExecutor<K>::Init() {
  auto *bpm = exec_ctx_->GetBufferPoolManager();
  iter_ = MergeSortRun::Iterator{};
  final_run_.DeletePages();
  child_executor_->Init();

  const auto &child_schema = child_executor_->GetOutputSchema();
  const auto &order_bys = plan_->GetOrderBy();

  std::vector<MergeSortRun> runs;
  std::vector<SortEntry> run_entries;
  size_t cur_bytes = 0;

  auto flush_run = [&]() {
    if (run_entries.empty()) {
      return;
    }
    std::sort(run_entries.begin(), run_entries.end(), cmp_);
    page_id_t pid = bpm->NewPage();
    BUSTUB_ASSERT(pid != INVALID_PAGE_ID, "Failed to allocate page");
    {
      auto guard = bpm->WritePage(pid);
      auto *page = guard.AsMut<IntermediateResultPage>();
      page->Init();
      for (const auto &entry : run_entries) {
        [[maybe_unused]] bool ok = page->InsertTuple(entry.second);
        BUSTUB_ASSERT(ok, "Tuple exceeds IntermediateResultPage size");
      }
    }
    runs.emplace_back(std::vector<page_id_t>{pid}, bpm);
    run_entries.clear();
    cur_bytes = 0;
  };

  // Pass 0: generate 1-page sorted runs
  std::vector<Tuple> tuples;
  std::vector<RID> rids;
  while (child_executor_->Next(&tuples, &rids, BUSTUB_BATCH_SIZE)) {
    for (const auto &t : tuples) {
      const uint32_t tuple_size = sizeof(int32_t) + t.GetLength();
      const uint32_t aligned_size = (tuple_size + 3U) & ~3U;
      const size_t need = sizeof(uint32_t) + aligned_size;
      if (!run_entries.empty() && cur_bytes + need > IntermediateResultPage::DATA_SIZE) {
        flush_run();
      }
      run_entries.emplace_back(GenerateSortKey(t, order_bys, child_schema), t);
      cur_bytes += need;
    }
    tuples.clear();
    rids.clear();
  }
  flush_run();

  // Two-way merge passes
  while (runs.size() > 1) {
    std::vector<MergeSortRun> next_runs;
    next_runs.reserve((runs.size() + 1) / 2);

    for (size_t i = 0; i < runs.size(); i += 2) {
      if (i + 1 == runs.size()) {
        next_runs.emplace_back(std::move(runs[i]));
        continue;
      }

      std::vector<page_id_t> merged_pages;
      WritePageGuard out_guard;
      IntermediateResultPage *out_page = nullptr;

      auto write_tuple = [&](const Tuple &t) {
        if (out_page != nullptr && out_page->InsertTuple(t)) {
          return;
        }
        out_guard.Drop();
        page_id_t pid = bpm->NewPage();
        BUSTUB_ASSERT(pid != INVALID_PAGE_ID, "Failed to allocate page");
        out_guard = bpm->WritePage(pid);
        out_page = out_guard.AsMut<IntermediateResultPage>();
        out_page->Init();
        [[maybe_unused]] bool ok = out_page->InsertTuple(t);
        BUSTUB_ASSERT(ok, "Tuple exceeds IntermediateResultPage size");
        merged_pages.push_back(pid);
      };

      {
        auto it1 = runs[i].Begin();
        auto end1 = runs[i].End();
        auto it2 = runs[i + 1].Begin();
        auto end2 = runs[i + 1].End();

        bool has1 = (it1 != end1);
        bool has2 = (it2 != end2);
        SortEntry e1;
        SortEntry e2;
        if (has1) {
          e1.second = *it1;
          e1.first = GenerateSortKey(e1.second, order_bys, child_schema);
        }
        if (has2) {
          e2.second = *it2;
          e2.first = GenerateSortKey(e2.second, order_bys, child_schema);
        }

        while (has1 && has2) {
          if (cmp_(e1, e2)) {
            write_tuple(e1.second);
            ++it1;
            has1 = (it1 != end1);
            if (has1) {
              e1.second = *it1;
              e1.first = GenerateSortKey(e1.second, order_bys, child_schema);
            }
          } else {
            write_tuple(e2.second);
            ++it2;
            has2 = (it2 != end2);
            if (has2) {
              e2.second = *it2;
              e2.first = GenerateSortKey(e2.second, order_bys, child_schema);
            }
          }
        }
        while (has1) {
          write_tuple(e1.second);
          ++it1;
          has1 = (it1 != end1);
          if (has1) {
            e1.second = *it1;
          }
        }
        while (has2) {
          write_tuple(e2.second);
          ++it2;
          has2 = (it2 != end2);
          if (has2) {
            e2.second = *it2;
          }
        }
      }

      out_guard.Drop();
      runs[i].DeletePages();
      runs[i + 1].DeletePages();
      next_runs.emplace_back(std::move(merged_pages), bpm);
    }

    runs = std::move(next_runs);
  }

  final_run_ = runs.empty() ? MergeSortRun({}, bpm) : std::move(runs[0]);
  iter_ = final_run_.Begin();
}

/**
 * Yield the next tuple batch from the external merge sort.
 * @param[out] tuple_batch The next tuple batch produced by the external merge sort.
 * @param[out] rid_batch The next tuple RID batch produced by the external merge sort.
 * @param batch_size The number of tuples to be included in the batch (default: BUSTUB_BATCH_SIZE)
 * @return `true` if a tuple was produced, `false` if there are no more tuples
 */
template <size_t K>
auto ExternalMergeSortExecutor<K>::Next(std::vector<bustub::Tuple> *tuple_batch, std::vector<bustub::RID> *rid_batch,
                                        size_t batch_size) -> bool {
  tuple_batch->clear();
  rid_batch->clear();
  auto end = final_run_.End();
  while (iter_ != end && tuple_batch->size() < batch_size) {
    tuple_batch->emplace_back(*iter_);
    rid_batch->emplace_back(RID{});
    ++iter_;
  }
  if (iter_ == end) {
    iter_ = MergeSortRun::Iterator{};
    final_run_.DeletePages();
    iter_ = final_run_.End();
  }
  return !tuple_batch->empty();
}

template class ExternalMergeSortExecutor<2>;

}  // namespace bustub