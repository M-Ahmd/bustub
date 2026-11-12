// :bustub-keep-private:
//===----------------------------------------------------------------------===//
//
//                         BusTub
//
// arc_replacer.cpp
//
// Identification: src/buffer/arc_replacer.cpp
//
// Copyright (c) 2015-2025, Carnegie Mellon University Database Group
//
//===----------------------------------------------------------------------===//

#include "buffer/arc_replacer.h"
#include <optional>
#include "common/config.h"

namespace bustub {

/**
 *
 * TODO(P1): Add implementation
 *
 * @brief a new ArcReplacer, with lists initialized to be empty and target size to 0
 * @param num_frames the maximum number of frames the ArcReplacer will be required to cache
 */
ArcReplacer::ArcReplacer(size_t num_frames) : replacer_size_(num_frames) {}

/**
 * TODO(P1): Add implementation
 *
 * @brief Performs the Replace operation as described by the writeup
 * that evicts from either mfu_ or mru_ into its corresponding ghost list
 * according to balancing policy.
 *
 * If you wish to refer to the original ARC paper, please note that there are
 * two changes in our implementation:
 * 1. When the size of mru_ equals the target size, we don't check
 * the last access as the paper did when deciding which list to evict from.
 * This is fine since the original decision is stated to be arbitrary.
 * 2. Entries that are not evictable are skipped. If all entries from the desired side
 * (mru_ / mfu_) are pinned, we instead try victimize the other side (mfu_ / mru_),
 * and move it to its corresponding ghost list (mfu_ghost_ / mru_ghost_).
 *
 * @return frame id of the evicted frame, or std::nullopt if cannot evict
 */
auto ArcReplacer::Evict() -> std::optional<frame_id_t> { 
    std::unique_lock lock{latch_};
    if(curr_size_ <= 0)return std::nullopt;
    frame_id_t frame = -1;
    page_id_t page = -1;
    

    
    if(mru_.size() >= mru_target_size_){
        
        for(auto it = mru_.begin(); it != mru_.end(); it++){
            
            if(alive_map_[*it]->evictable_){
                frame = alive_map_[*it]->frame_id_;
                page = alive_map_[*it]->page_id_;

                mru_.erase(it);
                ghost_map_[page] = alive_map_[frame];
                alive_map_[frame]->arc_status_ = ArcStatus::MRU_GHOST;
                alive_map_.erase(frame);

                auto ghost_it = mru_ghost_.insert(mru_ghost_.end(), page);
                ghost_map_[page]->ghost_it_ = ghost_it;
                curr_size_--;

                 

                return frame;
            }
        }
        

    }
    for(auto it = mfu_.begin(); it != mfu_.end(); it++){
        
        if(alive_map_[*it]->evictable_){
            frame = alive_map_[*it]->frame_id_;
            page = alive_map_[*it]->page_id_;
            mfu_.erase(it);
            ghost_map_[page] = alive_map_[frame];
            alive_map_[frame]->arc_status_ = ArcStatus::MFU_GHOST;
            alive_map_.erase(frame);
            auto ghost_it = mfu_ghost_.insert(mfu_ghost_.end(), page);
            ghost_map_[page]->ghost_it_ = ghost_it;
            curr_size_--;
            return frame;
        }
    }   
        
    for(auto it = mru_.begin(); it != mru_.end(); it++){
        
        if(alive_map_[*it]->evictable_){
            frame = alive_map_[*it]->frame_id_;
            page = alive_map_[*it]->page_id_;

            mru_.erase(it);
            ghost_map_[page] = alive_map_[frame];
            alive_map_[frame]->arc_status_ = ArcStatus::MRU_GHOST;
            alive_map_.erase(frame);

            auto ghost_it = mru_ghost_.insert(mru_ghost_.end(), page);
            ghost_map_[page]->ghost_it_ = ghost_it;
            curr_size_--;

                 

            return frame;
        }
    }
        

    return std::nullopt;
}
/**
 * TODO(P1): Add implementation
 *
 * @brief Record access to a frame, adjusting ARC bookkeeping accordingly
 * by bring the accessed page to the front of mfu_ if it exists in any of the lists
 * or the front of mru_ if it does not.
 *
 * Performs the operations EXCEPT REPLACE described in original paper, which is
 * handled by `Evict()`.
 *
 * Consider the following four cases, handle accordingly:
 * 1. Access hits mru_ or mfu_
 * 2/3. Access hits mru_ghost_ / mfu_ghost_
 * 4. Access misses all the lists
 *
 * This routine performs all changes to the four lists as preperation
 * for `Evict()` to simply find and evict a victim into ghost lists.
 *
 * Note that frame_id is used as identifier for alive pages and
 * page_id is used as identifier for the ghost pages, since page_id is
 * the unique identifier to the page after it's dead.
 * Using page_id for alive pages should be the same since it's one to one mapping,
 * but using frame_id is slightly more intuitive.
 *
 * @param frame_id id of frame that received a new access.
 * @param page_id id of page that is mapped to the frame.
 * @param access_type type of access that was received. This parameter is only needed for
 * leaderboard tests.
 */
void ArcReplacer::RecordAccess(frame_id_t frame_id, page_id_t page_id, [[maybe_unused]] AccessType access_type) {
    std::unique_lock lock{latch_};
    auto alive_it = alive_map_.find(frame_id);
    if (alive_it != alive_map_.end()) {
        auto &entry = alive_it->second;
        if (entry->arc_status_ == ArcStatus::MRU) {
            mfu_.splice(mfu_.end(), mru_, entry->list_it_);
            entry->arc_status_ = ArcStatus::MFU;
        } else if (entry->arc_status_ == ArcStatus::MFU) {
            mfu_.splice(mfu_.end(), mfu_, entry->list_it_);
        }
        return;
    }

    auto ghost_it = ghost_map_.find(page_id);
    if (ghost_it == ghost_map_.end()) {
        if(mru_.size() + mru_ghost_.size() == replacer_size_)
        {
            page_id_t page = mru_ghost_.front();
            mru_ghost_.pop_front();
            ghost_map_.erase(page);
        }
        else if(mru_.size() + mfu_.size() + mru_ghost_.size() + mfu_ghost_.size() == 2 * replacer_size_){
            page_id_t page = mfu_ghost_.front();
            mfu_ghost_.pop_front();
            ghost_map_.erase(page);
        }
        auto entry = std::make_shared<FrameStatus>(page_id, frame_id, false, ArcStatus::MRU);
        entry->list_it_ = mru_.insert(mru_.end(), frame_id);
        alive_map_[frame_id] = std::move(entry);
        return;
    }

    auto status = ghost_it->second->arc_status_;
    switch(status){
        case ArcStatus::MRU_GHOST: {
            if(mru_ghost_.size() >= mfu_ghost_.size()) {
                mru_target_size_++;
            } else {
                size_t res = mfu_ghost_.size() / mru_ghost_.size();
                mru_target_size_ += res;
            }
            mru_target_size_ = std::min(mru_target_size_, replacer_size_);
            mru_ghost_.erase(ghost_it->second->ghost_it_);
            auto entry = ghost_it->second;
            ghost_map_.erase(ghost_it);
            entry->page_id_ = page_id;
            entry->frame_id_ = frame_id;
            entry->evictable_ = false;
            entry->arc_status_ = ArcStatus::MFU;
            entry->list_it_ = mfu_.insert(mfu_.end(), frame_id);
            alive_map_[frame_id] = std::move(entry);
            break;
        }
        case ArcStatus::MFU_GHOST: {
            size_t res = 1;
            if(mru_ghost_.size() > mfu_ghost_.size()) {
                res = mru_ghost_.size() / mfu_ghost_.size();
            }
            if(mru_target_size_ >= res) {
                mru_target_size_ -= res;
            } else {
                mru_target_size_ = 0;
            }
            mfu_ghost_.erase(ghost_it->second->ghost_it_);
            auto entry = ghost_it->second;
            ghost_map_.erase(ghost_it);
            entry->page_id_ = page_id;
            entry->frame_id_ = frame_id;
            entry->evictable_ = false;
            entry->arc_status_ = ArcStatus::MFU;
            entry->list_it_ = mfu_.insert(mfu_.end(), frame_id);
            alive_map_[frame_id] = std::move(entry);
            break;
        }
        default: {
            return;
        }
    }
}

/**
 * TODO(P1): Add implementation
 *
 * @brief Toggle whether a frame is evictable or non-evictable. This function also
 * controls replacer's size. Note that size is equal to number of evictable entries.
 *
 * If a frame was previously evictable and is to be set to non-evictable, then size should
 * decrement. If a frame was previously non-evictable and is to be set to evictable,
 * then size should increment.
 *
 * If frame id is invalid, throw an exception or abort the process.
 *
 * For other scenarios, this function should terminate without modifying anything.
 *
 * @param frame_id id of frame whose 'evictable' status will be modified
 * @param set_evictable whether the given frame is evictable or not
 */
void ArcReplacer::SetEvictable(frame_id_t frame_id, bool set_evictable) {
    std::unique_lock lk{latch_};

    if(alive_map_.find(frame_id) == alive_map_.end())
       throw std::runtime_error("the frame is wrong");
    if(alive_map_[frame_id]->evictable_ == set_evictable)
        return;
    
    curr_size_ += (set_evictable) ? 1 : -1;
    alive_map_[frame_id]->evictable_ = set_evictable;
}

/**
 * TODO(P1): Add implementation
 *
 * @brief Remove an evictable frame from replacer.
 * This function should also decrement replacer's size if removal is successful.
 *
 * Note that this is different from evicting a frame, which always remove the frame
 * decided by the ARC algorithm.
 *
 * If Remove is called on a non-evictable frame, throw an exception or abort the
 * process.
 *
 * If specified frame is not found, directly return from this function.
 *
 * @param frame_id id of frame to be removed
 */
void ArcReplacer::Remove(frame_id_t frame_id) {
    std::unique_lock lock{latch_};
    if(alive_map_.find(frame_id) == alive_map_.end())return;
    if(alive_map_[frame_id]->evictable_ == false)throw std::runtime_error("the page is not evictable");
    if(alive_map_[frame_id]->arc_status_ == ArcStatus::MRU){
        mru_.erase(alive_map_[frame_id]->list_it_);
    }else if(alive_map_[frame_id]->arc_status_ == ArcStatus::MFU){
        mfu_.erase(alive_map_[frame_id]->list_it_);
    }
   
    alive_map_.erase(frame_id);
    curr_size_--;

}

/**
 * TODO(P1): Add implementation
 *
 * @brief Return replacer's size, which tracks the number of evictable frames.
 *
 * @return size_t
 */
auto ArcReplacer::Size() -> size_t { 
    std::unique_lock lock{latch_};
    return curr_size_;
}

}  // namespace bustub
