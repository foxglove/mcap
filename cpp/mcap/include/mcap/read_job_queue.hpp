#pragma once

#include "types.hpp"
#include <algorithm>
#include <variant>

namespace mcap::internal {

/**
 * @brief A job to read a specific message at offset `offset` from the decompressed chunk
 * stored in `chunkReaderIndex`. A timestamp is provided to order this job relative to other jobs.
 */
struct ReadMessageJob {
  Timestamp timestamp;
  RecordOffset offset;
  size_t chunkReaderIndex;
};

/**
 * @brief Decompress and scan one chunk, excluding any following message indexes.
 */
struct DecompressChunkJob {
  Timestamp messageStartTime;
  Timestamp messageEndTime;
  ByteOffset chunkStartOffset;
  ByteOffset chunkEndOffset;
};

/**
 * @brief A union of jobs that an indexed MCAP reader executes.
 */
using ReadJob = std::variant<ReadMessageJob, DecompressChunkJob>;

/**
 * @brief A priority queue of jobs for an indexed MCAP reader to execute.
 */
struct ReadJobQueue {
private:
  bool reverse_ = false;
  // Pending chunks form a sorted stream. Only the next message of each
  // open chunk competes in the heap.
  std::vector<DecompressChunkJob> chunks_;
  std::vector<ReadMessageJob> heap_;

  struct Later {
    bool reverse;
    bool operator()(const ReadMessageJob& a, const ReadMessageJob& b) const {
      if (a.timestamp != b.timestamp)
        return reverse ? a.timestamp < b.timestamp : a.timestamp > b.timestamp;
      return reverse ? a.offset < b.offset : a.offset > b.offset;
    }
  };

public:
  explicit ReadJobQueue(bool reverse)
      : reverse_(reverse) {}

  void push(DecompressChunkJob job) {
    chunks_.push_back(job);
  }

  void finishPlanning() {
    // Pop the earliest start (latest end for reverse reads) from the back.
    std::sort(chunks_.begin(), chunks_.end(), [this](const auto& a, const auto& b) {
      return reverse_ ? a.messageEndTime < b.messageEndTime
                      : a.messageStartTime > b.messageStartTime;
    });
  }

  void push(ReadMessageJob job) {
    heap_.push_back(job);
    std::push_heap(heap_.begin(), heap_.end(), Later{reverse_});
  }

  ReadJob pop() {
    if (!chunks_.empty()) {
      const auto& chunk = chunks_.back();
      // Admit ties before emitting, so physical record offsets decide them.
      if (heap_.empty() || (reverse_ ? chunk.messageEndTime >= heap_.front().timestamp
                                     : chunk.messageStartTime <= heap_.front().timestamp)) {
        auto job = chunk;
        chunks_.pop_back();
        return job;
      }
    }
    std::pop_heap(heap_.begin(), heap_.end(), Later{reverse_});
    auto job = heap_.back();
    heap_.pop_back();
    return job;
  }

  size_t len() const {
    return chunks_.size() + heap_.size();
  }
};

}  // namespace mcap::internal
