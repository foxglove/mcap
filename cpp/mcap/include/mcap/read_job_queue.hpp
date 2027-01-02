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
 * @brief A job to decompress the chunk at `chunkStartOffset` and scan it for messages.
 * `messageIndexEndOffset` orders the job in reverse reads.
 */
struct DecompressChunkJob {
  Timestamp messageStartTime;
  Timestamp messageEndTime;
  ByteOffset chunkStartOffset;
  ByteOffset messageIndexEndOffset;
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
  // Pending chunks, with the next one at the back once sorted. Every chunk is normally pushed
  // before the first pop, so they are sorted once and kept out of the heap of messages.
  std::vector<DecompressChunkJob> chunks_;
  bool chunksSorted_ = true;
  std::vector<ReadMessageJob> messages_;

  Timestamp timeKey(const ReadMessageJob& job) const {
    return job.timestamp;
  }
  Timestamp timeKey(const DecompressChunkJob& job) const {
    return reverse_ ? job.messageEndTime : job.messageStartTime;
  }
  const RecordOffset& positionKey(const ReadMessageJob& job) const {
    return job.offset;
  }
  RecordOffset positionKey(const DecompressChunkJob& job) const {
    return RecordOffset(reverse_ ? job.messageIndexEndOffset : job.chunkStartOffset);
  }

  /**
   * @brief returns true if job `a` should be executed after job `b`.
   */
  template <typename A, typename B>
  bool isAfter(const A& a, const B& b) const {
    const Timestamp aTimestamp = timeKey(a);
    const Timestamp bTimestamp = timeKey(b);
    if (aTimestamp != bTimestamp) {
      return reverse_ ? aTimestamp < bTimestamp : aTimestamp > bTimestamp;
    }
    return reverse_ ? positionKey(a) < positionKey(b) : positionKey(a) > positionKey(b);
  }
  auto comparator() const {
    return [this](const auto& a, const auto& b) {
      return isAfter(a, b);
    };
  }

  void sortChunks() {
    if (!chunksSorted_) {
      std::sort(chunks_.begin(), chunks_.end(), comparator());
      chunksSorted_ = true;
    }
  }

public:
  explicit ReadJobQueue(bool reverse)
      : reverse_(reverse) {}

  void push(DecompressChunkJob&& decompressChunkJob) {
    chunks_.push_back(std::move(decompressChunkJob));
    chunksSorted_ = false;
  }

  void push(ReadMessageJob&& readMessageJob) {
    messages_.push_back(std::move(readMessageJob));
    std::push_heap(messages_.begin(), messages_.end(), comparator());
  }

  ReadJob pop() {
    sortChunks();
    if (messages_.empty() || (!chunks_.empty() && isAfter(messages_.front(), chunks_.back()))) {
      const auto popped = chunks_.back();
      chunks_.pop_back();
      return popped;
    }
    std::pop_heap(messages_.begin(), messages_.end(), comparator());
    const auto popped = messages_.back();
    messages_.pop_back();
    return popped;
  }

  /**
   * @brief returns the chunk job that will be popped after `n` other chunk jobs, or nullptr if
   * there are not that many left.
   */
  const DecompressChunkJob* peekChunk(size_t n) {
    sortChunks();
    return n < chunks_.size() ? &chunks_[chunks_.size() - 1 - n] : nullptr;
  }

  size_t len() const {
    return chunks_.size() + messages_.size();
  }
};

}  // namespace mcap::internal
