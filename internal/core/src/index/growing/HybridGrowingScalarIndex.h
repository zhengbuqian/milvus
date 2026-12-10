// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#pragma once

#include <algorithm>
#include <atomic>
#include <bit>
#include <cmath>
#include <cstdint>
#include <functional>
#include <limits>
#include <memory>
#include <mutex>
#include <optional>
#include <set>
#include <shared_mutex>
#include <string>
#include <string_view>
#include <type_traits>
#include <utility>
#include <vector>

#include <absl/container/btree_map.h>
#include <absl/container/inlined_vector.h>
#include <folly/small_vector.h>
#include <roaring/roaring.hh>

#include "common/EasyAssert.h"
#include "common/RegexQuery.h"
#include "common/Types.h"
#include "common/Volnitsky.h"
#include "index/SharedValidityBitmap.h"
#include "index/contracts/growing/IGrowingIndex.h"
#include "index/contracts/query/INullReader.h"
#include "index/contracts/query/IPatternMatchReader.h"
#include "index/contracts/query/IScalarPredicateReader.h"
#include "index/scalar/sort/SortedMembership.h"

// Hybrid growing scalar index.
//
// Cold: below build_threshold the owner keeps validity only and publishes
// nothing, so queries fall back to the raw column.
// Bitmap: distinct non-null, non-NaN keys stay below cardinality_limit.
// Each published window is one immutable ordered shard of roaring postings.
// Shards carry like a binary counter (at most one shard per level).
// Sort: at cardinality_limit the owner rebuilds one sorted values[]/row_ids[]
// run from the raw column and drops the bitmap. The switch is one way.
// Later windows are sorted runs merged with std::merge on carry.
// A rebuilt base run is placed by bit_width(indexed_rows / publish_window),
// so the low levels stay free for the following small windows.
//
// NaN is not an ordered key and does not increase distinct_count. Equality
// and ranges miss NaN rows; inequality keeps them. That matches IEEE / raw
// scan and differs from VisitSortedMatches, whose NaN query matches every
// sorted slot. Bitmap postings and sort row ids are both uint32. A row that
// does not fit throws, including NaN rows.
//
// VARCHAR sort runs own a unique-key byte arena and flat row postings. A pin
// does not borrow the segment column.

namespace milvus::index {

namespace growing_detail {

// Posting coordinates are relative to the view. Mask both the logical end
// and the physical word boundaries so slices never change adjacent bits.
template <bool Clear, typename Bitmap>
void
ApplyRoaring(Bitmap& result, const roaring::Roaring& posting) {
    const auto word = [&](size_t row, uint64_t mask) {
        if (row >= result.size() || mask == 0) {
            return;
        }
        const auto count = std::min(size_t{64}, result.size() - row);
        if (count < 64) {
            mask &= (uint64_t{1} << count) - 1;
        }
        const size_t physical = result.offset() + row;
        const auto shift = physical % 64;
        auto* data = result.data() + physical / 64;
        const auto apply = [](uint64_t& target, uint64_t bits) {
            if constexpr (Clear) {
                target &= ~bits;
            } else {
                target |= bits;
            }
        };
        apply(data[0], mask << shift);
        if (shift != 0 && count > 64 - shift) {
            apply(data[1], mask >> (64 - shift));
        }
    };
    const auto& containers = posting.roaring.high_low_container;
    for (int32_t i = 0; i < containers.size; ++i) {
        const size_t base = size_t{containers.keys[i]} << 16;
        if (base >= result.size()) {
            break;
        }
        uint8_t type = containers.typecodes[i];
        const auto* container = roaring::internal::container_unwrap_shared(
            containers.containers[i], &type);
        switch (type) {
            case BITSET_CONTAINER_TYPE: {
                const auto* bits = reinterpret_cast<
                    const roaring::internal::bitset_container_t*>(container);
                if (result.offset() % 64 == 0) {
                    auto* dst = result.data() + ((result.offset() + base) >> 6);
                    const size_t rem_bits = result.size() - base;
                    const size_t full_words =
                        std::min<size_t>(1024, rem_bits >> 6);
                    for (size_t j = 0; j < full_words; ++j) {
                        if constexpr (Clear) {
                            dst[j] &= ~bits->words[j];
                        } else {
                            dst[j] |= bits->words[j];
                        }
                    }
                    if (full_words < 1024 && (rem_bits & 63) != 0) {
                        const uint64_t tail_mask =
                            (uint64_t{1} << (rem_bits & 63)) - 1;
                        const uint64_t masked =
                            bits->words[full_words] & tail_mask;
                        if constexpr (Clear) {
                            dst[full_words] &= ~masked;
                        } else {
                            dst[full_words] |= masked;
                        }
                    }
                    break;
                }
                const auto count =
                    std::min(size_t{1024}, (result.size() - base + 63) / 64);
                for (size_t j = 0; j < count; ++j) {
                    word(base + j * 64, bits->words[j]);
                }
                break;
            }
            case ARRAY_CONTAINER_TYPE: {
                const auto* array = reinterpret_cast<
                    const roaring::internal::array_container_t*>(container);
                if (result.offset() % 64 == 0) {
                    auto* dst = result.data() + ((result.offset() + base) >> 6);
                    const size_t rem = result.size() - base;
                    if (rem >= 65536) {
                        for (int32_t j = 0; j < array->cardinality; ++j) {
                            const uint32_t pos = array->array[j];
                            if constexpr (Clear) {
                                dst[pos >> 6] &= ~(uint64_t{1} << (pos & 63));
                            } else {
                                dst[pos >> 6] |= uint64_t{1} << (pos & 63);
                            }
                        }
                    } else {
                        for (int32_t j = 0; j < array->cardinality; ++j) {
                            const uint32_t pos = array->array[j];
                            if (pos >= rem) {
                                break;
                            }
                            if constexpr (Clear) {
                                dst[pos >> 6] &= ~(uint64_t{1} << (pos & 63));
                            } else {
                                dst[pos >> 6] |= uint64_t{1} << (pos & 63);
                            }
                        }
                    }
                    break;
                }
                size_t start = 0;
                uint64_t mask = 0;
                for (int32_t j = 0; j < array->cardinality; ++j) {
                    const size_t row = base + array->array[j];
                    const size_t next = row & ~size_t{63};
                    if (next != start) {
                        word(start, mask);
                        start = next;
                        mask = 0;
                    }
                    mask |= uint64_t{1} << (row % 64);
                }
                word(start, mask);
                break;
            }
            case RUN_CONTAINER_TYPE: {
                const auto* runs =
                    reinterpret_cast<const roaring::internal::run_container_t*>(
                        container);
                for (int32_t j = 0; j < runs->n_runs; ++j) {
                    const size_t begin = base + runs->runs[j].value;
                    const size_t end = std::min(
                        begin + runs->runs[j].length + 1, result.size());
                    for (size_t row = begin; row < end;) {
                        const size_t start = row & ~size_t{63};
                        const size_t count = std::min(end - row, 64 - row % 64);
                        const uint64_t mask = count == 64
                                                  ? ~uint64_t{0}
                                                  : ((uint64_t{1} << count) - 1)
                                                        << (row % 64);
                        word(start, mask);
                        row += count;
                    }
                }
                break;
            }
        }
    }
}

template <typename Bitmap>
void
OrRoaringInto(Bitmap& result, const roaring::Roaring& posting) {
    ApplyRoaring<false>(result, posting);
}

template <typename Bitmap>
void
AndNotRoaringInto(Bitmap& result, const roaring::Roaring& posting) {
    ApplyRoaring<true>(result, posting);
}

template <typename Key>
struct SortKeys {
    std::vector<Key> values;

    size_t
    KeyCount() const {
        return values.size();
    }

    const Key&
    Value(size_t i) const {
        return values[i];
    }

    size_t
    PostingOffset(size_t i) const {
        return i;
    }
};

template <>
struct SortKeys<std::string> {
    std::vector<char> char_arena;
    std::vector<uint64_t> str_offsets{0};
    std::vector<uint32_t> posting_offsets{0};

    size_t
    KeyCount() const {
        return str_offsets.size() - 1;
    }

    std::string_view
    Value(size_t i) const {
        const auto begin = str_offsets[i];
        const auto size = str_offsets[i + 1] - begin;
        return {size == 0 ? "" : char_arena.data() + begin, size};
    }

    size_t
    PostingOffset(size_t i) const {
        return posting_offsets[i];
    }
};

struct StringTailLess {
    using is_transparent = void;
    bool
    operator()(std::string_view left, std::string_view right) const {
        return left < right;
    }
};

using StringTailPosting = absl::InlinedVector<uint32_t, 4>;

struct StringTailBTree {
    mutable std::shared_mutex mutex;
    absl::btree_map<std::string, StringTailPosting, StringTailLess> tree;
    uint32_t non_null_rows{0};
    int64_t memory_bytes{0};
};

}  // namespace growing_detail

inline constexpr const char* kGrowingHybridFamily = "growing_hybrid";

struct HybridGrowingScalarOptions {
    int64_t build_threshold{8192};
    int64_t cardinality_limit{500};
    int64_t publish_window_rows{4096};
};

template <typename StorageT>
class HybridGrowingScalarIndex final
    : public IGrowingIndex,
      public IAppendable<
          ScalarBatch<std::conditional_t<std::is_same_v<StorageT, std::string>,
                                         std::string_view,
                                         StorageT>>> {
 public:
    using BatchT = std::conditional_t<std::is_same_v<StorageT, std::string>,
                                      std::string_view,
                                      StorageT>;
    using PredT = BatchT;
    using KeyT =
        std::conditional_t<std::is_same_v<StorageT, bool>, uint8_t, StorageT>;
    using VisitFn = std::function<void(int64_t, bool, const BatchT&)>;
    using ColumnSource = std::function<void(int64_t, int64_t, const VisitFn&)>;

    enum class Phase { kCold, kBitmap, kSort };

    HybridGrowingScalarIndex(DataType value_type,
                             HybridGrowingScalarOptions options,
                             ColumnSource source)
        : value_type_(value_type),
          build_threshold_(options.build_threshold),
          cardinality_limit_(options.cardinality_limit),
          publish_window_rows_(options.publish_window_rows),
          source_(std::move(source)) {
        if (build_threshold_ <= 0 || cardinality_limit_ <= 0 ||
            publish_window_rows_ <= 0) {
            ThrowInfo(ConfigInvalid,
                      "growing scalar index requires positive "
                      "build_threshold, cardinality_limit and "
                      "publish_window_rows");
        }
        AssertInfo(source_ != nullptr,
                   "growing scalar index requires a raw column source");
    }

    void
    CommitIfNeeded() override {
        std::lock_guard lock(writer_mutex_);
        MaybePublishOwed(false);
    }

    void
    Flush() override {
        std::lock_guard lock(writer_mutex_);
        if (phase_ == Phase::kCold || accepted_end_ < build_threshold_) {
            return;
        }
        if constexpr (std::is_same_v<StorageT, std::string>) {
            MaybePublishOwed(true);
            return;
        }
        if (accepted_end_ > published_end_) {
            PublishFromWriterState();
        }
    }

    void
    Append(int64_t row_begin, const ScalarBatch<BatchT>& batch) override {
        const auto batch_end = CheckedEnd(row_begin, batch.row_count);
        std::lock_guard lock(writer_mutex_);
        if (batch_end <= accepted_end_) {
            MaybePublishOwed(false);
            return;
        }
        if (row_begin != accepted_end_) {
            ThrowInfo(UnexpectedError,
                      "growing scalar index expected row {}, got [{}, {})",
                      accepted_end_,
                      row_begin,
                      batch_end);
        }
        AssertInfo(batch.row_count == 0 || batch.values != nullptr,
                   "growing scalar batch has null values");
        AssertInfo(batch.value_count == batch.row_count,
                   "growing scalar index does not accept multi-value rows");

        if (phase_ == Phase::kCold) {
            if (batch_end < build_threshold_) {
                auto nulls = CollectNulls(row_begin, batch);
                PrepareValidity(batch_end, !nulls.empty());
                CommitAccepted(batch_end, nulls);
                RefreshValidityBytes();
                StoreMemory();
                return;
            }
            RebuildAndPublish(row_begin, batch, batch_end);
            return;
        }

        if constexpr (std::is_same_v<StorageT, std::string>) {
            AppendStringTailOrBypass(row_begin, batch, batch_end);
            return;
        }

        if (phase_ == Phase::kBitmap) {
            if (AcceptPending(row_begin, batch, true) ==
                AcceptResult::kNeedRebuild) {
                RebuildAndPublish(row_begin, batch, batch_end);
                return;
            }
        } else {
            AcceptPending(row_begin, batch, false);
        }
        if (accepted_end_ - published_end_ >= publish_window_rows_) {
            publish_owed_ = true;
            PublishFromWriterState();
        }
    }

    DataType
    ValueType() const override {
        return value_type_;
    }

    std::string
    Family() const override {
        return kGrowingHybridFamily;
    }

    // Insert calls this on every batch. The total is maintained as the
    // writer mutates, so the read does not take writer_mutex_ or walk runs.
    int64_t
    MemoryUsage() const override {
        return memory_bytes_.load(std::memory_order_relaxed);
    }

    Phase
    phase() const {
        std::lock_guard lock(writer_mutex_);
        return phase_;
    }

    int64_t
    DistinctCount() const {
        std::lock_guard lock(writer_mutex_);
        return distinct_count_;
    }

    int64_t
    AcceptedEnd() const {
        std::lock_guard lock(writer_mutex_);
        return accepted_end_;
    }

    int64_t
    PublishedEnd() const {
        std::lock_guard lock(writer_mutex_);
        return published_end_;
    }

    void
    ArmPublishFaultsForTest(int count) {
        std::lock_guard lock(writer_mutex_);
        publish_faults_remaining_ = count;
    }

    static index::ReaderCaps
    ReaderCapsFor() {
        index::ReaderCaps caps;
        caps.predicate = true;
        caps.pattern_match = std::is_same_v<StorageT, std::string>;
        caps.value_lookup = false;
        caps.exact = true;
        return caps;
    }

 private:
    enum class AcceptResult { kAccepted, kNeedRebuild };

    struct BitmapShard {
        std::vector<KeyT> keys;
        std::vector<roaring::Roaring> postings;
        uint32_t indexed_rows{0};
        int64_t memory_bytes{0};
    };

    struct SortRun : growing_detail::SortKeys<KeyT> {
        std::vector<uint32_t> row_ids;
        bool has_values{false};
        uint32_t indexed_rows{0};
        int64_t memory_bytes{0};
    };

    template <typename A, typename B>
    static bool
    Less(const A& left, const B& right) {
        if constexpr (std::is_same_v<StorageT, bool>) {
            constexpr auto as_key = [](const auto& value) -> uint8_t {
                using Value = std::decay_t<decltype(value)>;
                if constexpr (std::is_same_v<Value, uint8_t>) {
                    return value;
                } else {
                    return static_cast<uint8_t>(static_cast<bool>(value) ? 1
                                                                         : 0);
                }
            };
            return as_key(left) < as_key(right);
        } else {
            return left < right;
        }
    }

    template <typename A, typename B>
    static bool
    Same(const A& left, const B& right) {
        return !Less(left, right) && !Less(right, left);
    }

    struct KeyOrder {
        using is_transparent = void;
        template <typename A, typename B>
        bool
        operator()(const A& left, const B& right) const {
            return Less(left, right);
        }
    };

    struct Built {
        Phase phase{Phase::kBitmap};
        std::shared_ptr<const BitmapShard> bitmap;
        std::shared_ptr<const SortRun> sort;
        roaring::Roaring nan_rows;
        std::set<KeyT, KeyOrder> distinct_keys;
        int64_t distinct_count{0};
    };

    struct State {
        explicit State(SharedValidityBitmap::Snapshot snapshot)
            : validity(std::move(snapshot)) {
        }

        int64_t row_count{0};
        int64_t non_null{0};
        DataType value_type{DataType::NONE};
        bool bitmap_phase{true};
        SharedValidityBitmap::Snapshot validity;
        roaring::Roaring nan_rows;
        std::vector<std::shared_ptr<const BitmapShard>> bitmap_shards;
        std::vector<std::shared_ptr<const SortRun>> sort_runs;
        std::shared_ptr<const growing_detail::StringTailBTree> string_tail;
    };

    class Record final : public IIndex {
     public:
        explicit Record(std::shared_ptr<const State> state)
            : state_(std::move(state)) {
        }

        IndexMetadata
        Metadata() const override {
            return IndexMetadata{ReaderCapsFor(),
                                 Domain::Row,
                                 state_->value_type,
                                 state_->row_count};
        }

        IIndexReaderBasePtr
        CreateReader(milvus::OpContext*) const override;

        void
        CancelWarmup() const override {
        }

     private:
        std::shared_ptr<const State> state_;
    };

    class Reader final : public IIndexReaderBase,
                         public IScalarPredicateReader<PredT>,
                         public INullReader,
                         public PatternMatchReaderAdapter<Reader, PredT> {
     public:
        explicit Reader(std::shared_ptr<const State> state)
            : state_(std::move(state)) {
        }

        ReaderCaps
        Caps() const override {
            return ReaderCapsFor();
        }

        Domain
        CoordDomain() const override {
            return Domain::Row;
        }

        int64_t
        Count() const override {
            return state_->row_count;
        }

        DataType
        ValueType() const override {
            return state_->value_type;
        }

        TargetBitmap
        In(size_t n, const PredT* values) const override {
            return MatchKeys(n, values, false);
        }

        TargetBitmap
        NotIn(size_t n, const PredT* values) const override {
            return MatchKeys(n, values, true);
        }

        TargetBitmap
        Range(const PredT& value, CompareOp op) const override {
            if (op == CompareOp::Equal) {
                return In(1, &value);
            }
            if (op == CompareOp::NotEqual) {
                return NotIn(1, &value);
            }
            if (IsNan(value)) {
                return Empty();
            }
            return MatchSpans([&](auto& emit) {
                if (state_->bitmap_phase) {
                    for (const auto& shard : state_->bitmap_shards) {
                        auto [lo, hi] = KeySpan(*shard, value, op);
                        emit.bitmap(shard.get(), lo, hi);
                    }
                } else {
                    for (const auto& run : state_->sort_runs) {
                        auto [lo, hi] = ValueSpan(*run, value, op);
                        emit.sort(run.get(), lo, hi);
                    }
                }
                if constexpr (std::is_same_v<StorageT, std::string>) {
                    if (state_->string_tail != nullptr) {
                        auto [lo, hi] = TailSpan(*state_->string_tail, value, op);
                        emit.tail(lo, hi, RowLimit());
                    }
                }
            });
        }

        TargetBitmap
        Range(const PredT& lo,
              bool lo_inc,
              const PredT& hi,
              bool hi_inc) const override {
            if (IsNan(lo) || IsNan(hi) || KeyLessPred(hi, lo)) {
                return Empty();
            }
            if (!KeyLessPred(lo, hi) && !(lo_inc && hi_inc)) {
                return Empty();
            }
            return MatchSpans([&](auto& emit) {
                if (state_->bitmap_phase) {
                    for (const auto& shard : state_->bitmap_shards) {
                        auto [begin, end] =
                            KeyBetween(*shard, lo, lo_inc, hi, hi_inc);
                        emit.bitmap(shard.get(), begin, end);
                    }
                } else {
                    for (const auto& run : state_->sort_runs) {
                        auto [begin, end] =
                            ValueBetween(*run, lo, lo_inc, hi, hi_inc);
                        emit.sort(run.get(), begin, end);
                    }
                }
                if constexpr (std::is_same_v<StorageT, std::string>) {
                    if (state_->string_tail != nullptr) {
                        auto [begin, end] = TailBetween(
                            *state_->string_tail, lo, lo_inc, hi, hi_inc);
                        emit.tail(begin, end, RowLimit());
                    }
                }
            });
        }

        TargetBitmap
        IsNull() const override {
            auto result = IsNotNull();
            result.flip();
            return result;
        }

        TargetBitmap
        IsNotNull() const override {
            return state_->validity.ToBitmap();
        }

        template <typename Derived, typename U, bool DelegateShouldUseForOp>
        friend class PatternMatchReaderAdapter;

        TargetBitmap
        PatternMatchImpl(std::string_view pattern, PatternOp op) const {
            if constexpr (!std::is_same_v<StorageT, std::string>) {
                ThrowInfo(OpTypeInvalid,
                          "pattern match is only supported on growing strings");
            } else {
                if (op == PatternOp::PrefixMatch) {
                    return MatchPrefix(pattern);
                }
                return MatchPattern(pattern, op);
            }
        }

     private:
        struct Emit {
            struct BitmapSpan {
                const BitmapShard* shard;
                size_t lo;
                size_t hi;
            };
            struct SortSpan {
                const SortRun* run;
                size_t lo;
                size_t hi;
            };
            folly::small_vector<BitmapSpan, 16> bitmap_spans;
            folly::small_vector<SortSpan, 16> sort_spans;
            uint64_t hits{0};

            void
            bitmap(const BitmapShard* shard, size_t lo, size_t hi) {
                if (shard == nullptr) {
                    return;
                }
                if (lo < hi) {
                    for (size_t i = lo; i < hi; ++i) {
                        hits += shard->postings[i].cardinality();
                    }
                }
                bitmap_spans.push_back(BitmapSpan{shard, lo, hi});
            }

            void
            sort(const SortRun* run, size_t lo, size_t hi) {
                if (run == nullptr) {
                    return;
                }
                lo = run->PostingOffset(lo);
                hi = run->PostingOffset(hi);
                hits += static_cast<uint64_t>(hi - lo);
                sort_spans.push_back(SortSpan{run, lo, hi});
            }

            using TailIter = absl::btree_map<
                std::string,
                growing_detail::StringTailPosting,
                growing_detail::StringTailLess>::const_iterator;
            bool has_tail{false};
            TailIter tail_lo;
            TailIter tail_hi;

            void
            tail(TailIter lo, TailIter hi, uint32_t limit) {
                has_tail = true;
                tail_lo = lo;
                tail_hi = hi;
                for (auto it = lo; it != hi; ++it) {
                    hits += TailCountPrefix(it->second, limit);
                }
            }
        };

        static size_t
        TailCountPrefix(const growing_detail::StringTailPosting& posting,
                        uint32_t limit) {
            if (posting.empty()) {
                return 0;
            }
            if (posting.back() < limit) {
                return posting.size();
            }
            return static_cast<size_t>(
                std::lower_bound(posting.begin(), posting.end(), limit) -
                posting.begin());
        }

        static void
        ApplyTailPosting(TargetBitmap& result,
                         const growing_detail::StringTailPosting& posting,
                         uint32_t limit,
                         bool set_bit) {
            for (const auto row : posting) {
                if (row >= limit) {
                    break;
                }
                result[row] = set_bit;
            }
        }

        uint32_t
        RowLimit() const {
            return static_cast<uint32_t>(state_->row_count);
        }

        static bool
        PreferReverse(uint64_t hits, int64_t non_null) {
            if (non_null <= 0 || hits == 0) {
                return false;
            }
            const auto rows = static_cast<uint64_t>(non_null);
            if (hits > rows) {
                return true;
            }
            return hits > rows - hits;
        }

        TargetBitmap
        Empty() const {
            return TargetBitmap(static_cast<size_t>(state_->row_count), false);
        }

        TargetBitmap
        ValidityBitmap() const {
            return state_->validity.ToBitmap();
        }

        void
        ClearNan(TargetBitmap& result) const {
            growing_detail::AndNotRoaringInto(result, state_->nan_rows);
        }

        void
        ApplySortRow(TargetBitmap& result,
                     const SortRun& run,
                     size_t index,
                     bool set_hits) const {
            const auto row = run.row_ids[index];
            AssertInfo(static_cast<int64_t>(row) < state_->row_count,
                       "growing sort row id {} is outside [0, {})",
                       row,
                       state_->row_count);
            result[row] = set_hits;
        }

        void
        SetSortRow(TargetBitmap& result,
                   const SortRun& run,
                   size_t index) const {
            ApplySortRow(result, run, index, true);
        }

        template <typename Collect>
        TargetBitmap
        MatchSpans(Collect collect) const {
            std::shared_lock<std::shared_mutex> tail_lock;
            if (state_->string_tail != nullptr) {
                tail_lock =
                    std::shared_lock<std::shared_mutex>(state_->string_tail->mutex);
            }
            Emit emit;
            collect(emit);
            const bool reverse = PreferReverse(emit.hits, state_->non_null);
            const uint32_t limit = RowLimit();
            if (!reverse) {
                auto result = Empty();
                for (const auto& span : emit.bitmap_spans) {
                    for (size_t i = span.lo; i < span.hi; ++i) {
                        growing_detail::OrRoaringInto(result,
                                                      span.shard->postings[i]);
                    }
                }
                for (const auto& span : emit.sort_spans) {
                    for (size_t i = span.lo; i < span.hi; ++i) {
                        SetSortRow(result, *span.run, i);
                    }
                }
                if (emit.has_tail) {
                    for (auto it = emit.tail_lo; it != emit.tail_hi; ++it) {
                        ApplyTailPosting(result, it->second, limit, true);
                    }
                }
                return result;
            }

            auto result = ValidityBitmap();
            ClearNan(result);
            for (const auto& span : emit.bitmap_spans) {
                for (size_t i = 0; i < span.lo; ++i) {
                    growing_detail::AndNotRoaringInto(result,
                                                      span.shard->postings[i]);
                }
                for (size_t i = span.hi; i < span.shard->postings.size(); ++i) {
                    growing_detail::AndNotRoaringInto(result,
                                                      span.shard->postings[i]);
                }
            }
            for (const auto& span : emit.sort_spans) {
                for (size_t i = 0; i < span.lo; ++i) {
                    result[span.run->row_ids[i]] = false;
                }
                for (size_t i = span.hi; i < span.run->row_ids.size(); ++i) {
                    result[span.run->row_ids[i]] = false;
                }
            }
            if (emit.has_tail && state_->string_tail != nullptr) {
                const auto& tree = state_->string_tail->tree;
                for (auto it = tree.begin(); it != emit.tail_lo; ++it) {
                    ApplyTailPosting(result, it->second, limit, false);
                }
                for (auto it = emit.tail_hi; it != tree.end(); ++it) {
                    ApplyTailPosting(result, it->second, limit, false);
                }
            }
            return result;
        }

        using QueryT = std::conditional_t<
            std::is_same_v<StorageT, std::string>,
            std::string_view,
            std::conditional_t<std::is_same_v<StorageT, bool>, uint8_t, KeyT>>;

        static QueryT
        QueryOf(const PredT& value) {
            if constexpr (std::is_same_v<StorageT, std::string>) {
                return value;
            } else if constexpr (std::is_same_v<StorageT, bool>) {
                return static_cast<uint8_t>(value ? 1 : 0);
            } else {
                return value;
            }
        }

        TargetBitmap
        MatchKeys(size_t n, const PredT* values, bool complement) const {
            std::vector<QueryT> keys;
            keys.reserve(n);
            for (size_t i = 0; i < n; ++i) {
                if (IsNan(values[i])) {
                    continue;
                }
                keys.push_back(QueryOf(values[i]));
            }
            std::sort(keys.begin(), keys.end());
            keys.erase(std::unique(keys.begin(), keys.end()), keys.end());

            if (state_->bitmap_phase && keys.size() > 1) {
                return MatchBitmapKeys(keys, complement);
            }

            if (complement) {
                auto result = ValidityBitmap();
                // One key is a single binary search. Several keys share the
                // ordered merge used by In and clear those rows in one pass.
                if (keys.size() > 1) {
                    for (const auto& run : state_->sort_runs) {
                        MatchRunKeys(result, *run, keys, false);
                    }
                    if constexpr (std::is_same_v<StorageT, std::string>) {
                        if (state_->string_tail != nullptr) {
                            MatchTailKeys(
                                result, *state_->string_tail, keys, false);
                        }
                    }
                    return result;
                }
                for (const auto& key : keys) {
                    ClearKey(result, key);
                }
                return result;
            }
            // Reverse-clear is one contiguous span per shard. A single key
            // still has one span, so it may reverse. Several keys are merged
            // into one bitmap instead.
            if (keys.size() == 1) {
                return MatchSpans([&](auto& emit) {
                    const auto& key = keys.front();
                    if (state_->bitmap_phase) {
                        for (const auto& shard : state_->bitmap_shards) {
                            auto [lo, hi] =
                                KeySpan(*shard, key, CompareOp::Equal);
                            emit.bitmap(shard.get(), lo, hi);
                        }
                    } else {
                        for (const auto& run : state_->sort_runs) {
                            auto [lo, hi] =
                                ValueSpan(*run, key, CompareOp::Equal);
                            emit.sort(run.get(), lo, hi);
                        }
                    }
                    if constexpr (std::is_same_v<StorageT, std::string>) {
                        if (state_->string_tail != nullptr) {
                            auto [lo, hi] = TailSpan(
                                *state_->string_tail, key, CompareOp::Equal);
                            emit.tail(lo, hi, RowLimit());
                        }
                    }
                });
            }
            auto result = Empty();
            if (keys.empty()) {
                return result;
            }
            for (const auto& run : state_->sort_runs) {
                MatchRunKeys(result, *run, keys, true);
            }
            if constexpr (std::is_same_v<StorageT, std::string>) {
                if (state_->string_tail != nullptr) {
                    MatchTailKeys(result, *state_->string_tail, keys, true);
                }
            }
            return result;
        }

        template <typename Query>
        TargetBitmap
        MatchBitmapKeys(const std::vector<Query>& keys, bool complement) const {
            std::vector<std::vector<size_t>> matched;
            matched.reserve(state_->bitmap_shards.size());
            uint64_t hits = 0;
            for (const auto& shard : state_->bitmap_shards) {
                auto& indices = matched.emplace_back();
                indices.reserve(std::min(keys.size(), shard->keys.size()));
                size_t query = 0;
                size_t key = 0;
                while (query < keys.size() && key < shard->keys.size()) {
                    if (keys[query] < shard->keys[key]) {
                        ++query;
                    } else if (shard->keys[key] < keys[query]) {
                        ++key;
                    } else {
                        indices.push_back(key);
                        hits += shard->postings[key].cardinality();
                        ++query;
                        ++key;
                    }
                }
            }
            std::shared_lock<std::shared_mutex> tail_lock;
            std::vector<const growing_detail::StringTailPosting*> tail_matched;
            const uint32_t limit = RowLimit();
            if constexpr (std::is_same_v<StorageT, std::string>) {
                if (state_->string_tail != nullptr) {
                    tail_lock = std::shared_lock<std::shared_mutex>(
                        state_->string_tail->mutex);
                    tail_matched.reserve(keys.size());
                    for (const auto& q : keys) {
                        const auto it = state_->string_tail->tree.find(q);
                        if (it != state_->string_tail->tree.end()) {
                            tail_matched.push_back(&it->second);
                            hits += TailCountPrefix(it->second, limit);
                        }
                    }
                }
            }
            const bool reverse = PreferReverse(hits, state_->non_null);
            auto result = complement != reverse ? ValidityBitmap() : Empty();
            if (reverse) {
                if (complement) {
                    // NaN never equals an IN key, including a NaN query.
                    growing_detail::OrRoaringInto(result, state_->nan_rows);
                } else {
                    ClearNan(result);
                }
            }
            const bool set_hits = complement == reverse;
            for (size_t i = 0; i < matched.size(); ++i) {
                const auto& shard = *state_->bitmap_shards[i];
                const auto apply = [&](size_t key) {
                    if (set_hits) {
                        growing_detail::OrRoaringInto(result,
                                                      shard.postings[key]);
                    } else {
                        growing_detail::AndNotRoaringInto(result,
                                                          shard.postings[key]);
                    }
                };
                if (!reverse) {
                    for (const auto key : matched[i]) {
                        apply(key);
                    }
                } else {
                    size_t next = 0;
                    for (const auto key : matched[i]) {
                        for (; next < key; ++next) {
                            apply(next);
                        }
                        next = key + 1;
                    }
                    for (; next < shard.keys.size(); ++next) {
                        apply(next);
                    }
                }
            }
            if constexpr (std::is_same_v<StorageT, std::string>) {
                if (state_->string_tail != nullptr) {
                    if (!reverse) {
                        for (const auto* posting : tail_matched) {
                            ApplyTailPosting(result, *posting, limit, set_hits);
                        }
                    } else {
                        size_t q_idx = 0;
                        for (const auto& [k, posting] :
                             state_->string_tail->tree) {
                            while (q_idx < keys.size() && keys[q_idx] < k) {
                                ++q_idx;
                            }
                            if (q_idx < keys.size() && keys[q_idx] == k) {
                                ++q_idx;
                                continue;
                            }
                            ApplyTailPosting(result, posting, limit, set_hits);
                        }
                    }
                }
            }
            return result;
        }

        template <typename Query>
        void
        MatchTailKeys(TargetBitmap& result,
                      const growing_detail::StringTailBTree& tail,
                      const std::vector<Query>& keys,
                      bool set_hits) const {
            std::shared_lock lock(tail.mutex);
            const uint32_t limit = RowLimit();
            for (const auto& key : keys) {
                const auto it = tail.tree.find(key);
                if (it != tail.tree.end()) {
                    ApplyTailPosting(result, it->second, limit, set_hits);
                }
            }
        }

        template <typename Query>
        void
        MatchRunKeys(TargetBitmap& result,
                     const SortRun& run,
                     const std::vector<Query>& keys,
                     bool set_hits) const {
            if (!run.has_values || keys.empty()) {
                return;
            }
            detail::VisitOrderedMatches(
                run.KeyCount(),
                keys,
                [&](size_t index) -> decltype(auto) {
                    return run.Value(index);
                },
                [&](size_t index, const Query&) {
                    for (size_t row = run.PostingOffset(index);
                         row < run.PostingOffset(index + 1);
                         ++row) {
                        ApplySortRow(result, run, row, set_hits);
                    }
                });
        }

        template <typename Query>
        void
        ClearKey(TargetBitmap& result, const Query& key) const {
            if (state_->bitmap_phase) {
                for (const auto& shard : state_->bitmap_shards) {
                    auto [lo, hi] = KeySpan(*shard, key, CompareOp::Equal);
                    for (size_t i = lo; i < hi; ++i) {
                        growing_detail::AndNotRoaringInto(result,
                                                          shard->postings[i]);
                    }
                }
            } else {
                for (const auto& run : state_->sort_runs) {
                    auto [lo, hi] = ValueSpan(*run, key, CompareOp::Equal);
                    for (size_t i = run->PostingOffset(lo);
                         i < run->PostingOffset(hi);
                         ++i) {
                        result[run->row_ids[i]] = false;
                    }
                }
            }
            if constexpr (std::is_same_v<StorageT, std::string>) {
                if (state_->string_tail != nullptr) {
                    std::shared_lock lock(state_->string_tail->mutex);
                    const auto it = state_->string_tail->tree.find(key);
                    if (it != state_->string_tail->tree.end()) {
                        ApplyTailPosting(
                            result, it->second, RowLimit(), false);
                    }
                }
            }
        }

        TargetBitmap
        MatchPrefix(std::string_view prefix) const {
            return MatchSpans([&](auto& emit) {
                if (state_->bitmap_phase) {
                    for (const auto& shard : state_->bitmap_shards) {
                        auto [lo, hi] = PrefixSpan(shard->keys, prefix);
                        emit.bitmap(shard.get(), lo, hi);
                    }
                } else {
                    for (const auto& run : state_->sort_runs) {
                        auto [lo, hi] = PrefixSpan(*run, prefix);
                        emit.sort(run.get(), lo, hi);
                    }
                }
                if constexpr (std::is_same_v<StorageT, std::string>) {
                    if (state_->string_tail != nullptr) {
                        auto [lo, hi] =
                            TailPrefixSpan(*state_->string_tail, prefix);
                        emit.tail(lo, hi, RowLimit());
                    }
                }
            });
        }

        TargetBitmap
        MatchPattern(std::string_view pattern, PatternOp op) const {
            const std::string owned(pattern);
            std::optional<LikePatternMatcher> like;
            std::optional<PartialRegexMatcher> regex;
            std::string fixed_prefix;
            std::string literal;
            if (op == PatternOp::Match) {
                like.emplace(owned);
                fixed_prefix = extract_fixed_prefix_from_pattern(owned);
                for (const auto& part : split_by_wildcard(owned)) {
                    if (part.size() > literal.size()) {
                        literal = part;
                    }
                }
            } else if (op == PatternOp::RegexMatch) {
                regex.emplace(owned);
                literal = regex->RequiredLiteral();
            } else if (op == PatternOp::InnerMatch) {
                literal = owned;
            }
            if (!fixed_prefix.empty() &&
                fixed_prefix.find(literal) != std::string::npos) {
                // PrefixSpan already proves this requirement for candidates.
                literal.clear();
            }
            std::unique_ptr<VolnitskySearcher> searcher;
            if (literal.size() >= VolnitskySearcher::kMinNeedleLen) {
                searcher = std::make_unique<VolnitskySearcher>(literal);
            }
            const auto matches = [&](std::string_view text) {
                if (!literal.empty()) {
                    // Short dictionary values and short literals favor libc
                    // search over the bigram table and its scalar fallback.
                    const bool contains =
                        !searcher || text.size() < 16
                            ? text.find(literal) != std::string_view::npos
                            : searcher->contains(text);
                    if (!contains) {
                        return false;
                    }
                }
                switch (op) {
                    case PatternOp::Match:
                        return (*like)(text);
                    case PatternOp::PostfixMatch:
                        return text.size() >= owned.size() &&
                               text.substr(text.size() - owned.size()) == owned;
                    case PatternOp::InnerMatch:
                        return true;
                    case PatternOp::RegexMatch:
                        return (*regex)(text);
                    case PatternOp::PrefixMatch:
                        return false;
                }
                return false;
            };

            std::shared_lock<std::shared_mutex> tail_lock;
            if (state_->string_tail != nullptr) {
                tail_lock = std::shared_lock<std::shared_mutex>(
                    state_->string_tail->mutex);
            }
            const uint32_t limit = RowLimit();

            if (!state_->bitmap_phase &&
                std::all_of(state_->sort_runs.begin(),
                            state_->sort_runs.end(),
                            [](const auto& run) {
                                return run->KeyCount() == run->row_ids.size();
                            })) {
                // With one row per key, caching matches for a second pass
                // costs as much as emitting them. Scan each unique key once.
                auto result = Empty();
                for (const auto& run : state_->sort_runs) {
                    const auto [lo, hi] = PrefixSpan(*run, fixed_prefix);
                    for (size_t i = lo; i < hi; ++i) {
                        if (matches(run->Value(i))) {
                            ApplySortRow(result, *run, i, true);
                        }
                    }
                }
                if (state_->string_tail != nullptr) {
                    auto [lo, hi] =
                        TailPrefixSpan(*state_->string_tail, fixed_prefix);
                    for (auto it = lo; it != hi; ++it) {
                        if (matches(it->first)) {
                            ApplyTailPosting(result, it->second, limit, true);
                        }
                    }
                }
                return result;
            }

            struct Group {
                const BitmapShard* shard{nullptr};
                const SortRun* run{nullptr};
                std::vector<uint32_t> matched;
                size_t count{0};
            };
            std::vector<Group> groups;
            groups.reserve(state_->bitmap_phase ? state_->bitmap_shards.size()
                                                : state_->sort_runs.size());
            uint64_t hits = 0;
            if (state_->bitmap_phase) {
                for (const auto& shard : state_->bitmap_shards) {
                    auto& group = groups.emplace_back();
                    group.shard = shard.get();
                    group.count = shard->keys.size();
                    const auto [lo, hi] = PrefixSpan(shard->keys, fixed_prefix);
                    for (size_t i = lo; i < hi; ++i) {
                        if (matches(shard->keys[i])) {
                            group.matched.push_back(static_cast<uint32_t>(i));
                            hits += shard->postings[i].cardinality();
                        }
                    }
                }
            } else {
                for (const auto& run : state_->sort_runs) {
                    auto& group = groups.emplace_back();
                    group.run = run.get();
                    group.count = run->KeyCount();
                    const auto [lo, hi] = PrefixSpan(*run, fixed_prefix);
                    for (size_t i = lo; i < hi; ++i) {
                        if (matches(run->Value(i))) {
                            group.matched.push_back(static_cast<uint32_t>(i));
                            hits += run->PostingOffset(i + 1) -
                                    run->PostingOffset(i);
                        }
                    }
                }
            }
            using TailIter = typename Emit::TailIter;
            std::vector<TailIter> tail_matched;
            if (state_->string_tail != nullptr) {
                auto [lo, hi] =
                    TailPrefixSpan(*state_->string_tail, fixed_prefix);
                for (auto it = lo; it != hi; ++it) {
                    if (matches(it->first)) {
                        tail_matched.push_back(it);
                        hits += TailCountPrefix(it->second, limit);
                    }
                }
            }
            const bool reverse = PreferReverse(hits, state_->non_null);
            auto result = reverse ? ValidityBitmap() : Empty();
            if (reverse) {
                ClearNan(result);
            }
            for (const auto& group : groups) {
                const auto apply = [&](size_t key) {
                    if (group.shard) {
                        if (reverse) {
                            growing_detail::AndNotRoaringInto(
                                result, group.shard->postings[key]);
                        } else {
                            growing_detail::OrRoaringInto(
                                result, group.shard->postings[key]);
                        }
                    } else {
                        for (size_t i = group.run->PostingOffset(key);
                             i < group.run->PostingOffset(key + 1);
                             ++i) {
                            ApplySortRow(result, *group.run, i, !reverse);
                        }
                    }
                };
                if (!reverse) {
                    for (const auto key : group.matched) {
                        apply(key);
                    }
                } else {
                    size_t next = 0;
                    for (const auto key : group.matched) {
                        for (; next < key; ++next) {
                            apply(next);
                        }
                        next = static_cast<size_t>(key) + 1;
                    }
                    for (; next < group.count; ++next) {
                        apply(next);
                    }
                }
            }
            if (state_->string_tail != nullptr) {
                if (!reverse) {
                    for (const auto& it : tail_matched) {
                        ApplyTailPosting(result, it->second, limit, true);
                    }
                } else {
                    size_t m = 0;
                    const auto& tree = state_->string_tail->tree;
                    for (auto it = tree.begin(); it != tree.end(); ++it) {
                        while (m < tail_matched.size() &&
                               tail_matched[m]->first < it->first) {
                            ++m;
                        }
                        if (m < tail_matched.size() &&
                            tail_matched[m]->first == it->first) {
                            ++m;
                            continue;
                        }
                        ApplyTailPosting(result, it->second, limit, false);
                    }
                }
            }
            return result;
        }

        static std::pair<typename Emit::TailIter, typename Emit::TailIter>
        TailPrefixSpan(const growing_detail::StringTailBTree& tail,
                       std::string_view prefix) {
            if (prefix.empty()) {
                return {tail.tree.begin(), tail.tree.end()};
            }
            const auto lo = tail.tree.lower_bound(prefix);
            std::string next(prefix);
            for (size_t i = next.size(); i > 0; --i) {
                const auto byte = static_cast<unsigned char>(next[i - 1]);
                if (byte != std::numeric_limits<unsigned char>::max()) {
                    next[i - 1] = static_cast<char>(byte + 1);
                    next.resize(i);
                    return {lo, tail.tree.lower_bound(std::string_view(next))};
                }
            }
            return {lo, tail.tree.end()};
        }

        static std::pair<typename Emit::TailIter, typename Emit::TailIter>
        TailSpan(const growing_detail::StringTailBTree& tail,
                 std::string_view key,
                 CompareOp op) {
            switch (op) {
                case CompareOp::Equal:
                    return tail.tree.equal_range(key);
                case CompareOp::GreaterThan:
                    return {tail.tree.upper_bound(key), tail.tree.end()};
                case CompareOp::GreaterEqual:
                    return {tail.tree.lower_bound(key), tail.tree.end()};
                case CompareOp::LessThan:
                    return {tail.tree.begin(), tail.tree.lower_bound(key)};
                case CompareOp::LessEqual:
                    return {tail.tree.begin(), tail.tree.upper_bound(key)};
                case CompareOp::NotEqual:
                    return {tail.tree.end(), tail.tree.end()};
            }
            return {tail.tree.end(), tail.tree.end()};
        }

        static std::pair<typename Emit::TailIter, typename Emit::TailIter>
        TailBetween(const growing_detail::StringTailBTree& tail,
                    std::string_view lo,
                    bool lo_inc,
                    std::string_view hi,
                    bool hi_inc) {
            const auto begin =
                lo_inc ? tail.tree.lower_bound(lo) : tail.tree.upper_bound(lo);
            if (begin == tail.tree.end()) {
                return {tail.tree.end(), tail.tree.end()};
            }
            const bool past_hi =
                hi_inc ? Less(hi, begin->first) : !Less(begin->first, hi);
            if (past_hi) {
                return {tail.tree.end(), tail.tree.end()};
            }
            const auto end =
                hi_inc ? tail.tree.upper_bound(hi) : tail.tree.lower_bound(hi);
            return {begin, end};
        }

        template <typename Get, typename Query>
        static size_t
        Bound(size_t count, Get get, const Query& key, bool upper) {
            size_t lo = 0;
            size_t hi = count;
            while (lo < hi) {
                const auto mid = lo + (hi - lo) / 2;
                const bool before =
                    upper ? !Less(key, get(mid)) : Less(get(mid), key);
                if (before) {
                    lo = mid + 1;
                } else {
                    hi = mid;
                }
            }
            return lo;
        }

        template <typename Get>
        static std::pair<size_t, size_t>
        PrefixSpan(size_t count, Get get, std::string_view prefix) {
            if (prefix.empty()) {
                return {0, count};
            }
            const auto lo = Bound(count, get, prefix, false);
            std::string next(prefix);
            for (size_t i = next.size(); i > 0; --i) {
                const auto byte = static_cast<unsigned char>(next[i - 1]);
                if (byte != std::numeric_limits<unsigned char>::max()) {
                    next[i - 1] = static_cast<char>(byte + 1);
                    next.resize(i);
                    return {lo,
                            Bound(count, get, std::string_view(next), false)};
                }
            }
            return {lo, count};
        }

        static std::pair<size_t, size_t>
        PrefixSpan(const std::vector<KeyT>& keys, std::string_view prefix) {
            return PrefixSpan(
                keys.size(),
                [&](size_t i) -> const KeyT& { return keys[i]; },
                prefix);
        }

        static std::pair<size_t, size_t>
        PrefixSpan(const SortRun& run, std::string_view prefix) {
            return PrefixSpan(
                run.KeyCount(),
                [&](size_t i) -> decltype(auto) { return run.Value(i); },
                prefix);
        }

        template <typename Query>
        static std::pair<size_t, size_t>
        KeySpan(const BitmapShard& shard, const Query& key, CompareOp op) {
            return SpanOf(
                shard.keys.size(),
                [&](size_t i) -> const KeyT& { return shard.keys[i]; },
                key,
                op);
        }

        template <typename Query>
        static std::pair<size_t, size_t>
        ValueSpan(const SortRun& run, const Query& key, CompareOp op) {
            return SpanOf(
                run.KeyCount(),
                [&](size_t i) -> decltype(auto) { return run.Value(i); },
                key,
                op);
        }

        template <typename Query>
        static std::pair<size_t, size_t>
        KeyBetween(const BitmapShard& shard,
                   const Query& lo,
                   bool lo_inc,
                   const Query& hi,
                   bool hi_inc) {
            return Between(
                shard.keys.size(),
                [&](size_t i) -> const KeyT& { return shard.keys[i]; },
                lo,
                lo_inc,
                hi,
                hi_inc);
        }

        template <typename Query>
        static std::pair<size_t, size_t>
        ValueBetween(const SortRun& run,
                     const Query& lo,
                     bool lo_inc,
                     const Query& hi,
                     bool hi_inc) {
            return Between(
                run.KeyCount(),
                [&](size_t i) -> decltype(auto) { return run.Value(i); },
                lo,
                lo_inc,
                hi,
                hi_inc);
        }

        template <typename Get, typename Query>
        static std::pair<size_t, size_t>
        SpanOf(size_t count, Get get, const Query& key, CompareOp op) {
            if (count == 0) {
                return {0, 0};
            }
            const auto& first = get(0);
            const auto& last = get(count - 1);
            switch (op) {
                case CompareOp::Equal:
                    if (Less(key, first) || Less(last, key)) {
                        return {0, 0};
                    }
                    return {Bound(count, get, key, false),
                            Bound(count, get, key, true)};
                case CompareOp::GreaterThan:
                    if (!Less(key, last)) {
                        return {count, count};
                    }
                    if (Less(key, first)) {
                        return {0, count};
                    }
                    return {Bound(count, get, key, true), count};
                case CompareOp::GreaterEqual:
                    if (Less(last, key)) {
                        return {count, count};
                    }
                    if (!Less(first, key)) {
                        return {0, count};
                    }
                    return {Bound(count, get, key, false), count};
                case CompareOp::LessThan:
                    if (!Less(first, key)) {
                        return {0, 0};
                    }
                    if (Less(last, key)) {
                        return {0, count};
                    }
                    return {0, Bound(count, get, key, false)};
                case CompareOp::LessEqual:
                    if (Less(key, first)) {
                        return {0, 0};
                    }
                    if (!Less(key, last)) {
                        return {0, count};
                    }
                    return {0, Bound(count, get, key, true)};
                case CompareOp::NotEqual:
                    return {0, 0};
            }
            return {0, 0};
        }

        template <typename Get, typename Query>
        static std::pair<size_t, size_t>
        Between(size_t count,
                Get get,
                const Query& lo,
                bool lo_inc,
                const Query& hi,
                bool hi_inc) {
            if (count == 0) {
                return {0, 0};
            }
            const auto& first = get(0);
            const auto& last = get(count - 1);
            const bool lo_empty =
                lo_inc ? Less(last, lo) : !Less(lo, last);
            const bool hi_empty =
                hi_inc ? Less(hi, first) : !Less(first, hi);
            if (lo_empty || hi_empty) {
                return {0, 0};
            }
            const bool all_ge_lo =
                lo_inc ? !Less(first, lo) : Less(lo, first);
            const bool all_le_hi =
                hi_inc ? !Less(hi, last) : Less(last, hi);
            const auto begin =
                all_ge_lo ? size_t{0} : Bound(count, get, lo, !lo_inc);
            const auto end =
                all_le_hi ? count : Bound(count, get, hi, hi_inc);
            return begin < end ? std::pair<size_t, size_t>{begin, end}
                               : std::pair<size_t, size_t>{0, 0};
        }

        std::shared_ptr<const State> state_;
    };

    static int64_t
    CheckedEnd(int64_t row_begin, size_t row_count) {
        if (row_begin < 0 ||
            row_count > static_cast<size_t>(
                            std::numeric_limits<int64_t>::max() - row_begin)) {
            ThrowInfo(UnexpectedError,
                      "growing scalar row range [{}, {} rows) overflows",
                      row_begin,
                      row_count);
        }
        return row_begin + static_cast<int64_t>(row_count);
    }

    static bool
    IsNan(const PredT& value) {
        if constexpr (std::is_floating_point_v<PredT>) {
            return std::isnan(value);
        } else {
            return false;
        }
    }

    static uint32_t
    CheckedRow(int64_t row) {
        if (row < 0 ||
            static_cast<uint64_t>(row) > std::numeric_limits<uint32_t>::max()) {
            ThrowInfo(UnexpectedError,
                      "growing scalar row id {} does not fit uint32",
                      row);
        }
        return static_cast<uint32_t>(row);
    }

    static KeyT
    ToKey(const PredT& value) {
        if constexpr (std::is_same_v<StorageT, bool>) {
            return static_cast<uint8_t>(value ? 1 : 0);
        } else if constexpr (std::is_same_v<StorageT, std::string>) {
            return std::string(value);
        } else {
            return value;
        }
    }

    static bool
    KeyLess(const KeyT& left, const KeyT& right) {
        return Less(left, right);
    }

    static bool
    KeyLessPred(const PredT& left, const PredT& right) {
        if constexpr (std::is_same_v<StorageT, bool>) {
            return static_cast<uint8_t>(left) < static_cast<uint8_t>(right);
        } else {
            return left < right;
        }
    }

    static bool
    KeyEqual(const KeyT& left, const KeyT& right) {
        return !KeyLess(left, right) && !KeyLess(right, left);
    }

    static void
    AddRoaring(roaring::Roaring& posting, int64_t row) {
        if (row < 0 ||
            static_cast<uint64_t>(row) > std::numeric_limits<uint32_t>::max()) {
            ThrowInfo(UnexpectedError,
                      "growing bitmap row id {} does not fit uint32",
                      row);
        }
        posting.add(static_cast<uint32_t>(row));
    }

    static int64_t
    HeapOf(const KeyT& key) {
        if constexpr (std::is_same_v<KeyT, std::string>) {
            static const size_t sso = std::string().capacity();
            if (key.capacity() > sso) {
                return static_cast<int64_t>(key.capacity() + 1);
            }
        }
        return 0;
    }

    static int64_t
    KeyBytes(const KeyT& key) {
        if constexpr (std::is_same_v<KeyT, std::string>) {
            return static_cast<int64_t>(sizeof(std::string)) + HeapOf(key);
        } else {
            return static_cast<int64_t>(sizeof(KeyT));
        }
    }

    static void
    Seal(BitmapShard& shard) {
        int64_t bytes = static_cast<int64_t>(
            shard.keys.capacity() * sizeof(KeyT) +
            shard.postings.capacity() * sizeof(roaring::Roaring));
        if constexpr (std::is_same_v<KeyT, std::string>) {
            for (const auto& key : shard.keys) {
                bytes += HeapOf(key);
            }
        }
        for (auto& posting : shard.postings) {
            posting.runOptimize();
            bytes += static_cast<int64_t>(posting.getSizeInBytes());
        }
        shard.memory_bytes = bytes;
    }

    static void
    Seal(SortRun& run) {
        int64_t bytes =
            static_cast<int64_t>(run.row_ids.capacity() * sizeof(uint32_t));
        if constexpr (std::is_same_v<KeyT, std::string>) {
            bytes += static_cast<int64_t>(
                run.char_arena.capacity() +
                run.str_offsets.capacity() * sizeof(uint64_t) +
                run.posting_offsets.capacity() * sizeof(uint32_t));
        } else {
            bytes += static_cast<int64_t>(run.values.capacity() * sizeof(KeyT));
        }
        run.memory_bytes = bytes;
    }

    void
    SyncPendingCapacity() {
        pending_vector_bytes_ =
            static_cast<int64_t>(pending_values_.capacity() * sizeof(KeyT) +
                                 pending_rows_.capacity() * sizeof(uint32_t));
    }

    void
    ClearPending() {
        pending_values_.clear();
        pending_rows_.clear();
        pending_heap_bytes_ = 0;
        SyncPendingCapacity();
    }

    void
    RefreshNanBytes() {
        nan_bytes_ = nan_rows_.cardinality() == 0
                         ? 0
                         : static_cast<int64_t>(nan_rows_.getSizeInBytes());
    }

    void
    RefreshValidityBytes() {
        validity_bytes_ =
            static_cast<int64_t>(validity_.Freeze().BufferBytes());
    }

    void
    RefreshPublishedBytes() {
        published_bytes_ = 0;
        for (const auto& shard : bitmap_levels_) {
            if (shard) {
                published_bytes_ += shard->memory_bytes;
            }
        }
        for (const auto& run : sort_levels_) {
            if (run) {
                published_bytes_ += run->memory_bytes;
            }
        }
    }

    void
    StoreMemory() noexcept {
        memory_bytes_.store(validity_bytes_ + nan_bytes_ + distinct_bytes_ +
                                pending_vector_bytes_ + pending_heap_bytes_ +
                                published_bytes_ + l0_bytes_,
                            std::memory_order_relaxed);
    }

    void
    MaybePublishOwed(bool force_partial) {
        if constexpr (std::is_same_v<StorageT, std::string>) {
            if (phase_ == Phase::kCold) {
                publish_owed_ = false;
                return;
            }
            if (force_partial && l0_rows_ > 0) {
                FreezeStringL0ToLevels();
                PublishStringSnapshot(false);
                return;
            }
            if (publish_owed_ || accepted_end_ > published_end_) {
                PublishStringSnapshot(l0_tree_ != nullptr);
            }
            return;
        }
        if (phase_ == Phase::kCold || accepted_end_ <= published_end_) {
            publish_owed_ = false;
            return;
        }
        const bool window_full =
            accepted_end_ - published_end_ >= publish_window_rows_;
        if (publish_owed_ || force_partial || window_full) {
            PublishFromWriterState();
        }
    }

    std::vector<size_t>
    CollectNulls(int64_t row_begin, const ScalarBatch<BatchT>& batch) const {
        std::vector<size_t> nulls;
        if (batch.valid == nullptr) {
            return nulls;
        }
        nulls.reserve(batch.row_count);
        for (size_t i = 0; i < batch.row_count; ++i) {
            if (!batch.valid[i]) {
                nulls.push_back(static_cast<size_t>(row_begin) + i);
            }
        }
        return nulls;
    }

    void
    PrepareValidity(int64_t batch_end, bool has_null) {
        validity_.PrepareAppend(static_cast<size_t>(batch_end), has_null);
    }

    // Validity bits and accepted_end_ move together. Call only after
    // PrepareValidity has reserved storage. AppendNull and FinishAppend do
    // not allocate.
    void
    CommitAccepted(int64_t batch_end,
                   const std::vector<size_t>& null_offsets) noexcept {
        for (const auto offset : null_offsets) {
            validity_.AppendNull(offset);
        }
        validity_.FinishAppend(static_cast<size_t>(batch_end));
        null_count_ += static_cast<int64_t>(null_offsets.size());
        accepted_end_ = batch_end;
    }

    void
    CommitRebuilt(int64_t batch_end,
                  const std::vector<size_t>& null_offsets,
                  Built& built,
                  std::vector<std::shared_ptr<const BitmapShard>>& next_bitmap,
                  std::vector<std::shared_ptr<const SortRun>>& next_sort) {
        // Byte totals are fixed before acceptance. Nothing after
        // CommitAccepted allocates, so a throw cannot roll the prefix back.
        int64_t next_distinct = 0;
        for (const auto& key : built.distinct_keys) {
            next_distinct += KeyBytes(key);
        }
        const int64_t next_nan =
            built.nan_rows.cardinality() == 0
                ? 0
                : static_cast<int64_t>(built.nan_rows.getSizeInBytes());
        int64_t next_published = 0;
        for (const auto& shard : next_bitmap) {
            if (shard) {
                next_published += shard->memory_bytes;
            }
        }
        for (const auto& run : next_sort) {
            if (run) {
                next_published += run->memory_bytes;
            }
        }
        const int64_t next_validity =
            static_cast<int64_t>(validity_.Freeze().BufferBytes());

        CommitAccepted(batch_end, null_offsets);
        bitmap_levels_.swap(next_bitmap);
        sort_levels_.swap(next_sort);
        ClearPending();
        l0_tree_.reset();
        l0_rows_ = 0;
        l0_bytes_ = 0;
        distinct_keys_.swap(built.distinct_keys);
        nan_rows_.swap(built.nan_rows);
        distinct_count_ = built.distinct_count;
        phase_ = built.phase;
        publish_owed_ = true;
        distinct_bytes_ = next_distinct;
        nan_bytes_ = next_nan;
        validity_bytes_ = next_validity;
        published_bytes_ = next_published;
        StoreMemory();
    }

    void
    RebuildAndPublish(int64_t row_begin,
                      const ScalarBatch<BatchT>& batch,
                      int64_t batch_end) {
        auto built = BuildFromSource(0, batch_end);
        auto nulls = CollectNulls(row_begin, batch);
        std::vector<std::shared_ptr<const BitmapShard>> next_bitmap;
        std::vector<std::shared_ptr<const SortRun>> next_sort;
        if (built.phase == Phase::kBitmap && built.bitmap &&
            built.bitmap->indexed_rows > 0) {
            PlaceBase(next_bitmap, std::move(built.bitmap));
        } else if (built.phase == Phase::kSort && built.sort &&
                   built.sort->has_values) {
            PlaceBase(next_sort, std::move(built.sort));
        }
        PrepareValidity(batch_end, !nulls.empty());
        CommitRebuilt(batch_end, nulls, built, next_bitmap, next_sort);
        PublishFromWriterState();
    }

    bool
    Seen(const PredT& value) const {
        if constexpr (std::is_same_v<StorageT, std::string>) {
            return distinct_keys_.find(std::string_view(value)) !=
                   distinct_keys_.end();
        } else {
            return distinct_keys_.find(ToKey(value)) != distinct_keys_.end();
        }
    }

    // Flat pending rows. On failure, resize back and drop distinct/NaN rows
    // added by this batch. Cardinality crossing rolls the batch back and asks
    // the caller to rebuild a sort run from the raw column.
    AcceptResult
    AcceptPending(int64_t row_begin,
                  const ScalarBatch<BatchT>& batch,
                  bool track_distinct) {
        const auto old_values = pending_values_.size();
        const auto old_rows = pending_rows_.size();
        const auto old_distinct_bytes = distinct_bytes_;
        std::vector<uint32_t> added_nan;
        std::vector<KeyT> added_distinct;
        if constexpr (std::is_floating_point_v<PredT>) {
            added_nan.reserve(batch.row_count);
        }
        if (track_distinct) {
            added_distinct.reserve(batch.row_count);
        }

        auto rollback = [&]() noexcept {
            for (size_t i = old_values; i < pending_values_.size(); ++i) {
                pending_heap_bytes_ -= HeapOf(pending_values_[i]);
            }
            pending_values_.resize(old_values);
            pending_rows_.resize(old_rows);
            SyncPendingCapacity();
            for (const auto row : added_nan) {
                nan_rows_.remove(row);
            }
            for (const auto& key : added_distinct) {
                distinct_keys_.erase(key);
            }
            distinct_bytes_ = old_distinct_bytes;
            RefreshNanBytes();
            StoreMemory();
        };

        try {
            pending_values_.reserve(old_values + batch.row_count);
            pending_rows_.reserve(old_rows + batch.row_count);
            for (size_t i = 0; i < batch.row_count; ++i) {
                if (batch.valid != nullptr && !batch.valid[i]) {
                    continue;
                }
                const auto row =
                    CheckedRow(row_begin + static_cast<int64_t>(i));
                if (IsNan(batch.values[i])) {
                    AddRoaring(nan_rows_, static_cast<int64_t>(row));
                    added_nan.push_back(row);
                    continue;
                }
                if (track_distinct && !Seen(batch.values[i])) {
                    if (static_cast<int64_t>(distinct_keys_.size() + 1) >=
                        cardinality_limit_) {
                        rollback();
                        return AcceptResult::kNeedRebuild;
                    }
                    auto key = ToKey(batch.values[i]);
                    const auto bytes = KeyBytes(key);
                    added_distinct.push_back(key);
                    distinct_keys_.insert(added_distinct.back());
                    distinct_bytes_ += bytes;
                    pending_values_.push_back(std::move(key));
                } else {
                    pending_values_.push_back(ToKey(batch.values[i]));
                }
                pending_heap_bytes_ += HeapOf(pending_values_.back());
                pending_rows_.push_back(row);
            }
            SyncPendingCapacity();
            const auto batch_end = CheckedEnd(row_begin, batch.row_count);
            auto nulls = CollectNulls(row_begin, batch);
            PrepareValidity(batch_end, !nulls.empty());
            const int64_t next_nan =
                nan_rows_.cardinality() == 0
                    ? 0
                    : static_cast<int64_t>(nan_rows_.getSizeInBytes());
            const int64_t next_validity =
                static_cast<int64_t>(validity_.Freeze().BufferBytes());
            CommitAccepted(batch_end, nulls);
            if (track_distinct) {
                distinct_count_ = static_cast<int64_t>(distinct_keys_.size());
            }
            nan_bytes_ = next_nan;
            validity_bytes_ = next_validity;
            StoreMemory();
            return AcceptResult::kAccepted;
        } catch (...) {
            rollback();
            throw;
        }
    }

    Built
    BuildFromSource(int64_t begin, int64_t end) {
        std::vector<std::pair<KeyT, uint32_t>> rows;
        rows.reserve(static_cast<size_t>(std::max<int64_t>(end - begin, 0)));
        roaring::Roaring nan_rows;
        int64_t next = begin;
        source_(begin, end, [&](int64_t row, bool valid, const BatchT& value) {
            AssertInfo(row == next,
                       "growing scalar source visited row {} before {}",
                       row,
                       next);
            ++next;
            if (!valid || IsNan(value)) {
                if (valid && IsNan(value)) {
                    AddRoaring(nan_rows, row);
                }
                return;
            }
            rows.emplace_back(ToKey(value), CheckedRow(row));
        });
        AssertInfo(next == end,
                   "growing scalar source visited [{}, {}), expected [{}, {})",
                   begin,
                   next,
                   begin,
                   end);
        std::sort(
            rows.begin(), rows.end(), [](const auto& left, const auto& right) {
                if (KeyLess(left.first, right.first)) {
                    return true;
                }
                if (KeyLess(right.first, left.first)) {
                    return false;
                }
                return left.second < right.second;
            });

        int64_t distinct = 0;
        for (size_t i = 0; i < rows.size(); ++i) {
            if (i == 0 || !KeyEqual(rows[i].first, rows[i - 1].first)) {
                ++distinct;
            }
        }

        Built built;
        built.nan_rows = std::move(nan_rows);
        built.distinct_count = distinct;
        if (distinct >= cardinality_limit_) {
            built.phase = Phase::kSort;
            built.sort = MakeRunFromSorted(std::move(rows));
            return built;
        }
        built.phase = Phase::kBitmap;
        auto shard = ShardFromSorted(rows);
        for (const auto& key : shard->keys) {
            built.distinct_keys.insert(key);
        }
        if (shard->indexed_rows > 0) {
            built.bitmap = std::move(shard);
        }
        return built;
    }

    void
    PublishFromWriterState() {
        if (publish_faults_remaining_ > 0) {
            --publish_faults_remaining_;
            ThrowInfo(UnexpectedError, "injected growing scalar publish fault");
        }
        AssertInfo(accepted_end_ > published_end_,
                   "growing scalar index has no rows to publish");
        AssertInfo(phase_ != Phase::kCold,
                   "growing scalar index cannot publish a cold owner");

        auto next_bitmap = bitmap_levels_;
        auto next_sort = sort_levels_;
        if (phase_ == Phase::kBitmap && !pending_rows_.empty()) {
            Carry(next_bitmap, ShardFromSorted(PendingItems()));
        }
        if (phase_ == Phase::kSort && !pending_rows_.empty()) {
            Carry(next_sort, MakeSortRun(PendingItems()));
        }

        auto state = std::make_shared<State>(validity_.Freeze());
        state->row_count = accepted_end_;
        state->non_null = accepted_end_ - null_count_;
        state->value_type = value_type_;
        state->bitmap_phase = phase_ == Phase::kBitmap;
        state->nan_rows = nan_rows_;
        for (const auto& shard : next_bitmap) {
            if (shard && shard->indexed_rows > 0) {
                state->bitmap_shards.push_back(shard);
            }
        }
        for (const auto& run : next_sort) {
            if (run && run->has_values) {
                state->sort_runs.push_back(run);
            }
        }
        AssertInfo(
            state->validity.Count() == static_cast<size_t>(accepted_end_),
            "growing scalar validity covers {} rows, accepted {}",
            state->validity.Count(),
            accepted_end_);

        auto record = std::make_shared<Record>(state);
        PublishSnapshot(std::move(record), accepted_end_);
        bitmap_levels_ = std::move(next_bitmap);
        sort_levels_ = std::move(next_sort);
        ClearPending();
        published_end_ = accepted_end_;
        publish_owed_ = false;
        RefreshPublishedBytes();
        StoreMemory();
    }

    std::vector<std::pair<KeyT, uint32_t>>
    PendingItems() const {
        std::vector<std::pair<KeyT, uint32_t>> items;
        items.reserve(pending_rows_.size());
        for (size_t i = 0; i < pending_rows_.size(); ++i) {
            items.emplace_back(pending_values_[i], pending_rows_[i]);
        }
        std::sort(items.begin(),
                  items.end(),
                  [](const auto& left, const auto& right) {
                      if (KeyLess(left.first, right.first)) {
                          return true;
                      }
                      if (KeyLess(right.first, left.first)) {
                          return false;
                      }
                      return left.second < right.second;
                  });
        return items;
    }

    static std::shared_ptr<const BitmapShard>
    ShardFromSorted(const std::vector<std::pair<KeyT, uint32_t>>& rows) {
        size_t distinct = 0;
        for (size_t i = 0; i < rows.size(); ++i) {
            if (i == 0 || !KeyEqual(rows[i].first, rows[i - 1].first)) {
                ++distinct;
            }
        }
        auto shard = std::make_shared<BitmapShard>();
        shard->keys.reserve(distinct);
        shard->postings.reserve(distinct);
        for (const auto& row : rows) {
            if (shard->keys.empty() ||
                !KeyEqual(shard->keys.back(), row.first)) {
                shard->keys.push_back(row.first);
                shard->postings.emplace_back();
            }
            AddRoaring(shard->postings.back(),
                       static_cast<int64_t>(row.second));
            ++shard->indexed_rows;
        }
        Seal(*shard);
        return shard;
    }

    static std::shared_ptr<SortRun>
    MakeRunFromSorted(std::vector<std::pair<KeyT, uint32_t>> rows) {
        auto run = std::make_shared<SortRun>();
        run->row_ids.reserve(rows.size());
        if constexpr (std::is_same_v<KeyT, std::string>) {
            size_t distinct = 0;
            size_t bytes = 0;
            for (size_t i = 0; i < rows.size(); ++i) {
                if (i == 0 || rows[i].first != rows[i - 1].first) {
                    ++distinct;
                    bytes += rows[i].first.size();
                }
            }
            run->char_arena.reserve(bytes);
            run->str_offsets.reserve(distinct + 1);
            run->posting_offsets.reserve(distinct + 1);
            for (size_t i = 0; i < rows.size(); ++i) {
                if (i == 0 || rows[i].first != rows[i - 1].first) {
                    const auto& value = rows[i].first;
                    run->char_arena.insert(
                        run->char_arena.end(), value.begin(), value.end());
                    run->str_offsets.push_back(run->char_arena.size());
                    run->posting_offsets.push_back(
                        static_cast<uint32_t>(run->row_ids.size()));
                }
                run->row_ids.push_back(rows[i].second);
                run->posting_offsets.back() =
                    static_cast<uint32_t>(run->row_ids.size());
            }
        } else {
            run->values.reserve(rows.size());
            for (auto& row : rows) {
                run->values.push_back(std::move(row.first));
                run->row_ids.push_back(row.second);
            }
        }
        run->indexed_rows = static_cast<uint32_t>(run->row_ids.size());
        run->has_values = !run->row_ids.empty();
        Seal(*run);
        return run;
    }

    static std::shared_ptr<const SortRun>
    MakeSortRun(std::vector<std::pair<KeyT, uint32_t>> items) {
        return MakeRunFromSorted(std::move(items));
    }

    static std::shared_ptr<const BitmapShard>
    MergeShards(const BitmapShard& left, const BitmapShard& right) {
        auto out = std::make_shared<BitmapShard>();
        out->keys.reserve(left.keys.size() + right.keys.size());
        out->postings.reserve(left.postings.size() + right.postings.size());
        size_t i = 0;
        size_t j = 0;
        while (i < left.keys.size() && j < right.keys.size()) {
            if (KeyLess(left.keys[i], right.keys[j])) {
                out->keys.push_back(left.keys[i]);
                out->postings.push_back(left.postings[i]);
                ++i;
            } else if (KeyLess(right.keys[j], left.keys[i])) {
                out->keys.push_back(right.keys[j]);
                out->postings.push_back(right.postings[j]);
                ++j;
            } else {
                out->keys.push_back(left.keys[i]);
                out->postings.push_back(left.postings[i] | right.postings[j]);
                ++i;
                ++j;
            }
        }
        while (i < left.keys.size()) {
            out->keys.push_back(left.keys[i]);
            out->postings.push_back(left.postings[i]);
            ++i;
        }
        while (j < right.keys.size()) {
            out->keys.push_back(right.keys[j]);
            out->postings.push_back(right.postings[j]);
            ++j;
        }
        out->indexed_rows = left.indexed_rows + right.indexed_rows;
        Seal(*out);
        return out;
    }

    static std::shared_ptr<const SortRun>
    MergeRuns(const SortRun& left, const SortRun& right) {
        auto out = std::make_shared<SortRun>();
        out->row_ids.reserve(left.row_ids.size() + right.row_ids.size());
        if constexpr (std::is_same_v<KeyT, std::string>) {
            // Merge unique keys and copy each posting slice as a block. Shared
            // keys own one byte sequence in the new immutable run.
            out->char_arena.reserve(left.char_arena.size() +
                                    right.char_arena.size());
            out->str_offsets.reserve(left.KeyCount() + right.KeyCount() + 1);
            out->posting_offsets.reserve(left.KeyCount() + right.KeyCount() +
                                         1);
            const auto append_rows = [&](const SortRun& source, size_t key) {
                out->row_ids.insert(
                    out->row_ids.end(),
                    source.row_ids.begin() + source.PostingOffset(key),
                    source.row_ids.begin() + source.PostingOffset(key + 1));
            };
            size_t i = 0;
            size_t j = 0;
            while (i < left.KeyCount() || j < right.KeyCount()) {
                const bool take_left =
                    j == right.KeyCount() ||
                    (i < left.KeyCount() && left.Value(i) <= right.Value(j));
                const auto value = take_left ? left.Value(i) : right.Value(j);
                out->char_arena.insert(
                    out->char_arena.end(), value.begin(), value.end());
                out->str_offsets.push_back(out->char_arena.size());
                if (take_left) {
                    append_rows(left, i++);
                    if (j < right.KeyCount() && value == right.Value(j)) {
                        append_rows(right, j++);
                    }
                } else {
                    append_rows(right, j++);
                }
                out->posting_offsets.push_back(
                    static_cast<uint32_t>(out->row_ids.size()));
            }
            const auto shrink_excess = [](auto& vec) {
                if (vec.capacity() > vec.size() + vec.size() / 4) {
                    vec.shrink_to_fit();
                }
            };
            shrink_excess(out->char_arena);
            shrink_excess(out->str_offsets);
            shrink_excess(out->posting_offsets);
        } else {
            out->values.reserve(left.values.size() + right.values.size());
            size_t i = 0;
            size_t j = 0;
            while (i < left.values.size() && j < right.values.size()) {
                const bool take_left =
                    !KeyLess(right.values[j], left.values[i]);
                if (take_left) {
                    out->values.push_back(left.values[i]);
                    out->row_ids.push_back(left.row_ids[i]);
                    ++i;
                } else {
                    out->values.push_back(right.values[j]);
                    out->row_ids.push_back(right.row_ids[j]);
                    ++j;
                }
            }
            while (i < left.values.size()) {
                out->values.push_back(left.values[i]);
                out->row_ids.push_back(left.row_ids[i]);
                ++i;
            }
            while (j < right.values.size()) {
                out->values.push_back(right.values[j]);
                out->row_ids.push_back(right.row_ids[j]);
                ++j;
            }
        }
        out->indexed_rows = left.indexed_rows + right.indexed_rows;
        out->has_values = !out->row_ids.empty();
        Seal(*out);
        return out;
    }

    template <typename Shard>
    void
    PlaceBase(std::vector<std::shared_ptr<const Shard>>& levels,
              std::shared_ptr<const Shard> incoming) {
        const auto rows = static_cast<uint64_t>(incoming->indexed_rows);
        const auto window = static_cast<uint64_t>(publish_window_rows_);
        const auto ratio = window == 0 ? uint64_t{0} : rows / window;
        // bit_width(0) is 0. A one-window run has ratio 1 and lands at level
        // 1, leaving level 0 for the next small window. A multi-window base
        // run lands on its own level instead of level 0.
        const auto level =
            ratio == 0 ? size_t{0} : static_cast<size_t>(std::bit_width(ratio));
        if (levels.size() <= level) {
            levels.resize(level + 1);
        }
        AssertInfo(levels[level] == nullptr,
                   "growing scalar base level {} is already occupied",
                   level);
        levels[level] = std::move(incoming);
    }

    template <typename Shard>
    static void
    Carry(std::vector<std::shared_ptr<const Shard>>& levels,
          std::shared_ptr<const Shard> incoming) {
        CarryAtLevel(levels, std::move(incoming), 0);
    }

    template <typename Shard>
    static void
    CarryAtLevel(std::vector<std::shared_ptr<const Shard>>& levels,
                 std::shared_ptr<const Shard> incoming,
                 size_t level) {
        while (level < levels.size() && levels[level] != nullptr) {
            if constexpr (std::is_same_v<Shard, BitmapShard>) {
                incoming = MergeShards(*incoming, *levels[level]);
            } else {
                incoming = MergeRuns(*incoming, *levels[level]);
            }
            levels[level].reset();
            ++level;
        }
        if (level == levels.size()) {
            levels.resize(level + 1);
        }
        levels[level] = std::move(incoming);
    }

    static int64_t
    TailPostingHeap(const growing_detail::StringTailPosting& posting) {
        return posting.capacity() > 4
                   ? static_cast<int64_t>(posting.capacity() * sizeof(uint32_t))
                   : 0;
    }

    static std::vector<std::pair<KeyT, uint32_t>>
    MakeSortedBatchPairs(int64_t row_begin, const ScalarBatch<BatchT>& batch) {
        std::vector<std::pair<KeyT, uint32_t>> rows;
        rows.reserve(batch.row_count);
        for (size_t i = 0; i < batch.row_count; ++i) {
            if (batch.valid != nullptr && !batch.valid[i]) {
                continue;
            }
            const auto row = CheckedRow(row_begin + static_cast<int64_t>(i));
            rows.emplace_back(ToKey(batch.values[i]), row);
        }
        std::sort(
            rows.begin(), rows.end(), [](const auto& left, const auto& right) {
                if (KeyLess(left.first, right.first)) {
                    return true;
                }
                if (KeyLess(right.first, left.first)) {
                    return false;
                }
                return left.second < right.second;
            });
        return rows;
    }

    static std::shared_ptr<const BitmapShard>
    MergeTreeAndSortedToBitmap(
        const growing_detail::StringTailBTree* tail,
        const std::vector<std::pair<KeyT, uint32_t>>& batch) {
        if constexpr (!std::is_same_v<StorageT, std::string>) {
            return nullptr;
        } else {
            auto shard = std::make_shared<BitmapShard>();
            std::shared_lock<std::shared_mutex> lock;
            auto it = decltype(tail->tree.begin()){};
            auto end_it = decltype(tail->tree.end()){};
            if (tail != nullptr) {
                lock = std::shared_lock<std::shared_mutex>(tail->mutex);
                it = tail->tree.begin();
                end_it = tail->tree.end();
            }
            size_t b = 0;
            while (it != end_it || b < batch.size()) {
                size_t b_next = b;
                if (b < batch.size()) {
                    b_next = b + 1;
                    while (b_next < batch.size() &&
                           batch[b_next].first == batch[b].first) {
                        ++b_next;
                    }
                }
                const bool has_t = (it != end_it);
                const bool has_b = (b < batch.size());
                const bool take_t =
                    !has_b || (has_t && it->first <= batch[b].first);
                if (take_t) {
                    shard->keys.push_back(it->first);
                    roaring::Roaring posting;
                    posting.addMany(it->second.size(), it->second.data());
                    shard->indexed_rows +=
                        static_cast<uint32_t>(it->second.size());
                    if (has_b && it->first == batch[b].first) {
                        for (size_t k = b; k < b_next; ++k) {
                            AddRoaring(posting,
                                       static_cast<int64_t>(batch[k].second));
                        }
                        shard->indexed_rows +=
                            static_cast<uint32_t>(b_next - b);
                        b = b_next;
                    }
                    shard->postings.push_back(std::move(posting));
                    ++it;
                } else {
                    shard->keys.push_back(batch[b].first);
                    roaring::Roaring posting;
                    for (size_t k = b; k < b_next; ++k) {
                        AddRoaring(posting,
                                   static_cast<int64_t>(batch[k].second));
                    }
                    shard->indexed_rows += static_cast<uint32_t>(b_next - b);
                    shard->postings.push_back(std::move(posting));
                    b = b_next;
                }
            }
            Seal(*shard);
            return shard;
        }
    }

    static std::shared_ptr<const SortRun>
    MergeTreeAndSortedToSort(
        const growing_detail::StringTailBTree* tail,
        const std::vector<std::pair<KeyT, uint32_t>>& batch) {
        if constexpr (!std::is_same_v<StorageT, std::string>) {
            return nullptr;
        } else {
            auto run = std::make_shared<SortRun>();
            std::shared_lock<std::shared_mutex> lock;
            auto it = decltype(tail->tree.begin()){};
            auto end_it = decltype(tail->tree.end()){};
            size_t total_rows = batch.size();
            size_t approx_keys = batch.size();
            if (tail != nullptr) {
                lock = std::shared_lock<std::shared_mutex>(tail->mutex);
                it = tail->tree.begin();
                end_it = tail->tree.end();
                total_rows += tail->non_null_rows;
                approx_keys += tail->tree.size();
            }
            run->row_ids.reserve(total_rows);
            run->str_offsets.reserve(approx_keys + 1);
            run->posting_offsets.reserve(approx_keys + 1);
            size_t b = 0;
            while (it != end_it || b < batch.size()) {
                size_t b_next = b;
                if (b < batch.size()) {
                    b_next = b + 1;
                    while (b_next < batch.size() &&
                           batch[b_next].first == batch[b].first) {
                        ++b_next;
                    }
                }
                const bool has_t = (it != end_it);
                const bool has_b = (b < batch.size());
                const bool take_t =
                    !has_b || (has_t && it->first <= batch[b].first);
                const std::string_view val =
                    take_t ? std::string_view(it->first)
                           : std::string_view(batch[b].first);
                run->char_arena.insert(
                    run->char_arena.end(), val.begin(), val.end());
                run->str_offsets.push_back(run->char_arena.size());
                if (take_t) {
                    run->row_ids.insert(run->row_ids.end(),
                                        it->second.begin(),
                                        it->second.end());
                    if (has_b && it->first == batch[b].first) {
                        for (size_t k = b; k < b_next; ++k) {
                            run->row_ids.push_back(batch[k].second);
                        }
                        b = b_next;
                    }
                    ++it;
                } else {
                    for (size_t k = b; k < b_next; ++k) {
                        run->row_ids.push_back(batch[k].second);
                    }
                    b = b_next;
                }
                run->posting_offsets.push_back(
                    static_cast<uint32_t>(run->row_ids.size()));
            }
            run->char_arena.shrink_to_fit();
            run->str_offsets.shrink_to_fit();
            run->posting_offsets.shrink_to_fit();
            run->indexed_rows = static_cast<uint32_t>(run->row_ids.size());
            run->has_values = !run->row_ids.empty();
            Seal(*run);
            return run;
        }
    }

    void
    FreezeStringL0ToLevels() {
        if constexpr (!std::is_same_v<StorageT, std::string>) {
            return;
        } else {
            if (l0_tree_ != nullptr && l0_tree_->non_null_rows > 0) {
                std::vector<std::pair<KeyT, uint32_t>> empty_batch;
                if (phase_ == Phase::kBitmap) {
                    auto next_bitmap = bitmap_levels_;
                    auto shard = MergeTreeAndSortedToBitmap(
                        l0_tree_.get(), empty_batch);
                    if (shard && shard->indexed_rows > 0) {
                        Carry(next_bitmap, std::move(shard));
                    }
                    bitmap_levels_.swap(next_bitmap);
                } else {
                    auto next_sort = sort_levels_;
                    auto run = MergeTreeAndSortedToSort(
                        l0_tree_.get(), empty_batch);
                    if (run && run->has_values) {
                        Carry(next_sort, std::move(run));
                    }
                    sort_levels_.swap(next_sort);
                }
            }
            l0_tree_.reset();
            l0_rows_ = 0;
            l0_bytes_ = 0;
            publish_owed_ = true;
            RefreshPublishedBytes();
            StoreMemory();
        }
    }

    void
    PublishStringSnapshot(bool include_l0) {
        if (publish_faults_remaining_ > 0) {
            --publish_faults_remaining_;
            ThrowInfo(UnexpectedError, "injected growing scalar publish fault");
        }
        if (accepted_end_ == 0 || phase_ == Phase::kCold) {
            return;
        }
        auto state = std::make_shared<State>(validity_.Freeze());
        state->row_count = accepted_end_;
        state->non_null = accepted_end_ - null_count_;
        state->value_type = value_type_;
        state->bitmap_phase = phase_ == Phase::kBitmap;
        for (const auto& shard : bitmap_levels_) {
            if (shard && shard->indexed_rows > 0) {
                state->bitmap_shards.push_back(shard);
            }
        }
        for (const auto& run : sort_levels_) {
            if (run && run->has_values) {
                state->sort_runs.push_back(run);
            }
        }
        if (include_l0 && l0_tree_ != nullptr && l0_tree_->non_null_rows > 0) {
            state->string_tail = l0_tree_;
        }
        AssertInfo(
            state->validity.Count() == static_cast<size_t>(accepted_end_),
            "growing scalar validity covers {} rows, accepted {}",
            state->validity.Count(),
            accepted_end_);
        auto record = std::make_shared<Record>(state);
        PublishSnapshot(std::move(record), accepted_end_);
        published_end_ = accepted_end_;
        publish_owed_ = false;
    }

    void
    AppendStringTailOrBypass(int64_t row_begin,
                             const ScalarBatch<BatchT>& batch,
                             int64_t batch_end) {
        if constexpr (!std::is_same_v<StorageT, std::string>) {
            return;
        } else {
            std::vector<KeyT> new_distinct;
            if (phase_ == Phase::kBitmap) {
                std::set<std::string_view> batch_new;
                for (size_t i = 0; i < batch.row_count; ++i) {
                    if (batch.valid != nullptr && !batch.valid[i]) {
                        continue;
                    }
                    const std::string_view sv = batch.values[i];
                    if (distinct_keys_.find(sv) == distinct_keys_.end() &&
                        batch_new.insert(sv).second) {
                        if (static_cast<int64_t>(distinct_keys_.size() +
                                                 batch_new.size()) >=
                            cardinality_limit_) {
                            RebuildAndPublish(row_begin, batch, batch_end);
                            return;
                        }
                    }
                }
                new_distinct.reserve(batch_new.size());
                for (const auto sv : batch_new) {
                    new_distinct.emplace_back(sv);
                }
            }

            const int64_t batch_rows = static_cast<int64_t>(batch.row_count);
            auto nulls = CollectNulls(row_begin, batch);

            if (l0_rows_ + batch_rows < publish_window_rows_) {
                // Bounded L0 B-tree path: tail < publish_window_rows_.
                PrepareValidity(batch_end, !nulls.empty());
                if (!l0_tree_) {
                    l0_tree_ =
                        std::make_shared<growing_detail::StringTailBTree>();
                }
                std::vector<KeyT> added_distinct;
                added_distinct.reserve(new_distinct.size());
                const int64_t old_distinct_bytes = distinct_bytes_;
                const auto old_non_null = l0_tree_->non_null_rows;
                const auto old_tree_bytes = l0_tree_->memory_bytes;
                try {
                    {
                        std::unique_lock lock(l0_tree_->mutex);
                        for (size_t i = 0; i < batch.row_count; ++i) {
                            if (batch.valid != nullptr && !batch.valid[i]) {
                                continue;
                            }
                            const auto row = CheckedRow(
                                row_begin + static_cast<int64_t>(i));
                            const std::string_view sv(batch.values[i]);
                            auto it = l0_tree_->tree.find(sv);
                            if (it != l0_tree_->tree.end()) {
                                const int64_t old_heap =
                                    TailPostingHeap(it->second);
                                it->second.push_back(row);
                                const int64_t new_heap =
                                    TailPostingHeap(it->second);
                                l0_tree_->memory_bytes += new_heap - old_heap;
                            } else {
                                KeyT key(sv);
                                const int64_t entry_bytes =
                                    32 + KeyBytes(key) +
                                    static_cast<int64_t>(
                                        sizeof(growing_detail::StringTailPosting));
                                l0_tree_->tree.emplace(
                                    std::move(key),
                                    growing_detail::StringTailPosting{row});
                                l0_tree_->memory_bytes += entry_bytes;
                            }
                            ++l0_tree_->non_null_rows;
                        }
                    }
                    if (phase_ == Phase::kBitmap) {
                        for (auto& key : new_distinct) {
                            const auto bytes = KeyBytes(key);
                            added_distinct.push_back(key);
                            distinct_keys_.insert(added_distinct.back());
                            distinct_bytes_ += bytes;
                        }
                    }
                } catch (...) {
                    std::unique_lock lock(l0_tree_->mutex);
                    const uint32_t rollback_from = CheckedRow(row_begin);
                    for (auto it = l0_tree_->tree.begin();
                         it != l0_tree_->tree.end();) {
                        while (!it->second.empty() &&
                               it->second.back() >= rollback_from) {
                            it->second.pop_back();
                        }
                        if (it->second.empty()) {
                            it = l0_tree_->tree.erase(it);
                        } else {
                            ++it;
                        }
                    }
                    l0_tree_->non_null_rows = old_non_null;
                    l0_tree_->memory_bytes = old_tree_bytes;
                    for (const auto& k : added_distinct) {
                        distinct_keys_.erase(k);
                    }
                    distinct_bytes_ = old_distinct_bytes;
                    l0_bytes_ = l0_tree_->memory_bytes;
                    StoreMemory();
                    throw;
                }

                CommitAccepted(batch_end, nulls);
                if (phase_ == Phase::kBitmap) {
                    distinct_count_ =
                        static_cast<int64_t>(distinct_keys_.size());
                }
                l0_rows_ += batch_rows;
                l0_bytes_ = l0_tree_->memory_bytes;
                publish_owed_ = true;
                RefreshValidityBytes();
                StoreMemory();
                PublishStringSnapshot(true);
                return;
            }

            // Exceeds publish_window_rows_: either single-batch Direct Bypass
            // or window-crossing linear merge of L0 B-tree + sorted batch.
            auto sorted_batch = MakeSortedBatchPairs(row_begin, batch);
            auto next_bitmap = bitmap_levels_;
            auto next_sort = sort_levels_;
            if (batch_rows >= publish_window_rows_) {
                if (l0_tree_ != nullptr && l0_tree_->non_null_rows > 0) {
                    std::vector<std::pair<KeyT, uint32_t>> empty_batch;
                    if (phase_ == Phase::kBitmap) {
                        auto s = MergeTreeAndSortedToBitmap(
                            l0_tree_.get(), empty_batch);
                        if (s && s->indexed_rows > 0) {
                            Carry(next_bitmap, std::move(s));
                        }
                    } else {
                        auto r = MergeTreeAndSortedToSort(
                            l0_tree_.get(), empty_batch);
                        if (r && r->has_values) {
                            Carry(next_sort, std::move(r));
                        }
                    }
                }
                const auto ratio = static_cast<uint64_t>(batch_rows) /
                                   static_cast<uint64_t>(publish_window_rows_);
                const size_t start_level =
                    ratio <= 1
                        ? size_t{0}
                        : static_cast<size_t>(std::bit_width(ratio) - 1);
                if (phase_ == Phase::kBitmap) {
                    auto shard = ShardFromSorted(sorted_batch);
                    if (shard && shard->indexed_rows > 0) {
                        CarryAtLevel(
                            next_bitmap, std::move(shard), start_level);
                    }
                } else {
                    auto run = MakeSortRun(std::move(sorted_batch));
                    if (run && run->has_values) {
                        CarryAtLevel(next_sort, std::move(run), start_level);
                    }
                }
            } else {
                if (phase_ == Phase::kBitmap) {
                    auto shard = MergeTreeAndSortedToBitmap(
                        l0_tree_.get(), sorted_batch);
                    if (shard && shard->indexed_rows > 0) {
                        Carry(next_bitmap, std::move(shard));
                    }
                } else {
                    auto run = MergeTreeAndSortedToSort(
                        l0_tree_.get(), sorted_batch);
                    if (run && run->has_values) {
                        Carry(next_sort, std::move(run));
                    }
                }
            }

            PrepareValidity(batch_end, !nulls.empty());
            std::vector<KeyT> added_distinct;
            added_distinct.reserve(new_distinct.size());
            const int64_t old_distinct_bytes = distinct_bytes_;
            try {
                if (phase_ == Phase::kBitmap) {
                    for (auto& key : new_distinct) {
                        const auto bytes = KeyBytes(key);
                        added_distinct.push_back(key);
                        distinct_keys_.insert(added_distinct.back());
                        distinct_bytes_ += bytes;
                    }
                }
            } catch (...) {
                for (const auto& k : added_distinct) {
                    distinct_keys_.erase(k);
                }
                distinct_bytes_ = old_distinct_bytes;
                throw;
            }

            CommitAccepted(batch_end, nulls);
            if (phase_ == Phase::kBitmap) {
                distinct_count_ = static_cast<int64_t>(distinct_keys_.size());
            }
            bitmap_levels_.swap(next_bitmap);
            sort_levels_.swap(next_sort);
            l0_tree_.reset();
            l0_rows_ = 0;
            l0_bytes_ = 0;
            publish_owed_ = true;
            RefreshPublishedBytes();
            RefreshValidityBytes();
            StoreMemory();
            PublishStringSnapshot(false);
        }
    }

    const DataType value_type_;
    const int64_t build_threshold_;
    const int64_t cardinality_limit_;
    const int64_t publish_window_rows_;
    ColumnSource source_;

    mutable std::mutex writer_mutex_;
    SharedValidityBitmap validity_;
    Phase phase_{Phase::kCold};
    int64_t accepted_end_{0};
    int64_t published_end_{0};
    int64_t null_count_{0};
    int64_t distinct_count_{0};
    bool publish_owed_{false};
    int publish_faults_remaining_{0};

    std::set<KeyT, KeyOrder> distinct_keys_;
    std::vector<KeyT> pending_values_;
    std::vector<uint32_t> pending_rows_;
    roaring::Roaring nan_rows_;
    std::vector<std::shared_ptr<const BitmapShard>> bitmap_levels_;
    std::vector<std::shared_ptr<const SortRun>> sort_levels_;
    std::shared_ptr<growing_detail::StringTailBTree> l0_tree_;
    int64_t l0_rows_{0};
    int64_t l0_bytes_{0};

    int64_t validity_bytes_{0};
    int64_t nan_bytes_{0};
    int64_t distinct_bytes_{0};
    int64_t pending_vector_bytes_{0};
    int64_t pending_heap_bytes_{0};
    int64_t published_bytes_{0};
    std::atomic<int64_t> memory_bytes_{0};
};

template <typename StorageT>
IIndexReaderBasePtr
HybridGrowingScalarIndex<StorageT>::Record::CreateReader(
    milvus::OpContext*) const {
    return std::make_unique<Reader>(state_);
}

}  // namespace milvus::index
