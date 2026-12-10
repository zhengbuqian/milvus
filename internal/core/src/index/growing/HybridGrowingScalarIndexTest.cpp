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

#include <gtest/gtest.h>

#include <atomic>
#include <cmath>
#include <cstdint>
#include <limits>
#include <map>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <thread>
#include <unordered_map>
#include <utility>
#include <vector>

#include "common/Consts.h"
#include "common/EasyAssert.h"
#include "common/IndexMeta.h"
#include "common/RegexQuery.h"
#include "common/Schema.h"
#include "common/Types.h"
#include "common/Utils.h"
#include "expr/ITypeExpr.h"
#include "index/contracts/growing/IGrowingIndex.h"
#include "index/contracts/query/INullReader.h"
#include "index/contracts/query/IPatternMatchReader.h"
#include "index/contracts/query/IScalarPredicateReader.h"
#include "index/growing/HybridGrowingScalarIndex.h"
#include "knowhere/comp/index_param.h"
#include "pb/schema.pb.h"
#include "query/ExecPlanNodeVisitor.h"
#include "segcore/SegmentGrowing.h"
#include "segcore/SegmentGrowingImpl.h"
#include "storage/RemoteChunkManagerSingleton.h"
#include "test_utils/DataGen.h"
#include "test_utils/GenExprProto.h"
#include "test_utils/SegcoreConfigUtils.h"
#include "test_utils/storage_test_utils.h"

namespace proto = milvus::proto;

namespace {

using milvus::DataType;
using milvus::FieldId;
using milvus::SegcoreError;
using milvus::TargetBitmap;
using milvus::index::CompareOp;
using milvus::index::PatternOp;

template <typename StorageT>
struct Cell {
    bool valid{true};
    StorageT value{};
};

template <typename StorageT>
using Index = milvus::index::HybridGrowingScalarIndex<StorageT>;

template <typename StorageT>
using BatchT = typename Index<StorageT>::BatchT;

template <typename StorageT>
bool
CellIsNan(const Cell<StorageT>& cell) {
    if constexpr (std::is_floating_point_v<StorageT>) {
        return cell.valid && std::isnan(cell.value);
    } else {
        return false;
    }
}

template <typename StorageT>
bool
OrderedLess(const StorageT& left, const StorageT& right) {
    if constexpr (std::is_same_v<StorageT, bool>) {
        return static_cast<uint8_t>(left) < static_cast<uint8_t>(right);
    } else {
        return left < right;
    }
}

template <typename StorageT>
bool
SameKey(const StorageT& left, const StorageT& right) {
    if constexpr (std::is_floating_point_v<StorageT>) {
        if (std::isnan(left) || std::isnan(right)) {
            return false;
        }
    }
    return !OrderedLess(left, right) && !OrderedLess(right, left);
}

template <typename StorageT>
BatchT<StorageT>
AsBatch(const StorageT& value) {
    if constexpr (std::is_same_v<StorageT, std::string>) {
        return std::string_view(value);
    } else {
        return value;
    }
}

void
ExpectBits(const TargetBitmap& actual,
           const std::vector<char>& expected,
           const std::string& label) {
    ASSERT_EQ(actual.size(), expected.size()) << label;
    for (size_t row = 0; row < expected.size(); ++row) {
        EXPECT_EQ(static_cast<bool>(actual[row]), expected[row] != 0)
            << label << " row " << row;
    }
}

template <typename StorageT>
std::vector<char>
ExpectNull(const std::vector<Cell<StorageT>>& rows,
           int64_t covered,
           bool want_null) {
    std::vector<char> bits(static_cast<size_t>(covered), 0);
    for (int64_t row = 0; row < covered; ++row) {
        bits[static_cast<size_t>(row)] =
            (rows[static_cast<size_t>(row)].valid != want_null) ? 1 : 0;
    }
    return bits;
}

template <typename StorageT, typename Pred>
std::vector<char>
ExpectWhere(const std::vector<Cell<StorageT>>& rows,
            int64_t covered,
            Pred pred) {
    std::vector<char> bits(static_cast<size_t>(covered), 0);
    for (int64_t row = 0; row < covered; ++row) {
        const auto& cell = rows[static_cast<size_t>(row)];
        if (!cell.valid) {
            continue;
        }
        bits[static_cast<size_t>(row)] = pred(cell) ? 1 : 0;
    }
    return bits;
}

template <typename StorageT>
void
CheckSnapshot(const Index<StorageT>& index,
              const milvus::index::GrowingIndexSnapshotPin& pin,
              const std::vector<Cell<StorageT>>& rows,
              bool expect_pattern) {
    ASSERT_TRUE(pin);
    const auto covered = pin.CoveredRowEnd();
    ASSERT_GT(covered, 0);
    ASSERT_LE(covered, static_cast<int64_t>(rows.size()));
    EXPECT_EQ(pin.Reader().Count(), covered);
    EXPECT_EQ(pin.Reader().ValueType(), index.ValueType());
    const auto caps = pin.Reader().Caps();
    EXPECT_TRUE(caps.predicate);
    EXPECT_EQ(caps.pattern_match, expect_pattern);
    EXPECT_FALSE(caps.value_lookup);
    EXPECT_TRUE(caps.exact);
    EXPECT_EQ(index.Family(), milvus::index::kGrowingHybridFamily);

    const auto* pred =
        dynamic_cast<const milvus::index::IScalarPredicateReader<BatchT<StorageT>>*>(
            &pin.Reader());
    const auto* nulls =
        dynamic_cast<const milvus::index::INullReader*>(&pin.Reader());
    const auto* pattern =
        dynamic_cast<const milvus::index::IPatternMatchReader*>(&pin.Reader());
    ASSERT_NE(pred, nullptr);
    ASSERT_NE(nulls, nullptr);
    if (expect_pattern) {
        ASSERT_NE(pattern, nullptr);
    } else {
        EXPECT_EQ(pattern, nullptr);
    }

    const auto label_prefix = std::to_string(covered);
    ExpectBits(nulls->IsNull(),
               ExpectNull<StorageT>(rows, covered, true),
               label_prefix + " IsNull");
    ExpectBits(nulls->IsNotNull(),
               ExpectNull<StorageT>(rows, covered, false),
               label_prefix + " IsNotNull");

    std::vector<StorageT> probes;
    for (int64_t row = 0; row < covered; ++row) {
        const auto& cell = rows[static_cast<size_t>(row)];
        if (!cell.valid || CellIsNan(cell)) {
            continue;
        }
        bool seen = false;
        for (const auto& probe : probes) {
            if (SameKey<StorageT>(probe, cell.value)) {
                seen = true;
                break;
            }
        }
        if (!seen) {
            probes.push_back(cell.value);
        }
    }

    ExpectBits(pred->In(0, nullptr),
               std::vector<char>(static_cast<size_t>(covered), 0),
               label_prefix + " empty In");
    ExpectBits(pred->NotIn(0, nullptr),
               ExpectNull<StorageT>(rows, covered, false),
               label_prefix + " empty NotIn");

    if (!probes.empty()) {
        auto expect_equal = [&](const StorageT& probe) {
            return ExpectWhere<StorageT>(rows, covered, [&](const Cell<StorageT>& cell) {
                return !CellIsNan(cell) && SameKey<StorageT>(cell.value, probe);
            });
        };
        auto expect_not_equal = [&](const StorageT& probe) {
            return ExpectWhere<StorageT>(rows, covered, [&](const Cell<StorageT>& cell) {
                if (CellIsNan(cell)) {
                    return true;
                }
                return !SameKey<StorageT>(cell.value, probe);
            });
        };

        const StorageT& common = probes.front();
        const auto common_batch = AsBatch<StorageT>(common);
        ExpectBits(pred->In(1, &common_batch),
                   expect_equal(common),
                   label_prefix + " In");
        ExpectBits(pred->NotIn(1, &common_batch),
                   expect_not_equal(common),
                   label_prefix + " NotIn");
        ExpectBits(pred->Range(common_batch, CompareOp::Equal),
                   expect_equal(common),
                   label_prefix + " Equal");
        ExpectBits(pred->Range(common_batch, CompareOp::NotEqual),
                   expect_not_equal(common),
                   label_prefix + " NotEqual");

        if (probes.size() >= 2) {
            // bool must not use std::vector<bool>: data() is deleted.
            const BatchT<StorageT> many[] = {
                AsBatch<StorageT>(probes[0]),
                AsBatch<StorageT>(probes[1]),
            };
            ExpectBits(pred->In(2, many),
                       ExpectWhere<StorageT>(
                           rows, covered, [&](const Cell<StorageT>& cell) {
                               if (CellIsNan(cell)) {
                                   return false;
                               }
                               return SameKey<StorageT>(cell.value, probes[0]) ||
                                      SameKey<StorageT>(cell.value, probes[1]);
                           }),
                       label_prefix + " In two");
        }

        ExpectBits(pred->Range(common_batch, CompareOp::GreaterThan),
                   ExpectWhere<StorageT>(rows, covered, [&](const Cell<StorageT>& cell) {
                       return !CellIsNan(cell) &&
                              OrderedLess<StorageT>(common, cell.value);
                   }),
                   label_prefix + " GreaterThan");
        ExpectBits(pred->Range(common_batch, CompareOp::LessEqual),
                   ExpectWhere<StorageT>(rows, covered, [&](const Cell<StorageT>& cell) {
                       return !CellIsNan(cell) &&
                              !OrderedLess<StorageT>(common, cell.value);
                   }),
                   label_prefix + " LessEqual");

        if (probes.size() >= 2) {
            const auto lo = AsBatch<StorageT>(probes[0]);
            const auto hi = AsBatch<StorageT>(probes.back());
            const bool lo_first = !OrderedLess<StorageT>(probes.back(), probes[0]);
            const StorageT& lower = lo_first ? probes[0] : probes.back();
            const StorageT& upper = lo_first ? probes.back() : probes[0];
            (void)lo;
            (void)hi;
            const auto lower_batch = AsBatch<StorageT>(lower);
            const auto upper_batch = AsBatch<StorageT>(upper);
            ExpectBits(pred->Range(lower_batch, true, upper_batch, true),
                       ExpectWhere<StorageT>(
                           rows, covered, [&](const Cell<StorageT>& cell) {
                               if (CellIsNan(cell)) {
                                   return false;
                               }
                               return !OrderedLess<StorageT>(cell.value, lower) &&
                                      !OrderedLess<StorageT>(upper, cell.value);
                           }),
                       label_prefix + " Between");
            ExpectBits(pred->Range(lower_batch, false, lower_batch, false),
                       std::vector<char>(static_cast<size_t>(covered), 0),
                       label_prefix + " empty exclusive");
        }

        if constexpr (std::is_floating_point_v<StorageT>) {
            const StorageT nan = std::numeric_limits<StorageT>::quiet_NaN();
            const auto nan_batch = AsBatch<StorageT>(nan);
            ExpectBits(pred->In(1, &nan_batch),
                       std::vector<char>(static_cast<size_t>(covered), 0),
                       label_prefix + " In NaN");
            ExpectBits(pred->NotIn(1, &nan_batch),
                       ExpectNull<StorageT>(rows, covered, false),
                       label_prefix + " NotIn NaN");
            ExpectBits(pred->Range(nan_batch, CompareOp::Equal),
                       std::vector<char>(static_cast<size_t>(covered), 0),
                       label_prefix + " Equal NaN");
            ExpectBits(pred->Range(nan_batch, CompareOp::LessThan),
                       std::vector<char>(static_cast<size_t>(covered), 0),
                       label_prefix + " LessThan NaN");
            ExpectBits(pred->Range(nan_batch, true, common_batch, true),
                       std::vector<char>(static_cast<size_t>(covered), 0),
                       label_prefix + " Between NaN");
            std::vector<BatchT<StorageT>> mixed{nan_batch, common_batch};
            ExpectBits(pred->In(mixed.size(), mixed.data()),
                       expect_equal(common),
                       label_prefix + " In NaN or value");
            ExpectBits(pred->NotIn(mixed.size(), mixed.data()),
                       expect_not_equal(common),
                       label_prefix + " NotIn NaN or value");
        }
    }

    if constexpr (std::is_same_v<StorageT, std::string>) {
        auto matches = [&](std::string_view pattern, PatternOp op, const std::string& text) {
            switch (op) {
                case PatternOp::PrefixMatch:
                    return text.size() >= pattern.size() &&
                           text.compare(0, pattern.size(), pattern) == 0;
                case PatternOp::PostfixMatch:
                    return text.size() >= pattern.size() &&
                           text.compare(text.size() - pattern.size(),
                                        pattern.size(),
                                        pattern) == 0;
                case PatternOp::InnerMatch:
                    return text.find(pattern) != std::string::npos;
                case PatternOp::Match:
                    return milvus::LikePatternMatcher(std::string(pattern))(text);
                case PatternOp::RegexMatch:
                    return milvus::PartialRegexMatcher(std::string(pattern))(text);
            }
            return false;
        };
        const std::pair<std::string_view, PatternOp> patterns[] = {
            {"a", PatternOp::PrefixMatch},
            {"", PatternOp::PrefixMatch},
            {"b", PatternOp::PostfixMatch},
            {"x", PatternOp::InnerMatch},
            {"a%", PatternOp::Match},
            {"a.*", PatternOp::RegexMatch},
            {"nomatch", PatternOp::PrefixMatch},
        };
        for (const auto& [text, op] : patterns) {
            ExpectBits(pattern->PatternMatch(text, op),
                       ExpectWhere<StorageT>(
                           rows, covered, [&](const Cell<StorageT>& cell) {
                               return matches(text, op, cell.value);
                           }),
                       label_prefix + " pattern " + std::string(text));
            EXPECT_TRUE(pattern->PatternMatchIsExact(op));
        }
    }
}

template <typename StorageT>
typename Index<StorageT>::ColumnSource
SourceOf(const std::vector<Cell<StorageT>>& rows, bool* boom) {
    return [&rows, boom](int64_t begin,
                         int64_t end,
                         const typename Index<StorageT>::VisitFn& visit) {
        if (boom != nullptr && *boom) {
            throw std::bad_alloc();
        }
        for (int64_t row = begin; row < end; ++row) {
            const auto& cell = rows.at(static_cast<size_t>(row));
            visit(row, cell.valid, AsBatch<StorageT>(cell.value));
        }
    };
}

template <typename StorageT>
void
AppendRange(Index<StorageT>& index,
            const std::vector<Cell<StorageT>>& rows,
            int64_t begin,
            int64_t end) {
    const auto count = end - begin;
    std::unique_ptr<BatchT<StorageT>[]> values(
        new BatchT<StorageT>[count > 0 ? count : 1]);
    std::unique_ptr<bool[]> valid(new bool[count > 0 ? count : 1]);
    bool any_invalid = false;
    for (int64_t i = 0; i < count; ++i) {
        const auto& cell = rows.at(static_cast<size_t>(begin + i));
        valid[static_cast<size_t>(i)] = cell.valid;
        any_invalid = any_invalid || !cell.valid;
        values[static_cast<size_t>(i)] = AsBatch<StorageT>(cell.value);
    }
    index.Append(begin,
                 milvus::index::ScalarBatch<BatchT<StorageT>>{
                     static_cast<size_t>(count),
                     values.get(),
                     any_invalid ? valid.get() : nullptr});
}

template <typename StorageT>
std::vector<Cell<StorageT>>
LowHighRows() {
    std::vector<Cell<StorageT>> rows;
    if constexpr (std::is_same_v<StorageT, std::string>) {
        const std::vector<std::string> low = {
            "a", "a", "a", "a", "a", "", "a", "a", "ab", "b",
            "axb", "", "a", "a", "ba", "a", "a", ""};
        for (const auto& value : low) {
            rows.push_back(Cell<StorageT>{!value.empty() || false, value});
        }
        // The empty strings above are the null slots. Mark them invalid
        // without treating "" as a key.
        rows[5].valid = false;
        rows[11].valid = false;
        rows[17].valid = false;
        for (const char* value : {"c", "d", "e", "f", "g", "h"}) {
            rows.push_back(Cell<StorageT>{true, value});
        }
    } else if constexpr (std::is_floating_point_v<StorageT>) {
        for (int i = 0; i < 18; ++i) {
            Cell<StorageT> cell{true, static_cast<StorageT>(1)};
            if (i % 6 == 5) {
                cell.valid = false;
            }
            rows.push_back(cell);
        }
        rows[0].value = std::numeric_limits<StorageT>::quiet_NaN();
        rows[8].value = static_cast<StorageT>(-0.0);
        rows[9].value = static_cast<StorageT>(0.0);
        for (int value = 2; value <= 7; ++value) {
            rows.push_back(Cell<StorageT>{true, static_cast<StorageT>(value)});
        }
    } else {
        for (int i = 0; i < 18; ++i) {
            Cell<StorageT> cell{true, StorageT{}};
            if (i % 6 == 5) {
                cell.valid = false;
            } else if (i % 6 == 4) {
                cell.value = StorageT{1};
            }
            rows.push_back(cell);
        }
        for (int value = 2; value <= 7; ++value) {
            rows.push_back(Cell<StorageT>{true, static_cast<StorageT>(value)});
        }
    }
    return rows;
}

template <typename StorageT>
void
RunLifecycle(DataType logical, int64_t cardinality) {
    const auto rows = LowHighRows<StorageT>();
    milvus::index::HybridGrowingScalarOptions options{
        .build_threshold = 4, .cardinality_limit = cardinality, .publish_window_rows = 8};
    Index<StorageT> index(logical, options, SourceOf<StorageT>(rows, nullptr));
    const bool expect_pattern = std::is_same_v<StorageT, std::string>;
    int bitmap_publishes = 0;
    bool saw_sort = false;
    int64_t previous_covered = 0;
    std::optional<milvus::index::GrowingIndexSnapshotPin> first_pin;
    int64_t first_covered = 0;

    for (int64_t end = 3; end <= static_cast<int64_t>(rows.size()); end += 3) {
        AppendRange(index, rows, end - 3, end);
        auto pin = index.PinSnapshot();
        if (!pin) {
            EXPECT_EQ(index.phase(), Index<StorageT>::Phase::kCold);
            EXPECT_EQ(index.PublishedEnd(), 0);
            continue;
        }
        EXPECT_EQ(index.PublishedEnd(), pin.CoveredRowEnd());
        EXPECT_GE(pin.CoveredRowEnd(), previous_covered);
        if (index.phase() == Index<StorageT>::Phase::kBitmap) {
            EXPECT_LT(index.DistinctCount(), cardinality);
            if (pin.CoveredRowEnd() != previous_covered) {
                ++bitmap_publishes;
            }
        } else {
            EXPECT_EQ(index.phase(), Index<StorageT>::Phase::kSort);
            EXPECT_GE(index.DistinctCount(), cardinality);
            saw_sort = true;
        }
        CheckSnapshot(index, pin, rows, expect_pattern);
        if (!first_pin.has_value()) {
            first_pin = pin;
            first_covered = pin.CoveredRowEnd();
        } else {
            EXPECT_EQ(first_pin->CoveredRowEnd(), first_covered);
        }
        previous_covered = pin.CoveredRowEnd();
    }

    const auto before_flush = index.PublishedEnd();
    index.CommitIfNeeded();
    EXPECT_EQ(index.PublishedEnd(), before_flush);
    index.Flush();
    EXPECT_EQ(index.AcceptedEnd(), static_cast<int64_t>(rows.size()));
    EXPECT_EQ(index.PublishedEnd(), static_cast<int64_t>(rows.size()));
    auto flushed = index.PinSnapshot();
    CheckSnapshot(index, flushed, rows, expect_pattern);
    EXPECT_GE(bitmap_publishes, 2);
    EXPECT_TRUE(saw_sort);
    EXPECT_EQ(index.phase(), Index<StorageT>::Phase::kSort);
    ASSERT_TRUE(first_pin.has_value());
    CheckSnapshot(index, *first_pin, rows, expect_pattern);

    const auto accepted = index.AcceptedEnd();
    AppendRange(index, rows, 0, accepted);
    EXPECT_EQ(index.AcceptedEnd(), accepted);
    CheckSnapshot(index, index.PinSnapshot(), rows, expect_pattern);
}

}  // namespace

// Optimization regressions: keep the stored representation proportional to
// the dictionary and postings, rather than the repeated string payload.
TEST(HybridGrowingScalarIndex, StringDictionaryCompactsDuplicatePayloads) {
    std::vector<Cell<std::string>> rows;
    for (size_t i = 0; i < 20000; ++i) {
        rows.push_back({true, i % 3 == 0 ? "" : std::string(160, 'a' + i % 2)});
    }
    Index<std::string> index(DataType::VARCHAR,
                             {.build_threshold = 1,
                              .cardinality_limit = 1,
                              .publish_window_rows = 1024},
                             SourceOf<std::string>(rows, nullptr));
    AppendRange(index, rows, 0, rows.size());
    EXPECT_EQ(index.phase(), Index<std::string>::Phase::kSort);
    EXPECT_LT(index.MemoryUsage(), rows.size() * 5);
    CheckSnapshot(index, index.PinSnapshot(), rows, true);
}

TEST(HybridGrowingScalarIndex, BitmapCompressesContiguousPostings) {
    std::vector<Cell<int64_t>> rows(3 * 65536, {true, 7});
    Index<int64_t> index(DataType::INT64,
                         {.build_threshold = 1,
                          .cardinality_limit = 4,
                          .publish_window_rows = 65536},
                         SourceOf<int64_t>(rows, nullptr));
    AppendRange(index, rows, 0, rows.size());
    EXPECT_LT(index.MemoryUsage(), 1024);
    const auto pin = index.PinSnapshot();
    const auto& reader =
        dynamic_cast<const milvus::index::IScalarPredicateReader<int64_t>&>(
            pin.Reader());
    const int64_t key = 7;
    EXPECT_EQ(reader.In(1, &key).count(), rows.size());
    EXPECT_EQ(reader.NotIn(1, &key).count(), 0);
}
TEST(HybridGrowingScalarIndex, RoaringWordsPreserveViewBoundaries) {
    roaring::Roaring posting;
    for (uint32_t row : {0, 1, 63, 64, 1000, 65535}) {
        posting.add(row);
    }
    for (uint32_t row = 65536; row < 2 * 65536; row += 2) {
        posting.add(row);
    }
    posting.addRange(2 * 65536 + 3, 3 * 65536);
    posting.runOptimize();
    const auto& containers = posting.roaring.high_low_container;
    ASSERT_EQ(containers.size, 3);
    EXPECT_EQ(containers.typecodes[0], ARRAY_CONTAINER_TYPE);
    EXPECT_EQ(containers.typecodes[1], BITSET_CONTAINER_TYPE);
    EXPECT_EQ(containers.typecodes[2], RUN_CONTAINER_TYPE);
    posting.setCopyOnWrite(true);
    const auto shared = posting;
    EXPECT_EQ(shared.roaring.high_low_container.typecodes[0],
              SHARED_CONTAINER_TYPE);
    for (size_t offset : {0, 1, 7, 63, 64, 65}) {
        for (size_t size :
             {0, 1, 63, 64, 65, 65535, 65536, 65537, 196591, 196608, 196631}) {
            for (bool clear : {false, true}) {
                TargetBitmap bitmap(offset + size + 67, false);
                for (size_t i = 0; i < bitmap.size(); ++i) {
                    bitmap[i] = i % 5 == 0;
                }
                auto view = bitmap.view(offset, size);
                if (clear) {
                    milvus::index::growing_detail::AndNotRoaringInto(view,
                                                                     shared);
                } else {
                    milvus::index::growing_detail::OrRoaringInto(view, shared);
                }
                for (size_t i = 0; i < bitmap.size(); ++i) {
                    bool expected = i % 5 == 0;
                    if (i >= offset && i - offset < size &&
                        shared.contains(i - offset)) {
                        expected = !clear;
                    }
                    ASSERT_EQ(bool(bitmap[i]), expected)
                        << "offset=" << offset << " size=" << size
                        << " row=" << i << " clear=" << clear;
                }
            }
        }
    }
}

TEST(HybridGrowingScalarIndex, BitmapMultiKeyReversePreservesNullAndNan) {
    std::vector<Cell<double>> rows(200003);
    const double nan = std::numeric_limits<double>::quiet_NaN();
    for (size_t i = 0; i < rows.size(); ++i) {
        rows[i] = {
            i % 997 != 0,
            i % 991 == 0 ? nan : double(i % 20 < 18 ? i % 2 : 2 + i % 2)};
    }
    Index<double> index(DataType::DOUBLE,
                        {.build_threshold = 1,
                         .cardinality_limit = 32,
                         .publish_window_rows = 4096},
                        SourceOf<double>(rows, nullptr));
    for (size_t begin = 0; begin < rows.size(); begin += 4096) {
        AppendRange(index, rows, begin, std::min(begin + 4096, rows.size()));
    }
    index.Flush();
    const auto pin = index.PinSnapshot();
    const auto& reader =
        dynamic_cast<const milvus::index::IScalarPredicateReader<double>&>(
            pin.Reader());
    for (const std::vector<double>& keys :
         {std::vector<double>{1, 0, 1, nan, 100}, {3}, {nan}, {}}) {
        const auto contains = [&](const Cell<double>& cell) {
            return std::any_of(keys.begin(), keys.end(), [&](double key) {
                return cell.value == key;
            });
        };
        ExpectBits(reader.In(keys.size(), keys.data()),
                   ExpectWhere(rows, rows.size(), contains),
                   "bitmap multi In");
        ExpectBits(
            reader.NotIn(keys.size(), keys.data()),
            ExpectWhere(rows,
                        rows.size(),
                        [&](const auto& cell) { return !contains(cell); }),
            "bitmap multi NotIn");
    }
}

TEST(HybridGrowingScalarIndex, StringDictionaryMergesAndPatternPrefilters) {
    const std::vector<std::string> values = {"",
                                             "a%b_tail",
                                             "a_b\\tail",
                                             "alphaXYZbeta",
                                             "foo",
                                             "afoo",
                                             "bar",
                                             "αβ-tail",
                                             std::string("x\0y", 3),
                                             "unmatched",
                                             "a\\end",
                                             "line\nbreak"};
    const std::vector<std::pair<std::string, PatternOp>> patterns = {
        {R"(a\%b%)", PatternOp::Match},
        {R"(a\_b\\%)", PatternOp::Match},
        {"%XYZ%", PatternOp::Match},
        {"_", PatternOp::Match},
        {"%", PatternOp::Match},
        {"", PatternOp::Match},
        {"", PatternOp::PrefixMatch},
        {"a", PatternOp::PrefixMatch},
        {"", PatternOp::InnerMatch},
        {"XYZ", PatternOp::InnerMatch},
        {"tail", PatternOp::PostfixMatch},
        {"alpha.*beta", PatternOp::RegexMatch},
        {"foo|bar", PatternOp::RegexMatch},
        {"(?i)FOO", PatternOp::RegexMatch},
        {R"(\Bfoo|bar)", PatternOp::RegexMatch},
        {"", PatternOp::RegexMatch},
        {".*", PatternOp::RegexMatch},
        {"a?", PatternOp::RegexMatch},
        {R"(x\x00y)", PatternOp::RegexMatch}};
    for (int64_t limit : {1, 100}) {
        std::vector<Cell<std::string>> rows;
        for (size_t i = 0; i < 10003; ++i) {
            rows.push_back({i % 29 != 0, values[i % values.size()]});
        }
        Index<std::string> index(DataType::VARCHAR,
                                 {.build_threshold = 1,
                                  .cardinality_limit = limit,
                                  .publish_window_rows = 257},
                                 SourceOf<std::string>(rows, nullptr));
        for (size_t begin = 0; begin < rows.size(); begin += 257) {
            AppendRange(index, rows, begin, std::min(begin + 257, rows.size()));
        }
        index.Flush();
        const auto pin = index.PinSnapshot();
        CheckSnapshot(index, pin, rows, true);
        const auto& reader =
            dynamic_cast<const milvus::index::IPatternMatchReader&>(
                pin.Reader());
        for (const auto& [pattern, op] : patterns) {
            const auto expected =
                ExpectWhere(rows, rows.size(), [&](const auto& cell) {
                    const std::string_view value = cell.value;
                    switch (op) {
                        case PatternOp::Match:
                            return milvus::LikePatternMatcher(pattern)(value);
                        case PatternOp::RegexMatch:
                            return milvus::PartialRegexMatcher(pattern)(value);
                        case PatternOp::InnerMatch:
                            return value.find(pattern) !=
                                   std::string_view::npos;
                        case PatternOp::PostfixMatch:
                            return value.ends_with(pattern);
                        case PatternOp::PrefixMatch:
                            return value.starts_with(pattern);
                    }
                    return false;
                });
            ExpectBits(reader.PatternMatch(pattern, op), expected, pattern);
        }
    }
}

TEST(HybridGrowingScalarIndex, StringDictionaryAllUniqueAcrossRuns) {
    std::vector<Cell<std::string>> rows;
    for (size_t i = 0; i < 4099; ++i) {
        rows.push_back({true, "key_" + std::to_string(100000 + i)});
    }
    rows[17].valid = false;
    Index<std::string> index(DataType::VARCHAR,
                             {.build_threshold = 1,
                              .cardinality_limit = 1,
                              .publish_window_rows = 128},
                             SourceOf<std::string>(rows, nullptr));
    for (size_t begin = 0; begin < rows.size(); begin += 128) {
        AppendRange(index, rows, begin, std::min(begin + 128, rows.size()));
    }
    index.Flush();
    const auto pin = index.PinSnapshot();
    const auto& reader = dynamic_cast<
        const milvus::index::IScalarPredicateReader<std::string_view>&>(
        pin.Reader());
    const std::string_view keys[] = {rows.front().value,
                                     rows.back().value,
                                     rows[2048].value,
                                     rows[2048].value};
    EXPECT_EQ(reader.In(4, keys).count(), 3);
    EXPECT_EQ(reader.NotIn(4, keys).count(), rows.size() - 4);
    ExpectBits(
        reader.Range(keys[0], true, keys[2], false),
        ExpectWhere(rows,
                    rows.size(),
                    [&](const auto& cell) { return cell.value < keys[2]; }),
        "unique range");
    const auto& patterns =
        dynamic_cast<const milvus::index::IPatternMatchReader&>(pin.Reader());
    EXPECT_EQ(patterns.PatternMatch("10000", PatternOp::InnerMatch).count(), 10);
    EXPECT_EQ(patterns.PatternMatch(R"(key\_10000%)", PatternOp::Match).count(), 10);
    EXPECT_EQ(patterns.PatternMatch(".*", PatternOp::RegexMatch).count(), rows.size() - 1);
}
// End optimization regressions.

TEST(HybridGrowingScalarIndex, RejectsNonPositiveOptions) {
    auto source = [](int64_t, int64_t, const Index<int64_t>::VisitFn&) {
    };
    milvus::index::HybridGrowingScalarOptions bad{.build_threshold = 0};
    EXPECT_THROW(Index<int64_t>(DataType::INT64, bad, source), SegcoreError);
    bad.build_threshold = 1;
    bad.cardinality_limit = 0;
    EXPECT_THROW(Index<int64_t>(DataType::INT64, bad, source), SegcoreError);
    bad.cardinality_limit = 1;
    bad.publish_window_rows = -1;
    EXPECT_THROW(Index<int64_t>(DataType::INT64, bad, source), SegcoreError);
    EXPECT_THROW(Index<int64_t>(DataType::INT64,
                                {.build_threshold = 1,
                                 .cardinality_limit = 1,
                                 .publish_window_rows = 1},
                                nullptr),
                 SegcoreError);
}

TEST(HybridGrowingScalarIndex, ConfigKnobsRejectNonPositive) {
    auto& config = milvus::segcore::SegcoreConfig::default_config();
    milvus::segcore::ScopedSegcoreConfigRestore restore(config);
    EXPECT_THROW(config.set_growing_scalar_index_build_threshold(0),
                 SegcoreError);
    EXPECT_THROW(config.set_growing_scalar_index_cardinality_limit(-5),
                 SegcoreError);
    EXPECT_THROW(config.set_growing_scalar_index_publish_window_rows(0),
                 SegcoreError);
    EXPECT_FALSE(config.get_enable_growing_scalar_index());
}

TEST(HybridGrowingScalarIndex, ColdStartAndPartialWindow) {
    std::vector<Cell<int64_t>> rows(6, Cell<int64_t>{true, 1});
    rows[1].valid = false;
    Index<int64_t> index(DataType::INT64,
                         {.build_threshold = 4,
                          .cardinality_limit = 3,
                          .publish_window_rows = 8},
                         SourceOf<int64_t>(rows, nullptr));
    AppendRange(index, rows, 0, 1);
    EXPECT_EQ(index.phase(), Index<int64_t>::Phase::kCold);
    EXPECT_EQ(index.AcceptedEnd(), 1);
    EXPECT_EQ(index.PublishedEnd(), 0);
    EXPECT_EQ(index.MemoryUsage(), 0);
    EXPECT_FALSE(index.PinSnapshot());
    AppendRange(index, rows, 1, 2);
    EXPECT_EQ(index.AcceptedEnd(), 2);
    EXPECT_GT(index.MemoryUsage(), 0);
    EXPECT_FALSE(index.PinSnapshot());
    index.CommitIfNeeded();
    index.Flush();
    EXPECT_FALSE(index.PinSnapshot());
    EXPECT_EQ(index.phase(), Index<int64_t>::Phase::kCold);

    AppendRange(index, rows, 2, 3);
    EXPECT_FALSE(index.PinSnapshot());

    AppendRange(index, rows, 3, 6);
    EXPECT_EQ(index.phase(), Index<int64_t>::Phase::kBitmap);
    EXPECT_EQ(index.DistinctCount(), 1);
    EXPECT_EQ(index.PublishedEnd(), 6);
    ASSERT_TRUE(index.PinSnapshot());
    CheckSnapshot(index, index.PinSnapshot(), rows, false);

    std::vector<Cell<int64_t>> more = rows;
    more.push_back(Cell<int64_t>{true, 1});
    more.push_back(Cell<int64_t>{true, 1});
    // The source above captured `rows`, so keep the unpublished tail there.
    rows.push_back(Cell<int64_t>{true, 1});
    rows.push_back(Cell<int64_t>{true, 1});
    AppendRange(index, rows, 6, 8);
    EXPECT_EQ(index.PublishedEnd(), 6);
    index.CommitIfNeeded();
    EXPECT_EQ(index.PublishedEnd(), 6);
    index.Flush();
    EXPECT_EQ(index.PublishedEnd(), 8);
    EXPECT_EQ(index.phase(), Index<int64_t>::Phase::kBitmap);
    CheckSnapshot(index, index.PinSnapshot(), rows, false);
}

TEST(HybridGrowingScalarIndex, AllNullStaysBitmap) {
    std::vector<Cell<int32_t>> rows(8, Cell<int32_t>{false, 0});
    Index<int32_t> index(DataType::INT32,
                         {.build_threshold = 4,
                          .cardinality_limit = 2,
                          .publish_window_rows = 8},
                         SourceOf<int32_t>(rows, nullptr));
    AppendRange(index, rows, 0, 4);
    EXPECT_EQ(index.phase(), Index<int32_t>::Phase::kBitmap);
    EXPECT_EQ(index.DistinctCount(), 0);
    CheckSnapshot(index, index.PinSnapshot(), rows, false);
    AppendRange(index, rows, 4, 8);
    index.Flush();
    EXPECT_EQ(index.phase(), Index<int32_t>::Phase::kBitmap);
    CheckSnapshot(index, index.PinSnapshot(), rows, false);
}

TEST(HybridGrowingScalarIndex, BoolSwitchesOnlyAtSecondValue) {
    std::vector<Cell<bool>> rows(8, Cell<bool>{true, false});
    Index<bool> stay(DataType::BOOL,
                     {.build_threshold = 4,
                      .cardinality_limit = 3,
                      .publish_window_rows = 4},
                     SourceOf<bool>(rows, nullptr));
    rows[4].value = true;
    rows[5].value = true;
    AppendRange(stay, rows, 0, 8);
    EXPECT_EQ(stay.phase(), Index<bool>::Phase::kBitmap);
    EXPECT_EQ(stay.DistinctCount(), 2);
    CheckSnapshot(stay, stay.PinSnapshot(), rows, false);

    Index<bool> switching(DataType::BOOL,
                          {.build_threshold = 4,
                           .cardinality_limit = 2,
                           .publish_window_rows = 8},
                          SourceOf<bool>(rows, nullptr));
    AppendRange(switching, rows, 0, 4);
    EXPECT_EQ(switching.phase(), Index<bool>::Phase::kBitmap);
    EXPECT_EQ(switching.DistinctCount(), 1);
    AppendRange(switching, rows, 4, 8);
    EXPECT_EQ(switching.phase(), Index<bool>::Phase::kSort);
    EXPECT_GE(switching.DistinctCount(), 2);
    CheckSnapshot(switching, switching.PinSnapshot(), rows, false);
    AppendRange(switching, rows, 0, 8);
    EXPECT_EQ(switching.phase(), Index<bool>::Phase::kSort);
}

TEST(HybridGrowingScalarIndex, NumericLifecycles) {
    RunLifecycle<int8_t>(DataType::INT8, 4);
    RunLifecycle<int16_t>(DataType::INT16, 4);
    RunLifecycle<int32_t>(DataType::INT32, 4);
    RunLifecycle<int64_t>(DataType::INT64, 4);
    RunLifecycle<int64_t>(DataType::TIMESTAMPTZ, 4);
    RunLifecycle<float>(DataType::FLOAT, 4);
    RunLifecycle<double>(DataType::DOUBLE, 4);
}

TEST(HybridGrowingScalarIndex, StringLifecycleOwnsKeys) {
    RunLifecycle<std::string>(DataType::VARCHAR, 6);
    RunLifecycle<std::string>(DataType::STRING, 6);

    std::vector<Cell<std::string>> rows = {
        {true, "alpha"}, {true, "beta"}, {true, "alpha"}, {true, "beta"}};
    Index<std::string> index(DataType::VARCHAR,
                             {.build_threshold = 4,
                              .cardinality_limit = 4,
                              .publish_window_rows = 8},
                             SourceOf<std::string>(rows, nullptr));
    AppendRange(index, rows, 0, 4);
    auto pin = index.PinSnapshot();
    for (auto& row : rows) {
        row.value = "zzzz-overwritten";
    }
    CheckSnapshot(index, pin, std::vector<Cell<std::string>>{{true, "alpha"},
                                                             {true, "beta"},
                                                             {true, "alpha"},
                                                             {true, "beta"}},
                  true);
    auto* pred =
        dynamic_cast<const milvus::index::IScalarPredicateReader<std::string_view>*>(
            &pin.Reader());
    ASSERT_NE(pred, nullptr);
    const std::string_view overwritten("zzzz-overwritten");
    auto hit = pred->In(1, &overwritten);
    EXPECT_TRUE(hit.none());
}

TEST(HybridGrowingScalarIndex, NumericSnapshotSurvivesSourceOverwrite) {
    std::vector<Cell<int64_t>> rows(4, Cell<int64_t>{true, 1});
    Index<int64_t> index(DataType::INT64,
                         {.build_threshold = 4,
                          .cardinality_limit = 4,
                          .publish_window_rows = 8},
                         SourceOf<int64_t>(rows, nullptr));
    AppendRange(index, rows, 0, 4);
    auto pin = index.PinSnapshot();
    for (auto& row : rows) {
        row.value = 9;
    }
    CheckSnapshot(index, pin,
                  std::vector<Cell<int64_t>>(4, Cell<int64_t>{true, 1}),
                  false);
}

TEST(HybridGrowingScalarIndex, GapAndPublishFaultAreRetrySafe) {
    std::vector<Cell<int64_t>> rows(8, Cell<int64_t>{true, 1});
    Index<int64_t> index(DataType::INT64,
                         {.build_threshold = 4,
                          .cardinality_limit = 4,
                          .publish_window_rows = 8},
                         SourceOf<int64_t>(rows, nullptr));
    EXPECT_THROW(AppendRange(index, rows, 1, 2), SegcoreError);
    EXPECT_EQ(index.AcceptedEnd(), 0);
    AppendRange(index, rows, 0, 4);
    EXPECT_EQ(index.AcceptedEnd(), 4);
    EXPECT_THROW(AppendRange(index, rows, 5, 6), SegcoreError);
    EXPECT_EQ(index.AcceptedEnd(), 4);
    EXPECT_EQ(index.PublishedEnd(), 4);
    auto pin = index.PinSnapshot();
    ASSERT_TRUE(pin);
    EXPECT_EQ(pin.CoveredRowEnd(), 4);

    Index<int64_t> faulted(DataType::INT64,
                           {.build_threshold = 4,
                            .cardinality_limit = 4,
                            .publish_window_rows = 8},
                           SourceOf<int64_t>(rows, nullptr));
    faulted.ArmPublishFaultsForTest(1);
    EXPECT_THROW(AppendRange(faulted, rows, 0, 4), SegcoreError);
    EXPECT_EQ(faulted.AcceptedEnd(), 4);
    EXPECT_EQ(faulted.PublishedEnd(), 0);
    EXPECT_FALSE(faulted.PinSnapshot());
    EXPECT_NE(faulted.phase(), Index<int64_t>::Phase::kCold);
    AppendRange(faulted, rows, 0, 4);
    EXPECT_EQ(faulted.PublishedEnd(), 4);
    CheckSnapshot(faulted, faulted.PinSnapshot(), rows, false);

    Index<int64_t> owed(DataType::INT64,
                        {.build_threshold = 4,
                         .cardinality_limit = 4,
                         .publish_window_rows = 8},
                        SourceOf<int64_t>(rows, nullptr));
    owed.ArmPublishFaultsForTest(1);
    EXPECT_THROW(AppendRange(owed, rows, 0, 4), SegcoreError);
    owed.CommitIfNeeded();
    EXPECT_EQ(owed.PublishedEnd(), 4);
    CheckSnapshot(owed, owed.PinSnapshot(), rows, false);
}

TEST(HybridGrowingScalarIndex, ThrowingSourceDoesNotCommit) {
    std::vector<Cell<int64_t>> rows(8, Cell<int64_t>{true, 0});
    rows[4].value = 1;
    rows[5].value = 2;
    bool boom = false;
    Index<int64_t> cold(DataType::INT64,
                        {.build_threshold = 4,
                         .cardinality_limit = 3,
                         .publish_window_rows = 8},
                        SourceOf<int64_t>(rows, &boom));
    boom = true;
    AppendRange(cold, rows, 0, 3);
    EXPECT_EQ(cold.AcceptedEnd(), 3);
    EXPECT_EQ(cold.phase(), Index<int64_t>::Phase::kCold);
    EXPECT_THROW(AppendRange(cold, rows, 3, 6), std::bad_alloc);
    EXPECT_EQ(cold.AcceptedEnd(), 3);
    EXPECT_EQ(cold.phase(), Index<int64_t>::Phase::kCold);
    EXPECT_FALSE(cold.PinSnapshot());
    boom = false;
    AppendRange(cold, rows, 3, 6);
    EXPECT_EQ(cold.AcceptedEnd(), 6);
    EXPECT_EQ(cold.PublishedEnd(), 6);
    CheckSnapshot(cold, cold.PinSnapshot(), rows, false);

    bool switch_boom = false;
    Index<int64_t> bitmap(DataType::INT64,
                          {.build_threshold = 4,
                           .cardinality_limit = 3,
                           .publish_window_rows = 8},
                          SourceOf<int64_t>(rows, &switch_boom));
    AppendRange(bitmap, rows, 0, 4);
    EXPECT_EQ(bitmap.phase(), Index<int64_t>::Phase::kBitmap);
    switch_boom = true;
    EXPECT_THROW(AppendRange(bitmap, rows, 4, 6), std::bad_alloc);
    EXPECT_EQ(bitmap.AcceptedEnd(), 4);
    EXPECT_EQ(bitmap.phase(), Index<int64_t>::Phase::kBitmap);
    switch_boom = false;
    AppendRange(bitmap, rows, 4, 6);
    EXPECT_EQ(bitmap.phase(), Index<int64_t>::Phase::kSort);
    EXPECT_GE(bitmap.DistinctCount(), 3);
    CheckSnapshot(bitmap, bitmap.PinSnapshot(), rows, false);
}

TEST(HybridGrowingScalarIndex, PinStaysStableWhileAppending) {
    std::vector<Cell<int64_t>> rows(64, Cell<int64_t>{true, 1});
    Index<int64_t> index(DataType::INT64,
                         {.build_threshold = 4,
                          .cardinality_limit = 8,
                          .publish_window_rows = 8},
                         SourceOf<int64_t>(rows, nullptr));
    AppendRange(index, rows, 0, 8);
    auto pin = index.PinSnapshot();
    ASSERT_TRUE(pin);
    std::atomic<bool> failed{false};
    std::thread writer([&]() {
        try {
            for (int64_t end = 16; end <= 64; end += 8) {
                AppendRange(index, rows, end - 8, end);
            }
        } catch (...) {
            failed.store(true);
        }
    });
    for (int i = 0; i < 100; ++i) {
        auto* pred =
            dynamic_cast<const milvus::index::IScalarPredicateReader<int64_t>*>(
                &pin.Reader());
        auto* nulls =
            dynamic_cast<const milvus::index::INullReader*>(&pin.Reader());
        ASSERT_NE(pred, nullptr);
        ASSERT_NE(nulls, nullptr);
        const int64_t one = 1;
        auto equal = pred->Range(one, CompareOp::Equal);
        auto valid = nulls->IsNotNull();
        ASSERT_EQ(equal.size(), 8);
        ASSERT_EQ(valid.size(), 8);
        EXPECT_TRUE(equal.all());
        EXPECT_TRUE(valid.all());
        EXPECT_EQ(pin.CoveredRowEnd(), 8);
    }
    writer.join();
    EXPECT_FALSE(failed.load());
    EXPECT_EQ(pin.CoveredRowEnd(), 8);
    auto* pred =
        dynamic_cast<const milvus::index::IScalarPredicateReader<int64_t>*>(
            &pin.Reader());
    const int64_t one = 1;
    EXPECT_TRUE(pred->Range(one, CompareOp::Equal).all());

    {
        Index<int64_t> owned(DataType::INT64,
                             {.build_threshold = 4,
                              .cardinality_limit = 4,
                              .publish_window_rows = 4},
                             SourceOf<int64_t>(rows, nullptr));
        AppendRange(owned, rows, 0, 4);
        pin = owned.PinSnapshot();
    }
    auto* survived =
        dynamic_cast<const milvus::index::IScalarPredicateReader<int64_t>*>(
            &pin.Reader());
    ASSERT_NE(survived, nullptr);
    EXPECT_TRUE(survived->Range(one, CompareOp::Equal).all());
}

namespace {

milvus::IndexMetaPtr
MetaFor(std::initializer_list<std::pair<FieldId, std::string>> fields) {
    std::map<FieldId, milvus::FieldIndexMeta> metas;
    for (const auto& [field, type] : fields) {
        std::map<std::string, std::string> params{
            {knowhere::meta::INDEX_TYPE, type}};
        std::map<std::string, std::string> type_params;
        metas.emplace(field,
                      milvus::FieldIndexMeta(
                          field, std::move(params), std::move(type_params)));
    }
    return std::make_shared<milvus::CollectionIndexMeta>(1024, std::move(metas));
}

struct QueryBits {
    TargetBitmap data;
    TargetBitmap valid;
};

QueryBits
EvalBits(const milvus::segcore::SegmentInternalInterface* segment,
         const std::shared_ptr<milvus::expr::ITypeExpr>& expr,
         int64_t active_count,
         uint64_t timestamp) {
    auto plan = milvus::test::CreateRetrievePlanByExpr(expr);
    auto fragment = milvus::plan::PlanFragment(plan);
    auto query_context = std::make_shared<milvus::exec::QueryContext>(
        ::DEAFULT_QUERY_ID,
        segment,
        active_count,
        timestamp,
        0,
        0,
        milvus::query::PlanOptions(),
        std::make_shared<milvus::exec::QueryConfig>(),
        nullptr,
        std::unordered_map<std::string,
                           std::shared_ptr<milvus::exec::BaseConfig>>(),
        0);
    query_context->set_read_snapshot(segment->CaptureReadSnapshot());
    auto row =
        milvus::query::ExecPlanNodeVisitor::ExecuteTask(fragment, query_context);
    auto column = milvus::query::GetColumnVectorForTest(row->childrens()[0]);
    EXPECT_NE(column, nullptr);
    QueryBits bits;
    bits.data.resize(column->size(), false);
    bits.valid.resize(column->size(), false);
    milvus::BitsetTypeView view(column->GetRawData(), column->size());
    for (size_t i = 0; i < column->size(); ++i) {
        bits.data[i] = static_cast<bool>(view[i]);
        bits.valid[i] = column->ValidAt(i);
    }
    return bits;
}

void
ExpectSameQuery(const milvus::segcore::SegmentInternalInterface* off,
                const milvus::segcore::SegmentInternalInterface* on,
                const std::shared_ptr<milvus::expr::ITypeExpr>& expr,
                int64_t active_count,
                uint64_t timestamp,
                const std::string& label) {
    auto left = EvalBits(off, expr, active_count, timestamp);
    auto right = EvalBits(on, expr, active_count, timestamp);
    ExpectBits(right.data, [&]() {
        std::vector<char> bits(left.data.size(), 0);
        for (size_t i = 0; i < left.data.size(); ++i) {
            bits[i] = static_cast<bool>(left.data[i]) ? 1 : 0;
        }
        return bits;
    }(), label + " data");
    ExpectBits(right.valid, [&]() {
        std::vector<char> bits(left.valid.size(), 0);
        for (size_t i = 0; i < left.valid.size(); ++i) {
            bits[i] = static_cast<bool>(left.valid[i]) ? 1 : 0;
        }
        return bits;
    }(), label + " valid");
    EXPECT_EQ(right.data.size(), static_cast<size_t>(active_count)) << label;
}

proto::plan::GenericValue
LitInt(int64_t value) {
    proto::plan::GenericValue out;
    out.set_int64_val(value);
    return out;
}

proto::plan::GenericValue
LitFloat(double value) {
    proto::plan::GenericValue out;
    out.set_float_val(value);
    return out;
}

proto::plan::GenericValue
LitBool(bool value) {
    proto::plan::GenericValue out;
    out.set_bool_val(value);
    return out;
}

proto::plan::GenericValue
LitString(const std::string& value) {
    proto::plan::GenericValue out;
    out.set_string_val(value);
    return out;
}

std::shared_ptr<milvus::expr::UnaryRangeFilterExpr>
Unary(FieldId field,
      DataType type,
      proto::plan::OpType op,
      const proto::plan::GenericValue& value) {
    return std::make_shared<milvus::expr::UnaryRangeFilterExpr>(
        milvus::expr::ColumnInfo(field, type, {}, true), op, value);
}

std::shared_ptr<milvus::expr::ITypeExpr>
NotOf(const std::shared_ptr<milvus::expr::ITypeExpr>& child) {
    return std::make_shared<milvus::expr::LogicalUnaryExpr>(
        milvus::expr::LogicalUnaryExpr::OpType::LogicalNot, child);
}

void
InsertGenerated(milvus::segcore::SegmentGrowing* segment,
                const milvus::segcore::GeneratedData& data) {
    const auto rows = static_cast<int64_t>(data.row_ids_.size());
    const auto offset = segment->PreInsert(rows);
    segment->Insert(offset,
                    rows,
                    data.row_ids_.data(),
                    data.timestamps_.data(),
                    std::make_shared<milvus::InsertRecordProto>(*data.SharedRaw()));
}

proto::schema::FieldData*
FindField(milvus::InsertRecordProto& proto, FieldId field) {
    for (int i = 0; i < proto.fields_data_size(); ++i) {
        if (proto.fields_data(i).field_id() == field.get()) {
            return proto.mutable_fields_data(i);
        }
    }
    return nullptr;
}

struct Pair {
    std::unique_ptr<milvus::segcore::ScopedSegcoreConfigRestore> restore;
    milvus::segcore::SegmentGrowingPtr off;
    milvus::segcore::SegmentGrowingPtr on;
};

Pair
OpenPair(const milvus::SchemaPtr& schema,
         const milvus::IndexMetaPtr& meta,
         int64_t threshold,
         int64_t cardinality,
         int64_t window,
         int64_t chunk) {
    auto& config = milvus::segcore::SegcoreConfig::default_config();
    Pair pair;
    pair.restore =
        std::make_unique<milvus::segcore::ScopedSegcoreConfigRestore>(config);
    config.set_chunk_rows(chunk);
    config.set_growing_scalar_index_build_threshold(threshold);
    config.set_growing_scalar_index_cardinality_limit(cardinality);
    config.set_growing_scalar_index_publish_window_rows(window);
    config.set_enable_growing_scalar_index(false);
    pair.off = milvus::segcore::CreateGrowingSegment(schema, meta, 11, config);
    config.set_enable_growing_scalar_index(true);
    pair.on = milvus::segcore::CreateGrowingSegment(schema, meta, 12, config);
    return pair;
}

void
RunExprMatrix(DataType type, int64_t cardinality) {
    auto schema = std::make_shared<milvus::Schema>();
    auto pk = schema->AddDebugField("pk", DataType::INT64);
    schema->set_primary_field_id(pk);
    auto value = schema->AddDebugField("value", type, true);
    constexpr int64_t N = 32;
    auto dataset = milvus::segcore::DataGen(schema, N, 7, 0, 1, 1, 1, false, false);
    auto* field = FindField(*dataset.raw_, value);
    ASSERT_NE(field, nullptr);
    if (type == DataType::FLOAT || type == DataType::DOUBLE) {
        auto* values = type == DataType::FLOAT
                           ? nullptr
                           : field->mutable_scalars()->mutable_double_data()->mutable_data();
        auto* floats = type == DataType::FLOAT
                           ? field->mutable_scalars()->mutable_float_data()->mutable_data()
                           : nullptr;
        for (int i = 0; i < N; ++i) {
            double number = 1.0;
            if (i == 0) {
                number = std::numeric_limits<double>::quiet_NaN();
            } else if (i % 5 == 0) {
                number = 2.0;
            }
            if (floats != nullptr) {
                floats->Set(i, static_cast<float>(number));
            } else {
                values->Set(i, number);
            }
        }
    } else if (type == DataType::BOOL) {
        auto* values = field->mutable_scalars()->mutable_bool_data()->mutable_data();
        for (int i = 0; i < N; ++i) {
            values->Set(i, (i / 2) % 2 == 0);
        }
    } else if (type == DataType::VARCHAR || type == DataType::STRING) {
        const char* words[] = {"alpha", "alpine", "beta", "alphabet"};
        auto* values = field->mutable_scalars()->mutable_string_data()->mutable_data();
        for (int i = 0; i < N; ++i) {
            *values->Mutable(i) = words[i % 4];
        }
    }
    if (type == DataType::FLOAT || type == DataType::DOUBLE ||
        type == DataType::BOOL || type == DataType::VARCHAR ||
        type == DataType::STRING) {
        auto* valid = milvus::MutableFieldDataRowValidData(field);
        for (int i = 0; i < valid->size(); ++i) {
            valid->Set(i, i % 7 != 6);
        }
    }

    // Term IN's raw filter uses std::binary_search for a chunk shorter than
    // the AVX-512 float lane count (16). That comparison treats NaN as a
    // member of every key list. The growing index excludes NaN, matching the
    // aligned SIMD path. Keep this chunk a multiple of 16.
    auto pair = OpenPair(schema, MetaFor({{value, "STL_SORT"}}), 4, cardinality, 8, 16);
    InsertGenerated(pair.off.get(), dataset);
    InsertGenerated(pair.on.get(), dataset);
    auto on_pin = pair.on->PinGrowingIndex(nullptr, value);
    ASSERT_TRUE(on_pin);
    EXPECT_EQ(on_pin.CoveredRowEnd(), N);
    EXPECT_EQ(on_pin.Reader().ValueType(), type);
    EXPECT_TRUE(on_pin.Reader().Caps().predicate);
    EXPECT_EQ(on_pin.Reader().Caps().pattern_match,
              type == DataType::VARCHAR || type == DataType::STRING);
    EXPECT_FALSE(pair.off->PinGrowingIndex(nullptr, value));

    // Separate the index bitmap from expression post-processing. Row 0 is
    // NaN, row 1 is 1, and row 5 is 2. A hit on row 0 means the index kept
    // the NaN; a miss here means a later IN mismatch is in the expr path.
    auto probe_reader = [&](auto* reader, auto one, auto two, const char* name) {
        ASSERT_NE(reader, nullptr) << name;
        const decltype(one) keys[] = {one, two};
        const auto in_one = reader->In(1, &one);
        const auto in_both = reader->In(2, keys);
        const auto not_one = reader->NotIn(1, &one);
        const auto equal_one =
            reader->Range(one, milvus::index::CompareOp::Equal);
        ASSERT_EQ(in_one.size(), static_cast<size_t>(N));
        EXPECT_FALSE(static_cast<bool>(in_one[0])) << name << " In(1) row 0";
        EXPECT_TRUE(static_cast<bool>(in_one[1])) << name << " In(1) row 1";
        EXPECT_FALSE(static_cast<bool>(in_one[5])) << name << " In(1) row 5";
        EXPECT_FALSE(static_cast<bool>(in_both[0])) << name << " In(1,2) row 0";
        EXPECT_TRUE(static_cast<bool>(in_both[5])) << name << " In(1,2) row 5";
        EXPECT_TRUE(static_cast<bool>(not_one[0])) << name << " NotIn(1) row 0";
        EXPECT_FALSE(static_cast<bool>(equal_one[0]))
            << name << " Equal(1) row 0";
    };
    if (type == DataType::FLOAT) {
        probe_reader(
            dynamic_cast<const milvus::index::IScalarPredicateReader<float>*>(
                &on_pin.Reader()),
            1.0f,
            2.0f,
            "float");
    } else if (type == DataType::DOUBLE) {
        probe_reader(
            dynamic_cast<const milvus::index::IScalarPredicateReader<double>*>(
                &on_pin.Reader()),
            1.0,
            2.0,
            "double");
    }

    const auto active = N;
    const auto ts = milvus::MAX_TIMESTAMP;
    auto compare = [&](const std::shared_ptr<milvus::expr::ITypeExpr>& expr,
                       const std::string& label) {
        ExpectSameQuery(pair.off.get(), pair.on.get(), expr, active, ts, label);
    };
    auto null_expr = std::make_shared<milvus::expr::NullExpr>(
        milvus::expr::ColumnInfo(value, type, {}, true),
        milvus::proto::plan::NullExpr_NullOp_IsNull);
    auto not_null = std::make_shared<milvus::expr::NullExpr>(
        milvus::expr::ColumnInfo(value, type, {}, true),
        milvus::proto::plan::NullExpr_NullOp_IsNotNull);
    compare(null_expr, "IS NULL");
    compare(not_null, "IS NOT NULL");

    proto::plan::GenericValue probe;
    proto::plan::GenericValue other;
    proto::plan::GenericValue low;
    proto::plan::GenericValue high;
    if (type == DataType::BOOL) {
        probe = LitBool(true);
        other = LitBool(false);
        low = LitBool(false);
        high = LitBool(true);
    } else if (type == DataType::FLOAT || type == DataType::DOUBLE) {
        probe = LitFloat(1.0);
        other = LitFloat(2.0);
        low = LitFloat(1.0);
        high = LitFloat(2.0);
    } else if (type == DataType::VARCHAR || type == DataType::STRING) {
        probe = LitString("alpha");
        other = LitString("beta");
        low = LitString("alpha");
        high = LitString("beta");
    } else {
        probe = LitInt(0);
        other = LitInt(2);
        low = LitInt(0);
        high = LitInt(6);
    }
    compare(Unary(value, type, proto::plan::OpType::Equal, probe), "Equal");
    compare(Unary(value, type, proto::plan::OpType::NotEqual, probe), "NotEqual");
    compare(Unary(value, type, proto::plan::OpType::GreaterThan, probe), "GreaterThan");
    compare(Unary(value, type, proto::plan::OpType::LessEqual, probe), "LessEqual");
    compare(NotOf(Unary(value, type, proto::plan::OpType::Equal, probe)), "NOT Equal");
    compare(std::make_shared<milvus::expr::BinaryRangeFilterExpr>(
                milvus::expr::ColumnInfo(value, type, {}, true),
                low,
                high,
                true,
                false),
            "BinaryRange");
    compare(std::make_shared<milvus::expr::TermFilterExpr>(
                milvus::expr::ColumnInfo(value, type, {}, true),
                std::vector<proto::plan::GenericValue>{probe, other}),
            "IN");
    compare(NotOf(std::make_shared<milvus::expr::TermFilterExpr>(
                milvus::expr::ColumnInfo(value, type, {}, true),
                std::vector<proto::plan::GenericValue>{probe})),
            "NOT IN");
    if (type == DataType::FLOAT || type == DataType::DOUBLE) {
        auto nan = LitFloat(std::numeric_limits<double>::quiet_NaN());
        compare(Unary(value, type, proto::plan::OpType::Equal, nan), "Equal NaN");
        compare(Unary(value, type, proto::plan::OpType::NotEqual, nan), "NotEqual NaN");
        compare(std::make_shared<milvus::expr::BinaryRangeFilterExpr>(
                    milvus::expr::ColumnInfo(value, type, {}, true),
                    nan,
                    probe,
                    true,
                    true),
                "NaN range");
    }
    if (type == DataType::VARCHAR || type == DataType::STRING) {
        compare(Unary(value, type, proto::plan::OpType::PrefixMatch, LitString("alp")),
                "Prefix");
        compare(Unary(value, type, proto::plan::OpType::PostfixMatch, LitString("a")),
                "Postfix");
        compare(Unary(value, type, proto::plan::OpType::InnerMatch, LitString("bet")),
                "Inner");
        compare(Unary(value, type, proto::plan::OpType::Match, LitString("a%")), "Like");
        compare(Unary(value, type, proto::plan::OpType::RegexMatch, LitString("alp.*")),
                "Regex");
    }
}

}  // namespace

TEST(HybridGrowingSegment, ExprMatchesRawForBitmapAndSort) {
    const DataType types[] = {DataType::INT64,
                              DataType::INT32,
                              DataType::INT16,
                              DataType::INT8,
                              DataType::FLOAT,
                              DataType::DOUBLE,
                              DataType::BOOL,
                              DataType::VARCHAR,
                              DataType::STRING,
                              DataType::TIMESTAMPTZ};
    for (auto type : types) {
        SCOPED_TRACE(static_cast<int>(type));
        RunExprMatrix(type, 100);
        RunExprMatrix(type, 2);
    }
}

TEST(HybridGrowingSegment, UnpublishedTailAndLowTimestampClip) {
    auto schema = std::make_shared<milvus::Schema>();
    auto pk = schema->AddDebugField("pk", DataType::INT64);
    schema->set_primary_field_id(pk);
    auto value = schema->AddDebugField("value", DataType::INT64, true);
    constexpr int64_t N = 12;
    auto dataset = milvus::segcore::DataGen(schema, N, 3, 0, 1, 1, 1, false, false);
    auto* field = FindField(*dataset.raw_, value);
    auto* values = field->mutable_scalars()->mutable_long_data()->mutable_data();
    auto* valid = milvus::MutableFieldDataRowValidData(field);
    for (int i = 0; i < N; ++i) {
        values->Set(i, i < 4 ? 1 : 7);
        valid->Set(i, i != 1 && i != 5);
    }
    auto tail = OpenPair(schema, MetaFor({{value, "HYBRID"}}), 4, 10, 100, 4);
    InsertGenerated(tail.off.get(), dataset);
    InsertGenerated(tail.on.get(), dataset);
    auto pin = tail.on->PinGrowingIndex(nullptr, value);
    ASSERT_TRUE(pin);
    EXPECT_EQ(pin.CoveredRowEnd(), 4);
    EXPECT_EQ(tail.on->get_active_count(dataset.timestamps_[4]), 5);
    auto equal7 = Unary(value, DataType::INT64, proto::plan::OpType::Equal, LitInt(7));
    auto equal1 = Unary(value, DataType::INT64, proto::plan::OpType::Equal, LitInt(1));
    auto is_null = std::make_shared<milvus::expr::NullExpr>(
        milvus::expr::ColumnInfo(value, DataType::INT64, {}, true),
        milvus::proto::plan::NullExpr_NullOp_IsNull);
    ExpectSameQuery(tail.off.get(), tail.on.get(), equal7, N, milvus::MAX_TIMESTAMP, "tail 7");
    ExpectSameQuery(tail.off.get(), tail.on.get(), equal1, N, milvus::MAX_TIMESTAMP, "tail 1");
    ExpectSameQuery(tail.off.get(),
                    tail.on.get(),
                    NotOf(equal1),
                    N,
                    milvus::MAX_TIMESTAMP,
                    "tail NOT");
    ExpectSameQuery(tail.off.get(), tail.on.get(), is_null, N, milvus::MAX_TIMESTAMP, "tail null");

    auto clip = OpenPair(schema, MetaFor({{value, "BITMAP"}}), 4, 10, 4, 4);
    InsertGenerated(clip.off.get(), dataset);
    InsertGenerated(clip.on.get(), dataset);
    auto full = clip.on->PinGrowingIndex(nullptr, value);
    ASSERT_TRUE(full);
    EXPECT_EQ(full.CoveredRowEnd(), N);
    ExpectSameQuery(clip.off.get(), clip.on.get(), equal7, 5, milvus::MAX_TIMESTAMP, "clip");
    ExpectSameQuery(clip.off.get(),
                    clip.on.get(),
                    is_null,
                    5,
                    dataset.timestamps_[4],
                    "low ts");
    ExpectSameQuery(clip.off.get(),
                    clip.on.get(),
                    NotOf(std::make_shared<milvus::expr::TermFilterExpr>(
                        milvus::expr::ColumnInfo(value, DataType::INT64, {}, true),
                        std::vector<proto::plan::GenericValue>{LitInt(1)})),
                    5,
                    milvus::MAX_TIMESTAMP,
                    "clip NOT IN");
}

TEST(HybridGrowingSegment, ColdFallbackAllNullReopenLoadAndMemory) {
    auto schema = std::make_shared<milvus::Schema>();
    auto pk = schema->AddDebugField("pk", DataType::INT64);
    schema->set_primary_field_id(pk);
    auto value = schema->AddDebugField("value", DataType::INT64, true);
    auto meta = MetaFor({{value, "STL_SORT"}});

    {
        constexpr int64_t N = 8;
        auto dataset = milvus::segcore::DataGen(schema, N, 1, 0, 1, 1, 1, false, false);
        auto cold = OpenPair(schema, meta, 100, 10, 8, 8);
        InsertGenerated(cold.off.get(), dataset);
        InsertGenerated(cold.on.get(), dataset);
        EXPECT_FALSE(cold.on->PinGrowingIndex(nullptr, value));
        ExpectSameQuery(cold.off.get(),
                        cold.on.get(),
                        Unary(value, DataType::INT64, proto::plan::OpType::Equal, LitInt(0)),
                        N,
                        milvus::MAX_TIMESTAMP,
                        "cold");
    }
    {
        constexpr int64_t N = 16;
        auto dataset = milvus::segcore::DataGen(schema, N, 1, 0, 1, 1, 1, false, false);
        auto* valid = milvus::MutableFieldDataRowValidData(FindField(*dataset.raw_, value));
        for (int i = 0; i < valid->size(); ++i) {
            valid->Set(i, false);
        }
        auto all_null = OpenPair(schema, meta, 4, 2, 8, 8);
        InsertGenerated(all_null.off.get(), dataset);
        InsertGenerated(all_null.on.get(), dataset);
        ASSERT_TRUE(all_null.on->PinGrowingIndex(nullptr, value));
        auto is_null = std::make_shared<milvus::expr::NullExpr>(
            milvus::expr::ColumnInfo(value, DataType::INT64, {}, true),
            milvus::proto::plan::NullExpr_NullOp_IsNull);
        ExpectSameQuery(all_null.off.get(),
                        all_null.on.get(),
                        is_null,
                        N,
                        milvus::MAX_TIMESTAMP,
                        "all null");
        ExpectSameQuery(all_null.off.get(),
                        all_null.on.get(),
                        Unary(value, DataType::INT64, proto::plan::OpType::NotEqual, LitInt(0)),
                        N,
                        milvus::MAX_TIMESTAMP,
                        "all null not equal");
    }
    {
        auto v1 = std::make_shared<milvus::Schema>();
        v1->set_schema_version(1);
        auto old_pk = v1->AddDebugField("pk", DataType::INT64);
        v1->set_primary_field_id(old_pk);
        auto added = FieldId(old_pk.get() + 1);
        auto future = MetaFor({{added, "AUTOINDEX"}});
        constexpr int64_t N = 8;
        auto first = milvus::segcore::DataGen(v1, N, 4, 0, 1, 1, 1, false, false);
        auto& config = milvus::segcore::SegcoreConfig::default_config();
        milvus::segcore::ScopedSegcoreConfigRestore restore(config);
        config.set_chunk_rows(4);
        config.set_growing_scalar_index_build_threshold(4);
        config.set_growing_scalar_index_cardinality_limit(10);
        config.set_growing_scalar_index_publish_window_rows(4);
        config.set_enable_growing_scalar_index(false);
        auto off = milvus::segcore::CreateGrowingSegment(v1, future, 21, config);
        InsertGenerated(off.get(), first);
        auto v2 = std::make_shared<milvus::Schema>(*v1);
        v2->set_schema_version(2);
        v2->AddField(milvus::FieldName("value"), added, DataType::INT64, true, std::nullopt);
        off->Reopen(v2);
        EXPECT_FALSE(off->PinGrowingIndex(nullptr, added));
        config.set_enable_growing_scalar_index(true);
        auto on = milvus::segcore::CreateGrowingSegment(v1, future, 22, config);
        InsertGenerated(on.get(), first);
        on->Reopen(v2);
        auto reopened = on->PinGrowingIndex(nullptr, added);
        ASSERT_TRUE(reopened);
        EXPECT_EQ(reopened.CoveredRowEnd(), N);
        EXPECT_EQ(reopened.Reader().ValueType(), DataType::INT64);

        auto second = milvus::segcore::DataGen(v2, N, 5, N, 1, 1, 1, false, false);
        for (auto& id : second.row_ids_) {
            id += N;
        }
        auto* pk_field = FindField(*second.raw_, old_pk);
        auto* pks = pk_field->mutable_scalars()->mutable_long_data()->mutable_data();
        for (int i = 0; i < pks->size(); ++i) {
            pks->Set(i, pks->Get(i) + N);
        }
        InsertGenerated(off.get(), second);
        InsertGenerated(on.get(), second);
        EXPECT_EQ(on->PinGrowingIndex(nullptr, added).CoveredRowEnd(), 2 * N);
        EXPECT_FALSE(off->PinGrowingIndex(nullptr, added));
        ExpectSameQuery(off.get(),
                        on.get(),
                        Unary(added, DataType::INT64, proto::plan::OpType::Equal, LitInt(0)),
                        2 * N,
                        milvus::MAX_TIMESTAMP,
                        "reopen equal");
        ExpectSameQuery(off.get(),
                        on.get(),
                        std::make_shared<milvus::expr::NullExpr>(
                            milvus::expr::ColumnInfo(added, DataType::INT64, {}, true),
                            milvus::proto::plan::NullExpr_NullOp_IsNull),
                        2 * N,
                        milvus::MAX_TIMESTAMP,
                        "reopen null");
    }
    {
        constexpr int64_t N = 16;
        auto dataset = milvus::segcore::DataGen(schema, N, 9, 0, 1, 1, 1, false, false);
        auto loaded = OpenPair(schema, meta, 4, 50, 4, 8);
        auto cm = milvus::storage::RemoteChunkManagerSingleton::GetInstance()
                      .GetRemoteChunkManager();
        auto info = PrepareInsertBinlog(kCollectionID, kPartitionID, kSegmentID, dataset, cm);
        loaded.off->LoadFieldData(info);
        loaded.on->LoadFieldData(info);
        auto pin = loaded.on->PinGrowingIndex(nullptr, value);
        ASSERT_TRUE(pin);
        EXPECT_EQ(pin.CoveredRowEnd(), N);
        EXPECT_FALSE(loaded.off->PinGrowingIndex(nullptr, value));
        ExpectSameQuery(loaded.off.get(),
                        loaded.on.get(),
                        Unary(value, DataType::INT64, proto::plan::OpType::LessEqual, LitInt(4)),
                        N,
                        milvus::MAX_TIMESTAMP,
                        "load");
        ExpectSameQuery(loaded.off.get(),
                        loaded.on.get(),
                        std::make_shared<milvus::expr::NullExpr>(
                            milvus::expr::ColumnInfo(value, DataType::INT64, {}, true),
                            milvus::proto::plan::NullExpr_NullOp_IsNotNull),
                        N,
                        milvus::MAX_TIMESTAMP,
                        "load not null");
    }
    {
        constexpr int64_t N = 32;
        auto dataset = milvus::segcore::DataGen(schema, N, 2, 0, 1, 1, 1, false, false);
        auto usage = OpenPair(schema, meta, 4, 100, 8, 8);
        InsertGenerated(usage.off.get(), dataset);
        InsertGenerated(usage.on.get(), dataset);
        auto* off_impl = dynamic_cast<milvus::segcore::SegmentGrowingImpl*>(usage.off.get());
        auto* on_impl = dynamic_cast<milvus::segcore::SegmentGrowingImpl*>(usage.on.get());
        ASSERT_NE(off_impl, nullptr);
        ASSERT_NE(on_impl, nullptr);
        EXPECT_GT(on_impl->EstimateSegmentResourceUsage().memory_bytes,
                  off_impl->EstimateSegmentResourceUsage().memory_bytes);
    }
}

TEST(HybridGrowingSegment, StagesOnlyScalarIndexTypes) {
    auto& config = milvus::segcore::SegcoreConfig::default_config();
    milvus::segcore::ScopedSegcoreConfigRestore restore(config);
    config.set_enable_interim_segment_index(false);
    config.set_chunk_rows(8);
    config.set_growing_scalar_index_build_threshold(4);
    config.set_growing_scalar_index_cardinality_limit(10);
    config.set_growing_scalar_index_publish_window_rows(4);
    config.set_enable_growing_scalar_index(true);

    auto make_segment = [&](const std::string& index_type, bool index_pk) {
        auto schema = std::make_shared<milvus::Schema>();
        auto pk = schema->AddDebugField("pk", DataType::INT64);
        schema->set_primary_field_id(pk);
        auto value = schema->AddDebugField("value", DataType::INT64, true);
        milvus::IndexMetaPtr meta = index_pk ? MetaFor({{pk, index_type}})
                                             : MetaFor({{value, index_type}});
        auto segment = milvus::segcore::CreateGrowingSegment(schema, meta, 31, config);
        auto dataset = milvus::segcore::DataGen(schema, 8, 1, 0, 1, 1, 1, false, false);
        InsertGenerated(segment.get(), dataset);
        return std::tuple<milvus::segcore::SegmentGrowingPtr, FieldId, FieldId>{
            std::move(segment), pk, value};
    };

    for (const char* type : {"STL_SORT", "STLSORT", "BITMAP", "HYBRID", "AUTOINDEX"}) {
        auto [segment, pk, value] = make_segment(type, false);
        auto pin = segment->PinGrowingIndex(nullptr, value);
        ASSERT_TRUE(pin) << type;
        EXPECT_TRUE(pin.Reader().Caps().predicate) << type;
        EXPECT_FALSE(pin.Reader().Caps().pattern_match) << type;
        EXPECT_FALSE(segment->PinGrowingIndex(nullptr, pk)) << type;
    }
    {
        auto [segment, pk, value] = make_segment("TRIE", false);
        EXPECT_FALSE(segment->PinGrowingIndex(nullptr, value));
        EXPECT_FALSE(segment->PinGrowingIndex(nullptr, pk));
    }
    {
        auto [segment, pk, value] = make_segment("STL_SORT", true);
        EXPECT_FALSE(segment->PinGrowingIndex(nullptr, pk));
        EXPECT_FALSE(segment->PinGrowingIndex(nullptr, value));
    }
    {
        auto schema = std::make_shared<milvus::Schema>();
        auto pk = schema->AddDebugField("pk", DataType::INT64);
        schema->set_primary_field_id(pk);
        auto value = schema->AddDebugField("value", DataType::INT32, true);
        auto vec = schema->AddDebugField(
            "vec", DataType::VECTOR_FLOAT, 4, knowhere::metric::L2);
        auto segment = milvus::segcore::CreateGrowingSegment(
            schema, MetaFor({{value, "AUTOINDEX"}, {vec, "AUTOINDEX"}}), 32, config);
        auto dataset = milvus::segcore::DataGen(schema, 8, 1, 0, 1, 1, 1, false, false);
        InsertGenerated(segment.get(), dataset);
        EXPECT_TRUE(segment->PinGrowingIndex(nullptr, value));
        EXPECT_FALSE(segment->PinGrowingIndex(nullptr, vec));
    }
}

TEST(HybridGrowingSegment, MatchFieldKeepsTantivy) {
    auto& config = milvus::segcore::SegcoreConfig::default_config();
    milvus::segcore::ScopedSegcoreConfigRestore restore(config);
    config.set_chunk_rows(8);
    config.set_growing_scalar_index_build_threshold(4);
    config.set_growing_scalar_index_cardinality_limit(10);
    config.set_growing_scalar_index_publish_window_rows(4);
    config.set_enable_growing_scalar_index(true);
    auto schema = std::make_shared<milvus::Schema>();
    auto pk = schema->AddDebugField("pk", DataType::INT64);
    schema->set_primary_field_id(pk);
    std::map<std::string, std::string> analyzer_params;
    auto text = schema->AddDebugVarcharField(milvus::FieldName("text"),
                                             DataType::VARCHAR,
                                             128,
                                             true,
                                             true,
                                             true,
                                             analyzer_params,
                                             std::nullopt);
    auto segment = milvus::segcore::CreateGrowingSegment(
        schema, MetaFor({{text, "STL_SORT"}}), 41, config);
    auto dataset = milvus::segcore::DataGen(schema, 8, 1, 0, 1, 1, 1, false, false);
    InsertGenerated(segment.get(), dataset);
    auto pin = segment->PinGrowingIndex(nullptr, text);
    ASSERT_TRUE(pin);
    EXPECT_TRUE(pin.Reader().Caps().text_match);
    EXPECT_FALSE(pin.Reader().Caps().predicate);
}
