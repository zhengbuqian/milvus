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

#include "UnaryExpr.h"

#include <folly/executors/CPUThreadPoolExecutor.h>
#include <folly/futures/Future-inl.h>
#include <folly/futures/Future.h>
#include <simdjson.h>
#include <algorithm>
#include <chrono>
#include <cstdint>
#include <functional>
#include <iterator>
#include <limits>
#include <optional>
#include <cctype>
#include <set>
#include <string_view>
#include <unordered_set>
#include <variant>

#include "boost/container/vector.hpp"
#include "boost/cstdint.hpp"
#include "common/bson_view.h"
#include "common/Consts.h"
#include "common/EasyAssert.h"
#include "common/Json.h"
#include "common/ScopedTimer.h"
#include "common/Span.h"
#include "common/Tracer.h"
#include "common/Types.h"
#include "common/type_c.h"
#include "exec/expression/ExprCache.h"
#include "exec/expression/ExprCacheHelper.h"
#include "exec/expression/JsonNumberComparison.h"
#include "index/Families.h"
#include "fmt/core.h"
#include "folly/FBVector.h"
#include "glog/logging.h"
#include "segcore/json_stats/JsonKeyStats.h"
#include "segcore/json_stats/utils.h"
#include "log/Log.h"
#include "monitor/Monitor.h"
#include "opentelemetry/trace/span.h"
#include "prometheus/histogram.h"
#include "segcore/SegmentSealed.h"
#include "storage/MmapManager.h"
#include "storage/Types.h"

namespace milvus {
class SkipIndex;

namespace exec {
VectorPtr
PhyUnaryRangeFilterExpr::ExecRangeVisitorImplJsonPreciseNumeric(
    EvalCtx& context) {
    const auto& bitmap_input = context.get_bitmap_input();
    auto* input = context.get_offset_input();
    auto real_batch_size =
        has_offset_input_ ? input->size() : GetNextBatchSize();
    if (real_batch_size == 0) {
        return nullptr;
    }

    auto res_vec =
        std::make_shared<ColumnVector>(TargetBitmap(real_batch_size, false),
                                       TargetBitmap(real_batch_size, true));
    TargetBitmapView res(res_vec->GetRawData(), real_batch_size);
    TargetBitmapView valid_res(res_vec->GetValidRawData(), real_batch_size);
    auto pointer = milvus::Json::pointer(expr_->column_.nested_path_);
    auto bound = expr_->val_;
    const auto op_type = expr_->op_type_;

    size_t processed_cursor = 0;
    auto execute_sub_batch =
        [ pointer, bound, op_type, &bitmap_input, &
          processed_cursor ]<FilterType filter_type = FilterType::sequential>(
            const milvus::Json* data,
            ValidityView valid_data,
            const int32_t* offsets,
            const int size,
            TargetBitmapView res,
            TargetBitmapView valid_res) {
        if (data == nullptr) {
            processed_cursor += size;
            return;
        }
        ForEachActiveRow(bitmap_input, processed_cursor, size, [&](int i) {
            auto offset = i;
            if constexpr (filter_type == FilterType::random) {
                offset = offsets ? offsets[i] : i;
            }
            if (valid_data && !valid_data[offset]) {
                res[i] = valid_res[i] = false;
                return;
            }

            auto number = ExtractJsonNumberWithUint64DoubleFallback(
                data[offset], pointer);
            if (!number.has_value()) {
                res[i] = valid_res[i] = false;
                return;
            }
            auto comparison = CompareExtractedJsonNumberToBound(*number, bound);
            res[i] = comparison.has_value() &&
                     JsonNumberMatchesOp(*comparison, op_type);
        });
        processed_cursor += size;
    };

    int64_t processed_size;
    if (has_offset_input_) {
        processed_size = ProcessDataByOffsets<milvus::Json>(
            execute_sub_batch, std::nullptr_t{}, input, res, valid_res);
    } else {
        processed_size = ProcessDataByScan<milvus::Json>(
            execute_sub_batch, std::nullptr_t{}, res, valid_res);
    }
    AssertInfo(processed_size == real_batch_size,
               "internal error: expr processed rows {} not equal "
               "expect batch size {}",
               processed_size,
               real_batch_size);
    return res_vec;
}

template <typename ExprValueType>
VectorPtr
PhyUnaryRangeFilterExpr::ExecRangeVisitorImplJson(EvalCtx& context) {
    using GetType =
        std::conditional_t<std::is_same_v<ExprValueType, std::string>,
                           std::string_view,
                           ExprValueType>;
    auto* input = context.get_offset_input();
    const auto& bitmap_input = context.get_bitmap_input();

    if (!has_offset_input_ && exec_path_ == ExprExecPath::JsonStats) {
        milvus::ScopedTimer timer(
            "unary_range_json_by_stats",
            [this](double us) { json_filter_stats_latency_us_ += us; });
        return ExecRangeVisitorImplJsonByStats<ExprValueType>();
    }

    milvus::ScopedTimer timer("unary_range_json_bruteforce", [this](double us) {
        json_filter_bruteforce_latency_us_ += us;
    });

    auto real_batch_size =
        has_offset_input_ ? input->size() : GetNextBatchSize();
    if (real_batch_size == 0) {
        return nullptr;
    }

    if (!arg_inited_) {
        value_arg_.SetValue<ExprValueType>(expr_->val_);
        arg_inited_ = true;
    }
    auto res_vec =
        std::make_shared<ColumnVector>(TargetBitmap(real_batch_size, false),
                                       TargetBitmap(real_batch_size, true));
    TargetBitmapView res(res_vec->GetRawData(), real_batch_size);
    TargetBitmapView valid_res(res_vec->GetValidRawData(), real_batch_size);

    const ExprValueType& val = value_arg_.GetValue<ExprValueType>();
    auto op_type = expr_->op_type_;
    auto pointer = milvus::Json::pointer(expr_->column_.nested_path_);

// For int64_t GetType, uses at_numeric() (get_number()) to extract any JSON
// number in a single parse.  Branches on actual type to preserve int64
// precision; uint64 and double values fall back to double comparison,
// consistent with the Tantivy index and JSON-stats paths.
// - 'cmp' must reference 'value' (auto-typed as int64_t or double).
// Missing path and type mismatch are UNKNOWN/NULL under JSON 3VL semantics.
#define UnaryRangeJSONCompare(cmp)                                  \
    do {                                                            \
        if constexpr (std::is_same_v<GetType, int64_t>) {           \
            auto x_num = ExtractJsonNumberWithUint64DoubleFallback( \
                data[offset], pointer);                             \
            if (!x_num.has_value()) {                               \
                res[i] = valid_res[i] = false;                      \
                break;                                              \
            }                                                       \
            if (x_num->is_int64) {                                  \
                auto value = x_num->int64_val;                      \
                res[i] = (cmp);                                     \
            } else {                                                \
                auto value = x_num->double_val;                     \
                res[i] = (cmp);                                     \
            }                                                       \
        } else {                                                    \
            auto x = data[offset].template at<GetType>(pointer);    \
            if (x.error()) {                                        \
                res[i] = valid_res[i] = false;                      \
                break;                                              \
            }                                                       \
            auto value = x.value();                                 \
            res[i] = (cmp);                                         \
        }                                                           \
    } while (false)

    int processed_cursor = 0;
    auto execute_sub_batch =
        [ op_type, pointer, &processed_cursor, &
          bitmap_input ]<FilterType filter_type = FilterType::sequential>(
            const milvus::Json* data,
            ValidityView valid_data,
            const int32_t* offsets,
            const int size,
            TargetBitmapView res,
            TargetBitmapView valid_res,
            const ExprValueType& val) {
        if (data == nullptr) {
            processed_cursor += size;
            return;
        }
        auto for_each_valid_row = [&](auto&& func) {
            ForEachActiveRow(bitmap_input, processed_cursor, size, [&](int i) {
                auto offset = i;
                if constexpr (filter_type == FilterType::random) {
                    offset = (offsets) ? offsets[i] : i;
                }
                if (valid_data && !valid_data[offset]) {
                    res[i] = valid_res[i] = false;
                    return;
                }
                func(i, offset);
            });
        };
        switch (op_type) {
            case proto::plan::GreaterThan: {
                for_each_valid_row([&](int i, int offset) {
                    if constexpr (std::is_same_v<GetType, proto::plan::Array>) {
                        res[i] = false;
                    } else {
                        UnaryRangeJSONCompare(value > val);
                    }
                });
                break;
            }
            case proto::plan::GreaterEqual: {
                for_each_valid_row([&](int i, int offset) {
                    if constexpr (std::is_same_v<GetType, proto::plan::Array>) {
                        res[i] = false;
                    } else {
                        UnaryRangeJSONCompare(value >= val);
                    }
                });
                break;
            }
            case proto::plan::LessThan: {
                for_each_valid_row([&](int i, int offset) {
                    if constexpr (std::is_same_v<GetType, proto::plan::Array>) {
                        res[i] = false;
                    } else {
                        UnaryRangeJSONCompare(value < val);
                    }
                });
                break;
            }
            case proto::plan::LessEqual: {
                for_each_valid_row([&](int i, int offset) {
                    if constexpr (std::is_same_v<GetType, proto::plan::Array>) {
                        res[i] = false;
                    } else {
                        UnaryRangeJSONCompare(value <= val);
                    }
                });
                break;
            }
            case proto::plan::Equal: {
                for_each_valid_row([&](int i, int offset) {
                    if constexpr (std::is_same_v<GetType, proto::plan::Array>) {
                        auto doc = data[offset].doc();
                        auto array = doc.at_pointer(pointer).get_array();
                        if (array.error()) {
                            res[i] = valid_res[i] = false;
                            return;
                        }
                        res[i] = CompareTwoJsonArray(array, val);
                    } else {
                        UnaryRangeJSONCompare(value == val);
                    }
                });
                break;
            }
            case proto::plan::NotEqual: {
                for_each_valid_row([&](int i, int offset) {
                    if constexpr (std::is_same_v<GetType, proto::plan::Array>) {
                        auto doc = data[offset].doc();
                        auto array = doc.at_pointer(pointer).get_array();
                        if (array.error()) {
                            res[i] = valid_res[i] = false;
                            return;
                        }
                        res[i] = !CompareTwoJsonArray(array, val);
                    } else {
                        UnaryRangeJSONCompare(value != val);
                    }
                });
                break;
            }
            case proto::plan::InnerMatch:
            case proto::plan::PostfixMatch:
            case proto::plan::PrefixMatch: {
                for_each_valid_row([&](int i, int offset) {
                    if constexpr (std::is_same_v<GetType, proto::plan::Array>) {
                        res[i] = false;
                    } else {
                        UnaryRangeJSONCompare(
                            milvus::query::Match(value, val, op_type));
                    }
                });
                break;
            }
            case proto::plan::Match: {
                if constexpr (std::is_same_v<ExprValueType, std::string>) {
                    LikePatternMatcher matcher(val);
                    for_each_valid_row([&](int i, int offset) {
                        UnaryRangeJSONCompare(matcher(value));
                    });
                } else {
                    ThrowInfo(OpTypeInvalid,
                              "Match operation only supports string type");
                }
                break;
            }
            case proto::plan::RegexMatch: {
                if constexpr (std::is_same_v<ExprValueType, std::string>) {
                    PartialRegexMatcher matcher(val);
                    for_each_valid_row([&](int i, int offset) {
                        UnaryRangeJSONCompare(matcher(value));
                    });
                } else {
                    ThrowInfo(OpTypeInvalid,
                              "RegexMatch operation only supports string type");
                }
                break;
            }
            default:
                ThrowInfo(
                    UnexpectedError,
                    fmt::format("unsupported operator type for unary expr: {}",
                                op_type));
        }
        processed_cursor += size;
    };
    int64_t processed_size;
    if (has_offset_input_) {
        processed_size = ProcessDataByOffsets<milvus::Json>(
            execute_sub_batch, std::nullptr_t{}, input, res, valid_res, val);

    } else {
        processed_size = ProcessDataByScan<milvus::Json>(
            execute_sub_batch, std::nullptr_t{}, res, valid_res, val);
    }
    AssertInfo(processed_size == real_batch_size,
               "internal error: expr processed rows {} not equal "
               "expect batch size {}",
               processed_size,
               real_batch_size);
    return res_vec;
}

template <typename ExprValueType>
VectorPtr
PhyUnaryRangeFilterExpr::ExecRangeVisitorImplJsonByStats() {
    using GetType =
        std::conditional_t<std::is_same_v<ExprValueType, std::string>,
                           std::string_view,
                           ExprValueType>;
    auto real_batch_size = GetNextBatchSize();
    if (real_batch_size == 0) {
        return nullptr;
    }

    if (cached_index_chunk_id_ != 0 && TryCacheGet()) {
        // Cache hit from a prior Index/Stats path — skip Stats computation.
    } else if (cached_index_chunk_id_ != 0 &&
               segment_->type() == SegmentType::Sealed) {
        auto cache_compute_start = CacheClock::now();
        // Integer path components are excluded by CanUseJsonStatsAtInit.
        // Digit-leading object keys are strings, not array offsets; preserve
        // the complete escaped JSON pointer for the stats lookup.
        const auto pointer = milvus::Json::pointer(expr_->column_.nested_path_);
        const size_t array_index = INVALID_ARRAY_INDEX;

        ExprValueType val = GetValueFromProto<ExprValueType>(expr_->val_);
        // for NotEqual: compute Equal and flip the result
        // this avoids handling NULL values differently in multiple places
        auto op_type = (expr_->op_type_ == proto::plan::OpType::NotEqual)
                           ? proto::plan::OpType::Equal
                           : expr_->op_type_;

        auto segment = static_cast<const segcore::SegmentSealed*>(segment_);
        auto field_id = expr_->column_.field_id_;
        auto index = segment->GetJsonStats(op_ctx_, field_id);
        Assert(index.get() != nullptr);
        cached_index_chunk_res_ = std::make_shared<TargetBitmap>(active_count_);
        cached_index_chunk_valid_res_ =
            std::make_shared<TargetBitmap>(active_count_);
        TargetBitmapView res_view(*cached_index_chunk_res_);
        TargetBitmapView valid_res_view(*cached_index_chunk_valid_res_);

        // process shredding data
        const auto& numeric_bound = expr_->val_;
        auto try_execute = [&](milvus::index::JSONType json_type,
                               auto GetType,
                               auto ValType) {
            auto target_field = index->GetShreddingField(pointer, json_type);
            if (!target_field.empty()) {
                using ColType = decltype(GetType);
                using ValType = decltype(ValType);
                constexpr bool kNumericColumn =
                    std::is_same_v<ColType, int64_t> ||
                    std::is_same_v<ColType, double>;
                constexpr bool kNumericValue =
                    std::is_same_v<ValType, int64_t> ||
                    std::is_same_v<ValType, double>;
                TargetBitmap target_res(active_count_, false);
                TargetBitmapView target_res_view(target_res);
                TargetBitmap target_valid(active_count_, true);
                TargetBitmapView target_valid_view(target_valid);
                if constexpr (kNumericColumn && kNumericValue) {
                    auto executor = [op_type, &numeric_bound](
                                        const ColType* src,
                                        ValidityView valid,
                                        size_t size,
                                        TargetBitmapView res,
                                        TargetBitmapView valid_res) {
                        for (size_t i = 0; i < size; ++i) {
                            if (valid && !valid[i]) {
                                res[i] = valid_res[i] = false;
                                continue;
                            }
                            auto comparison =
                                CompareJsonNumberToBound(src[i], numeric_bound);
                            res[i] = comparison.has_value() &&
                                     JsonNumberMatchesOp(*comparison, op_type);
                        }
                    };
                    index->ExecutorForShreddingData<ColType>(op_ctx_,
                                                             target_field,
                                                             executor,
                                                             nullptr,
                                                             target_res_view,
                                                             target_valid_view);
                } else {
                    ShreddingExecutor<ColType, ValType> executor(
                        op_type, pointer, val);
                    index->ExecutorForShreddingData<ColType>(
                        op_ctx_,
                        target_field,
                        std::move(executor),
                        nullptr,
                        target_res_view,
                        target_valid_view);
                }
                res_view.inplace_or_with_count(target_res_view, active_count_);
                valid_res_view.inplace_or_with_count(target_valid_view,
                                                     active_count_);
                LOG_DEBUG(
                    "using shredding data's field: {} with value {}, count {} "
                    "for segment {}",
                    target_field,
                    val,
                    res_view.count(),
                    segment_->get_segment_id());
            }
        };

        {
            milvus::ScopedTimer timer(
                "unary_json_stats_shredding_data",
                [this](double us) { json_stats_shredding_latency_us_ += us; });

            if constexpr (std::is_same_v<GetType, bool>) {
                try_execute(milvus::index::JSONType::BOOL, bool{}, bool{});
            } else if constexpr (std::is_same_v<GetType, int64_t>) {
                try_execute(
                    milvus::index::JSONType::INT64, int64_t{}, int64_t{});

                // and double compare
                try_execute(
                    milvus::index::JSONType::DOUBLE, double{}, int64_t{});
            } else if constexpr (std::is_same_v<GetType, double>) {
                try_execute(
                    milvus::index::JSONType::DOUBLE, double{}, double{});

                // add int64 compare
                try_execute(
                    milvus::index::JSONType::INT64, int64_t{}, double{});
            } else if constexpr (std::is_same_v<GetType, std::string> ||
                                 std::is_same_v<GetType, std::string_view>) {
                try_execute(
                    milvus::index::JSONType::STRING, GetType{}, GetType{});
            } else if constexpr (std::is_same_v<GetType, proto::plan::Array>) {
                // ARRAY shredding data: stored as BSON binary in binary column
                auto target_field = index->GetShreddingField(
                    pointer, milvus::index::JSONType::ARRAY);
                if (!target_field.empty()) {
                    TargetBitmap target_res(active_count_, false);
                    TargetBitmapView target_res_view(target_res);
                    TargetBitmap target_valid(active_count_, true);
                    TargetBitmapView target_valid_view(target_valid);
                    ShreddingArrayBsonExecutor executor(op_type, pointer, val);
                    index->ExecutorForShreddingData<std::string_view>(
                        op_ctx_,
                        target_field,
                        executor,
                        nullptr,
                        target_res_view,
                        target_valid_view);
                    res_view.inplace_or_with_count(target_res_view,
                                                   active_count_);
                    valid_res_view.inplace_or_with_count(target_valid_view,
                                                         active_count_);
                    LOG_DEBUG("using shredding array field: {}, count {}",
                              target_field,
                              res_view.count());
                }
            }
        }

        bool skip_shared_data = false;
        if (array_index == INVALID_ARRAY_INDEX) {
            if constexpr (std::is_same_v<GetType, std::string> ||
                          std::is_same_v<GetType, std::string_view>) {
                skip_shared_data = index->HasAllShreddingFields(
                    pointer, {milvus::index::JSONType::STRING});
            } else if constexpr (std::is_same_v<GetType, int64_t> ||
                                 std::is_same_v<GetType, double>) {
                skip_shared_data = index->HasAllShreddingFields(
                    pointer,
                    {milvus::index::JSONType::INT64,
                     milvus::index::JSONType::DOUBLE});
            } else if constexpr (std::is_same_v<GetType, bool>) {
                skip_shared_data = index->HasAllShreddingFields(
                    pointer, {milvus::index::JSONType::BOOL});
            } else if constexpr (std::is_same_v<GetType, proto::plan::Array>) {
                skip_shared_data = index->HasAllShreddingFields(
                    pointer, {milvus::index::JSONType::ARRAY});
            }
        }

        if (!skip_shared_data) {
            // process shared data
            // Pre-construct context with LikePatternMatcher for Match ops on
            // string types to avoid re-parsing the pattern on every row.
            [[maybe_unused]] std::optional<LikePatternMatcher> like_matcher;
            [[maybe_unused]] std::optional<PartialRegexMatcher> regex_matcher;
            if constexpr (std::is_same_v<GetType, std::string> ||
                          std::is_same_v<GetType, std::string_view>) {
                if (op_type == proto::plan::OpType::Match) {
                    like_matcher.emplace(val);
                } else if (op_type == proto::plan::OpType::RegexMatch) {
                    regex_matcher.emplace(val);
                }
            }
            UnaryCompareContext context{
                like_matcher.has_value() ? &like_matcher.value() : nullptr,
                regex_matcher.has_value() ? &regex_matcher.value() : nullptr};
            auto shared_executor = [op_type,
                                    val,
                                    array_index,
                                    &numeric_bound,
                                    &res_view,
                                    &valid_res_view,
                                    &context](milvus::BsonView bson,
                                              uint32_t row_id,
                                              uint32_t value_offset) {
                auto set_unknown = [&](uint32_t row_id) {
                    res_view[row_id] = valid_res_view[row_id] = false;
                };
                auto set_known = [&](uint32_t row_id, bool value) {
                    res_view[row_id] = value;
                    valid_res_view[row_id] = true;
                };
                if constexpr (std::is_same_v<GetType, proto::plan::Array>) {
                    Assert(op_type == proto::plan::OpType::Equal ||
                           op_type == proto::plan::OpType::NotEqual);
                    if (array_index != INVALID_ARRAY_INDEX) {
                        auto array_value =
                            bson.ParseAsArrayAtOffset(value_offset);
                        if (!array_value.has_value()) {
                            set_unknown(row_id);
                            return;
                        }
                        auto sub_array = milvus::BsonView::GetNthElementInArray<
                            milvus::bson::array_view>(
                            array_value.value().data(), array_index);
                        if (!sub_array.has_value()) {
                            set_unknown(row_id);
                            return;
                        }
                        set_known(
                            row_id,
                            op_type == proto::plan::OpType::Equal
                                ? CompareTwoJsonArray(sub_array.value(), val)
                                : !CompareTwoJsonArray(sub_array.value(), val));
                    } else {
                        auto array_value =
                            bson.ParseAsArrayAtOffset(value_offset);
                        if (!array_value.has_value()) {
                            set_unknown(row_id);
                            return;
                        }
                        set_known(
                            row_id,
                            op_type == proto::plan::OpType::Equal
                                ? CompareTwoJsonArray(array_value.value(), val)
                                : !CompareTwoJsonArray(array_value.value(),
                                                       val));
                    }
                } else {
                    if constexpr (std::is_same_v<GetType, int64_t> ||
                                  std::is_same_v<GetType, double>) {
                        std::optional<int> comparison;
                        if (array_index != INVALID_ARRAY_INDEX) {
                            auto array_value =
                                bson.ParseAsArrayAtOffset(value_offset);
                            if (!array_value.has_value()) {
                                set_unknown(row_id);
                                return;
                            }
                            comparison = CompareBsonArrayNumberToBound(
                                *array_value, array_index, numeric_bound);
                        } else {
                            comparison = CompareBsonNumberToBound(
                                bson, value_offset, numeric_bound);
                        }
                        if (!comparison.has_value()) {
                            set_unknown(row_id);
                            return;
                        }
                        set_known(row_id,
                                  JsonNumberMatchesOp(*comparison, op_type));
                        return;
                    } else {
                        std::optional<GetType> get_value;
                        if (array_index != INVALID_ARRAY_INDEX) {
                            auto array_value =
                                bson.ParseAsArrayAtOffset(value_offset);
                            if (!array_value.has_value()) {
                                set_unknown(row_id);
                                return;
                            }
                            get_value =
                                milvus::BsonView::GetNthElementInArray<GetType>(
                                    array_value.value().data(), array_index);
                        } else {
                            get_value = bson.ParseAsValueAtOffset<GetType>(
                                value_offset);
                        }
                        if (!get_value.has_value()) {
                            set_unknown(row_id);
                            return;
                        }
                        set_known(
                            row_id,
                            UnaryCompare(
                                get_value.value(), val, op_type, &context));
                    }
                }
            };

            milvus::ScopedTimer timer(
                "unary_json_stats_shared_data",
                [this](double us) { json_stats_shared_latency_us_ += us; });

            index->ExecuteForSharedData(
                op_ctx_, bson_index_, pointer, shared_executor);
        }

        // for NotEqual: flip the result
        if (expr_->op_type_ == proto::plan::OpType::NotEqual) {
            cached_index_chunk_res_->flip();
        }
        res_view.inplace_and(valid_res_view, active_count_);
        cached_index_chunk_id_ = 0;
        CachePut(CacheElapsedUs(cache_compute_start));
    }

    auto res = MoveOrSliceBitmap(*cached_index_chunk_res_,
                                 *cached_index_chunk_valid_res_,
                                 current_data_global_pos_,
                                 real_batch_size);
    MoveCursor();
    return res;
}


template VectorPtr
PhyUnaryRangeFilterExpr::ExecRangeVisitorImplJson<bool>(EvalCtx& context);
template VectorPtr
PhyUnaryRangeFilterExpr::ExecRangeVisitorImplJson<int64_t>(EvalCtx& context);
template VectorPtr
PhyUnaryRangeFilterExpr::ExecRangeVisitorImplJson<double>(EvalCtx& context);
template VectorPtr
PhyUnaryRangeFilterExpr::ExecRangeVisitorImplJson<std::string>(
    EvalCtx& context);
template VectorPtr
PhyUnaryRangeFilterExpr::ExecRangeVisitorImplJson<proto::plan::Array>(
    EvalCtx& context);

}  // namespace exec
}  // namespace milvus

#undef UnaryRangeJSONCompare
