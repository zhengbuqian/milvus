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
template <typename T>
bool
PhyUnaryRangeFilterExpr::CanUseIndexForArray() {
    return selected_index_entry_.has_value() &&
           selected_index_entry_->family != "hybrid" &&
           selected_index_entry_->family != "bitmap";
}

template <>
bool
PhyUnaryRangeFilterExpr::CanUseIndexForArray<milvus::Array>() {
    // Selection already fixed one exact entry; only check family compatibility.
    switch (expr_->column_.element_type_) {
        case DataType::BOOL:
            return CanUseIndexForArray<bool>();
        case DataType::INT8:
            return CanUseIndexForArray<int8_t>();
        case DataType::INT16:
            return CanUseIndexForArray<int16_t>();
        case DataType::INT32:
            return CanUseIndexForArray<int32_t>();
        case DataType::INT64:
            return CanUseIndexForArray<int64_t>();
        case DataType::FLOAT:
        case DataType::DOUBLE:
            // not accurate on floating point number, rollback to bruteforce.
            return false;
        case DataType::VARCHAR:
        case DataType::STRING:
            return CanUseIndexForArray<std::string_view>();
        default:
            ThrowInfo(UnexpectedError,
                      "unsupported element type when execute array "
                      "equal for index: {}",
                      expr_->column_.element_type_);
    }
}

template <typename T>
VectorPtr
PhyUnaryRangeFilterExpr::ExecRangeVisitorImplArrayForIndex(EvalCtx& context) {
    return ExecRangeVisitorImplArray<T>(context);
}

template <>
VectorPtr
PhyUnaryRangeFilterExpr::ExecRangeVisitorImplArrayForIndex<proto::plan::Array>(
    EvalCtx& context) {
    switch (expr_->op_type_) {
        case proto::plan::Equal:
        case proto::plan::NotEqual: {
            switch (expr_->column_.element_type_) {
                case DataType::BOOL: {
                    return ExecArrayEqualForIndex<bool>(
                        context, expr_->op_type_ == proto::plan::NotEqual);
                }
                case DataType::INT8: {
                    return ExecArrayEqualForIndex<int8_t>(
                        context, expr_->op_type_ == proto::plan::NotEqual);
                }
                case DataType::INT16: {
                    return ExecArrayEqualForIndex<int16_t>(
                        context, expr_->op_type_ == proto::plan::NotEqual);
                }
                case DataType::INT32: {
                    return ExecArrayEqualForIndex<int32_t>(
                        context, expr_->op_type_ == proto::plan::NotEqual);
                }
                case DataType::INT64: {
                    return ExecArrayEqualForIndex<int64_t>(
                        context, expr_->op_type_ == proto::plan::NotEqual);
                }
                case DataType::FLOAT:
                case DataType::DOUBLE: {
                    // not accurate on floating point number, rollback to bruteforce.
                    return ExecRangeVisitorImplArray<proto::plan::Array>(
                        context);
                }
                case DataType::VARCHAR: {
                    if (segment_->type() == SegmentType::Growing) {
                        return ExecArrayEqualForIndex<std::string>(
                            context, expr_->op_type_ == proto::plan::NotEqual);
                    } else {
                        return ExecArrayEqualForIndex<std::string_view>(
                            context, expr_->op_type_ == proto::plan::NotEqual);
                    }
                }
                default:
                    ThrowInfo(UnexpectedError,
                              "unsupported element type when execute array "
                              "equal for index: {}",
                              expr_->column_.element_type_);
            }
        }
        default:
            return ExecRangeVisitorImplArray<proto::plan::Array>(context);
    }
}

template <typename ValueType>
VectorPtr
PhyUnaryRangeFilterExpr::ExecRangeVisitorImplArray(EvalCtx& context) {
    auto* input = context.get_offset_input();
    const auto& bitmap_input = context.get_bitmap_input();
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

    if (!arg_inited_) {
        value_arg_.SetValue<ValueType>(expr_->val_);
        arg_inited_ = true;
    }
    const ValueType& val = value_arg_.GetValue<ValueType>();
    auto op_type = expr_->op_type_;
    int index = ParseArraySubscript(expr_->column_.nested_path_);
    if constexpr (std::is_same_v<ValueType, proto::plan::Array>) {
        // Whole-row ==/!= is defined on single-level Arrays and on one
        // struct element's inner Array (`s[i][tags]`).
        if (is_nested_array_field_ && !IsNestedArrayElementOperand()) {
            ThrowInfo(ErrorCode::Unsupported,
                      "comparing nested ARRAY field {} with an array literal "
                      "is not supported",
                      field_id_.get());
        }
        // A subscript selects an inner Array only on nested fields.
        if (!is_nested_array_field_) {
            index = kWholeArrayOperand;
        }
    } else if (is_nested_array_field_) {
        ThrowInfo(ErrorCode::Unsupported,
                  "nested ARRAY field {} does not support element "
                  "comparison",
                  field_id_.get());
    }
    int processed_cursor = 0;
    auto make_sub_batch = [&]<typename ArrayType>() {
        return
            [ op_type, &processed_cursor, &
              bitmap_input ]<FilterType filter_type = FilterType::sequential>(
                const ArrayType* data,
                ValidityView valid_data,
                const int32_t* offsets,
                const int size,
                TargetBitmapView res,
                TargetBitmapView valid_res,
                const ValueType& val,
                int index) {
            if (data == nullptr) {
                processed_cursor += size;
                return;
            }
            switch (op_type) {
                case proto::plan::GreaterThan: {
                    UnaryElementFuncForArray<ValueType,
                                             proto::plan::GreaterThan,
                                             filter_type,
                                             ArrayType>
                        func;
                    func(data,
                         valid_data,
                         size,
                         val,
                         index,
                         res,
                         valid_res,
                         bitmap_input,
                         processed_cursor,
                         offsets);
                    break;
                }
                case proto::plan::GreaterEqual: {
                    UnaryElementFuncForArray<ValueType,
                                             proto::plan::GreaterEqual,
                                             filter_type,
                                             ArrayType>
                        func;
                    func(data,
                         valid_data,
                         size,
                         val,
                         index,
                         res,
                         valid_res,
                         bitmap_input,
                         processed_cursor,
                         offsets);
                    break;
                }
                case proto::plan::LessThan: {
                    UnaryElementFuncForArray<ValueType,
                                             proto::plan::LessThan,
                                             filter_type,
                                             ArrayType>
                        func;
                    func(data,
                         valid_data,
                         size,
                         val,
                         index,
                         res,
                         valid_res,
                         bitmap_input,
                         processed_cursor,
                         offsets);
                    break;
                }
                case proto::plan::LessEqual: {
                    UnaryElementFuncForArray<ValueType,
                                             proto::plan::LessEqual,
                                             filter_type,
                                             ArrayType>
                        func;
                    func(data,
                         valid_data,
                         size,
                         val,
                         index,
                         res,
                         valid_res,
                         bitmap_input,
                         processed_cursor,
                         offsets);
                    break;
                }
                case proto::plan::Equal: {
                    UnaryElementFuncForArray<ValueType,
                                             proto::plan::Equal,
                                             filter_type,
                                             ArrayType>
                        func;
                    func(data,
                         valid_data,
                         size,
                         val,
                         index,
                         res,
                         valid_res,
                         bitmap_input,
                         processed_cursor,
                         offsets);
                    break;
                }
                case proto::plan::NotEqual: {
                    UnaryElementFuncForArray<ValueType,
                                             proto::plan::NotEqual,
                                             filter_type,
                                             ArrayType>
                        func;
                    func(data,
                         valid_data,
                         size,
                         val,
                         index,
                         res,
                         valid_res,
                         bitmap_input,
                         processed_cursor,
                         offsets);
                    break;
                }
                case proto::plan::PrefixMatch: {
                    UnaryElementFuncForArray<ValueType,
                                             proto::plan::PrefixMatch,
                                             filter_type,
                                             ArrayType>
                        func;
                    func(data,
                         valid_data,
                         size,
                         val,
                         index,
                         res,
                         valid_res,
                         bitmap_input,
                         processed_cursor,
                         offsets);
                    break;
                }
                case proto::plan::Match: {
                    UnaryElementFuncForArray<ValueType,
                                             proto::plan::Match,
                                             filter_type,
                                             ArrayType>
                        func;
                    func(data,
                         valid_data,
                         size,
                         val,
                         index,
                         res,
                         valid_res,
                         bitmap_input,
                         processed_cursor,
                         offsets);
                    break;
                }
                case proto::plan::RegexMatch: {
                    UnaryElementFuncForArray<ValueType,
                                             proto::plan::RegexMatch,
                                             filter_type,
                                             ArrayType>
                        func;
                    func(data,
                         valid_data,
                         size,
                         val,
                         index,
                         res,
                         valid_res,
                         bitmap_input,
                         processed_cursor,
                         offsets);
                    break;
                }
                case proto::plan::PostfixMatch: {
                    UnaryElementFuncForArray<ValueType,
                                             proto::plan::PostfixMatch,
                                             filter_type,
                                             ArrayType>
                        func;
                    func(data,
                         valid_data,
                         size,
                         val,
                         index,
                         res,
                         valid_res,
                         bitmap_input,
                         processed_cursor,
                         offsets);
                    break;
                }
                case proto::plan::InnerMatch: {
                    UnaryElementFuncForArray<ValueType,
                                             proto::plan::InnerMatch,
                                             filter_type,
                                             ArrayType>
                        func;
                    func(data,
                         valid_data,
                         size,
                         val,
                         index,
                         res,
                         valid_res,
                         bitmap_input,
                         processed_cursor,
                         offsets);
                    break;
                }
                default:
                    ThrowInfo(
                        UnexpectedError,
                        fmt::format(
                            "unsupported operator type for unary expr: {}",
                            op_type));
            }
            processed_cursor += size;
        };
    };
    int64_t processed_size =
        ProcessArrayRows(make_sub_batch, input, res, valid_res, val, index);
    AssertInfo(processed_size == real_batch_size,
               "internal error: expr processed rows {} not equal "
               "expect batch size {}",
               processed_size,
               real_batch_size);
    return res_vec;
}

template <typename T>
VectorPtr
PhyUnaryRangeFilterExpr::ExecArrayEqualForIndex(EvalCtx& context,
                                                bool reverse) {
    using ReaderType =
        std::conditional_t<std::is_same_v<T, std::string>, std::string_view, T>;
    auto real_batch_size = GetNextBatchSize();
    if (real_batch_size == 0) {
        return nullptr;
    }

    // get all elements.
    if (!arg_inited_) {
        value_arg_.SetValue<proto::plan::Array>(expr_->val_);
        arg_inited_ = true;
    }
    const auto& val = value_arg_.GetValue<proto::plan::Array>();
    if (val.array_size() == 0) {
        // rollback to bruteforce. no candidates will be filtered out via index.
        return ExecRangeVisitorImplArray<proto::plan::Array>(context);
    }

    // cache the result to suit the framework.
    auto batch_res = ProcessIndexChunksWithRowLevel<
        ReaderType>([this, &val, reverse](
                        const index::IScalarPredicateReader<ReaderType>*
                            index_ptr) {
        boost::container::vector<ReaderType> elems;
        elems.reserve(val.array_size());
        for (auto const& element : val.array()) {
            auto e = GetValueFromProto<ReaderType>(element);
            if (std::find(elems.begin(), elems.end(), e) == elems.end()) {
                elems.push_back(std::move(e));
            }
        }

        // Convert element hits to candidate rows, then keep is_same_array as exact
        // verification. TODO: migrate the callback/set path to bitmap query interfaces
        // and the plan-selected projection constrained by index/contracts/README.md.
        std::shared_ptr<const IStructElementOffsets> struct_element_offsets;
        if (selected_element_level_result_) {
            struct_element_offsets = GetStructElementOffsets(field_id_);
            AssertInfo(struct_element_offsets != nullptr,
                       "array offsets are required for nested ARRAY index");
        }

        auto to_row_offset =
            [&struct_element_offsets](size_t offset) -> size_t {
            if (struct_element_offsets == nullptr) {
                return offset;
            }
            auto [row_id, _] = struct_element_offsets->ElementIDToRowID(
                static_cast<int32_t>(offset));
            return static_cast<size_t>(row_id);
        };

        TargetBitmap candidate_rows(active_count_, true);
        for (size_t idx = 0; idx < elems.size(); idx++) {
            auto element_hits = index_ptr->In(1, &elems[idx]);
            TargetBitmap rows(active_count_, false);
            for (auto hit = element_hits.find_first(); hit.has_value();
                 hit = element_hits.find_next(*hit)) {
                const auto row_offset = to_row_offset(*hit);
                if (row_offset < static_cast<size_t>(active_count_)) {
                    rows[row_offset] = true;
                }
            }
            candidate_rows &= rows;
            if (candidate_rows.count() * 100 <
                static_cast<size_t>(active_count_)) {
                break;
            }
        }
        TargetBitmap res(active_count_, reverse);
        // The cached post-filter runs once for the complete candidate set.
        if (candidate_rows.count() == 0) {
            return res;
        }
        // Candidate order is immaterial to the result bitmap. Visiting
        // rows in order lets Raw Take reuse one pin per touched Cell.
        std::vector<int64_t> offsets;
        offsets.reserve(candidate_rows.count());
        for (auto row = candidate_rows.find_first(); row.has_value();
             row = candidate_rows.find_next(*row)) {
            offsets.push_back(*row);
        }
        auto resources = CaptureDataScanResources();
        const auto& column = resources.first;
        AssertInfo(column != nullptr, "ARRAY equality requires a data column");
        auto take = column->Take(
            op_ctx_,
            ColumnInterface::TakeOptions{ColumnInterface::OffsetView::From(
                                             offsets.data(), offsets.size()),
                                         DataTargetType<milvus::ArrayView>(),
                                         nullptr});
        AssertInfo(take != nullptr && take->Size() == offsets.size(),
                   "ARRAY equality requires one value per candidate");
        const auto items = take->template Access<milvus::ArrayView>();
        for (int64_t i = 0; i < items.Size(); ++i) {
            const auto item = items[i];
            // Consume the borrowed view before Take can switch pins;
            // GetOwn() would unnecessarily copy the array payloads.
            res[offsets[i]] =
                item.is_valid && (item.value->is_same_array(val) ^ reverse);
        }
        return res;
    });
    if (reverse) {
        auto column = std::dynamic_pointer_cast<ColumnVector>(batch_res);
        AssertInfo(column != nullptr && column->IsBitmap(),
                   "ARRAY index equality must return a bitmap column");
        TargetBitmapView data(column->GetRawData(), column->size());
        TargetBitmapView validity(column->GetValidRawData(), column->size());
        data.inplace_and(validity, column->size());
    }
    AssertInfo(batch_res->size() == real_batch_size,
               "internal error: expr processed rows {} not equal "
               "expect batch size {}",
               batch_res->size(),
               real_batch_size);

    // return the result.
    return batch_res;
}


template VectorPtr
PhyUnaryRangeFilterExpr::ExecRangeVisitorImplArray<bool>(EvalCtx& context);
template VectorPtr
PhyUnaryRangeFilterExpr::ExecRangeVisitorImplArray<int64_t>(EvalCtx& context);
template VectorPtr
PhyUnaryRangeFilterExpr::ExecRangeVisitorImplArray<float>(EvalCtx& context);
template VectorPtr
PhyUnaryRangeFilterExpr::ExecRangeVisitorImplArray<double>(EvalCtx& context);
template VectorPtr
PhyUnaryRangeFilterExpr::ExecRangeVisitorImplArray<std::string>(
    EvalCtx& context);
template VectorPtr
PhyUnaryRangeFilterExpr::ExecRangeVisitorImplArray<proto::plan::Array>(
    EvalCtx& context);

}  // namespace exec
}  // namespace milvus
