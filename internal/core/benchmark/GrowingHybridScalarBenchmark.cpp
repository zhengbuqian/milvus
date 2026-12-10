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

// End-to-end Growing Hybrid Scalar Index versus the raw Exec filter path.
// Both sides are SegmentGrowingImpl segments. The index segment is created
// with the production knobs (threshold 8192, cardinality 500, window 16384,
// chunk 32768). The raw segment is created while the flag is off, so it has
// no growing scalar owner. Query time is ExecuteTask only. A mismatch aborts.
//
// Usage: growing_hybrid_scalar_benchmark [--quick]
// Output: CSV on stdout. Progress on stderr.

#include <algorithm>
#include <chrono>
#include <cmath>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <memory>
#include <string>
#include <unistd.h>
#include <utility>
#include <vector>

#include <folly/init/Init.h>
#include <glog/logging.h>

#include "cachinglayer/Manager.h"
#include "common/Consts.h"
#include "common/IndexMeta.h"
#include "common/Schema.h"
#include "common/Types.h"
#include "exec/QueryContext.h"
#include "exec/expression/EvalCtx.h"
#include "exec/expression/Expr.h"
#include "exec/expression/function/init_c.h"
#include "expr/ITypeExpr.h"
#include "milvus-storage/filesystem/fs.h"
#include "plan/PlanNode.h"
#include "query/ExecPlanNodeVisitor.h"
#include "segcore/SegmentGrowingImpl.h"
#include "segcore/Utils.h"
#include "segcore/arrow_fs_c.h"
#include "storage/LocalChunkManagerSingleton.h"
#include "storage/MmapManager.h"
#include "storage/RemoteChunkManagerSingleton.h"

#ifndef GROWING_HYBRID_BENCH_BUILD
#define GROWING_HYBRID_BENCH_BUILD "unknown"
#endif

namespace {

namespace proto = milvus::proto;

using Clock = std::chrono::steady_clock;
constexpr int64_t kWindow = 16384;
constexpr int64_t kThreshold = 8192;
constexpr int64_t kCardinality = 500;
constexpr int64_t kChunk = 32768;
// SegmentGrowingImpl feeds an owner in 1024-row slices. The cold rebuild
// publishes the slice that reaches the build threshold. Later slices publish
// only after a full window is unpublished, so a sealed prefix is
// threshold + k * window.
constexpr int64_t kFull500 = kThreshold + 30 * kWindow;
constexpr int64_t kTail500 = kFull500 + kThreshold;
constexpr int64_t kFull1M = kThreshold + 61 * kWindow;
constexpr int64_t kTail1M = kFull1M + kThreshold;
constexpr int64_t kQuickFull = kThreshold + kWindow;
constexpr int64_t kQuickTail = kQuickFull + kThreshold;
constexpr int kSentinelRows = 64;
constexpr double kBudgetUs = 8000.0;
constexpr int kMaxCalls = 50;
constexpr int kTrials = 5;

volatile size_t g_sink = 0;
int64_t g_segment_seq = 1;

[[noreturn]] void
Die(const std::string& message) {
    std::cerr << "FATAL " << message << std::endl;
    std::exit(1);
}

enum class Kind { kInt32, kInt64, kDouble, kVarchar };
enum class QuerySet { kAll, kCore, kTail };

struct Spec {
    std::string name;
    Kind kind = Kind::kInt32;
    int64_t rows = 0;
    int64_t distinct = 0;
    bool mono = false;
    double null_rate = 0;
    int width = 0;
    bool sentinel = false;
    int64_t expect_tail = -1;
    QuerySet queries = QuerySet::kAll;
    bool offset = false;
};

struct Bits {
    std::vector<uint8_t> data;
    std::vector<uint8_t> valid;
    bool excluded = false;
};

size_t
PassRows(const Bits& bits) {
    size_t pass = 0;
    for (size_t i = 0; i < bits.data.size(); ++i) {
        const bool match = bits.excluded ? bits.data[i] == 0 : bits.data[i] != 0;
        pass += match ? 1 : 0;
    }
    return pass;
}

void
MustMatch(const Bits& left, const Bits& right, const std::string& label) {
    if (left.data.size() != right.data.size() ||
        left.valid.size() != right.valid.size() ||
        left.excluded != right.excluded) {
        Die(label + " bitmap shape differs");
    }
    for (size_t i = 0; i < left.data.size(); ++i) {
        if (left.data[i] != right.data[i] || left.valid[i] != right.valid[i]) {
            Die(fmt::format("{} mismatch at row {} left={}/{} right={}/{}",
                            label,
                            i,
                            static_cast<int>(left.data[i]),
                            static_cast<int>(left.valid[i]),
                            static_cast<int>(right.data[i]),
                            static_cast<int>(right.valid[i])));
        }
    }
}

const char*
KindName(Kind kind) {
    switch (kind) {
        case Kind::kInt32:
            return "int32";
        case Kind::kInt64:
            return "int64";
        case Kind::kDouble:
            return "double";
        case Kind::kVarchar:
            return "varchar";
    }
    return "unknown";
}

milvus::DataType
MilvusType(Kind kind) {
    switch (kind) {
        case Kind::kInt32:
            return milvus::DataType::INT32;
        case Kind::kInt64:
            return milvus::DataType::INT64;
        case Kind::kDouble:
            return milvus::DataType::DOUBLE;
        case Kind::kVarchar:
            return milvus::DataType::VARCHAR;
    }
    return milvus::DataType::NONE;
}

char
LeadOf(const Spec& spec) {
    return spec.width >= 64 ? 'M' : 'S';
}

std::string
FormatKey(int64_t key, int width, char lead) {
    const int digits = width - 2;
    auto num = std::to_string(std::max<int64_t>(key, 0));
    if (static_cast<int>(num.size()) > digits) {
        num = num.substr(num.size() - static_cast<size_t>(digits));
    }
    std::string out(static_cast<size_t>(width), '0');
    out.front() = lead;
    out.back() = 'Z';
    out.replace(static_cast<size_t>(1 + digits - static_cast<int>(num.size())),
                num.size(),
                num);
    return out;
}

std::string
SentinelString(int width) {
    std::string out(static_cast<size_t>(width), 'X');
    const std::string token = "ZSENTINEL";
    out.replace(0, std::min(token.size(), out.size()), token);
    return out;
}

int64_t
DomainOf(const Spec& spec) {
    return spec.mono ? spec.rows : spec.distinct;
}

int64_t
BoundOf(const Spec& spec, double fraction) {
    const auto domain = std::max<int64_t>(DomainOf(spec), 1);
    auto bound = static_cast<int64_t>(std::llround(static_cast<double>(domain) * fraction));
    if (bound < 1) {
        bound = 1;
    }
    if (bound > domain) {
        bound = domain;
    }
    return bound;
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
    out.set_float_val(static_cast<float>(value));
    return out;
}

proto::plan::GenericValue
LitString(const std::string& value) {
    proto::plan::GenericValue out;
    out.set_string_val(value);
    return out;
}

proto::plan::GenericValue
LitKey(const Spec& spec, int64_t key) {
    if (spec.kind == Kind::kDouble) {
        return LitFloat(static_cast<double>(key));
    }
    if (spec.kind == Kind::kVarchar) {
        if (spec.sentinel && key == spec.distinct && !spec.mono) {
            return LitString(SentinelString(spec.width));
        }
        return LitString(FormatKey(key, spec.width, LeadOf(spec)));
    }
    return LitInt(key);
}

milvus::expr::ColumnInfo
ColumnOf(milvus::FieldId field, const Spec& spec) {
    return milvus::expr::ColumnInfo(
        field, MilvusType(spec.kind), {}, spec.null_rate > 0);
}

struct Query {
    std::string name;
    std::shared_ptr<milvus::expr::ITypeExpr> expr;
    int keys = 0;
};

std::shared_ptr<milvus::expr::UnaryRangeFilterExpr>
Unary(const Spec& spec,
      milvus::FieldId field,
      proto::plan::OpType op,
      const proto::plan::GenericValue& value) {
    return std::make_shared<milvus::expr::UnaryRangeFilterExpr>(
        ColumnOf(field, spec), op, value);
}

std::vector<Query>
BuildQueries(const Spec& spec, milvus::FieldId field) {
    std::vector<Query> queries;
    const auto domain = DomainOf(spec);
    const int64_t selective =
        spec.sentinel && !spec.mono ? spec.distinct : spec.rows / 2;
    const int64_t common = spec.mono ? spec.rows / 2 : spec.distinct / 2;
    auto add = [&](std::string name,
                   std::shared_ptr<milvus::expr::ITypeExpr> expr,
                   int keys = 0) {
        queries.push_back(Query{std::move(name), std::move(expr), keys});
    };
    auto want = [&](QuerySet set) {
        return spec.queries == QuerySet::kAll || spec.queries == set;
    };

    if (want(QuerySet::kCore) || want(QuerySet::kTail) ||
        spec.queries == QuerySet::kAll) {
        add("eq_sel",
            Unary(spec, field, proto::plan::OpType::Equal, LitKey(spec, selective)));
    }
    if (spec.queries != QuerySet::kTail && !spec.mono) {
        add("eq_dom",
            Unary(spec, field, proto::plan::OpType::Equal, LitKey(spec, common)));
        add("neq",
            Unary(spec,
                  field,
                  proto::plan::OpType::NotEqual,
                  LitKey(spec, common)));
        add("not_gt",
            std::make_shared<milvus::expr::LogicalUnaryExpr>(
                milvus::expr::LogicalUnaryExpr::OpType::LogicalNot,
                Unary(spec,
                      field,
                      proto::plan::OpType::GreaterThan,
                      LitKey(spec, domain / 2))));
    }
    auto add_in = [&](const char* name, int requested, bool complement) {
        if (spec.queries == QuerySet::kTail && requested != 100) {
            return;
        }
        if (spec.queries == QuerySet::kCore && requested != 100 &&
            requested != 1000) {
            return;
        }
        if (spec.queries == QuerySet::kCore && complement && requested != 100) {
            return;
        }
        const int actual =
            static_cast<int>(std::min<int64_t>(requested, std::max<int64_t>(domain, 1)));
        std::vector<proto::plan::GenericValue> values;
        values.reserve(static_cast<size_t>(actual));
        for (int i = 0; i < actual; ++i) {
            values.push_back(LitKey(spec, i));
        }
        auto term = std::make_shared<milvus::expr::TermFilterExpr>(
            ColumnOf(field, spec), std::move(values));
        if (complement) {
            add(name,
                std::make_shared<milvus::expr::LogicalUnaryExpr>(
                    milvus::expr::LogicalUnaryExpr::OpType::LogicalNot, term),
                actual);
        } else {
            add(name, term, actual);
        }
    };
    if (spec.queries == QuerySet::kAll) {
        add_in("in_5", 5, false);
    }
    add_in("in_100", 100, false);
    if (spec.queries != QuerySet::kTail) {
        add_in("in_1000", 1000, false);
    }
    if (spec.queries == QuerySet::kAll) {
        add_in("notin_10", 10, true);
    }
    add_in("notin_100", 100, true);

    auto add_range = [&](const char* prefix, double fraction, bool tail_keep) {
        if (spec.queries == QuerySet::kTail && !tail_keep) {
            return;
        }
        if (spec.queries == QuerySet::kCore && fraction != 0.01 &&
            fraction != 0.10) {
            return;
        }
        if (spec.queries == QuerySet::kCore && fraction == 0.10 &&
            std::string(prefix) == "unary") {
            return;
        }
        const auto bound = BoundOf(spec, fraction);
        const auto label = std::string(prefix) + (fraction == 0.001   ? "_0p1pct"
                                                   : fraction == 0.01  ? "_1pct"
                                                   : fraction == 0.10  ? "_10pct"
                                                                       : "_50pct");
        if (std::string(prefix) == "unary") {
            add(label,
                Unary(spec,
                      field,
                      proto::plan::OpType::LessThan,
                      LitKey(spec, bound)));
            return;
        }
        add(label,
            std::make_shared<milvus::expr::BinaryRangeFilterExpr>(
                ColumnOf(field, spec),
                LitKey(spec, 0),
                LitKey(spec, bound),
                true,
                false));
    };
    for (double fraction : {0.001, 0.01, 0.10, 0.50}) {
        const bool tail_unary = fraction == 0.01;
        const bool tail_binary = fraction == 0.10;
        add_range("unary", fraction, tail_unary);
        add_range("binary", fraction, tail_binary);
    }
    if (spec.null_rate > 0 && spec.queries == QuerySet::kAll) {
        add("is_null",
            std::make_shared<milvus::expr::NullExpr>(
                ColumnOf(field, spec),
                milvus::proto::plan::NullExpr_NullOp_IsNull));
        add("is_not_null",
            std::make_shared<milvus::expr::NullExpr>(
                ColumnOf(field, spec),
                milvus::proto::plan::NullExpr_NullOp_IsNotNull));
    }
    if (spec.kind == Kind::kVarchar && spec.queries == QuerySet::kAll) {
        const char lead = LeadOf(spec);
        auto one = FormatKey(0, spec.width, lead);
        auto match_one = one;
        match_one.pop_back();
        match_one += "%Z";
        std::string match_fixed;
        match_fixed.push_back(lead);
        match_fixed += "000%Z";
        add("prefix_narrow",
            Unary(spec,
                  field,
                  proto::plan::OpType::PrefixMatch,
                  LitString(one)));
        add("prefix_wide",
            Unary(spec,
                  field,
                  proto::plan::OpType::PrefixMatch,
                  LitString(std::string{lead, '0'})));
        add("match_one",
            Unary(spec, field, proto::plan::OpType::Match, LitString(match_one)));
        add("match_fixed",
            Unary(spec,
                  field,
                  proto::plan::OpType::Match,
                  LitString(match_fixed)));
        add("inner_rare",
            Unary(spec,
                  field,
                  proto::plan::OpType::InnerMatch,
                  LitString("SENTINEL")));
        add("inner_wide",
            Unary(spec,
                  field,
                  proto::plan::OpType::InnerMatch,
                  LitString("0000")));
        add("regex_one",
            Unary(spec, field, proto::plan::OpType::RegexMatch, LitString(one)));
        add("regex_wide",
            Unary(spec,
                  field,
                  proto::plan::OpType::RegexMatch,
                  LitString(std::string{lead} + ".*Z")));
    }
    return queries;
}

struct Loaded {
    std::shared_ptr<milvus::Schema> schema;
    milvus::IndexMetaPtr meta;
    milvus::FieldId pk;
    milvus::FieldId value;
    milvus::segcore::SegmentGrowingPtr off;
    milvus::segcore::SegmentGrowingPtr on;
    int64_t covered = 0;
    int64_t active = 0;
    int64_t raw_bytes = 0;
    int64_t index_bytes = 0;
    int64_t segment_on_bytes = 0;
    int64_t segment_off_bytes = 0;
    std::string phase;
};

int64_t
ValueOfRow(const Spec& spec, int64_t row, int& sentinel_left, bool& is_sentinel) {
    const bool is_null = spec.null_rate > 0 && row % 10 == 0;
    is_sentinel = false;
    if (is_null) {
        return 0;
    }
    if (spec.sentinel && !spec.mono && sentinel_left > 0) {
        --sentinel_left;
        is_sentinel = true;
        return spec.distinct;
    }
    if (spec.mono) {
        return row;
    }
    return row % spec.distinct;
}

template <typename T>
void
InsertNumeric(milvus::segcore::SegmentGrowing* segment,
              const std::shared_ptr<milvus::Schema>& schema,
              milvus::FieldId pk,
              milvus::FieldId value,
              const std::vector<int64_t>& pks,
              const std::vector<T>& values,
              const bool* valid) {
    const auto n = static_cast<int64_t>(pks.size());
    auto proto = std::make_shared<milvus::InsertRecordProto>();
    proto->set_num_rows(n);
    auto pk_array = milvus::segcore::CreateDataArrayFrom(
        pks.data(), nullptr, n, (*schema)[pk]);
    auto value_array = milvus::segcore::CreateDataArrayFrom(
        values.data(), valid, n, (*schema)[value]);
    proto->mutable_fields_data()->AddAllocated(pk_array.release());
    proto->mutable_fields_data()->AddAllocated(value_array.release());
    const auto offset = segment->PreInsert(n);
    std::vector<int64_t> row_ids(static_cast<size_t>(n));
    std::vector<milvus::Timestamp> timestamps(static_cast<size_t>(n), 1);
    for (int64_t i = 0; i < n; ++i) {
        row_ids[static_cast<size_t>(i)] = offset + i;
    }
    segment->Insert(offset, n, row_ids.data(), timestamps.data(), proto);
}

void
InsertStrings(milvus::segcore::SegmentGrowing* segment,
              const std::shared_ptr<milvus::Schema>& schema,
              milvus::FieldId pk,
              milvus::FieldId value,
              const std::vector<int64_t>& pks,
              const std::vector<std::string>& values,
              const bool* valid) {
    const auto n = static_cast<int64_t>(pks.size());
    auto proto = std::make_shared<milvus::InsertRecordProto>();
    proto->set_num_rows(n);
    auto pk_array = milvus::segcore::CreateDataArrayFrom(
        pks.data(), nullptr, n, (*schema)[pk]);
    auto value_array = milvus::segcore::CreateDataArrayFrom(
        values.data(), valid, n, (*schema)[value]);
    proto->mutable_fields_data()->AddAllocated(pk_array.release());
    proto->mutable_fields_data()->AddAllocated(value_array.release());
    const auto offset = segment->PreInsert(n);
    std::vector<int64_t> row_ids(static_cast<size_t>(n));
    std::vector<milvus::Timestamp> timestamps(static_cast<size_t>(n), 1);
    for (int64_t i = 0; i < n; ++i) {
        row_ids[static_cast<size_t>(i)] = offset + i;
    }
    segment->Insert(offset, n, row_ids.data(), timestamps.data(), proto);
}

struct Batch {
    std::vector<int64_t> pks;
    std::vector<int32_t> i32;
    std::vector<int64_t> i64;
    std::vector<double> f64;
    std::vector<std::string> str;
    std::unique_ptr<bool[]> valid;
    int64_t char_bytes = 0;
};

Batch
MakeBatch(const Spec& spec, int64_t begin, int64_t end, int& sentinel_left) {
    Batch batch;
    const auto n = static_cast<size_t>(end - begin);
    batch.pks.resize(n);
    if (spec.null_rate > 0) {
        batch.valid = std::make_unique<bool[]>(n);
    }
    if (spec.kind == Kind::kInt32) {
        batch.i32.resize(n);
    } else if (spec.kind == Kind::kInt64) {
        batch.i64.resize(n);
    } else if (spec.kind == Kind::kDouble) {
        batch.f64.resize(n);
    } else {
        batch.str.resize(n);
    }
    for (size_t i = 0; i < n; ++i) {
        const auto row = begin + static_cast<int64_t>(i);
        batch.pks[i] = row;
        const bool is_null = spec.null_rate > 0 && row % 10 == 0;
        if (batch.valid) {
            batch.valid[i] = !is_null;
        }
        bool is_sentinel = false;
        const auto key = ValueOfRow(spec, row, sentinel_left, is_sentinel);
        if (spec.kind == Kind::kInt32) {
            batch.i32[i] = static_cast<int32_t>(key);
        } else if (spec.kind == Kind::kInt64) {
            batch.i64[i] = key;
        } else if (spec.kind == Kind::kDouble) {
            batch.f64[i] = static_cast<double>(key);
        } else if (!is_null && is_sentinel) {
            batch.str[i] = SentinelString(spec.width);
            batch.char_bytes += static_cast<int64_t>(batch.str[i].size());
        } else if (!is_null) {
            batch.str[i] = FormatKey(key, spec.width, LeadOf(spec));
            batch.char_bytes += static_cast<int64_t>(batch.str[i].size());
        }
    }
    return batch;
}

void
InsertBatch(milvus::segcore::SegmentGrowing* segment, const Loaded& loaded, const Batch& batch) {
    const bool* valid = batch.valid.get();
    if (!batch.i32.empty()) {
        InsertNumeric(segment, loaded.schema, loaded.pk, loaded.value, batch.pks, batch.i32, valid);
    } else if (!batch.i64.empty()) {
        InsertNumeric(segment, loaded.schema, loaded.pk, loaded.value, batch.pks, batch.i64, valid);
    } else if (!batch.f64.empty()) {
        InsertNumeric(segment, loaded.schema, loaded.pk, loaded.value, batch.pks, batch.f64, valid);
    } else {
        InsertStrings(segment, loaded.schema, loaded.pk, loaded.value, batch.pks, batch.str, valid);
    }
}

int64_t
RawBytes(const Spec& spec, int64_t rows, int64_t char_bytes) {
    switch (spec.kind) {
        case Kind::kInt32:
            return rows * static_cast<int64_t>(sizeof(int32_t));
        case Kind::kInt64:
            return rows * static_cast<int64_t>(sizeof(int64_t));
        case Kind::kDouble:
            return rows * static_cast<int64_t>(sizeof(double));
        case Kind::kVarchar:
            return rows * static_cast<int64_t>(sizeof(std::string)) + char_bytes;
    }
    return 0;
}

Loaded
OpenPair(const Spec& spec) {
    Loaded loaded;
    loaded.schema = std::make_shared<milvus::Schema>();
    loaded.pk = loaded.schema->AddDebugField("pk", milvus::DataType::INT64);
    loaded.schema->set_primary_field_id(loaded.pk);
    loaded.value = loaded.schema->AddDebugField(
        "value", MilvusType(spec.kind), spec.null_rate > 0);
    std::map<milvus::FieldId, milvus::FieldIndexMeta> metas;
    std::map<std::string, std::string> params{
        {knowhere::meta::INDEX_TYPE, "STL_SORT"}};
    metas.emplace(loaded.value,
                  milvus::FieldIndexMeta(
                      loaded.value, std::move(params), {}));
    loaded.meta =
        std::make_shared<milvus::CollectionIndexMeta>(1024, std::move(metas));
    auto& config = milvus::segcore::SegcoreConfig::default_config();
    config.set_enable_growing_scalar_index(false);
    loaded.off = milvus::segcore::CreateGrowingSegment(
        loaded.schema, loaded.meta, g_segment_seq++, config);
    config.set_enable_growing_scalar_index(true);
    loaded.on = milvus::segcore::CreateGrowingSegment(
        loaded.schema, loaded.meta, g_segment_seq++, config);
    config.set_enable_growing_scalar_index(false);
    return loaded;
}

void
ReadMemory(Loaded& loaded) {
    auto* on = dynamic_cast<milvus::segcore::SegmentGrowingImpl*>(loaded.on.get());
    auto* off = dynamic_cast<milvus::segcore::SegmentGrowingImpl*>(loaded.off.get());
    if (on == nullptr || off == nullptr) {
        Die("growing segment is not SegmentGrowingImpl");
    }
    loaded.index_bytes = on->GrowingIndexMemoryUsage(loaded.value);
    loaded.segment_on_bytes =
        static_cast<int64_t>(on->GetMemoryUsageInBytes());
    loaded.segment_off_bytes =
        static_cast<int64_t>(off->GetMemoryUsageInBytes());
    if (off->GrowingIndexMemoryUsage(loaded.value) != 0) {
        Die("index-off segment built a growing scalar index");
    }
    loaded.active = on->get_row_count();
    auto pin = on->PinGrowingIndex(nullptr, loaded.value);
    loaded.covered = pin ? pin.CoveredRowEnd() : 0;
}

std::string
PhaseOf(const Spec& spec, int64_t covered) {
    if (covered <= 0) {
        return "none";
    }
    return DomainOf(spec) >= kCardinality ? "sort" : "bitmap";
}

void
LoadAll(Loaded& loaded, const Spec& spec, int64_t batch_rows) {
    int sentinel_left = spec.sentinel && !spec.mono ? kSentinelRows : 0;
    int64_t char_bytes = 0;
    auto insert_range = [&](int64_t begin, int64_t end) {
        for (int64_t cursor = begin; cursor < end;) {
            const auto n = std::min(batch_rows, end - cursor);
            auto batch = MakeBatch(spec, cursor, cursor + n, sentinel_left);
            char_bytes += batch.char_bytes;
            InsertBatch(loaded.off.get(), loaded, batch);
            InsertBatch(loaded.on.get(), loaded, batch);
            cursor += n;
        }
    };
    if (spec.expect_tail == 8192) {
        insert_range(0, spec.rows - 8192);
        insert_range(spec.rows - 8192, spec.rows);
    } else {
        insert_range(0, spec.rows);
    }
    loaded.raw_bytes = RawBytes(spec, spec.rows, char_bytes);
    ReadMemory(loaded);
    loaded.phase = PhaseOf(spec, loaded.covered);
    if (spec.expect_tail >= 0 &&
        loaded.active - loaded.covered != spec.expect_tail) {
        Die(fmt::format(
            "{} tail {} != expected {} (active {} covered {})",
            spec.name,
            loaded.active - loaded.covered,
            spec.expect_tail,
            loaded.active,
            loaded.covered));
    }
    if (loaded.active != spec.rows) {
        Die(fmt::format("{} active {} != rows {}", spec.name, loaded.active, spec.rows));
    }
}

std::shared_ptr<const milvus::plan::PlanNode>
MakePlan(const std::shared_ptr<milvus::expr::ITypeExpr>& expr) {
    milvus::plan::PlanNodePtr filter =
        std::make_shared<milvus::plan::FilterBitsNode>(
            DEFAULT_PLANNODE_ID, expr);
    std::vector<milvus::plan::PlanNodePtr> sources{filter};
    return std::make_shared<milvus::plan::MvccNode>("1", std::move(sources));
}

std::shared_ptr<milvus::exec::QueryContext>
MakeContext(const milvus::segcore::SegmentInternalInterface* segment) {
    auto context = std::make_shared<milvus::exec::QueryContext>(
        ::DEAFULT_QUERY_ID,
        segment,
        segment->get_row_count(),
        milvus::MAX_TIMESTAMP);
    context->set_read_snapshot(segment->CaptureReadSnapshot());
    return context;
}

Bits
Execute(const std::shared_ptr<milvus::exec::QueryContext>& context,
        const std::shared_ptr<const milvus::plan::PlanNode>& plan) {
    auto fragment = milvus::plan::PlanFragment(plan);
    auto row = milvus::query::ExecPlanNodeVisitor::ExecuteTask(fragment, context);
    if (row == nullptr || row->childrens().empty()) {
        Die("ExecuteTask returned an empty row vector");
    }
    auto column = milvus::query::GetColumnVectorForTest(row->childrens()[0]);
    if (column == nullptr) {
        Die("ExecuteTask result is not a column");
    }
    Bits bits;
    bits.excluded = true;
    bits.data.resize(column->size());
    bits.valid.resize(column->size());
    milvus::BitsetTypeView view(column->GetRawData(), column->size());
    for (size_t i = 0; i < column->size(); ++i) {
        bits.data[i] = static_cast<bool>(view[i]) ? 1 : 0;
        bits.valid[i] = column->ValidAt(i) ? 1 : 0;
    }
    g_sink += column->size();
    return bits;
}

template <typename F>
double
TrialMicros(F&& fn) {
    const auto start = Clock::now();
    int calls = 0;
    double elapsed = 0;
    do {
        g_sink += fn();
        ++calls;
        elapsed = std::chrono::duration<double, std::micro>(Clock::now() - start)
                      .count();
    } while (elapsed < kBudgetUs && calls < kMaxCalls);
    return elapsed / static_cast<double>(calls);
}

template <typename A, typename B>
std::pair<double, double>
MedianPair(A&& index_fn, B&& raw_fn) {
    g_sink += index_fn();
    g_sink += raw_fn();
    std::vector<double> index_us;
    std::vector<double> raw_us;
    index_us.reserve(kTrials);
    raw_us.reserve(kTrials);
    for (int trial = 0; trial < kTrials; ++trial) {
        index_us.push_back(TrialMicros(index_fn));
        raw_us.push_back(TrialMicros(raw_fn));
    }
    std::sort(index_us.begin(), index_us.end());
    std::sort(raw_us.begin(), raw_us.end());
    return {index_us[index_us.size() / 2], raw_us[raw_us.size() / 2]};
}

double
Speedup(double raw_us, double index_us) {
    if (index_us <= 0) {
        return 0;
    }
    return raw_us / index_us;
}

void
EmitQuery(const std::string& suite,
          const Spec& spec,
          const Loaded& loaded,
          const Query& query,
          double index_us,
          double raw_us,
          size_t pass_rows) {
    std::cout << fmt::format(
        "query,{},{},{},{},{},{},{},{},{},{:.3f},{:.3f},{:.3f}\n",
        suite,
        spec.name,
        spec.rows,
        loaded.covered,
        loaded.active - loaded.covered,
        loaded.phase,
        query.name,
        query.keys,
        pass_rows,
        index_us,
        raw_us,
        Speedup(raw_us, index_us));
    std::cout.flush();
}

Bits
DecodeOffset(const milvus::VectorPtr& result) {
    auto column = milvus::query::GetColumnVectorForTest(result);
    if (column == nullptr) {
        Die("offset Eval returned a null column");
    }
    Bits bits;
    bits.excluded = false;
    bits.data.resize(column->size());
    bits.valid.resize(column->size());
    milvus::BitsetTypeView view(column->GetRawData(), column->size());
    for (size_t i = 0; i < column->size(); ++i) {
        bits.data[i] = static_cast<bool>(view[i]) ? 1 : 0;
        bits.valid[i] = column->ValidAt(i) ? 1 : 0;
    }
    g_sink += column->size();
    return bits;
}

struct PreparedOffset {
    std::shared_ptr<milvus::exec::QueryContext> context;
    std::unique_ptr<milvus::exec::ExecContext> exec;
    std::unique_ptr<milvus::exec::ExprSet> exprs;

    Bits
    Eval(milvus::exec::OffsetVector& offsets) const {
        std::vector<milvus::VectorPtr> results;
        milvus::exec::EvalCtx eval(exec.get(), &offsets);
        exprs->Eval(eval, results);
        if (results.size() != 1 || results[0] == nullptr) {
            Die("offset Eval returned no result");
        }
        return DecodeOffset(results[0]);
    }
};

PreparedOffset
PrepareOffset(const milvus::segcore::SegmentInternalInterface* segment,
              const std::shared_ptr<milvus::expr::ITypeExpr>& expr) {
    PreparedOffset prepared;
    prepared.context = MakeContext(segment);
    prepared.exec =
        std::make_unique<milvus::exec::ExecContext>(prepared.context.get());
    std::vector<milvus::expr::TypedExprPtr> exprs{expr};
    prepared.exprs =
        std::make_unique<milvus::exec::ExprSet>(exprs, prepared.exec.get());
    return prepared;
}

void
CheckOffsetAgainstScan(const Bits& offset,
                       const Bits& scan,
                       const milvus::exec::OffsetVector& offsets,
                       const std::string& label) {
    if (offset.data.size() != offsets.size()) {
        Die(label + " offset result size differs");
    }
    for (size_t i = 0; i < offsets.size(); ++i) {
        const auto row = static_cast<size_t>(offsets[i]);
        if (row >= scan.data.size()) {
            Die(label + " offset is outside the scan");
        }
        if (offset.data[i] == scan.data[row]) {
            Die(fmt::format(
                "{} offset {} row {} agrees with the excluded scan bit {}",
                label,
                i,
                row,
                static_cast<int>(scan.data[row])));
        }
    }
}

milvus::exec::OffsetVector
MakeOffsets(int64_t rows, int count) {
    milvus::exec::OffsetVector offsets;
    offsets.resize(static_cast<size_t>(count));
    const auto stride = std::max<int64_t>(1, rows / count);
    for (int i = 0; i < count; ++i) {
        const auto row = std::min(rows - 1, static_cast<int64_t>(i) * stride);
        offsets[static_cast<size_t>(i)] = static_cast<int32_t>(row);
    }
    return offsets;
}

Query
BinaryTen(const Spec& spec, milvus::FieldId field) {
    const auto bound = BoundOf(spec, 0.10);
    return Query{
        "binary_10pct",
        std::make_shared<milvus::expr::BinaryRangeFilterExpr>(
            ColumnOf(field, spec),
            LitKey(spec, 0),
            LitKey(spec, bound),
            true,
            false),
        0};
}

void
RunOffset(const Spec& spec,
          const Loaded& loaded,
          const Query& query,
          const Bits& scan_on,
          const Bits& scan_off) {
    for (int count : {100, 1000}) {
        auto offsets = MakeOffsets(spec.rows, count);
        auto on = PrepareOffset(loaded.on.get(), query.expr);
        auto off = PrepareOffset(loaded.off.get(), query.expr);
        auto on_bits = on.Eval(offsets);
        auto off_bits = off.Eval(offsets);
        MustMatch(on_bits,
                  off_bits,
                  spec.name + " offset " + std::to_string(count));
        MustMatch(on_bits, on.Eval(offsets), spec.name + " offset reuse");
        if (spec.null_rate == 0) {
            CheckOffsetAgainstScan(
                on_bits, scan_on, offsets, spec.name + " offset/index");
            CheckOffsetAgainstScan(
                off_bits, scan_off, offsets, spec.name + " offset/raw");
        }
        Query named = query;
        named.name = query.name + "_off" + std::to_string(count);
        auto timed = MedianPair(
            [&] { return on.Eval(offsets).data.size(); },
            [&] { return off.Eval(offsets).data.size(); });
        EmitQuery("offset",
                  spec,
                  loaded,
                  named,
                  timed.first,
                  timed.second,
                  PassRows(on_bits));
    }
}

void
RunQueries(const std::string& suite, const Spec& spec, Loaded& loaded) {
    auto queries = BuildQueries(spec, loaded.value);
    auto on_ctx = MakeContext(loaded.on.get());
    auto off_ctx = MakeContext(loaded.off.get());
    const Query* binary = nullptr;
    Bits binary_on;
    Bits binary_off;
    for (const auto& query : queries) {
        auto plan_on = MakePlan(query.expr);
        auto plan_off = MakePlan(query.expr);
        auto on_bits = Execute(on_ctx, plan_on);
        auto off_bits = Execute(off_ctx, plan_off);
        MustMatch(on_bits, off_bits, spec.name + " " + query.name);
        auto timed = MedianPair(
            [&] { return Execute(on_ctx, plan_on).data.size(); },
            [&] { return Execute(off_ctx, plan_off).data.size(); });
        auto on_again = Execute(on_ctx, plan_on);
        MustMatch(on_bits, on_again, spec.name + " " + query.name + " reuse");
        EmitQuery(suite, spec, loaded, query, timed.first, timed.second, PassRows(on_bits));
        if (query.name == "binary_10pct") {
            binary = &query;
            binary_on = std::move(on_bits);
            binary_off = std::move(off_bits);
        }
    }
    if (spec.offset) {
        auto range = binary == nullptr ? BinaryTen(spec, loaded.value) : *binary;
        if (binary == nullptr) {
            auto plan_on = MakePlan(range.expr);
            auto plan_off = MakePlan(range.expr);
            binary_on = Execute(on_ctx, plan_on);
            binary_off = Execute(off_ctx, plan_off);
            MustMatch(binary_on, binary_off, spec.name + " offset baseline");
        }
        RunOffset(spec, loaded, range, binary_on, binary_off);
    }
}

void
EmitMemory(const Spec& spec, const Loaded& loaded) {
    const double ratio = loaded.raw_bytes == 0
                             ? 0
                             : static_cast<double>(loaded.index_bytes) /
                                   static_cast<double>(loaded.raw_bytes);
    std::cout << fmt::format(
        "memory,{},{},{},{},{},{},{},{},{:.4f}\n",
        spec.name,
        KindName(spec.kind),
        loaded.phase,
        spec.rows,
        loaded.raw_bytes,
        loaded.index_bytes,
        loaded.segment_on_bytes,
        loaded.segment_off_bytes,
        ratio);
    std::cout.flush();
}

struct BatchTime {
    double us = 0;
    int64_t end_row = 0;
};

double
Percentile(std::vector<double> values, double fraction) {
    if (values.empty()) {
        return 0;
    }
    std::sort(values.begin(), values.end());
    auto index = static_cast<size_t>(std::ceil(fraction * static_cast<double>(values.size())));
    if (index == 0) {
        index = 1;
    }
    index -= 1;
    if (index >= values.size()) {
        index = values.size() - 1;
    }
    return values[index];
}

void
EmitWrite(const std::string& name,
          const std::string& side,
          int64_t rows,
          const std::vector<BatchTime>& times) {
    std::vector<double> samples;
    samples.reserve(times.size());
    double total = 0;
    double max_us = 0;
    int64_t max_row = 0;
    for (const auto& sample : times) {
        samples.push_back(sample.us);
        total += sample.us;
        if (sample.us >= max_us) {
            max_us = sample.us;
            max_row = sample.end_row;
        }
    }
    const double mean = times.empty() ? 0 : total / static_cast<double>(times.size());
    std::cout << fmt::format(
        "write,{},{},{},{},{:.3f},{:.3f},{:.3f},{:.3f},{}\n",
        name,
        side,
        rows,
        times.size(),
        total,
        mean,
        Percentile(std::move(samples), 0.99),
        max_us,
        max_row);
    std::cout.flush();
}

void
StreamWrite(const Spec& spec, const std::string& name, bool snapshot_memory) {
    std::cerr << "[write] " << name << " rows=" << spec.rows << std::endl;
    auto loaded = OpenPair(spec);
    int sentinel_left = spec.sentinel && !spec.mono ? kSentinelRows : 0;
    std::vector<BatchTime> off_times;
    std::vector<BatchTime> on_times;
    int64_t char_bytes = 0;
    const int64_t marks[] = {100000, 500000, 1000000};
    size_t mark = 0;
    for (int64_t begin = 0; begin < spec.rows; begin += 1000) {
        const auto end = std::min(spec.rows, begin + 1000);
        auto batch = MakeBatch(spec, begin, end, sentinel_left);
        char_bytes += batch.char_bytes;
        const auto off_start = Clock::now();
        InsertBatch(loaded.off.get(), loaded, batch);
        off_times.push_back(
            {std::chrono::duration<double, std::micro>(Clock::now() - off_start).count(),
             end});
        const auto on_start = Clock::now();
        InsertBatch(loaded.on.get(), loaded, batch);
        on_times.push_back(
            {std::chrono::duration<double, std::micro>(Clock::now() - on_start).count(),
             end});
        if (snapshot_memory) {
            while (mark < 3 && end >= marks[mark] && begin < marks[mark]) {
                loaded.raw_bytes = RawBytes(spec, end, char_bytes);
                ReadMemory(loaded);
                loaded.phase = PhaseOf(spec, loaded.covered);
                Spec point = spec;
                point.name = name + "_at_" + std::to_string(marks[mark]);
                point.rows = end;
                EmitMemory(point, loaded);
                ++mark;
            }
        }
    }
    EmitWrite(name, "off", spec.rows, off_times);
    EmitWrite(name, "on", spec.rows, on_times);
    auto queries = BuildQueries(spec, loaded.value);
    if (!queries.empty()) {
        loaded.raw_bytes = RawBytes(spec, spec.rows, char_bytes);
        ReadMemory(loaded);
        loaded.phase = PhaseOf(spec, loaded.covered);
        auto on_ctx = MakeContext(loaded.on.get());
        auto off_ctx = MakeContext(loaded.off.get());
        auto plan_on = MakePlan(queries.front().expr);
        auto plan_off = MakePlan(queries.front().expr);
        MustMatch(Execute(on_ctx, plan_on),
                  Execute(off_ctx, plan_off),
                  name + " write check");
    }
}

void
EmitSwitch(const std::string& side,
           const std::string& metric,
           int64_t row,
           double us,
           int64_t extra,
           const std::string& phase) {
    std::cout << fmt::format(
        "switch,int64_d100_then_unique,{},{},{},{:.3f},{},{}\n",
        side,
        metric,
        row,
        us,
        extra,
        phase);
}

void
EmitSwitchSide(const std::string& side,
               const std::string& prefix,
               int64_t rows,
               const std::vector<BatchTime>& times,
               const std::string& phase) {
    std::vector<double> samples;
    samples.reserve(times.size());
    double total = 0;
    double max_us = 0;
    int64_t max_row = 0;
    for (const auto& sample : times) {
        samples.push_back(sample.us);
        total += sample.us;
        if (sample.us >= max_us) {
            max_us = sample.us;
            max_row = sample.end_row;
        }
    }
    const double mean = times.empty() ? 0 : total / static_cast<double>(times.size());
    EmitSwitch(side, prefix + "_total_us", rows, total, static_cast<int64_t>(times.size()), phase);
    EmitSwitch(side, prefix + "_mean_us", rows, mean, 0, phase);
    EmitSwitch(side, prefix + "_p99_us", rows, Percentile(std::move(samples), 0.99), 0, phase);
    EmitSwitch(side, prefix + "_max_us", max_row, max_us, 0, phase);
}

void
RunSwitch(int64_t low_rows, int64_t post_rows) {
    std::cerr << "[switch] low=" << low_rows << " post=" << post_rows << std::endl;
    Spec low;
    low.name = "switch_low";
    low.kind = Kind::kInt64;
    low.rows = low_rows;
    low.distinct = 100;
    low.sentinel = false;
    auto loaded = OpenPair(low);
    int sentinel_left = 0;
    std::vector<BatchTime> low_on;
    std::vector<BatchTime> low_off;
    auto time_both = [&](const Spec& spec,
                         int64_t begin,
                         int64_t end,
                         std::vector<BatchTime>* on_out,
                         std::vector<BatchTime>* off_out) {
        auto batch = MakeBatch(spec, begin, end, sentinel_left);
        const auto on_start = Clock::now();
        InsertBatch(loaded.on.get(), loaded, batch);
        if (on_out != nullptr) {
            on_out->push_back(
                {std::chrono::duration<double, std::micro>(Clock::now() - on_start).count(),
                 end});
        }
        const auto off_start = Clock::now();
        InsertBatch(loaded.off.get(), loaded, batch);
        if (off_out != nullptr) {
            off_out->push_back(
                {std::chrono::duration<double, std::micro>(Clock::now() - off_start).count(),
                 end});
        }
    };
    for (int64_t begin = 0; begin < low_rows; begin += 1000) {
        time_both(low, begin, std::min(low_rows, begin + 1000), &low_on, &low_off);
    }
    ReadMemory(loaded);
    const auto bitmap_phase = PhaseOf(low, loaded.covered);
    EmitSwitch("on",
               "pre_index_bytes",
               low_rows,
               static_cast<double>(loaded.index_bytes),
               loaded.covered,
               bitmap_phase);

    Spec high = low;
    high.name = "switch_high";
    high.mono = true;
    high.rows = low_rows + 1000 + post_rows;
    const int64_t cross_end = low_rows + 1000;
    BatchTime cross_on;
    BatchTime cross_off;
    {
        auto batch = MakeBatch(high, low_rows, cross_end, sentinel_left);
        const auto on_start = Clock::now();
        InsertBatch(loaded.on.get(), loaded, batch);
        cross_on = {
            std::chrono::duration<double, std::micro>(Clock::now() - on_start).count(),
            cross_end};
        const auto off_start = Clock::now();
        InsertBatch(loaded.off.get(), loaded, batch);
        cross_off = {
            std::chrono::duration<double, std::micro>(Clock::now() - off_start).count(),
            cross_end};
    }
    ReadMemory(loaded);
    if (loaded.covered != cross_end) {
        Die(fmt::format(
            "bitmap to sort switch did not publish the crossing batch (covered {} expected {})",
            loaded.covered,
            cross_end));
    }
    const std::string sort_phase = "sort";
    EmitSwitch("on", "cross_us", cross_on.end_row, cross_on.us, loaded.covered, sort_phase);
    EmitSwitch("off", "cross_us", cross_off.end_row, cross_off.us, 0, sort_phase);
    EmitSwitch("on",
               "cross_index_bytes",
               cross_end,
               static_cast<double>(loaded.index_bytes),
               loaded.covered,
               sort_phase);

    std::vector<BatchTime> post_on;
    std::vector<BatchTime> post_off;
    for (int64_t begin = cross_end; begin < high.rows; begin += 1000) {
        time_both(high, begin, std::min(high.rows, begin + 1000), &post_on, &post_off);
    }
    ReadMemory(loaded);
    loaded.phase = sort_phase;
    EmitSwitchSide("on", "low", low_rows, low_on, bitmap_phase);
    EmitSwitchSide("off", "low", low_rows, low_off, bitmap_phase);
    EmitSwitchSide("on", "post", post_rows, post_on, sort_phase);
    EmitSwitchSide("off", "post", post_rows, post_off, sort_phase);
    EmitSwitch("on",
               "post_index_bytes",
               high.rows,
               static_cast<double>(loaded.index_bytes),
               loaded.covered,
               sort_phase);
    std::cout.flush();
    Spec check = high;
    check.queries = QuerySet::kTail;
    auto queries = BuildQueries(check, loaded.value);
    if (!queries.empty()) {
        MustMatch(Execute(MakeContext(loaded.on.get()), MakePlan(queries.front().expr)),
                  Execute(MakeContext(loaded.off.get()), MakePlan(queries.front().expr)),
                  "switch equality");
    }
}

Spec
S(std::string name,
  Kind kind,
  int64_t rows,
  int64_t distinct,
  bool mono,
  double null_rate,
  int width,
  bool sentinel,
  int64_t expect_tail,
  QuerySet queries,
  bool offset) {
    Spec spec;
    spec.name = std::move(name);
    spec.kind = kind;
    spec.rows = rows;
    spec.distinct = mono ? rows : distinct;
    spec.mono = mono;
    spec.null_rate = null_rate;
    spec.width = width;
    spec.sentinel = sentinel && !mono;
    spec.expect_tail = expect_tail;
    spec.queries = queries;
    spec.offset = offset;
    return spec;
}

std::vector<Spec>
Matrix(bool quick) {
    std::vector<Spec> specs;
    if (quick) {
        specs.push_back(S("int32_r_d10", Kind::kInt32, kQuickFull, 10, false, 0, 0, true, 0, QuerySet::kAll, true));
        specs.push_back(S("int32_r_d10000", Kind::kInt32, kQuickFull, 10000, false, 0, 0, true, 0, QuerySet::kAll, true));
        specs.push_back(S("double_r_d100_n10", Kind::kDouble, kQuickFull, 100, false, 0.1, 0, true, 0, QuerySet::kAll, false));
        specs.push_back(S("varchar12_r_d100", Kind::kVarchar, kQuickFull, 100, false, 0, 12, true, 0, QuerySet::kAll, true));
        specs.push_back(S("int32_r_d10_tail", Kind::kInt32, kQuickTail, 10, false, 0, 0, true, 8192, QuerySet::kTail, false));
        return specs;
    }
    const int64_t cards[] = {10, 100, 400, 10000, 100000};
    for (auto card : cards) {
        const bool offset = card == 100;
        specs.push_back(S("int32_r_d" + std::to_string(card),
                          Kind::kInt32,
                          kFull500,
                          card,
                          false,
                          0,
                          0,
                          true,
                          0,
                          QuerySet::kAll,
                          offset));
    }
    for (auto card : {100, 10000, 100000}) {
        specs.push_back(S("int64_r_d" + std::to_string(card),
                          Kind::kInt64,
                          kFull500,
                          card,
                          false,
                          0,
                          0,
                          true,
                          0,
                          QuerySet::kAll,
                          card == 100000));
    }
    specs.push_back(S("int32_mono", Kind::kInt32, kFull500, 0, true, 0, 0, false, 0, QuerySet::kAll, false));
    specs.push_back(S("int64_mono", Kind::kInt64, kFull500, 0, true, 0, 0, false, 0, QuerySet::kAll, false));
    specs.push_back(S("double_r_d100_n0", Kind::kDouble, kFull500, 100, false, 0, 0, true, 0, QuerySet::kAll, false));
    specs.push_back(S("double_r_d10000_n0", Kind::kDouble, kFull500, 10000, false, 0, 0, true, 0, QuerySet::kAll, false));
    specs.push_back(S("double_r_d100_n10", Kind::kDouble, kFull500, 100, false, 0.1, 0, true, 0, QuerySet::kAll, false));
    specs.push_back(S("double_r_d10000_n10", Kind::kDouble, kFull500, 10000, false, 0.1, 0, true, 0, QuerySet::kAll, false));
    for (auto card : cards) {
        specs.push_back(S("varchar12_r_d" + std::to_string(card),
                          Kind::kVarchar,
                          kFull500,
                          card,
                          false,
                          0,
                          12,
                          true,
                          0,
                          QuerySet::kAll,
                          card == 100));
    }
    for (auto card : {100, 10000}) {
        specs.push_back(S("varchar64_r_d" + std::to_string(card),
                          Kind::kVarchar,
                          kFull500,
                          card,
                          false,
                          0,
                          64,
                          true,
                          0,
                          QuerySet::kAll,
                          false));
    }
    specs.push_back(S("varchar12_mono", Kind::kVarchar, kFull500, 0, true, 0, 12, false, 0, QuerySet::kAll, false));
    specs.push_back(S("int64_r_d500000", Kind::kInt64, kFull1M, 500000, false, 0, 0, true, 0, QuerySet::kAll, false));
    specs.push_back(S("int32_r_d100_100k", Kind::kInt32, 100000, 100, false, 0, 0, true, -1, QuerySet::kCore, false));
    specs.push_back(S("int64_r_d100000_100k", Kind::kInt64, 100000, 100000, false, 0, 0, true, -1, QuerySet::kCore, false));
    specs.push_back(S("varchar64_r_d100_100k", Kind::kVarchar, 100000, 100, false, 0, 64, true, -1, QuerySet::kCore, false));
    specs.push_back(S("int32_r_d100_tail500", Kind::kInt32, kTail500, 100, false, 0, 0, true, 8192, QuerySet::kTail, false));
    specs.push_back(S("int64_r_d100000_tail500", Kind::kInt64, kTail500, 100000, false, 0, 0, true, 8192, QuerySet::kTail, false));
    specs.push_back(S("int32_r_d100_1m", Kind::kInt32, kFull1M, 100, false, 0, 0, true, 0, QuerySet::kTail, false));
    specs.push_back(S("int32_r_d100_tail1m", Kind::kInt32, kTail1M, 100, false, 0, 0, true, 8192, QuerySet::kTail, false));
    specs.push_back(S("int64_r_d100000_1m", Kind::kInt64, kFull1M, 100000, false, 0, 0, true, 0, QuerySet::kTail, false));
    specs.push_back(S("int64_r_d100000_tail1m", Kind::kInt64, kTail1M, 100000, false, 0, 0, true, 8192, QuerySet::kTail, false));
    return specs;
}

void
RunMatrix(bool quick) {
    for (const auto& spec : Matrix(quick)) {
        std::cerr << "[query] " << spec.name << " rows=" << spec.rows << std::endl;
        auto loaded = OpenPair(spec);
        LoadAll(loaded, spec, kChunk);
        std::cerr << "[query] " << spec.name << " covered=" << loaded.covered
                  << " phase=" << loaded.phase
                  << " index_bytes=" << loaded.index_bytes << std::endl;
        const char* suite = spec.queries == QuerySet::kTail ? "tail"
                            : spec.queries == QuerySet::kCore ? "scale"
                                                              : "matrix";
        RunQueries(suite, spec, loaded);
        if (!quick && (spec.rows == 100000 || spec.rows == kFull500 ||
                       spec.rows == kFull1M)) {
            EmitMemory(spec, loaded);
        }
    }
}

std::string
CpuModel() {
    std::ifstream input("/proc/cpuinfo");
    std::string line;
    while (std::getline(input, line)) {
        if (line.rfind("model name", 0) == 0) {
            const auto pos = line.find(':');
            if (pos != std::string::npos && pos + 2 <= line.size()) {
                return line.substr(pos + 2);
            }
        }
    }
    return "unknown";
}

void
InitRuntime() {
    const auto root = std::filesystem::path("/tmp/growing-hybrid-bench-runtime");
    std::filesystem::create_directories(root / "local");
    std::filesystem::create_directories(root / "remote");
    std::filesystem::create_directories(root / "mmap");
    milvus::storage::LocalChunkManagerSingleton::GetInstance().Init((root / "local").string());
    auto remote = std::make_shared<milvus_storage::api::Properties>();
    (*remote)[PROPERTY_FS_STORAGE_TYPE] = std::string("local");
    (*remote)[PROPERTY_FS_ROOT_PATH] = (root / "remote").string();
    milvus::storage::RemoteChunkManagerSingleton::GetInstance().Init(remote);
    milvus::storage::MmapManager::GetInstance().Init(
        {"willneed",
         (root / "mmap").string(),
         uint64_t{8} * 1024 * 1024 * 1024,
         uint64_t{4} * 1024 * 1024,
         false});
    InitExecExpressionFunctionFactory();
    const auto local_root = (root / "local").string();
    CStorageConfig arrow_fs_config = {};
    arrow_fs_config.root_path = local_root.c_str();
    arrow_fs_config.storage_type = "local";
    const auto arrow_status = InitArrowFileSystem(arrow_fs_config);
    if (arrow_status.error_code != 0) {
        Die(std::string("arrow filesystem init failed: ") +
            (arrow_status.error_msg != nullptr ? arrow_status.error_msg : ""));
    }
    const int64_t gb = 1024LL * 1024 * 1024;
    milvus::cachinglayer::Manager::ConfigureTieredStorage(
        {CacheWarmupPolicy::CacheWarmupPolicy_Disable,
         CacheWarmupPolicy::CacheWarmupPolicy_Disable,
         CacheWarmupPolicy::CacheWarmupPolicy_Disable,
         CacheWarmupPolicy::CacheWarmupPolicy_Disable},
        {32 * gb, 48 * gb, 64 * gb, 32 * gb, 48 * gb, 64 * gb},
        true,
        false,
        {10, false, 1000},
        std::chrono::milliseconds(0),
        std::chrono::milliseconds(-1));
}

struct ConfigGuard {
    milvus::segcore::SegcoreConfig& config;
    bool enable;
    int64_t chunk;
    int64_t threshold;
    int64_t cardinality;
    int64_t window;
    explicit ConfigGuard(milvus::segcore::SegcoreConfig& current)
        : config(current),
          enable(current.get_enable_growing_scalar_index()),
          chunk(current.get_chunk_rows()),
          threshold(current.get_growing_scalar_index_build_threshold()),
          cardinality(current.get_growing_scalar_index_cardinality_limit()),
          window(current.get_growing_scalar_index_publish_window_rows()) {
    }
    ~ConfigGuard() {
        config.set_chunk_rows(chunk);
        config.set_growing_scalar_index_build_threshold(threshold);
        config.set_growing_scalar_index_cardinality_limit(cardinality);
        config.set_growing_scalar_index_publish_window_rows(window);
        config.set_enable_growing_scalar_index(enable);
    }
};

void
EmitEnv(bool quick) {
    std::cout << "env,build," << GROWING_HYBRID_BENCH_BUILD << "\n";
#ifdef NDEBUG
    std::cout << "env,ndebug,1\n";
#else
    std::cout << "env,ndebug,0\n";
#endif
    std::cout << "env,cpu," << CpuModel() << "\n";
    std::cout << "env,nproc," << sysconf(_SC_NPROCESSORS_ONLN) << "\n";
    std::cout << "env,quick," << (quick ? 1 : 0) << "\n";
    std::cout << "env,chunk_rows," << kChunk << "\n";
    std::cout << "env,build_threshold," << kThreshold << "\n";
    std::cout << "env,cardinality_limit," << kCardinality << "\n";
    std::cout << "env,publish_window_rows," << kWindow << "\n";
    std::cout << "env,trials," << kTrials << "\n";
    std::cout << "env,budget_us," << kBudgetUs << "\n";
    std::cout.flush();
}

void
Run(bool quick) {
    InitRuntime();
    ConfigGuard guard(milvus::segcore::SegcoreConfig::default_config());
    auto& config = milvus::segcore::SegcoreConfig::default_config();
    config.set_chunk_rows(kChunk);
    config.set_growing_scalar_index_build_threshold(kThreshold);
    config.set_growing_scalar_index_cardinality_limit(kCardinality);
    config.set_growing_scalar_index_publish_window_rows(kWindow);
    config.set_enable_growing_scalar_index(false);
    EmitEnv(quick);
    std::cout << "# query,suite,dataset,rows,covered,tail,phase,query,keys,pass_rows,index_us,raw_us,speedup\n";
    std::cout << "# memory,dataset,type,phase,rows,raw_bytes,index_bytes,segment_on_bytes,segment_off_bytes,ratio\n";
    std::cout << "# write,dataset,side,rows,batches,total_us,mean_us,p99_us,max_us,max_end_row\n";
    std::cout << "# switch,dataset,side,metric,row,us,extra,phase\n";
    std::cout.flush();
    RunMatrix(quick);
    if (quick) {
        Spec write = S("int32_r_d100_write", Kind::kInt32, 20000, 100, false, 0, 0, true, -1, QuerySet::kTail, false);
        StreamWrite(write, write.name, false);
        RunSwitch(kWindow, 2000);
    } else {
        StreamWrite(S("int32_bitmap_d100", Kind::kInt32, 1000000, 100, false, 0, 0, true, -1, QuerySet::kTail, false),
                    "int32_bitmap_d100",
                    true);
        StreamWrite(S("int32_sort_d100000", Kind::kInt32, 1000000, 100000, false, 0, 0, true, -1, QuerySet::kTail, false),
                    "int32_sort_d100000",
                    true);
        StreamWrite(S("int64_bitmap_d100", Kind::kInt64, 1000000, 100, false, 0, 0, true, -1, QuerySet::kTail, false),
                    "int64_bitmap_d100",
                    true);
        StreamWrite(S("int64_sort_d100000", Kind::kInt64, 1000000, 100000, false, 0, 0, true, -1, QuerySet::kTail, false),
                    "int64_sort_d100000",
                    true);
        StreamWrite(S("varchar64_bitmap_d100", Kind::kVarchar, 1000000, 100, false, 0, 64, true, -1, QuerySet::kTail, false),
                    "varchar64_bitmap_d100",
                    true);
        StreamWrite(S("varchar64_sort_d100000", Kind::kVarchar, 1000000, 100000, false, 0, 64, true, -1, QuerySet::kTail, false),
                    "varchar64_sort_d100000",
                    true);
        RunSwitch(100000, 3 * kWindow);
    }
    std::cerr << "[done] sink=" << g_sink << std::endl;
}

}  // namespace

int
main(int argc, char** argv) {
    bool quick = false;
    // folly::Init rejects unknown gflags. Drop --quick before that parse.
    int kept = 1;
    for (int i = 1; i < argc; ++i) {
        if (std::strcmp(argv[i], "--quick") == 0) {
            quick = true;
            continue;
        }
        argv[kept++] = argv[i];
    }
    argc = kept;
    argv[argc] = nullptr;
    folly::Init folly_init(&argc, &argv, false);
    if (!google::IsGoogleLoggingInitialized()) {
        google::InitGoogleLogging(argv[0]);
    }
    FLAGS_minloglevel = 2;
    try {
        Run(quick);
    } catch (const std::exception& ex) {
        std::cerr << "FATAL " << ex.what() << std::endl;
        return 1;
    } catch (...) {
        std::cerr << "FATAL unknown exception" << std::endl;
        return 1;
    }
    return 0;
}
