// Copyright (C) 2019-2020 Zilliz. All rights reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software distributed under the License
// is distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express
// or implied. See the License for the specific language governing permissions and limitations under the License

#include "test_utils/DataGen.h"

namespace milvus::segcore {

std::unique_ptr<knowhere::sparse::SparseRow<milvus::SparseValueType>[]>
GenerateRandomSparseFloatVector(size_t rows,
                                size_t cols,
                                float density,
                                int seed) {
    if (rows == 0) {
        return std::make_unique<
            knowhere::sparse::SparseRow<milvus::SparseValueType>[]>(0);
    }
    int32_t num_elements = static_cast<int32_t>(rows * cols * density);

    std::mt19937 rng(seed);
    auto real_distrib = std::uniform_real_distribution<float>(0, 1);
    auto row_distrib = std::uniform_int_distribution<int32_t>(0, rows - 1);
    auto col_distrib = std::uniform_int_distribution<int32_t>(0, cols - 1);

    std::vector<std::map<int32_t, float>> data(rows);

    // ensure the actual dim of the entire generated dataset is cols.
    data[0][cols - 1] = real_distrib(rng);
    --num_elements;

    // Ensure each row has at least one non-zero value
    for (size_t i = 0; i < rows; ++i) {
        auto col = col_distrib(rng);
        float val = real_distrib(rng);
        data[i][col] = val;
    }
    num_elements -= rows;

    for (int32_t i = 0; i < num_elements; ++i) {
        auto row = row_distrib(rng);
        while (data[row].size() == (size_t)cols) {
            row = row_distrib(rng);
        }
        auto col = col_distrib(rng);
        while (data[row].find(col) != data[row].end()) {
            col = col_distrib(rng);
        }
        auto val = real_distrib(rng);
        data[row][col] = val;
    }

    auto tensor = std::make_unique<
        knowhere::sparse::SparseRow<milvus::SparseValueType>[]>(rows);

    for (int32_t i = 0; i < rows; ++i) {
        if (data[i].size() == 0) {
            continue;
        }
        knowhere::sparse::SparseRow<milvus::SparseValueType> row(
            data[i].size());
        size_t j = 0;
        for (auto& [idx, val] : data[i]) {
            row.set_at(j++, idx, val);
        }
        tensor[i] = std::move(row);
    }
    return tensor;
}

SchemaPtr
CreateTestSchema() {
    auto schema = std::make_shared<milvus::Schema>();
    schema->AddDebugField("bool", milvus::DataType::BOOL, true);
    schema->AddDebugField("int8", milvus::DataType::INT8, true);
    schema->AddDebugField("int16", milvus::DataType::INT16, true);
    schema->AddDebugField("int32", milvus::DataType::INT32, true);
    auto int64_field = schema->AddDebugField("int64", milvus::DataType::INT64);
    schema->AddDebugField("timestamptz", DataType::TIMESTAMPTZ, true);
    schema->AddDebugField("float", milvus::DataType::FLOAT, true);
    schema->AddDebugField("double", milvus::DataType::DOUBLE, true);
    schema->AddDebugField("varchar", milvus::DataType::VARCHAR, true);
    schema->AddDebugField("json", milvus::DataType::JSON, true);
    schema->AddDebugField(
        "int_array", milvus::DataType::ARRAY, milvus::DataType::INT8, true);
    schema->AddDebugField(
        "long_array", milvus::DataType::ARRAY, milvus::DataType::INT64, true);
    schema->AddDebugField(
        "bool_array", milvus::DataType::ARRAY, milvus::DataType::BOOL, true);
    schema->AddDebugField("string_array",
                          milvus::DataType::ARRAY,
                          milvus::DataType::VARCHAR,
                          true);
    schema->AddDebugField("double_array",
                          milvus::DataType::ARRAY,
                          milvus::DataType::DOUBLE,
                          true);
    schema->AddDebugField(
        "float_array", milvus::DataType::ARRAY, milvus::DataType::FLOAT, true);
    schema->AddDebugField("embeddings",
                          milvus::DataType::VECTOR_FLOAT,
                          128,
                          knowhere::metric::L2);
    schema->set_primary_field_id(int64_field);
    return schema;
}

std::string
generateRandomPoint() {
    return "POINT(" +
           std::to_string(static_cast<double>(rand()) / RAND_MAX * 360.0 -
                          180.0) +
           " " +
           std::to_string(static_cast<double>(rand()) / RAND_MAX * 180.0 -
                          90.0) +
           ")";
}

std::string
generateRandomValidLineString(int numPoints) {
    // Generate a simple line string that doesn't self-intersect
    double startX = static_cast<double>(rand()) / RAND_MAX * 300.0 - 150.0;
    double startY = static_cast<double>(rand()) / RAND_MAX * 160.0 - 80.0;

    std::string wkt = "LINESTRING (";
    wkt += std::to_string(startX) + " " + std::to_string(startY);

    for (int i = 1; i < numPoints; ++i) {
        // Generate next point with some distance from previous point
        double deltaX = (static_cast<double>(rand()) / RAND_MAX - 0.5) * 20.0;
        double deltaY = (static_cast<double>(rand()) / RAND_MAX - 0.5) * 20.0;

        startX += deltaX;
        startY += deltaY;

        wkt += ", " + std::to_string(startX) + " " + std::to_string(startY);
    }

    wkt += ")";
    return wkt;
}

std::string
generateRandomValidPolygon(int numPoints) {
    // Generate a simple convex polygon to avoid self-intersection
    if (numPoints < 3)
        numPoints = 3;

    // Generate center point
    double centerX = static_cast<double>(rand()) / RAND_MAX * 300.0 - 150.0;
    double centerY = static_cast<double>(rand()) / RAND_MAX * 160.0 - 80.0;

    // Generate radius
    double radius = 5.0 + static_cast<double>(rand()) / RAND_MAX * 15.0;

    std::string wkt = "POLYGON ((";

    // Generate points in a circle to form a convex polygon
    for (int i = 0; i < numPoints; ++i) {
        double angle = 2.0 * M_PI * i / numPoints;
        double x = centerX + radius * cos(angle);
        double y = centerY + radius * sin(angle);

        if (i > 0)
            wkt += ", ";
        wkt += std::to_string(x) + " " + std::to_string(y);
    }

    // Close the ring by repeating the first point
    double angle = 0.0;
    double x = centerX + radius * cos(angle);
    double y = centerY + radius * sin(angle);
    wkt += ", " + std::to_string(x) + " " + std::to_string(y);

    wkt += "))";
    return wkt;
}

std::string
GenRandomGeometry() {
    int geomType = rand() % 3;  // Randomly select a geometry type (0 to 2)
    switch (geomType) {
        case 0: {
            return generateRandomPoint();
        }
        case 1: {
            return generateRandomValidLineString(5);
        }
        case 2: {
            return generateRandomValidPolygon(5);
        }
        default:
            return generateRandomPoint();
    }
}

GeneratedData
DataGen(SchemaPtr schema,
        int64_t N,
        uint64_t seed,
        uint64_t ts_offset,
        int repeat_count,
        int array_len,
        int group_count,
        bool random_pk,
        bool random_val,
        bool random_valid,
        int null_percent) {
    using std::vector;
    std::default_random_engine random(seed);
    std::normal_distribution<> distr(0, 1);
    int offset = 0;

    auto insert_data = std::make_unique<InsertRecordProto>();
    auto insert_cols =
        [&insert_data](
            auto& data, int64_t count, auto& field_meta, bool random_valid) {
            FixedVector<bool> valid_data(count, true);
            if (field_meta.is_nullable()) {
                for (int i = 0; i < count; ++i) {
                    int x = i;
                    if (random_valid)
                        x = rand();
                    valid_data[i] = x % 2 == 0;
                }
            }
            auto array = milvus::segcore::CreateDataArrayFrom(
                data.data(), valid_data.data(), count, field_meta);
            insert_data->mutable_fields_data()->AddAllocated(array.release());
        };

    auto generate_float_vector = [&seed, &offset](auto& field_meta, int64_t N) {
        auto dim = field_meta.get_dim();
        vector<float> final(dim * N);
        bool is_ip = starts_with(field_meta.get_name().get(), "normalized");
        // Deliberately serial. The VECTOR_ARRAY generator calls this once per
        // row with N == array_len (typically 3), so an OpenMP region here is
        // entered once per row: a 10k-row fixture opened 10k parallel regions,
        // each forking a team sized to the host's core count to run three
        // iterations. On a 128-core machine the fork/join and barrier cost
        // dwarfs the work by orders of magnitude and the fixture never
        // finishes -- ElementFilter.GrowingSegmentStructElementOffsets hung
        // indefinitely there while passing on smaller CI hosts. The loop is
        // cheap RNG arithmetic; generating it serially costs milliseconds even
        // for the largest fixtures.
        for (int n = 0; n < N; ++n) {
            vector<float> data(dim);
            float sum = 0;

            std::default_random_engine er2(seed + n);
            std::normal_distribution<> distr2(0, 1);
            for (auto& x : data) {
                x = distr2(er2) + offset;
                sum += x * x;
            }
            if (is_ip) {
                sum = sqrt(sum);
                for (auto& x : data) {
                    x /= sum;
                }
            }

            std::copy(data.begin(), data.end(), final.begin() + dim * n);
        }
        return final;
    };

    auto generate_binary_vector = [&random](auto& field_meta, int64_t N) {
        auto dim = field_meta.get_dim();
        Assert(dim % 8 == 0);
        vector<uint8_t> data(dim / 8 * N);
        for (auto& x : data) {
            x = random();
        }
        return data;
    };

    auto generate_float16_vector = [&offset, &random, &distr](auto& field_meta,
                                                              int64_t N) {
        auto dim = field_meta.get_dim();
        vector<float16> data(dim * N);
        for (auto& x : data) {
            x = float16(distr(random) + offset);
        }
        return data;
    };

    auto generate_bfloat16_vector = [&offset, &random, &distr](auto& field_meta,
                                                               int64_t N) {
        auto dim = field_meta.get_dim();
        vector<bfloat16> data(dim * N);
        for (auto& x : data) {
            x = bfloat16(distr(random) + offset);
        }
        return data;
    };

    auto generate_int8_vector = [&random](auto& field_meta, int64_t N) {
        auto dim = field_meta.get_dim();
        vector<int8_t> data(dim * N);
        for (auto& x : data) {
            x = int8_t(random() % 256 - 128);
        }
        return data;
    };

    auto generate_valid_data = [&](const FieldMeta& field_meta, int64_t N) {
        struct Result {
            int64_t valid_count;
            FixedVector<bool> valid_data;
        };

        Result result;
        result.valid_data.resize(N);
        result.valid_count = 0;

        bool is_nullable = field_meta.is_nullable();
        if (is_nullable) {
            for (int i = 0; i < N; ++i) {
                if (random_valid) {
                    int x = rand();
                    result.valid_data[i] = x % 2 == 0 ? true : false;
                } else {
                    result.valid_data[i] = (i % 100) >= null_percent;
                }
                if (result.valid_data[i]) {
                    result.valid_count++;
                }
            }
        } else {
            result.valid_count = N;
        }

        return result;
    };

    for (auto field_id : schema->get_field_ids()) {
        auto field_meta = schema->operator[](field_id);
        switch (field_meta.get_data_type()) {
            case DataType::VECTOR_FLOAT: {
                auto [valid_count, valid_data] =
                    generate_valid_data(field_meta, N);
                bool is_nullable = field_meta.is_nullable();

                auto data = generate_float_vector(field_meta, valid_count);
                auto array = milvus::segcore::CreateVectorDataArrayFrom(
                    data.data(),
                    is_nullable ? valid_data.data() : nullptr,
                    N,
                    valid_count,
                    field_meta);
                insert_data->mutable_fields_data()->AddAllocated(
                    array.release());
                break;
            }
            case DataType::VECTOR_BINARY: {
                auto [valid_count, valid_data] =
                    generate_valid_data(field_meta, N);
                bool is_nullable = field_meta.is_nullable();

                auto data = generate_binary_vector(field_meta, valid_count);
                auto array = milvus::segcore::CreateVectorDataArrayFrom(
                    data.data(),
                    is_nullable ? valid_data.data() : nullptr,
                    N,
                    valid_count,
                    field_meta);
                insert_data->mutable_fields_data()->AddAllocated(
                    array.release());
                break;
            }
            case DataType::VECTOR_FLOAT16: {
                auto [valid_count, valid_data] =
                    generate_valid_data(field_meta, N);
                bool is_nullable = field_meta.is_nullable();

                auto data = generate_float16_vector(field_meta, valid_count);
                auto array = milvus::segcore::CreateVectorDataArrayFrom(
                    data.data(),
                    is_nullable ? valid_data.data() : nullptr,
                    N,
                    valid_count,
                    field_meta);
                insert_data->mutable_fields_data()->AddAllocated(
                    array.release());
                break;
            }
            case DataType::VECTOR_BFLOAT16: {
                auto [valid_count, valid_data] =
                    generate_valid_data(field_meta, N);
                bool is_nullable = field_meta.is_nullable();

                auto data = generate_bfloat16_vector(field_meta, valid_count);
                auto array = milvus::segcore::CreateVectorDataArrayFrom(
                    data.data(),
                    is_nullable ? valid_data.data() : nullptr,
                    N,
                    valid_count,
                    field_meta);
                insert_data->mutable_fields_data()->AddAllocated(
                    array.release());
                break;
            }
            case DataType::VECTOR_SPARSE_U32_F32: {
                auto [valid_count, valid_data] =
                    generate_valid_data(field_meta, N);
                bool is_nullable = field_meta.is_nullable();

                auto res =
                    GenerateRandomSparseFloatVector(valid_count,
                                                    kTestSparseDim,
                                                    kTestSparseVectorDensity,
                                                    seed);

                auto array = milvus::segcore::CreateVectorDataArrayFrom(
                    res.get(),
                    is_nullable ? valid_data.data() : nullptr,
                    N,
                    valid_count,
                    field_meta);
                insert_data->mutable_fields_data()->AddAllocated(
                    array.release());
                break;
            }
            case DataType::VECTOR_INT8: {
                auto [valid_count, valid_data] =
                    generate_valid_data(field_meta, N);
                bool is_nullable = field_meta.is_nullable();

                auto data = generate_int8_vector(field_meta, valid_count);
                auto array = milvus::segcore::CreateVectorDataArrayFrom(
                    data.data(),
                    is_nullable ? valid_data.data() : nullptr,
                    N,
                    valid_count,
                    field_meta);
                insert_data->mutable_fields_data()->AddAllocated(
                    array.release());
                break;
            }

            case DataType::VECTOR_ARRAY: {
                auto dim = field_meta.get_dim();
                vector<VectorFieldProto> vector_array(N);
                for (int i = 0; i < N / repeat_count; ++i) {
                    VectorFieldProto field_data;
                    field_data.set_dim(dim);

                    switch (field_meta.get_element_type()) {
                        case DataType::VECTOR_FLOAT: {
                            auto data =
                                generate_float_vector(field_meta, array_len);
                            field_data.mutable_float_vector()
                                ->mutable_data()
                                ->Add(data.begin(), data.end());
                            break;
                        }
                        case DataType::VECTOR_BINARY: {
                            auto num_bytes = array_len * dim / 8;
                            auto data_raw =
                                generate_binary_vector(field_meta, array_len);
                            auto data =
                                reinterpret_cast<const char*>(data_raw.data());
                            auto obj = field_data.mutable_binary_vector();
                            obj->assign(data, num_bytes);
                            break;
                        }
                        case DataType::VECTOR_FLOAT16: {
                            auto length = array_len * dim;
                            auto data_raw =
                                generate_float16_vector(field_meta, array_len);
                            auto data =
                                reinterpret_cast<const char*>(data_raw.data());
                            auto obj = field_data.mutable_float16_vector();
                            obj->assign(data, length * sizeof(float16));
                            break;
                        }
                        case DataType::VECTOR_SPARSE_U32_F32:
                            ThrowInfo(DataTypeInvalid, "not implemented");
                            break;
                        case DataType::VECTOR_BFLOAT16: {
                            auto length = array_len * dim;
                            auto data_raw =
                                generate_bfloat16_vector(field_meta, array_len);
                            auto data =
                                reinterpret_cast<const char*>(data_raw.data());
                            auto obj = field_data.mutable_bfloat16_vector();
                            obj->assign(data, length * sizeof(bfloat16));
                            break;
                        }
                        case DataType::VECTOR_INT8: {
                            auto length = array_len * dim;
                            auto data_raw =
                                generate_int8_vector(field_meta, array_len);
                            auto data =
                                reinterpret_cast<const char*>(data_raw.data());
                            auto obj = field_data.mutable_int8_vector();
                            obj->assign(data, length * sizeof(int8_t));
                            break;
                        }
                        default: {
                            ThrowInfo(DataTypeInvalid, "not implemented");
                        }
                    }

                    for (int j = 0; j < repeat_count; ++j) {
                        vector_array[i * repeat_count + j] = field_data;
                    }
                }
                insert_cols(vector_array, N, field_meta, random_valid);
                break;
            }
            case DataType::BOOL: {
                FixedVector<bool> data(N);
                for (int i = 0; i < N; ++i) {
                    data[i] = i % 2 == 0 ? true : false;
                }
                insert_cols(data, N, field_meta, random_valid);
                break;
            }
            case DataType::TIMESTAMPTZ: {
                vector<int64_t> data(N);
                for (int i = 0; i < N; ++i) {
                    int64_t x = 0;
                    if (random_val)
                        x = random() % (2 * N);
                    else
                        x = i / repeat_count;
                    data[i] = x;
                }
                insert_cols(data, N, field_meta, random_valid);
                break;
            }
            case DataType::INT64: {
                vector<int64_t> data(N);
                for (int i = 0; i < N; i++) {
                    if (random_pk && schema->get_primary_field_id()->get() ==
                                         field_id.get()) {
                        data[i] = random();
                    } else {
                        data[i] = i / repeat_count;
                    }
                }
                insert_cols(data, N, field_meta, random_valid);
                break;
            }
            case DataType::INT32: {
                vector<int> data(N);
                for (int i = 0; i < N; i++) {
                    int x = 0;
                    if (random_val)
                        x = random() % (2 * N);
                    else
                        x = i / repeat_count;
                    data[i] = x;
                }
                insert_cols(data, N, field_meta, random_valid);
                break;
            }
            case DataType::INT16: {
                vector<int16_t> data(N);
                for (int i = 0; i < N; i++) {
                    int16_t x = 0;
                    if (random_val)
                        x = random() % (2 * N);
                    else
                        x = i / repeat_count;
                    data[i] = x;
                }
                insert_cols(data, N, field_meta, random_valid);
                break;
            }
            case DataType::INT8: {
                vector<int8_t> data(N);
                for (int i = 0; i < N; i++) {
                    int8_t x = 0;
                    if (random_val)
                        x = random() % (2 * N);
                    else
                        x = i / repeat_count;
                    data[i] = x;
                }
                insert_cols(data, N, field_meta, random_valid);
                break;
            }
            case DataType::FLOAT: {
                vector<float> data(N);
                for (auto& x : data) {
                    x = distr(random);
                }
                insert_cols(data, N, field_meta, random_valid);
                break;
            }
            case DataType::DOUBLE: {
                vector<double> data(N);
                for (auto& x : data) {
                    x = distr(random);
                }
                insert_cols(data, N, field_meta, random_valid);
                break;
            }
            case DataType::STRING:
            case DataType::VARCHAR: {
                vector<std::string> data(N);
                for (int i = 0; i < N / repeat_count; i++) {
                    auto str = std::to_string(random());
                    for (int j = 0; j < repeat_count; j++) {
                        data[i * repeat_count + j] = str;
                    }
                }
                std::sort(data.begin(), data.end());
                insert_cols(data, N, field_meta, random_valid);
                break;
            }
            case DataType::JSON: {
                vector<std::string> data(N);
                for (int i = 0; i < N / repeat_count; i++) {
                    for (int j = 0; j < repeat_count; j++) {
                        if (group_count > 1) {
                            auto str =
                                R"({"int":)" +
                                std::to_string(random() % group_count) +
                                R"(,"double":)" +
                                std::to_string(static_cast<double>(random())) +
                                R"(,"string":")" +
                                std::to_string(random() % group_count) +
                                R"(","bool": )" +
                                (group_count > 1
                                     ? (random() % 2 ? "true" : "false")
                                     : "true") +
                                R"(, "array": [1,2,3])" + R"(,"int8":)" +
                                std::to_string(static_cast<int8_t>(
                                    random() % group_count)) +
                                R"(,"int16":)" +
                                std::to_string(static_cast<int16_t>(
                                    random() % group_count)) +
                                R"(,"int32":)" +
                                std::to_string(static_cast<int32_t>(
                                    random() % group_count)) +
                                R"(,"int64":)" +
                                std::to_string(static_cast<int64_t>(
                                    random() % group_count)) +
                                R"(,"float":)" +
                                std::to_string(static_cast<float>(
                                    random() % group_count)) +
                                R"(,"nested": {"level1": {"level2": "value"}})" +
                                "}";
                            data[i * repeat_count + j] = str;
                        } else {
                            auto str =
                                R"({"int":)" + std::to_string(random()) +
                                R"(,"double":)" +
                                std::to_string(static_cast<double>(random())) +
                                R"(,"string":")" + std::to_string(random()) +
                                R"(","bool": true)" + R"(, "array": [1,2,3])" +
                                "}";
                            data[i * repeat_count + j] = str;
                        }
                    }
                }
                insert_cols(data, N, field_meta, random_valid);
                break;
            }
            case DataType::GEOMETRY: {
                vector<std::string> data(N);
                auto ctx = GEOS_init_r();
                for (int i = 0; i < N / repeat_count; i++) {
                    std::string wkt = GenRandomGeometry();
                    Geometry geom(ctx, wkt.c_str());
                    std::string wkb = geom.to_wkb_string();
                    for (int j = 0; j < repeat_count; j++) {
                        data[i * repeat_count + j] = wkb;
                    }
                }
                GEOS_finish_r(ctx);
                insert_cols(data, N, field_meta, random_valid);
                break;
            }
            case DataType::ARRAY: {
                vector<ScalarFieldProto> data(N);
                switch (field_meta.get_element_type()) {
                    case DataType::BOOL: {
                        for (int i = 0; i < N / repeat_count; i++) {
                            milvus::proto::schema::ScalarField field_data;

                            for (int j = 0; j < array_len; j++) {
                                field_data.mutable_bool_data()->add_data(
                                    static_cast<bool>(random()));
                            }
                            data[i] = field_data;
                        }
                        break;
                    }
                    case DataType::INT8: {
                        for (int i = 0; i < N / repeat_count; i++) {
                            milvus::proto::schema::ScalarField field_data;

                            for (int j = 0; j < array_len; j++) {
                                field_data.mutable_int_data()->add_data(
                                    static_cast<int8_t>(random()));
                            }
                            data[i] = field_data;
                        }
                        break;
                    }
                    case DataType::INT16: {
                        for (int i = 0; i < N / repeat_count; i++) {
                            milvus::proto::schema::ScalarField field_data;

                            for (int j = 0; j < array_len; j++) {
                                field_data.mutable_int_data()->add_data(
                                    static_cast<int16_t>(random()));
                            }
                            data[i] = field_data;
                        }
                        break;
                    }
                    case DataType::INT32: {
                        for (int i = 0; i < N / repeat_count; i++) {
                            milvus::proto::schema::ScalarField field_data;

                            for (int j = 0; j < array_len; j++) {
                                field_data.mutable_int_data()->add_data(
                                    static_cast<int>(random()));
                            }
                            data[i] = field_data;
                        }
                        break;
                    }
                    case DataType::INT64: {
                        for (int i = 0; i < N / repeat_count; i++) {
                            milvus::proto::schema::ScalarField field_data;
                            for (int j = 0; j < array_len; j++) {
                                field_data.mutable_long_data()->add_data(
                                    static_cast<int64_t>(random()));
                            }
                            data[i] = field_data;
                        }
                        break;
                    }
                    case DataType::STRING:
                    case DataType::VARCHAR: {
                        for (int i = 0; i < N / repeat_count; i++) {
                            milvus::proto::schema::ScalarField field_data;

                            for (int j = 0; j < array_len; j++) {
                                field_data.mutable_string_data()->add_data(
                                    std::to_string(random()));
                            }
                            data[i] = field_data;
                        }
                        break;
                    }
                    case DataType::FLOAT: {
                        for (int i = 0; i < N / repeat_count; i++) {
                            milvus::proto::schema::ScalarField field_data;

                            for (int j = 0; j < array_len; j++) {
                                field_data.mutable_float_data()->add_data(
                                    static_cast<float>(random()));
                            }
                            data[i] = field_data;
                        }
                        break;
                    }
                    case DataType::DOUBLE: {
                        for (int i = 0; i < N / repeat_count; i++) {
                            milvus::proto::schema::ScalarField field_data;

                            for (int j = 0; j < array_len; j++) {
                                field_data.mutable_double_data()->add_data(
                                    static_cast<double>(random()));
                            }
                            data[i] = field_data;
                        }
                        break;
                    }
                    default: {
                        throw std::runtime_error("unsupported data type");
                    }
                }
                insert_cols(data, N, field_meta, random_valid);
                break;
            }
            default: {
                throw SegcoreError(ErrorCode::NotImplemented, "unimplemented");
            }
        }
        ++offset;
    }

    GeneratedData res(std::move(insert_data));
    res.schema_ = schema;
    res.raw_->set_num_rows(N);
    for (int i = 0; i < N; ++i) {
        res.row_ids_.push_back(i);
        res.timestamps_.push_back(i + ts_offset);
    }

    return res;
}

GeneratedData
DataGenForJsonArray(SchemaPtr schema,
                    int64_t N,
                    uint64_t seed,
                    uint64_t ts_offset,
                    int repeat_count,
                    int array_len) {
    using std::vector;
    std::default_random_engine er(seed);
    std::normal_distribution<> distr(0, 1);

    auto insert_data = std::make_unique<InsertRecordProto>();
    auto insert_cols = [&insert_data](
                           auto& data, int64_t count, auto& field_meta) {
        FixedVector<bool> valid_data(count);
        if (field_meta.is_nullable()) {
            for (int i = 0; i < count; ++i) {
                valid_data[i] = i % 2 == 0 ? true : false;
            }
        }
        auto array = milvus::segcore::CreateDataArrayFrom(
            data.data(), valid_data.data(), count, field_meta);
        insert_data->mutable_fields_data()->AddAllocated(array.release());
    };
    for (auto field_id : schema->get_field_ids()) {
        auto field_meta = schema->operator[](field_id);
        switch (field_meta.get_data_type()) {
            case DataType::INT64: {
                vector<int64_t> data(N);
                for (int i = 0; i < N; i++) {
                    data[i] = i / repeat_count;
                }
                insert_cols(data, N, field_meta);
                break;
            }
            case DataType::JSON: {
                vector<std::string> data(N);
                for (int i = 0; i < N / repeat_count; i++) {
                    std::vector<std::string> intVec;
                    std::vector<std::string> doubleVec;
                    std::vector<std::string> stringVec;
                    std::vector<std::string> boolVec;
                    std::vector<std::string> arrayVec;
                    for (int j = 0; j < array_len; ++j) {
                        intVec.push_back(std::to_string(er()));
                        doubleVec.push_back(
                            std::to_string(static_cast<double>(er())));
                        stringVec.push_back("\"" + std::to_string(er()) + "\"");
                        boolVec.push_back(i % 2 == 0 ? "true" : "false");
                        arrayVec.push_back(
                            fmt::format("[{}, {}, {}]", i, i + 1, i + 2));
                    }
                    auto str =
                        R"({"int":[)" + join(intVec, ",") + R"(],"double":[)" +
                        join(doubleVec, ",") + R"(],"string":[)" +
                        join(stringVec, ",") + R"(],"bool": [)" +
                        join(boolVec, ",") + R"(],"array": [)" +
                        join(arrayVec, ",") + R"(],"array2": [[1,2], [3,4]])" +
                        R"(,"array3": [[1,2.2,false,"abc"]])" +
                        R"(,"diff_type_array": [1,2.2,true,"abc"])" + "}";
                    data[i] = str;
                }
                insert_cols(data, N, field_meta);
                break;
            }
            default: {
                throw SegcoreError(ErrorCode::NotImplemented, "unimplemented");
            }
        }
    }

    milvus::segcore::GeneratedData res(std::move(insert_data));
    res.schema_ = schema;
    res.raw_->set_num_rows(N);
    for (int i = 0; i < N; ++i) {
        res.row_ids_.push_back(i);
        res.timestamps_.push_back(i + ts_offset);
    }

    return res;
}

FieldDataPtr
CreateFieldDataFromDataArray(ssize_t raw_count,
                             const DataArray* data,
                             const FieldMeta& field_meta) {
    int64_t dim = 1;
    FieldDataPtr field_data = nullptr;

    auto element_type = field_meta.get_element_type();
    const auto& row_valid_data = GetFieldDataRowValidData(*data);
    auto createFieldData =
        [&field_data, &raw_count, &element_type](
            const void* raw_data, DataType data_type, int64_t dim) {
            field_data =
                storage::CreateFieldData(data_type, element_type, false, dim);
            field_data->FillFieldData(raw_data, raw_count);
        };
    auto createNullableFieldData = [&field_data, &raw_count, &element_type](
                                       const void* raw_data,
                                       const bool* raw_valid_data,
                                       DataType data_type,
                                       int64_t dim) {
        field_data =
            storage::CreateFieldData(data_type, element_type, true, dim);
        int byteSize = (raw_count + 7) / 8;
        std::vector<uint8_t> valid_data(byteSize);
        for (int i = 0; i < raw_count; i++) {
            bool value = raw_valid_data[i];
            int byteIndex = i / 8;
            int bitIndex = i % 8;
            if (value) {
                valid_data[byteIndex] |= (1 << bitIndex);
            } else {
                valid_data[byteIndex] &= ~(1 << bitIndex);
            }
        }
        field_data->FillFieldData(raw_data, valid_data.data(), raw_count, 0);
    };

    if (field_meta.is_vector()) {
        switch (field_meta.get_data_type()) {
            case DataType::VECTOR_FLOAT: {
                auto raw_data = data->vectors().float_vector().data().data();
                dim = field_meta.get_dim();
                if (field_meta.is_nullable()) {
                    createNullableFieldData(raw_data,
                                            row_valid_data.data(),
                                            DataType::VECTOR_FLOAT,
                                            dim);
                } else {
                    createFieldData(raw_data, DataType::VECTOR_FLOAT, dim);
                }
                break;
            }
            case DataType::VECTOR_BINARY: {
                auto raw_data = data->vectors().binary_vector().data();
                dim = field_meta.get_dim();
                AssertInfo(dim % 8 == 0, "wrong dim value for binary vector");
                if (field_meta.is_nullable()) {
                    createNullableFieldData(raw_data,
                                            row_valid_data.data(),
                                            DataType::VECTOR_BINARY,
                                            dim);
                } else {
                    createFieldData(raw_data, DataType::VECTOR_BINARY, dim);
                }
                break;
            }
            case DataType::VECTOR_FLOAT16: {
                auto raw_data = data->vectors().float16_vector().data();
                dim = field_meta.get_dim();
                if (field_meta.is_nullable()) {
                    createNullableFieldData(raw_data,
                                            row_valid_data.data(),
                                            DataType::VECTOR_FLOAT16,
                                            dim);
                } else {
                    createFieldData(raw_data, DataType::VECTOR_FLOAT16, dim);
                }
                break;
            }
            case DataType::VECTOR_BFLOAT16: {
                auto raw_data = data->vectors().bfloat16_vector().data();
                dim = field_meta.get_dim();
                if (field_meta.is_nullable()) {
                    createNullableFieldData(raw_data,
                                            row_valid_data.data(),
                                            DataType::VECTOR_BFLOAT16,
                                            dim);
                } else {
                    createFieldData(raw_data, DataType::VECTOR_BFLOAT16, dim);
                }
                break;
            }
            case DataType::VECTOR_SPARSE_U32_F32: {
                auto sparse_float_array = data->vectors().sparse_float_vector();
                auto rows = SparseBytesToRows(sparse_float_array.contents());
                createFieldData(rows.get(), DataType::VECTOR_SPARSE_U32_F32, 0);
                break;
            }
            case DataType::VECTOR_INT8: {
                auto raw_data = data->vectors().int8_vector().data();
                dim = field_meta.get_dim();
                if (field_meta.is_nullable()) {
                    createNullableFieldData(raw_data,
                                            row_valid_data.data(),
                                            DataType::VECTOR_INT8,
                                            dim);
                } else {
                    createFieldData(raw_data, DataType::VECTOR_INT8, dim);
                }
                break;
            }
            case DataType::VECTOR_ARRAY: {
                auto src_data = data->vectors().vector_array().data();
                auto dim = field_meta.get_dim();
                std::vector<VectorArray> data_raw(src_data.size());
                for (int i = 0; i < src_data.size(); i++) {
                    data_raw[i] = VectorArray(src_data.at(i),
                                              field_meta.is_element_nullable());
                }
                createFieldData(data_raw.data(), DataType::VECTOR_ARRAY, dim);
                break;
            }
            default: {
                ThrowInfo(Unsupported, "unsupported");
            }
        }
    } else {
        switch (field_meta.get_data_type()) {
            case DataType::BOOL: {
                auto raw_data = data->scalars().bool_data().data().data();
                if (field_meta.is_nullable()) {
                    auto raw_valid_data = row_valid_data.data();
                    createNullableFieldData(
                        raw_data, raw_valid_data, DataType::BOOL, dim);
                } else {
                    createFieldData(raw_data, DataType::BOOL, dim);
                }
                break;
            }
            case DataType::INT8: {
                auto src_data = data->scalars().int_data().data();
                std::vector<int8_t> data_raw(src_data.size());
                std::copy_n(src_data.data(), src_data.size(), data_raw.data());
                if (field_meta.is_nullable()) {
                    auto raw_valid_data = row_valid_data.data();
                    createNullableFieldData(
                        data_raw.data(), raw_valid_data, DataType::INT8, dim);
                } else {
                    createFieldData(data_raw.data(), DataType::INT8, dim);
                }
                break;
            }
            case DataType::INT16: {
                auto src_data = data->scalars().int_data().data();
                std::vector<int16_t> data_raw(src_data.size());
                std::copy_n(src_data.data(), src_data.size(), data_raw.data());
                if (field_meta.is_nullable()) {
                    auto raw_valid_data = row_valid_data.data();
                    createNullableFieldData(
                        data_raw.data(), raw_valid_data, DataType::INT16, dim);
                } else {
                    createFieldData(data_raw.data(), DataType::INT16, dim);
                }
                break;
            }
            case DataType::INT32: {
                auto raw_data = data->scalars().int_data().data().data();
                if (field_meta.is_nullable()) {
                    auto raw_valid_data = row_valid_data.data();
                    createNullableFieldData(
                        raw_data, raw_valid_data, DataType::INT32, dim);
                } else {
                    createFieldData(raw_data, DataType::INT32, dim);
                }
                break;
            }
            case DataType::INT64: {
                auto raw_data = data->scalars().long_data().data().data();
                if (field_meta.is_nullable()) {
                    auto raw_valid_data = row_valid_data.data();
                    createNullableFieldData(
                        raw_data, raw_valid_data, DataType::INT64, dim);
                } else {
                    createFieldData(raw_data, DataType::INT64, dim);
                }
                break;
            }
            case DataType::FLOAT: {
                auto raw_data = data->scalars().float_data().data().data();
                if (field_meta.is_nullable()) {
                    auto raw_valid_data = row_valid_data.data();
                    createNullableFieldData(
                        raw_data, raw_valid_data, DataType::FLOAT, dim);
                } else {
                    createFieldData(raw_data, DataType::FLOAT, dim);
                }
                break;
            }
            case DataType::DOUBLE: {
                auto raw_data = data->scalars().double_data().data().data();
                if (field_meta.is_nullable()) {
                    auto raw_valid_data = row_valid_data.data();
                    createNullableFieldData(
                        raw_data, raw_valid_data, DataType::DOUBLE, dim);
                } else {
                    createFieldData(raw_data, DataType::DOUBLE, dim);
                }
                break;
            }
            case DataType::TIMESTAMPTZ: {
                auto raw_data =
                    data->scalars().timestamptz_data().data().data();
                if (field_meta.is_nullable()) {
                    auto raw_valid_data = row_valid_data.data();
                    createNullableFieldData(
                        raw_data, raw_valid_data, DataType::TIMESTAMPTZ, dim);
                } else {
                    createFieldData(raw_data, DataType::TIMESTAMPTZ, dim);
                }
                break;
            }
            case DataType::STRING:
            case DataType::VARCHAR: {
                auto begin = data->scalars().string_data().data().begin();
                auto end = data->scalars().string_data().data().end();
                std::vector<std::string> data_raw(begin, end);
                if (field_meta.is_nullable()) {
                    auto raw_valid_data = row_valid_data.data();
                    createNullableFieldData(data_raw.data(),
                                            raw_valid_data,
                                            field_meta.get_data_type(),
                                            dim);
                } else {
                    createFieldData(
                        data_raw.data(), field_meta.get_data_type(), dim);
                }
                break;
            }
            case DataType::JSON: {
                auto src_data = data->scalars().json_data().data();
                std::vector<Json> data_raw(src_data.size());
                for (int i = 0; i < src_data.size(); i++) {
                    auto str = src_data.Get(i);
                    data_raw[i] = Json(simdjson::padded_string(str));
                }
                if (field_meta.is_nullable()) {
                    auto raw_valid_data = row_valid_data.data();
                    createNullableFieldData(
                        data_raw.data(), raw_valid_data, DataType::JSON, dim);
                } else {
                    createFieldData(data_raw.data(), DataType::JSON, dim);
                }
                break;
            }
            case DataType::GEOMETRY: {
                auto src_data = data->scalars().geometry_data().data();
                std::vector<std::string> data_raw(src_data.size());
                for (int i = 0; i < src_data.size(); i++) {
                    auto str = src_data.Get(i);
                    data_raw[i] = std::string(str);
                }
                if (field_meta.is_nullable()) {
                    auto raw_valid_data = row_valid_data.data();
                    createNullableFieldData(data_raw.data(),
                                            raw_valid_data,
                                            DataType::GEOMETRY,
                                            dim);
                } else {
                    createFieldData(data_raw.data(), DataType::GEOMETRY, dim);
                }
                break;
            }
            case DataType::ARRAY: {
                auto src_data = data->scalars().array_data().data();
                std::vector<Array> data_raw(src_data.size());
                for (int i = 0; i < src_data.size(); i++) {
                    data_raw[i] = Array(src_data.at(i));
                }
                if (field_meta.is_nullable()) {
                    auto raw_valid_data = row_valid_data.data();
                    createNullableFieldData(
                        data_raw.data(), raw_valid_data, DataType::ARRAY, dim);
                } else {
                    createFieldData(data_raw.data(), DataType::ARRAY, dim);
                }
                break;
            }
            default: {
                ThrowInfo(Unsupported, "unsupported");
            }
        }
    }

    return field_data;
}

BuiltTestIndex
GenVecIndexing(int64_t N,
               int64_t dim,
               const float* vec,
               const char* index_type,
               bool use_knowhere_build_pool) {
    auto conf = knowhere::Json{{knowhere::indexparam::NLIST, "1024"},
                               {knowhere::meta::DEVICE_ID, 0}};
    return BuildTestVectorIndex<float>(N,
                                       dim,
                                       vec,
                                       index_type,
                                       knowhere::metric::L2,
                                       std::move(conf),
                                       use_knowhere_build_pool);
}

BuiltTestIndex
GenVecIndexingFloat16(int64_t N,
                      int64_t dim,
                      const knowhere::fp16* vec,
                      const char* index_type,
                      bool use_knowhere_build_pool) {
    auto conf = knowhere::Json{{knowhere::indexparam::NLIST, "1024"},
                               {knowhere::meta::DEVICE_ID, 0}};
    return BuildTestVectorIndex<knowhere::fp16>(N,
                                                dim,
                                                vec,
                                                index_type,
                                                knowhere::metric::L2,
                                                std::move(conf),
                                                use_knowhere_build_pool);
}

BuiltTestIndex
GenVecIndexingBFloat16(int64_t N,
                       int64_t dim,
                       const knowhere::bf16* vec,
                       const char* index_type,
                       bool use_knowhere_build_pool) {
    auto conf = knowhere::Json{{knowhere::indexparam::NLIST, "1024"},
                               {knowhere::meta::DEVICE_ID, 0}};
    return BuildTestVectorIndex<knowhere::bf16>(N,
                                                dim,
                                                vec,
                                                index_type,
                                                knowhere::metric::L2,
                                                std::move(conf),
                                                use_knowhere_build_pool);
}

BuiltTestIndex
GenVecIndexingInt8(int64_t N,
                   int64_t dim,
                   const int8_t* vec,
                   const char* index_type,
                   bool use_knowhere_build_pool) {
    auto conf = knowhere::Json{{knowhere::indexparam::NLIST, "1024"},
                               {knowhere::meta::DEVICE_ID, 0}};
    return BuildTestVectorIndex<int8_t>(N,
                                        dim,
                                        vec,
                                        index_type,
                                        knowhere::metric::L2,
                                        std::move(conf),
                                        use_knowhere_build_pool);
}

BuiltTestIndex
GenVecIndexingBinary(int64_t N,
                     int64_t dim,
                     const uint8_t* vec,
                     const char* index_type,
                     bool use_knowhere_build_pool) {
    auto conf = knowhere::Json{{knowhere::indexparam::NLIST, "1024"},
                               {knowhere::meta::DEVICE_ID, 0}};
    return BuildTestVectorIndex<uint8_t>(N,
                                         dim,
                                         vec,
                                         index_type,
                                         knowhere::metric::HAMMING,
                                         std::move(conf),
                                         use_knowhere_build_pool);
}

std::vector<char>
translate_text_plan_to_binary_plan(const char* text_plan) {
    proto::plan::PlanNode plan_node;
    auto ok =
        google::protobuf::TextFormat::ParseFromString(text_plan, &plan_node);
    AssertInfo(ok, "Failed to parse");
    std::string binary_plan;
    plan_node.SerializeToString(&binary_plan);

    std::vector<char> ret;
    ret.resize(binary_plan.size());
    std::memcpy(ret.data(), binary_plan.c_str(), binary_plan.size());

    return ret;
}

std::vector<char>
replace_metric_and_translate_text_plan_to_binary_plan(
    std::string plan, knowhere::MetricType metric_type) {
    if (metric_type != knowhere::metric::L2) {
        std::string replace = R"(metric_type: "L2")";
        std::string target = "metric_type: \"" + metric_type + "\"";
        size_t pos = 0;
        while ((pos = plan.find(replace, pos)) != std::string::npos) {
            plan.replace(pos, replace.length(), target);
            pos += target.length();
        }
    }
    return translate_text_plan_to_binary_plan(plan.c_str());
}

std::vector<char>
parse_expr_to_binary_plan(const Schema& schema, const std::string& expr) {
    // Serialize schema to protobuf
    auto schema_proto = schema.ToProto();
    std::string schema_bytes;
    schema_proto.SerializeToString(&schema_bytes);

    // Register schema with plan parser
    std::vector<uint8_t> schema_vec(schema_bytes.begin(), schema_bytes.end());
    auto handle = milvus::planparserv2::PlanParser::RegisterSchema(schema_vec);

    // Parse expression
    std::vector<uint8_t> plan_bytes;
    try {
        plan_bytes = milvus::planparserv2::PlanParser::Parse(handle, expr);
    } catch (...) {
        // Ensure schema is unregistered even on error
        milvus::planparserv2::PlanParser::UnregisterSchema(handle);
        throw;
    }

    // Unregister schema
    milvus::planparserv2::PlanParser::UnregisterSchema(handle);

    // Convert to vector<char>
    std::vector<char> ret(plan_bytes.begin(), plan_bytes.end());
    return ret;
}

CCollection
NewCollection(const char* schema_proto_blob,
              const MetricType metric_type) {
    auto proto = std::string(schema_proto_blob);
    auto collection = std::make_unique<milvus::segcore::Collection>(proto);
    auto schema = collection->get_schema();
    milvus::proto::segcore::CollectionIndexMeta col_index_meta;
    for (auto field : schema->get_fields()) {
        auto field_index_meta = col_index_meta.add_index_metas();
        auto index_param = field_index_meta->add_index_params();
        index_param->set_key("metric_type");
        index_param->set_value(metric_type);
        field_index_meta->set_fieldid(field.first.get());
    }

    collection->set_index_meta(
        std::make_shared<CollectionIndexMeta>(col_index_meta));
    return (void*)collection.release();
}

CCollection
NewCollection(const milvus::proto::schema::CollectionSchema* schema,
              MetricType metric_type) {
    auto collection = std::make_unique<milvus::segcore::Collection>(schema);
    milvus::proto::segcore::CollectionIndexMeta col_index_meta;
    for (auto field : collection->get_schema()->get_fields()) {
        auto field_index_meta = col_index_meta.add_index_metas();
        auto index_param = field_index_meta->add_index_params();
        index_param->set_key("metric_type");
        index_param->set_value(metric_type);
        field_index_meta->set_fieldid(field.first.get());
    }
    collection->set_index_meta(
        std::make_shared<CollectionIndexMeta>(col_index_meta));
    return (void*)collection.release();
}

std::shared_ptr<arrow::RecordBatch>
ConvertToArrowRecordBatch(const GeneratedData& dataset,
                          int64_t dim,
                          const std::shared_ptr<arrow::Schema>& arrow_schema) {
    if (!dataset.raw_ || dataset.raw_->fields_data_size() == 0) {
        return nullptr;
    }

    // Create a map of field_id to field_data for quick lookup
    std::unordered_map<int64_t, const DataArray*> field_data_map;
    for (const auto& field_data : dataset.raw_->fields_data()) {
        field_data_map[field_data.field_id()] = &field_data;
    }

    // Create arrays in the order specified by arrow_schema
    std::vector<std::shared_ptr<arrow::Array>> arrays;
    for (int i = 0; i < arrow_schema->num_fields(); ++i) {
        const auto& field = arrow_schema->field(i);
        auto field_id = std::stol(field->metadata()
                                      ->Get(milvus_storage::ARROW_FIELD_ID_KEY)
                                      .ValueOrDie());

        auto it = field_data_map.find(field_id);
        if (it != field_data_map.end()) {
            auto field_meta = dataset.schema_->operator[](FieldId(field_id));
            auto field_data_ptr = CreateFieldDataFromDataArray(
                dataset.raw_->num_rows(), it->second, field_meta);
            auto arrow_data_wrapper =
                storage::ConvertFieldDataToArrowDataWrapper(field_data_ptr);
            std::shared_ptr<arrow::RecordBatch> batch;
            auto status = arrow_data_wrapper->reader->ReadNext(&batch);
            AssertInfo(status.ok(),
                       "Failed to read record batch from arrow data wrapper");
            if (batch) {
                arrays.push_back(batch->column(0));
            }
        } else {
            std::cout << "field_id: " << field_id << " not found" << std::endl;
        }
    }
    return arrow::RecordBatch::Make(
        arrow_schema, dataset.raw_->num_rows(), arrays);
}

storage::FieldDataMeta
gen_field_meta(int64_t collection_id,
               int64_t partition_id,
               int64_t segment_id,
               int64_t field_id,
               DataType data_type,
               DataType element_type,
               bool nullable,
               int64_t max_length) {
    auto meta = storage::FieldDataMeta{
        collection_id,
        partition_id,
        segment_id,
        field_id,
    };
    meta.field_schema.set_data_type(
        static_cast<proto::schema::DataType>(data_type));
    meta.field_schema.set_element_type(
        static_cast<proto::schema::DataType>(element_type));
    meta.field_schema.set_nullable(nullable);
    meta.field_schema.set_fieldid(field_id);
    if (IsStringDataType(data_type)) {
        auto type_params = meta.field_schema.add_type_params();
        type_params->set_key(MAX_LENGTH);
        type_params->set_value(std::to_string(max_length));
    }
    return meta;
}

std::shared_ptr<Schema>
gen_all_data_types_schema() {
    auto schema = std::make_shared<milvus::Schema>();
    schema->AddDebugField("bool", milvus::DataType::BOOL, true);
    schema->AddDebugField("int8", milvus::DataType::INT8, true);
    schema->AddDebugField("int16", milvus::DataType::INT16, true);
    schema->AddDebugField("int32", milvus::DataType::INT32, true);
    auto int64_field = schema->AddDebugField("int64", milvus::DataType::INT64);
    schema->AddDebugField("float", milvus::DataType::FLOAT, true);
    schema->AddDebugField("double", milvus::DataType::DOUBLE, true);
    schema->AddDebugField("timestamptz", milvus::DataType::TIMESTAMPTZ, true);
    schema->AddDebugField("varchar", milvus::DataType::VARCHAR, true);
    schema->AddDebugField("json", milvus::DataType::JSON, true);
    schema->AddDebugField(
        "int_array", milvus::DataType::ARRAY, milvus::DataType::INT8, true);
    schema->AddDebugField(
        "long_array", milvus::DataType::ARRAY, milvus::DataType::INT64, true);
    schema->AddDebugField(
        "bool_array", milvus::DataType::ARRAY, milvus::DataType::BOOL, true);
    schema->AddDebugField("string_array",
                          milvus::DataType::ARRAY,
                          milvus::DataType::VARCHAR,
                          true);
    schema->AddDebugField("double_array",
                          milvus::DataType::ARRAY,
                          milvus::DataType::DOUBLE,
                          true);
    schema->AddDebugField(
        "float_array", milvus::DataType::ARRAY, milvus::DataType::FLOAT, true);
    schema->AddDebugField("embeddings",
                          milvus::DataType::VECTOR_FLOAT,
                          128,
                          knowhere::metric::L2);
    schema->set_primary_field_id(int64_field);
    return schema;
}

SchemaPtr
GenChunkedSegmentTestSchema(bool pk_is_string) {
    auto schema = std::make_shared<Schema>();
    schema->AddDebugField("int64", DataType::INT64, true);
    auto pk_fid = schema->AddDebugField(
        "pk", pk_is_string ? DataType::VARCHAR : DataType::INT64, false);
    schema->AddDebugField("string1", DataType::VARCHAR, true);
    schema->AddDebugField("string2", DataType::VARCHAR, true);
    schema->AddField(FieldName("ts"),
                     TimestampFieldID,
                     DataType::INT64,
                     false,
                     std::nullopt);
    schema->set_primary_field_id(pk_fid);
    return schema;
}

std::vector<float>
generate_float_vector(int64_t N, int64_t dim) {
    auto seed = 42;
    auto offset = 0;
    std::vector<float> final(dim * N);
    for (int n = 0; n < N; ++n) {
        std::vector<float> data(dim);
        float sum = 0;

        std::default_random_engine er2(seed + n);
        std::normal_distribution<> distr2(0, 1);
        for (auto& x : data) {
            x = distr2(er2) + offset++;
            sum += x * x;
        }
        sum = sqrt(sum);
        for (auto& x : data) {
            x /= sum;
        }

        std::copy(data.begin(), data.end(), final.begin() + dim * n);
    }
    return final;
}

}  // namespace milvus::segcore
