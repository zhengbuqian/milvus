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

// Milvus unit test precompiled header: include GTest/GMock BEFORE
// milvus_pch.hxx (which transitively defines the Assert() macro from
// common/EasyAssert.h, colliding with testing::internal::Assert in gmock).
#include <gmock/gmock.h>
#include <gtest/gtest.h>
#include "milvus_pch.hxx"
