// Copyright 2021-present StarRocks, Inc. All rights reserved.
//
// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

package com.starrocks.connector.spark.sql.schema;

import com.starrocks.connector.spark.sql.conf.SimpleStarRocksConfig;
import com.starrocks.connector.spark.sql.conf.StarRocksConfigBase;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class InferSchemaTest {

    @Test
    public void testStructOverridePreservesSourceComment() {
        StarRocksSchema schema = new StarRocksSchema(Collections.singletonList(
                new StarRocksField("identifier", "struct", 1, null, null, null, "nested identifier")));
        Map<String, String> options = Collections.singletonMap(StarRocksConfigBase.KEY_COLUMN_TYPES,
                "`identifier` STRUCT<`type`: STRING, `id`: STRING>");

        StructType result = InferSchema.inferSchema(schema, new SimpleStarRocksConfig(options));
        StructField identifier = result.apply("identifier");

        assertEquals("nested identifier", identifier.getComment().get());
        assertTrue(identifier.dataType() instanceof StructType);
        StructType identifierType = (StructType) identifier.dataType();
        assertEquals(DataTypes.StringType, identifierType.apply("type").dataType());
        assertEquals(DataTypes.StringType, identifierType.apply("id").dataType());
    }

    @Test
    public void testExplicitColumnCommentsTakePrecedence() {
        StarRocksSchema schema = new StarRocksSchema(Arrays.asList(
                new StarRocksField("user_id", "bigint", 1, null, null, null, "source user id"),
                new StarRocksField("email", "varchar", 2, null, null, null, "source email")
        ));
        Map<String, String> options = new HashMap<>();
        options.put(StarRocksConfigBase.KEY_COLUMN_TYPES,
                "user_id BIGINT COMMENT 'configured user id', email STRING COMMENT ''");

        StructType result = InferSchema.inferSchema(schema, new SimpleStarRocksConfig(options));

        assertEquals("configured user id", result.apply("user_id").getComment().get());
        assertEquals("", result.apply("email").getComment().get());
    }

    @Test
    public void testColumnCommentInMetadata() {
        List<StarRocksField> fields = Arrays.asList(
                new StarRocksField("user_id", "bigint", 1, null, null, null, "user id"),
                new StarRocksField("email", "varchar", 2, null, null, null, null),
                new StarRocksField("name", "varchar", 3, null, null, null, "")
        );
        StarRocksSchema schema = new StarRocksSchema(fields);

        StructType result = InferSchema.inferSchema(schema, new SimpleStarRocksConfig(new HashMap<>()));

        assertEquals("user id", result.apply("user_id").getComment().get());
        assertTrue(result.apply("email").getComment().isEmpty());
        assertTrue(result.apply("name").getComment().isEmpty());
    }
}

