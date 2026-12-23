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

package com.starrocks.connector.spark.read

import com.starrocks.connector.spark.rest.FakeFeServer
import com.starrocks.connector.spark.sql.StarRocksTable
import com.starrocks.connector.spark.sql.conf.SimpleStarRocksConfig
import com.starrocks.connector.spark.sql.schema.{StarRocksField, StarRocksSchema}
import org.apache.spark.sql.connector.catalog.Identifier
import org.apache.spark.sql.connector.read.SupportsPushDownRequiredColumns
import org.apache.spark.sql.types.{IntegerType, StringType, StructType}
import org.apache.spark.sql.util.CaseInsensitiveStringMap
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.{AfterEach, BeforeEach, Test}

import java.util.Collections
import scala.collection.JavaConverters._

/**
 * Column names are sent to the FE in a `select` statement, so a name that is a SQL keyword
 * must be quoted or the FE fails to parse the statement.
 */
class StarRocksScanBuilderTest {

  private var fe: FakeFeServer = _

  @BeforeEach
  def startFe(): Unit = {
    fe = FakeFeServer.startWithTwoWarehouses()
  }

  @AfterEach
  def stopFe(): Unit = {
    fe.close()
  }

  private val schema = new StructType()
    .add("id", IntegerType)
    .add("order", StringType)
    .add("select", StringType)

  private val starRocksSchema = new StarRocksSchema(java.util.Arrays.asList(
    new StarRocksField("id", "int", 1, null, null, null),
    new StarRocksField("order", "varchar", 2, null, null, null),
    new StarRocksField("select", "varchar", 3, null, null, null)))

  // Plans a scan that reads only requiredSchema and returns the SQL the connector sent to the FE.
  private def plannedSql(requiredSchema: StructType): String = {
    val options = Map(
      "starrocks.fe.http.url" -> fe.address(),
      "starrocks.table.identifier" -> "db.tbl",
      "starrocks.user" -> "root",
      "starrocks.password" -> "")
    val table = new StarRocksTable(schema, starRocksSchema, new SimpleStarRocksConfig(options.asJava),
      Identifier.of(Array("db"), "tbl"))
    val builder = table.newScanBuilder(new CaseInsensitiveStringMap(Collections.emptyMap()))
    builder.asInstanceOf[SupportsPushDownRequiredColumns].pruneColumns(requiredSchema)
    builder.build().toBatch.planInputPartitions()
    fe.lastRequest().body
  }

  @Test
  def testPrunedKeywordColumnsAreQuoted(): Unit = {
    val body = plannedSql(new StructType().add("order", StringType).add("select", StringType))
    assertTrue(body.contains("select `order`,`select` from `db`.`tbl`"), body)
  }

  @Test
  def testAllColumnsAreQuoted(): Unit = {
    val body = plannedSql(schema)
    assertTrue(body.contains("select `id`,`order`,`select` from `db`.`tbl`"), body)
  }
}
