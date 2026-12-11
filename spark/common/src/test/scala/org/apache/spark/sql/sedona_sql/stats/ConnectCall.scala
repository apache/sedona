/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.spark.sql.sedona_sql.stats

import java.util.UUID

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.catalyst.analysis.UnresolvedAttribute
import org.apache.spark.sql.catalyst.expressions.Literal
import org.apache.spark.sql.catalyst.plans.logical.{Filter, UnresolvedHint}
import org.apache.spark.sql.sedona_sql.DataFrameShims

object ConnectCall {

  /**
   * Calls a function as the Python stats API does on Spark Connect, and analyzes the call as a
   * Spark Connect server does: the hint and the filter on the marker column together, as the
   * server analyzes a relation only for the drop of the marker column.
   */
  def apply(df: DataFrame, function: String, args: Map[String, Any]): DataFrame = {
    val marker = s"${SedonaStatsCall.MarkerColumn}_${UUID.randomUUID().toString.replace("-", "")}"
    val payload = Literal(SedonaStatsCall.encode(function, args, Some(marker)))
    val hint = UnresolvedHint(SedonaStatsCall.HintName, Seq(payload), df.queryExecution.analyzed)
    DataFrameShims
      .ofRows(df.sparkSession, Filter(UnresolvedAttribute.quoted(marker), hint))
      .drop(marker)
  }
}
