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

import org.apache.sedona.stats.Weighting
import org.apache.sedona.stats.clustering.DBSCAN
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.catalyst.analysis.Resolver
import org.apache.spark.sql.catalyst.expressions.{Attribute, AttributeReference, AttributeSet}
import org.apache.spark.sql.catalyst.plans.logical.{LogicalPlan, UnaryNode}
import org.apache.spark.sql.types.{BooleanType, LongType}

/**
 * A Sedona statistics function that runs Spark jobs of its own, such as DBSCAN, applied to the
 * rows of its child. The Python stats API asks for it on Spark Connect with a `sedona_stats`
 * hint.
 *
 * The node uses every column of its child, so the optimizer cannot remove a column below it,
 * merge a projection into it or move a filter below it: the function sees the rows and columns of
 * the DataFrame that was passed to it. Its output is computed during analysis, without running
 * the function, and checked against the function's result when the function runs.
 */
case class SedonaStats(call: SedonaStatsCall, output: Seq[Attribute], child: LogicalPlan)
    extends UnaryNode {

  override lazy val references: AttributeSet = child.outputSet

  override def producedAttributes: AttributeSet = AttributeSet(output) -- child.outputSet

  override protected def withNewChildInternal(newChild: LogicalPlan): LogicalPlan =
    copy(child = newChild)
}

object SedonaStats {

  private def unknown(function: String) =
    new IllegalArgumentException(s"Unknown Sedona statistics function: $function")

  /**
   * The output of a function applied to `child`, as the function's Scala method would produce it.
   */
  def output(call: SedonaStatsCall, child: LogicalPlan, resolver: Resolver): Seq[Attribute] =
    call.function match {
      case "dbscan" =>
        child.output :+
          AttributeReference(call.string("isCoreColumnName"), BooleanType)() :+
          AttributeReference(call.string("clusterColumnName"), LongType)()
      case other => throw unknown(other)
    }

  /** Runs the Scala method of a function, as the Python stats API calls it on Spark Classic. */
  def run(call: SedonaStatsCall, input: DataFrame): DataFrame = call.function match {
    case "dbscan" =>
      DBSCAN.dbscan(
        input,
        call.double("epsilon"),
        call.int("minPts"),
        call.stringOrNull("geometry"),
        call.bool("includeOutliers"),
        call.bool("useSpheroid"),
        call.string("isCoreColumnName"),
        call.string("clusterColumnName"))
    case "distance_band" =>
      Weighting.addDistanceBandColumn(
        input,
        call.double("threshold"),
        call.bool("binary"),
        call.double("alpha"),
        call.bool("includeZeroDistanceNeighbors"),
        call.bool("includeSelf"),
        call.double("selfWeight"),
        call.stringOrNull("geometry"),
        call.bool("useSpheroid"),
        call.stringsOrNull("savedAttributes"),
        call.string("resultName"))
    case other => throw unknown(other)
  }
}
