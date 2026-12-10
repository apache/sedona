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
import org.apache.sedona.stats.autocorrelation.Moran
import org.apache.sedona.stats.clustering.DBSCAN
import org.apache.sedona.stats.hotspotDetection.GetisOrd
import org.apache.sedona.stats.outlierDetection.LocalOutlierFactor
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.catalyst.analysis.Resolver
import org.apache.spark.sql.catalyst.expressions.{Attribute, AttributeReference, AttributeSet}
import org.apache.spark.sql.catalyst.plans.logical.{LogicalPlan, Project, Statistics, UnaryNode}
import org.apache.spark.sql.types.{ArrayType, BooleanType, DataType, DoubleType, LongType, StringType}

/**
 * A Sedona statistics function that runs Spark jobs of its own, such as DBSCAN, applied to the
 * rows of its child. The Python stats API asks for it on Spark Connect with a `sedona_stats`
 * hint.
 *
 * The node uses every column of its child, so the optimizer cannot remove a column below it,
 * merge a projection into it or move a filter below it: the function sees the rows and columns of
 * the DataFrame that was passed to it. Its output is computed during analysis, without running
 * the function, and checked against the function's result when the function runs.
 *
 * `inputQualifiers` are the qualifiers of the columns of the child when the query was analyzed,
 * such as the alias of a DataFrame. The optimizer removes them from the child, and the function
 * gets them back, so that it resolves a column name such as `s.weights` as on Spark Classic.
 */
case class SedonaStats(
    call: SedonaStatsCall,
    output: Seq[Attribute],
    child: LogicalPlan,
    inputQualifiers: Seq[Seq[String]])
    extends UnaryNode {

  override lazy val references: AttributeSet = child.outputSet

  override def producedAttributes: AttributeSet = AttributeSet(output) -- child.outputSet

  /**
   * The size of the result is not known before the function runs. With the size of its input, a
   * small input would be broadcast into a join, and the function would run in a broadcast, under
   * its timeout.
   */
  override def stats: Statistics = Statistics(sizeInBytes = conf.defaultSizeInBytes)

  override protected def withNewChildInternal(newChild: LogicalPlan): LogicalPlan =
    copy(child = newChild)
}

object SedonaStats {

  private def unknown(function: String) =
    new IllegalArgumentException(s"Unknown Sedona statistics function: $function")

  /**
   * The plan that a function reads: `child`, or for Moran's I only the id, value and weights
   * columns of `child`, so that its other columns are not computed, as on Spark Classic.
   */
  def input(call: SedonaStatsCall, child: LogicalPlan, resolver: Resolver): LogicalPlan =
    call.function match {
      case "moran" =>
        val names = Seq(call.string("idColumn"), call.string("valueColumn"), "weights")
        val columns = names.map(name => child.output.filter(c => resolver(c.name, name)))
        // Without exactly one column of each name, Moran.getGlobal fails, as it does on Spark
        // Classic, and it gets the whole child to fail on.
        if (columns.forall(_.size == 1)) Project(columns.map(_.head).distinct, child) else child
      case _ => child
    }

  /**
   * The output of a function applied to `input`, as the function's Scala method would produce it.
   */
  def output(call: SedonaStatsCall, input: LogicalPlan, resolver: Resolver): Seq[Attribute] =
    call.function match {
      case "dbscan" =>
        dbscanOutput(
          input.output,
          call.string("isCoreColumnName"),
          call.string("clusterColumnName"),
          resolver)
      case "local_outlier_factor" =>
        input.output :+ AttributeReference(call.string("resultColumnName"), DoubleType)()
      case "g_local" => gLocalOutput(input.output, resolver)
      case "moran" =>
        Seq("i", "p_norm", "z_norm").map(name => AttributeReference(name, DoubleType)())
      case other => throw unknown(other)
    }

  /**
   * The columns of `DBSCAN.dbscan`. It renames a column named exactly `id` to `__id`, adds a
   * column `id`, appends the columns `neighbors`, the core flag and `component`, renames
   * `component` to the cluster column, drops the columns `neighbors` and `id`, and renames `__id`
   * back to `id`. Each rename, replacement and drop applies to every column of the name under the
   * resolver, also to a column of the input and to the cluster column.
   */
  private def dbscanOutput(
      input: Seq[Attribute],
      isCore: String,
      cluster: String,
      resolver: Resolver): Seq[Attribute] = {
    val hasId = input.exists(_.name == "id")
    val withId =
      withColumn(if (hasId) renamed(input, "id", "__id", resolver) else input, "id", StringType)(
        resolver)
    val completed = withId ++ Seq(
      AttributeReference("neighbors", ArrayType(StringType))(),
      AttributeReference(isCore, BooleanType)(),
      AttributeReference("component", LongType)())
    val clustered = renamed(completed, "component", cluster, resolver)
      .filterNot(c => resolver(c.name, "neighbors") || resolver(c.name, "id"))
    if (hasId) renamed(clustered, "__id", "id", resolver) else clustered
  }

  /**
   * The columns of `GetisOrd.gLocal`: it calls `withColumn` for each of these names in this
   * order, and then drops the helper columns W, Y1 and Y2, also those of the input. All of them
   * are doubles.
   */
  private def gLocalOutput(input: Seq[Attribute], resolver: Resolver): Seq[Attribute] = {
    val added = Seq("G", "W", "EG", "Y1", "Y2", "VG", "Z", "P")
    val dropped = Seq("W", "Y1", "Y2")
    val withColumns =
      added.foldLeft(input)((columns, name) => withColumn(columns, name, DoubleType)(resolver))
    withColumns.filterNot(c => dropped.exists(name => resolver(c.name, name)))
  }

  /**
   * The columns after `withColumn(name, ...)`: a new column replaces every column of the name
   * under the resolver, or is added at the end.
   */
  private def withColumn(columns: Seq[Attribute], name: String, dataType: DataType)(
      resolver: Resolver): Seq[Attribute] = {
    def column = AttributeReference(name, dataType)()
    if (columns.exists(c => resolver(c.name, name))) {
      columns.map(c => if (resolver(c.name, name)) column else c)
    } else {
      columns :+ column
    }
  }

  /** The columns after `withColumnRenamed(existing, name)`. */
  private def renamed(
      columns: Seq[Attribute],
      existing: String,
      name: String,
      resolver: Resolver): Seq[Attribute] =
    columns.map { c =>
      if (resolver(c.name, existing))
        AttributeReference(name, c.dataType, c.nullable, c.metadata)()
      else c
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
    case "local_outlier_factor" =>
      LocalOutlierFactor.localOutlierFactor(
        input,
        call.int("k"),
        call.stringOrNull("geometry"),
        call.bool("handleTies"),
        call.bool("useSphere"),
        call.string("resultColumnName"))
    case "g_local" =>
      GetisOrd.gLocal(
        input,
        call.string("x"),
        call.string("weights"),
        call.int("permutations"),
        call.bool("star"),
        call.double("islandWeight"))
    case "moran" =>
      val result =
        Moran.getGlobal(
          input,
          call.bool("twoTailed"),
          call.string("idColumn"),
          call.string("valueColumn"))
      input.sparkSession
        .createDataFrame(Seq((result.getI, result.getPNorm, result.getZNorm)))
        .toDF("i", "p_norm", "z_norm")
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
