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
package org.apache.sedona.stats.clustering

import org.apache.sedona.util.DfUtils.getGeometryColumnName
import org.apache.spark.sql.functions._
import org.apache.spark.sql.sedona_sql.stats.CachedQueries
import org.apache.spark.sql.sedona_sql.types.SpatialTypeSupport
import org.apache.sedona.stats.SpatialRowHash
import org.apache.spark.sql.sedona_sql.expressions.st_functions.{ST_Distance, ST_DistanceSpheroid}
import org.apache.spark.sql.{Column, DataFrame}
import org.graphframes.GraphFrame

object DBSCAN {

  private val ID_COLUMN = "__id"

  /**
   * Annotates a dataframe with a cluster label for each data record using the DBSCAN algorithm.
   * The dataframe should contain at least one GeometryType column. Rows must be unique. If one
   * geometry column is present it will be used automatically. If two are present, the one named
   * 'geometry' will be used. If more than one are present and neither is named 'geometry', the
   * column name must be provided. The new column will be named 'cluster'.
   *
   * @param dataframe
   *   dataframe to cluster. Must contain at least one GeometryType column
   * @param epsilon
   *   minimum distance parameter of DBSCAN algorithm
   * @param minPts
   *   minimum number of points parameter of DBSCAN algorithm
   * @param geometry
   *   name of the geometry column
   * @param includeOutliers
   *   whether to include outliers in the output. Default is false
   * @param useSpheroid
   *   whether to use a cartesian or spheroidal distance calculation. Default is false
   * @param isCoreColumnName
   *   what the name of the column indicating if this is a core point should be. Default is
   *   "isCore"
   * @param clusterColumnName
   *   what the name of the column indicating the cluster id should be. Default is "cluster"
   * @return
   *   The input DataFrame with the cluster label added to each row. Outlier will have a cluster
   *   value of -1 if included.
   */
  def dbscan(
      dataframe: DataFrame,
      epsilon: Double,
      minPts: Int,
      geometry: String = null,
      includeOutliers: Boolean = true,
      useSpheroid: Boolean = false,
      isCoreColumnName: String = "isCore",
      clusterColumnName: String = "cluster"): DataFrame =
    dbscan(
      dataframe,
      epsilon,
      minPts,
      geometry,
      includeOutliers,
      useSpheroid,
      isCoreColumnName,
      clusterColumnName,
      None)

  private[apache] def dbscan(
      dataframe: DataFrame,
      epsilon: Double,
      minPts: Int,
      geometry: String,
      includeOutliers: Boolean,
      useSpheroid: Boolean,
      isCoreColumnName: String,
      clusterColumnName: String,
      requiredOutput: Option[Seq[String]]): DataFrame = {

    val geometryCol = geometry match {
      case null => getGeometryColumnName(dataframe.schema)
      case _ => geometry
    }

    validateInputs(dataframe, epsilon, minPts, geometryCol)

    val distanceFunction: (Column, Column) => Column =
      if (useSpheroid) ST_DistanceSpheroid else ST_Distance

    val hasIdColumn = dataframe.columns.contains("id")
    val originalDataframe =
      if (hasIdColumn) dataframe.withColumnRenamed("id", ID_COLUMN) else dataframe
    // The hash distinguishes coincident observations even when their identifying columns are
    // absent from the SELECT list. Discard unused payload only after computing that hash.
    val hashed = originalDataframe.withColumn("id", SpatialRowHash(originalDataframe.schema))
    val retained = requiredOutput.map(_.map {
      case "id" if hasIdColumn => ID_COLUMN
      case name => name
    } :+ "id")
    def quoted(name: String): String = s"`${name.replace("`", "``")}`"
    val idDataframe = retained.fold(hashed) { names =>
      hashed.select((names :+ geometryCol).distinct.map(name => col(quoted(name))): _*)
    }
    val leftContents = retained.fold(struct("left.*")) { names =>
      struct(names.map(name => col(s"left.${quoted(name)}")): _*)
    }

    val isCorePointsDF = idDataframe
      .alias("left")
      .join(
        idDataframe.alias("right"),
        distanceFunction(col(s"left.$geometryCol"), col(s"right.$geometryCol")) <= epsilon)
      .groupBy(col(s"left.id"))
      .agg(
        first(leftContents).alias("leftContents"),
        count(col(s"right.id")).alias("neighbors_count"),
        collect_list(col(s"right.id")).alias("neighbors"))
      .withColumn(isCoreColumnName, col("neighbors_count") >= lit(minPts))
      .select("leftContents.*", "neighbors", isCoreColumnName)
      .checkpoint()

    val corePointsDF = isCorePointsDF.filter(col(isCoreColumnName))
    val borderPointsDF = isCorePointsDF.filter(!col(isCoreColumnName))

    val coreEdgesDf = corePointsDF
      .select(col("id").alias("src"), explode(col("neighbors")).alias("dst"))
      .alias("left")
      .join(corePointsDF.alias("right"), col("left.dst") === col(s"right.id"))
      .select(col("left.src"), col(s"right.id").alias("dst"))

    // GraphFrames only needs the IDs. Give it only those, so that the components it returns hold
    // no second copy of the columns and neighbors of the core points, which are in the checkpoint
    // above, then restore those columns in their original order.
    // GraphFrames returns the components cached, and also caches an index of the vertices. Keep
    // the components in the checkpoint directory instead, as the core points, and remove both
    // from the cache, so that DBSCAN leaves nothing cached. Both read the core points.
    val components = GraphFrame(corePointsDF.select("id"), coreEdgesDf).connectedComponents
      .setUseLabelsAsComponents(false)
      .run
      .checkpoint()
    CachedQueries.uncacheQueriesReading(isCorePointsDF)
    val connectedComponentsDF = corePointsDF
      .join(components, Seq("id"))
      .select(
        (corePointsDF.columns.map(name => col(s"`${name.replace("`", "``")}`")) :+
          col("component")): _*)

    val borderComponentsDF = borderPointsDF
      .select(struct("*").alias("leftContent"), explode(col("neighbors")).alias("neighbor"))
      .join(connectedComponentsDF.alias("right"), col("neighbor") === col(s"right.id"))
      .groupBy(col("leftContent.id"))
      .agg(
        first(col("leftContent")).alias("leftContent"),
        min(col(s"right.component")).alias("component"))
      .select("leftContent.*", "component")

    val clusteredPointsDf = borderComponentsDF.union(connectedComponentsDF)

    val outputWithId = retained.fold(idDataframe) { names =>
      idDataframe.select(names.map(name => col(quoted(name))): _*)
    }
    val outliersDf = outputWithId
      .join(clusteredPointsDf, Seq("id"), "left_anti")
      .withColumn(isCoreColumnName, lit(false))
      .withColumn("component", lit(-1))
      .withColumn("neighbors", array().cast("array<string>"))

    val completedDf = (
      if (includeOutliers) clusteredPointsDf.unionByName(outliersDf)
      else clusteredPointsDf
    ).withColumnRenamed("component", clusterColumnName)

    val returnDf = if (hasIdColumn) {
      completedDf.drop("neighbors", "id").withColumnRenamed(ID_COLUMN, "id")
    } else {
      completedDf.drop("neighbors", "id")
    }

    returnDf

  }

  private def validateInputs(
      geo_df: DataFrame,
      epsilon: Double,
      minPts: Int,
      geometry: String): Unit = {
    require(epsilon >= 0, "epsilon must not be negative")
    require(minPts > 0, "minPts must be greater than 0")
    require(geo_df.columns.contains(geometry), "geometry column not found in dataframe")
    require(
      SpatialTypeSupport.isGeometry(
        geo_df.schema.fields(geo_df.schema.fieldIndex(geometry)).dataType),
      "geometry column must be of type GeometryType")
  }
}
