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
package org.apache.sedona.stats.outlierDetection

import org.apache.sedona.core.utils.SedonaConf
import org.apache.sedona.util.DfUtils.getGeometryColumnName
import org.apache.sedona.stats.SpatialRowHash
import org.apache.spark.sql.expressions.Window
import org.apache.spark.sql.sedona_sql.expressions.st_functions.ST_Distance
import org.apache.spark.sql.sedona_sql.expressions.st_predicates.ST_KNN
import org.apache.spark.sql.sedona_sql.types.SpatialTypeSupport
import org.apache.spark.sql.{DataFrame, SparkSession, functions => f}

object LocalOutlierFactor {

  private val ID_COLUMN_NAME = "__id"
  private val CONTENTS_COLUMN_NAME = "__contents"

  /**
   * Annotates a dataframe with a column containing the local outlier factor for each data record.
   * The dataframe should contain at least one geometry or geography column. Rows must be unique.
   * If one such column is present it will be used automatically. If two are present, the one
   * named 'geometry' will be used. If more than one are present and neither is named 'geometry',
   * the column name must be provided.
   *
   * Geometries are ranked and measured by their distance in the plane, in the units of the
   * coordinates. Geographies are ranked and measured by their distance on the sphere, in meters.
   * The nearest geographies are found by a broadcast join of the dataframe with itself, so the
   * whole dataframe has to fit in memory.
   *
   * @param dataframe
   *   dataframe containing the point geometries or geographies
   * @param k
   *   number of nearest neighbors that will be considered for the LOF calculation
   * @param geometry
   *   name of the geometry or geography column
   * @param handleTies
   *   whether to handle ties in the k-distance calculation. Default is false
   * @param resultColumnName
   *   the name of the column containing the lof for each row. Default is "lof"
   *
   * @return
   *   A DataFrame containing the lof for each row
   */
  def localOutlierFactor(
      dataframe: DataFrame,
      k: Int = 20,
      geometry: String = null,
      handleTies: Boolean = false,
      resultColumnName: String = "lof"): DataFrame = {

    if (k < 1)
      throw new IllegalArgumentException("k must be a positive integer")

    val geometryColumn =
      if (geometry == null) getGeometryColumnName(dataframe.schema, includeGeography = true)
      else geometry

    // withColumnRenamed below decides which column the name stands for, and it renames none
    // where the name matches no column. Ask it here, so that the column that is checked is the
    // column that is used. All of this is checked before the tie setting of the session is changed below.
    val probeName = Iterator
      .from(0)
      .map(i => s"__geometry$i")
      .find(name => !dataframe.schema.fieldNames.contains(name))
      .get
    val named = dataframe
      .withColumnRenamed(geometryColumn, probeName)
      .schema
      .fields
      .filter(_.name == probeName)
    if (named.isEmpty)
      throw new IllegalArgumentException(s"The dataframe has no column named $geometryColumn.")
    if (named.length > 1)
      throw new IllegalArgumentException(
        s"The name $geometryColumn matches more than one column of the dataframe.")
    val isGeography = SpatialTypeSupport.isGeography(named.head.dataType)
    if (!isGeography && !SpatialTypeSupport.isGeometry(named.head.dataType))
      throw new IllegalArgumentException(
        s"Column $geometryColumn is of type ${named.head.dataType.simpleString}. The local " +
          "outlier factor takes a geometry or a geography column.")

    // The join finds ties where handleTies or the session asks for them
    val includesTies = handleTies || SedonaConf.fromActiveSession.isIncludeTieBreakersInKNNJoins
    val prior: String = if (handleTies) {
      val prior =
        SparkSession.getActiveSession.get.conf
          .get("spark.sedona.join.knn.includeTieBreakers", "false")
      SparkSession.getActiveSession.get.conf.set("spark.sedona.join.knn.includeTieBreakers", true)
      prior
    } else "false" // else case to make compiler happy

    // Store original contents, prep necessary columns
    val formattedDataframe = dataframe
      .withColumn(CONTENTS_COLUMN_NAME, f.struct("*"))
      .withColumn(
        ID_COLUMN_NAME,
        SpatialRowHash.hash(f.col(CONTENTS_COLUMN_NAME), dataframe.schema))
      // Under a name that no column has, so that a column named geometry can stay next to it
      .withColumnRenamed(geometryColumn, probeName)

    // A KNN join on geographies runs only as a broadcast join
    val objects =
      if (isGeography) f.broadcast(formattedDataframe).alias("r")
      else formattedDataframe.alias("r")

    val neighborPairs = formattedDataframe
      .alias("l")
      .join(
        objects,
        // k + 1 because we are not counting the row matching to itself
        ST_KNN(f.col(s"l.$probeName"), f.col(s"r.$probeName"), f.lit(k + 1)) && f
          .col(f"l.$ID_COLUMN_NAME") =!= f.col(f"r.$ID_COLUMN_NAME"))
      .select(
        f.col(s"l.$ID_COLUMN_NAME").alias(ID_COLUMN_NAME),
        f.col(s"l.$probeName").alias("geometry"),
        f.col(s"l.$CONTENTS_COLUMN_NAME").alias(CONTENTS_COLUMN_NAME),
        f.col(s"r.$ID_COLUMN_NAME").alias("neighbor"),
        ST_Distance(f.col(s"l.$probeName"), f.col(s"r.$probeName")).alias("distance"))

    // Without ties the join finds k + 1 rows, and the row itself should be one of them. Where
    // more than k + 1 rows are at distance zero, as with shapes that overlap, the join can leave
    // the row itself out, and k + 1 other rows remain. Keep the k nearest of them.
    val nearest =
      if (includesTies) neighborPairs
      else
        neighborPairs
          .withColumn(
            "rank",
            f.row_number()
              .over(Window.partitionBy(ID_COLUMN_NAME).orderBy("distance", "neighbor")))
          .filter(f.col("rank") <= k)

    val kDistanceDf = nearest
      .groupBy(ID_COLUMN_NAME)
      .agg(
        f.first("geometry").alias("geometry"),
        f.first(CONTENTS_COLUMN_NAME).alias(CONTENTS_COLUMN_NAME),
        f.max("distance").alias("k_distance"),
        f.collect_list("neighbor").alias("neighbors"))
      .checkpoint()

    val lrdDf = kDistanceDf
      .alias("A")
      .select(
        f.col(ID_COLUMN_NAME).alias("a_id"),
        f.col(CONTENTS_COLUMN_NAME),
        f.col("geometry").alias("a_geometry"),
        f.explode(f.col("neighbors")).alias("n_id"))
      .join(
        kDistanceDf.select(
          f.col(ID_COLUMN_NAME).alias("b_id"),
          f.col("geometry").alias("b_geometry"),
          f.col("k_distance").alias("b_k_distance")),
        f.expr("n_id = b_id"))
      .select(
        f.col("a_id"),
        f.col("b_id"),
        f.col(CONTENTS_COLUMN_NAME),
        f.array_max(
          f.array(f.col("b_k_distance"), ST_Distance(f.col("a_geometry"), f.col("b_geometry"))))
          .alias("rd"))
      .groupBy("a_id")
      .agg(
        // + 1e-10 to avoid division by zero, matches sklearn impl
        (f.lit(1.0) / (f.mean("rd") + 1e-10)).alias("lrd"),
        f.collect_list(f.col("b_id")).alias("neighbors"),
        f.first(CONTENTS_COLUMN_NAME).alias(CONTENTS_COLUMN_NAME))

    val ret = lrdDf
      .select(
        f.col("a_id"),
        f.col("lrd").alias("a_lrd"),
        f.col(CONTENTS_COLUMN_NAME),
        f.explode(f.col("neighbors")).alias("n_id"))
      .join(
        lrdDf.select(f.col("a_id").alias("b_id"), f.col("lrd").alias("b_lrd")),
        f.expr("n_id = b_id"))
      .groupBy("a_id")
      .agg(
        f.first(CONTENTS_COLUMN_NAME).alias(CONTENTS_COLUMN_NAME),
        (f.sum("b_lrd") / (f.count("b_lrd") * f.first("a_lrd"))).alias(resultColumnName))
      .select(f.col(f"$CONTENTS_COLUMN_NAME.*"), f.col(resultColumnName))

    if (handleTies)
      SparkSession.getActiveSession.get.conf
        .set("spark.sedona.join.knn.includeTieBreakers", prior)
    ret
  }

}
