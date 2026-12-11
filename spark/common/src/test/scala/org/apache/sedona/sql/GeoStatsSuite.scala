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
package org.apache.sedona.sql

import org.apache.sedona.stats.Weighting.{addBinaryDistanceBandColumn, addWeightedDistanceBandColumn}
import org.apache.sedona.stats.clustering.DBSCAN.dbscan
import org.apache.sedona.stats.hotspotDetection.GetisOrd.gLocal
import org.apache.sedona.stats.outlierDetection.LocalOutlierFactor.localOutlierFactor
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.execution.LogicalRDD
import org.apache.spark.sql.functions.{col, expr, lit}
import org.apache.spark.sql.types.LongType
import org.apache.spark.sql.sedona_sql.expressions.st_functions.{ST_DBSCAN, ST_LocalOutlierFactor}

class GeoStatsSuite extends TestBaseScala {
  private val spark = sparkSession

  override def sparkConfig = {
    super.sparkConfig ++ Map("spark.sql.adaptive.enabled" -> "false")
  }

  case class Record(id: Int, x: Double, y: Double)
  case class StringIdRecord(id: String, x: Double, y: Double)

  def getData: DataFrame = {
    spark
      .createDataFrame(
        Seq(
          Record(10, 1.0, 1.8),
          Record(11, 1.0, 1.9),
          Record(12, 1.0, 2.0),
          Record(13, 1.0, 2.1),
          Record(14, 2.0, 2.0),
          Record(15, 3.0, 1.9),
          Record(16, 3.0, 2.0),
          Record(17, 3.0, 2.1),
          Record(18, 3.0, 2.2)))
      .withColumn("geometry", expr("ST_Point(x, y)"))
  }

  def getStringIdData: DataFrame = {
    spark
      .createDataFrame(
        Seq( // added 'a' so they can't be cast to Int
          StringIdRecord("10a", 1.0, 1.8),
          StringIdRecord("11a", 1.0, 1.9),
          StringIdRecord("12a", 1.0, 2.0),
          StringIdRecord("13a", 1.0, 2.1),
          StringIdRecord("14a", 2.0, 2.0),
          StringIdRecord("15a", 3.0, 1.9),
          StringIdRecord("16a", 3.0, 2.0),
          StringIdRecord("17a", 3.0, 2.1),
          StringIdRecord("18a", 3.0, 2.2)))
      .withColumn("geometry", expr("ST_Point(x, y)"))
  }

  it("test dbscan function") {
    val sqlDf = getData
      .withColumn("sql_results", expr("ST_DBSCAN(geometry, 1.0, 4, false)"))
      .select(
        col("id"),
        col("sql_results.cluster").as("cluster"),
        col("sql_results.isCore").as("isCore"))

    val functionDf = dbscan(getData, 1.0, 4).select(col("id"), col("cluster"), col("isCore"))

    assert(sqlDf.join(functionDf, "id").count() == getData.count())
  }

  it("test dbscan function with string ids") {
    val sqlDf = getStringIdData
      .withColumn("sql_results", expr("ST_DBSCAN(geometry, 1.0, 4, false)"))
      .select(
        col("id"),
        col("sql_results.cluster").as("cluster"),
        col("sql_results.isCore").as("isCore"))

    val functionDf =
      dbscan(getStringIdData, 1.0, 4).select(col("id"), col("cluster"), col("isCore"))

    assert(sqlDf.join(functionDf, "id").count() == getData.count())
  }

  it("test dbscan function df method") {
    val sqlDf = getData
      .withColumn("sql_results", ST_DBSCAN(col("geometry"), lit(1.0), lit(4), lit(false)))
      .select(
        col("id"),
        col("sql_results.cluster").as("cluster"),
        col("sql_results.isCore").as("isCore"))

    val functionDf = dbscan(getData, 1.0, 4).select(col("id"), col("cluster"), col("isCore"))

    assert(sqlDf.join(functionDf, "id").count() == getData.count())
  }

  it("test dbscan function with distance column") {
    val sqlDf = getData
      .withColumn("sql_results", expr("ST_DBSCAN(geometry, 1.0, 4, true)"))
      .select(
        col("id"),
        col("sql_results.cluster").as("cluster"),
        col("sql_results.isCore").as("isCore"))

    val functionDf =
      dbscan(getData, 1.0, 4, useSpheroid = true).select(col("id"), col("cluster"), col("isCore"))

    assert(sqlDf.join(functionDf, "id").count() == getData.count())
  }

  it("test dbscan function with scalar subquery") {
    val sqlDf = getData
      .withColumn(
        "sql_results",
        expr("ST_DBSCAN(geometry, (SELECT ARRAY(1.0, 2.0)[0]), 4, false)"))
      .select(
        col("id"),
        col("sql_results.cluster").as("cluster"),
        col("sql_results.isCore").as("isCore"))

    val functionDf = dbscan(getData, 1.0, 4).select(col("id"), col("cluster"), col("isCore"))

    assert(sqlDf.join(functionDf, "id").count() == getData.count())
  }

  it("dbscan function should ignore spark.graphframes.useLabelsAsComponents = true") {

    sparkSession.conf.set("spark.graphframes.useLabelsAsComponents", "true")

    val sqlDf = getData
      .withColumn("sql_results", expr("ST_DBSCAN(geometry, 1.0, 4, false)"))
      .select(
        col("id"),
        col("sql_results.cluster").as("cluster"),
        col("sql_results.isCore").as("isCore"))

    val functionDf = dbscan(getData, 1.0, 4).select(col("id"), col("cluster"), col("isCore"))

    assert(sqlDf.join(functionDf, "id").count() == getData.count())

    assert(functionDf.schema("cluster").dataType == LongType)
  }

  it("dbscan checkpoints only the id and component of each core point") {
    // The first checkpoint holds the core points with all their columns and their neighbors.
    // The checkpoint of their components must not hold a second copy of them.
    val checkpoints = dbscan(getData, 1.0, 4).queryExecution.logical.collect {
      case relation: LogicalRDD => relation.output.map(_.name)
    }
    val components = checkpoints.filter(_.contains("component"))
    assert(components.nonEmpty)
    assert(components.forall(_ == Seq("id", "component")), components)
  }

  it("test dbscan with geom literal") {
    val error = intercept[IllegalArgumentException] {
      spark.sql("SELECT ST_DBSCAN(ST_GeomFromWKT('POINT(0.0 1.1)'), 1.0, 4, false)").collect()
    }
    assert(
      error
        .asInstanceOf[IllegalArgumentException]
        .getMessage == "geometry argument must be a named reference to an existing column")
  }

  it("test dbscan with minPts variable") {
    val error = intercept[IllegalArgumentException] {
      getData
        .withColumn("result", ST_DBSCAN(col("geometry"), lit(1.0), col("id"), lit(false)))
        .collect()
    }

    assert(
      error
        .asInstanceOf[IllegalArgumentException]
        .getMessage
        .contains("minPts must be a scalar value"))
  }

  it("test lof") {
    assert(
      localOutlierFactor(
        getData.withColumn("sql_result", expr("ST_LocalOutlierFactor(geometry, 4)")),
        4)
        .where("abs(sql_result - lof) < .000000001")
        .count() == getData.count())
  }

  it("test lof with dataframe method") {
    assert(
      localOutlierFactor(
        getData
          .withColumn("sql_result", ST_LocalOutlierFactor(col("geometry"), lit(4))),
        4)
        .where("abs(sql_result - lof) < .000000001")
        .count() == getData.count())
  }

  it("test lof on a geography column") {
    // The geometry column stays next to its geography
    val geographies = getData
      .withColumn("geog", expr("ST_GeomToGeography(ST_SetSRID(geometry, 4326))"))
    val expected = localOutlierFactor(geographies, 4, geometry = "geog")
      .select("id", "lof")
      .collect()
      .map(row => row.get(0) -> row.getDouble(1))
      .toMap
    for (withLof <- Seq(
        geographies.withColumn("sql_result", expr("ST_LocalOutlierFactor(geog, 4)")),
        geographies.withColumn("sql_result", ST_LocalOutlierFactor(col("geog"), lit(4))))) {
      val rows = withLof.select("id", "sql_result").collect()
      assert(rows.length == expected.size)
      rows.foreach { row =>
        assert(math.abs(row.getDouble(1) - expected(row.get(0))) < 1e-9, row)
      }
    }
  }

  it("test lof keeps the rows that share a location when the query selects only the location") {
    // Spark hands the function only the columns the query uses, so without id the three rows at
    // POINT (0 0) reach it alike
    spark
      .range(6)
      .selectExpr(
        "id",
        "CASE WHEN id < 3 THEN 0D ELSE CAST(id AS DOUBLE) END AS x",
        "CASE WHEN id < 3 THEN 0D ELSE id * 2D END AS y")
      .createOrReplaceTempView("observations")
    for (shape <- Seq("ST_Point(x, y)", "ST_GeomToGeography(ST_SetSRID(ST_Point(x, y), 4326))")) {
      val located = s"(SELECT id, $shape AS shape FROM observations)"
      val withoutId = spark
        .sql(s"SELECT shape, ST_LocalOutlierFactor(shape, 2) AS lof FROM $located")
        .collect()
        .map(_.getAs[Double]("lof"))
        .sorted
      val withId = spark
        .sql(s"SELECT id, shape, ST_LocalOutlierFactor(shape, 2) AS lof FROM $located")
        .collect()
        .map(_.getAs[Double]("lof"))
        .sorted
      assert(withoutId.length == 6, shape)
      assert(withId.length == 6, shape)
      withoutId.zip(withId).foreach { case (a, b) => assert(math.abs(a - b) < 1e-9, shape) }
    }
  }

  it("test lof does not take a third argument") {
    val exception = intercept[Exception] {
      getData
        .withColumn("sql_result", expr("ST_LocalOutlierFactor(geometry, 4, false)"))
        .collect()
    }
    val messages = Iterator.iterate[Throwable](exception)(_.getCause).takeWhile(_ != null)
    assert(
      messages.exists(e =>
        e.getMessage != null && e.getMessage.contains("takes at most 2 argument(s)")),
      exception)
  }

  it("test geostats function in another function") {
    val result = getData
      .withColumn("sql_result", expr("SQRT(ST_LocalOutlierFactor(geometry, 4))"))
      .collect()
    assert(result.length > 0)
  }

  it("test DBSCAN with a column named __isCore in input df") {
    val exception = intercept[IllegalArgumentException] {
      getData
        .withColumn("__isCore", lit(1))
        .withColumn("sql_result", expr("ST_DBSCAN(geometry, 0.1, 4, false)"))
        .collect()
    }
    assert(
      exception.getMessage == "requirement failed: __isCore is a  reserved name by the dbscan algorithm. Please rename the columns before calling the ST_DBSCAN function.")
  }

  it("test ST_BinaryDistanceBandColumn") {
    val weightedDf = getData
      .withColumn(
        "someWeights",
        expr(
          "array_sort(transform(ST_BinaryDistanceBandColumn(geometry, 1.0, true, true, false, struct(id, geometry)), w -> struct(w.neighbor.id, ST_AsEWKB(w.neighbor.geometry), w.value)))"))

    val resultsDf = addBinaryDistanceBandColumn(
      weightedDf,
      1.0,
      true,
      true,
      savedAttributes = Seq("id", "geometry"))
      .withColumn(
        "weights",
        expr(
          "array_sort(transform(weights, w -> struct(w.neighbor.id, ST_AsEWKB(w.neighbor.geometry), w.value)))"))
      .where("someWeights = weights")

    assert(resultsDf.count == weightedDf.count())
  }

  it("test ST_WeightedDistanceBandColumn") {
    val weightedDf = getData
      .withColumn(
        "someWeights",
        expr(
          "array_sort(transform(ST_WeightedDistanceBandColumn(geometry, 1.0, -1.0, true, true, 1.0, false, struct(id, geometry)), w -> struct(w.neighbor.id, ST_AsEWKB(w.neighbor.geometry), w.value)))"))

    val resultsDf = addWeightedDistanceBandColumn(
      weightedDf,
      1.0,
      -1.0,
      true,
      true,
      savedAttributes = Seq("id", "geometry"),
      selfWeight = 1.0)
      .withColumn(
        "weights",
        expr(
          "array_sort(transform(weights, w -> struct(w.neighbor.id, ST_AsEWKB(w.neighbor.geometry), w.value)))"))
      .where("someWeights = weights")

    assert(resultsDf.count == weightedDf.count())
  }

  it("test GI with ST_BinaryDistanceBandColumn") {
    val weightedDf = getData
      .withColumn(
        "someWeights",
        expr(
          "ST_BinaryDistanceBandColumn(geometry, 1.0, true, true, false, struct(id, geometry))"))

    val giDf = weightedDf
      .withColumn("gi", expr("ST_GLocal(id, someWeights, true)"))
    assert(
      gLocal(giDf, "id", weights = "someWeights", star = true)
        .where("G = gi.G")
        .count() == weightedDf.count())
  }

  it("test nested ST_Geostats calls with getis ord") {
    getData
      .withColumn(
        "GI",
        expr(
          "ST_GLocal(id, ST_BinaryDistanceBandColumn(geometry, 1.0, true, true, false, struct(id, geometry)), true)"))
      .collect()
  }

  it("test ST_Geostats with string column") {
    getData
      .withColumn("someString", lit("test"))
      .withColumn("sql_results", expr("ST_DBSCAN(geometry, 1.0, 4, false)"))
      .collect()
  }
}
