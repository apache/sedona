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

import org.apache.commons.io.FileUtils
import org.apache.sedona.stats.Weighting.{addBinaryDistanceBandColumn, addWeightedDistanceBandColumn}
import org.apache.sedona.stats.clustering.DBSCAN.dbscan
import org.apache.sedona.stats.hotspotDetection.GetisOrd.gLocal
import org.apache.sedona.stats.outlierDetection.LocalOutlierFactor.localOutlierFactor
import org.apache.spark.sql.{DataFrame, Row}
import org.apache.spark.sql.execution.LogicalRDD
import org.apache.spark.sql.functions.{col, expr, lit}
import org.apache.spark.sql.types.{BooleanType, LongType, StructField, StructType}
import org.apache.spark.sql.sedona_sql.expressions.st_functions.{ST_DBSCAN, ST_LocalOutlierFactor}
import org.apache.spark.sql.sedona_sql.strategy.physical.function.EvalPhysicalFunctionExec
import org.apache.spark.sql.execution.FileSourceScanExec
import org.apache.spark.sql.execution.datasources.v2.BatchScanExec

import java.nio.file.Files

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

  it("test dbscan can exclude outliers") {
    val sqlDf = getData
      .withColumn("sql_results", expr("ST_DBSCAN(geometry, 0.5, 4, false, false)"))
      .select(
        col("id"),
        col("sql_results.cluster").as("cluster"),
        col("sql_results.isCore").as("isCore"))

    val functionDf =
      dbscan(getData, 0.5, 4, includeOutliers = false)
        .select(col("id"), col("cluster"), col("isCore"))

    assert(sqlDf.join(functionDf, "id").count() == 8)
    assert(sqlDf.filter(col("cluster") === -1L).count() == 0)
  }

  it("test dbscan with custom result field names") {
    val sqlDf = getData
      .withColumn(
        "sql_results",
        expr("ST_DBSCAN(geometry, 1.0, 4, false, true, 'isCoreLabel', 'clusterLabel')"))
      .select(col("id"), col("sql_results"))

    val functionDf =
      dbscan(
        getData,
        1.0,
        4,
        useSpheroid = false,
        includeOutliers = true,
        isCoreColumnName = "isCoreLabel",
        clusterColumnName = "clusterLabel")
        .select(col("id"), col("clusterLabel"), col("isCoreLabel"))

    assert(
      sqlDf.schema("sql_results").dataType == StructType(
        Seq(StructField("isCoreLabel", BooleanType), StructField("clusterLabel", LongType))))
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

  it("computes LOF from a geometry projected by a subquery") {
    val places =
      spark.range(20).selectExpr("id", "CAST(id * id AS DOUBLE) AS x", "CAST(id AS DOUBLE) AS y")
    places.createOrReplaceTempView("computed_geometry_places")

    val actual = spark.sql("""
        SELECT id, ST_LocalOutlierFactor(geom, 4) AS sql_result
        FROM (SELECT id, ST_Point(x, y) AS geom FROM computed_geometry_places)
      """)
    val expected = localOutlierFactor(places.withColumn("geometry", expr("ST_Point(x, y)")), 4)
    assert(actual.join(expected, "id").where("abs(sql_result - lof) < 1e-9").count() == 20)
  }

  it("computes DBSCAN clusters from projected and inline geometries") {
    // Keep the input column name in the scan, where it can collide with the planner's alias.
    val points = spark
      .range(5)
      .toDF("PhysicalFunctionInput0")
      .checkpoint()
      .selectExpr(
        "PhysicalFunctionInput0 AS id",
        "IF(PhysicalFunctionInput0 = 4, 100D, CAST(PhysicalFunctionInput0 AS DOUBLE)) AS x")
    points.createOrReplaceTempView("computed_dbscan_points")

    val projected = points
      .withColumn("geom", expr("ST_Point(x, 0D)"))
      .select(col("id"), ST_DBSCAN(col("geom"), lit(1.1), lit(3), lit(false)).as("result"))
    val inline = spark.sql("""
        SELECT id, ST_DBSCAN(ST_Point(x, 0D), 1.1, 3, false) AS result
        FROM computed_dbscan_points
      """)
    for (df <- Seq(projected, inline)) {
      val rows = df.select("id", "result.isCore", "result.cluster").orderBy("id").collect()
      assert(rows.map(_.getLong(0)).toSeq == (0L until 5L))
      assert(rows.map(_.getBoolean(1)).toSeq == Seq(false, true, true, false, false))
      val clusters = rows.map(_.getLong(2))
      assert(clusters.take(4).distinct.length == 1 && clusters.head != -1L)
      assert(clusters.last == -1L)
    }
  }

  it("prunes unused Parquet columns before computing LOF") {
    val directory = Files.createTempDirectory("geostats-column-pruning")
    try {
      val coordinates = Seq("id", "IF(id = 4, 100D, CAST(id AS DOUBLE)) AS x", "0D AS y")
      val payload = (0 until 16).map(i => s"id + $i AS payload$i")
      val path = directory.resolve("points").toString
      spark.range(5).selectExpr((coordinates ++ payload): _*).write.parquet(path)

      val result = spark.read
        .parquet(path)
        .selectExpr("id", "ST_LocalOutlierFactor(ST_Point(x, y), 2) AS score")
        .where("score > 10")
      assert(result.collect().map(_.getLong(0)).toSeq == Seq(4L))

      val plan = result.queryExecution.executedPlan
      val scans = plan.collect {
        case scan: FileSourceScanExec => scan.requiredSchema.fieldNames.toSet
        case scan: BatchScanExec => scan.scan.readSchema().fieldNames.toSet
      }
      val inputs = plan.collect { case eval: EvalPhysicalFunctionExec =>
        eval.child.output.map(_.name)
      }
      assert(
        scans == Seq(Set("id", "x", "y")),
        s"Parquet reads $scans, GeoStats receives $inputs")
      assert(inputs.map(_.size) == Seq(2) && inputs.head.contains("id"), inputs)
    } finally {
      FileUtils.deleteDirectory(directory.toFile)
    }
  }

  it("keeps distinct DBSCAN observations at the same computed location") {
    val points = spark
      .range(4)
      .selectExpr("id", "IF(id < 2, 0D, CAST(id AS DOUBLE)) AS x")
      .checkpoint()
    val rows = points
      .selectExpr("ST_DBSCAN(ST_Point(x, 0D), 0.1, 2, false) AS result")
      .select("result.isCore", "result.cluster")
      .collect()
    val (core, noise) = rows.partition(_.getBoolean(0))
    assert(core.length == 2 && core.map(_.getLong(1)).distinct.length == 1)
    assert(core.head.getLong(1) != -1L)
    assert(noise.length == 2 && noise.forall(_.getLong(1) == -1L))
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

  it("test DBSCAN preserves input columns __isCore and __cluster") {
    val input = spark
      .createDataFrame(
        Seq((1, 0.0, "a", "alpha"), (2, 0.5, "b", "beta"), (3, 10.0, "c", "gamma")))
      .toDF("id", "x", "__isCore", "__cluster")
      .selectExpr("id", "ST_Point(x, 0.0) AS geometry", "__isCore", "__cluster")
    val inputRows = input.orderBy("id").collect()
    val result =
      input.withColumn("sql_result", expr("ST_DBSCAN(geometry, 1.0, 2, false, true)"))
    val rows = result.orderBy("id").collect()

    assert(result.columns.toSeq == input.columns.toSeq :+ "sql_result")
    assert(rows.length == 3)
    input.schema.fields.foreach { field =>
      assert(result.schema(field.name) == field)
      assert(
        rows.map(_.getAs[Any](field.name)).toSeq ==
          inputRows.map(_.getAs[Any](field.name)).toSeq)
    }
    val clusters = rows.map(_.getAs[Row]("sql_result"))
    assert(clusters.map(_.getAs[Boolean]("isCore")).toSeq == Seq(true, true, false))
    assert(clusters(0).getAs[Long]("cluster") == clusters(1).getAs[Long]("cluster"))
    assert(clusters(0).getAs[Long]("cluster") != -1L)
    assert(clusters(2).getAs[Long]("cluster") == -1L)
  }

  it("keeps the GLocal focal field name when Spark inlines its input column") {
    val weights =
      "array(named_struct('neighbor', named_struct('other', -1, 'x', id + 5), 'value', 1D))"
    val source = spark.range(5).selectExpr("CAST(id AS INT) AS id", "99 AS x").checkpoint()
    val input = source.selectExpr("id + 5 AS x", s"$weights AS weights")
    def scores(df: DataFrame) =
      df.selectExpr("ST_GLocal(x, weights, true).G").collect().map(_.getDouble(0)).sorted
    assert(scores(input).sameElements(scores(input.checkpoint())))
  }

  it("keeps the distance-band geometry field name when Spark inlines a nested geometry") {
    val source = spark
      .range(5)
      .selectExpr(
        "id",
        "ST_Point(CAST(id + 100 AS DOUBLE), 0D) AS geom",
        "named_struct('geom', ST_Point(CAST(id AS DOUBLE), 0D)) AS payload")
      .checkpoint()
    val input = source.selectExpr("id", "payload.geom AS geom")
    val materialized = input.checkpoint()
    for (function <- Seq(
        "ST_BinaryDistanceBandColumn(geom, 2D, true, true, false, struct(id, geom))",
        "ST_WeightedDistanceBandColumn(geom, 2D, -1D, true, true, 1D, false, struct(id, geom))")) {
      def neighbors(df: DataFrame) =
        df.selectExpr(
          "id",
          s"array_sort(transform($function, w -> struct(w.neighbor.id AS nid, ST_X(w.neighbor.geom) AS x, w.value))) AS neighbors")
          .collect()
          .sortBy(_.getLong(0))
      val expected = neighbors(materialized)
      assert(expected.map(_.getSeq[Any](1).size).sum == 19)
      assert(neighbors(input).sameElements(expected))
    }
  }

  it(
    "keeps coincident observations and saved neighbor fields when pruning distance-band output") {
    val points = spark
      .range(3)
      .selectExpr(
        "id",
        "IF(id < 2, 10, 20) AS label",
        "ST_Point(IF(id < 2, 0D, 1D), 0D) AS geom",
        "named_struct('label', -1, 'geom', ST_Point(-1D, 0D)) AS attributes")
      .checkpoint()
    val result = points.selectExpr(
      "array_sort(transform(ST_BinaryDistanceBandColumn(geom, 1D, true, false, false, attributes), w -> w.neighbor.label)) AS labels")
    val labels = result.orderBy("labels").collect().map(_.getSeq[Int](0)).toSeq
    assert(labels == Seq(Seq(10, 10), Seq(10, 20), Seq(10, 20)))
    val outputs = result.queryExecution.executedPlan.collect {
      case eval: EvalPhysicalFunctionExec =>
        eval.output.size
    }
    assert(outputs == Seq(1))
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
