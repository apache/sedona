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

import java.nio.file.Files
import org.apache.sedona.spark.SedonaContext
import org.apache.sedona.stats.clustering.DBSCAN
import org.apache.sedona.stats.outlierDetection.LocalOutlierFactor
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.sedona_sql.plans.logical.EvalPhysicalFunction
import org.apache.spark.sql.types._
import org.scalatest.{BeforeAndAfterAll, FunSuite}

/** Native spatial payloads through statistics and GraphFrames boundaries. */
class NativeStatsExecutionSuite extends FunSuite with BeforeAndAfterAll {
  private var spark: SparkSession = _
  override def beforeAll(): Unit = {
    spark = SedonaContext
      .builder()
      .master("local[2]")
      .appName("native-stats-boundaries")
      .config("spark.ui.enabled", "false")
      .config("spark.sql.geospatial.enabled", "true")
      .config("spark.sql.shuffle.partitions", "2")
      .config("sedona.join.autoBroadcastJoinThreshold", "-1")
      .getOrCreate()
    SedonaContext.create(spark)
    spark.sparkContext.setCheckpointDir(
      Files.createTempDirectory("native-stats-checkpoint").toString)
  }
  override def afterAll(): Unit = if (spark != null) spark.stop()
  private def points: DataFrame = spark.sql("""
    SELECT id, ST_SetSRID(ST_Point(x, 0D), 4326) AS geometry,
      named_struct('globe', ST_GeogFromEWKT('SRID=4269;POINT (1 2)'),
                   'missing', CAST(NULL AS GEOMETRY(4326))) AS payload
    FROM VALUES (1, 0D), (2, 0.1D), (3, 10D), (4, 10.1D) AS t(id, x)
  """)

  private def physicalInputSchema(result: DataFrame): StructType = {
    val inputs = result.queryExecution.optimizedPlan.collect { case eval: EvalPhysicalFunction =>
      eval.child.schema
    }
    assert(inputs.size == 1)
    inputs.head
  }

  test("DBSCAN restores native payloads after ID-only GraphFrames component computation") {
    val result = DBSCAN.dbscan(points, 0.2, 2, geometry = "geometry")
    val rows = result
      .selectExpr(
        "id",
        "cluster",
        "isCore",
        "ST_SRID(geometry)",
        "ST_SRID(payload.globe)",
        "payload.missing IS NULL")
      .collect()
    assert(rows.length == 4)
    val byId = rows.map(row => row.getInt(0) -> row).toMap
    assert(byId(1).getLong(1) == byId(2).getLong(1))
    assert(byId(3).getLong(1) == byId(4).getLong(1))
    assert(byId(1).getLong(1) != byId(3).getLong(1))
    rows.foreach { row =>
      assert(row.getBoolean(2))
      assert(row.getInt(3) == 4326)
      assert(row.getInt(4) == 4269)
      assert(row.getBoolean(5))
    }
  }

  test("physical weighting results expose real native nested schemas and values") {
    points.checkpoint().createOrReplaceTempView("native_stats_points")
    Seq(
      "ST_BinaryDistanceBandColumn(geometry, 0.2D, true, false, struct(id, geometry, payload))",
      "ST_WeightedDistanceBandColumn(geometry, 0.2D, -1D, true, false, 1D, struct(id, geometry, payload))")
      .foreach { function =>
        val result = spark.sql(s"SELECT id, $function AS weights FROM native_stats_points")
        assert(physicalInputSchema(result).fieldNames.toSeq == Seq("id", "geometry", "payload"))
        val neighbor = result
          .schema("weights")
          .dataType
          .asInstanceOf[ArrayType]
          .elementType
          .asInstanceOf[StructType]("neighbor")
          .dataType
          .asInstanceOf[StructType]
        assert(neighbor("geometry").dataType == GeometryType(4326))
        val rows = result
          .selectExpr(
            "id",
            "transform(weights, w -> w.neighbor.id)",
            "transform(weights, w -> ST_SRID(w.neighbor.geometry))",
            "transform(weights, w -> ST_SRID(w.neighbor.payload.globe))")
          .collect()
        assert(rows.length == 4)
        rows.foreach { row =>
          val expected = Map(1 -> 2, 2 -> 1, 3 -> 4, 4 -> 3)(row.getInt(0))
          assert(row.getSeq[Int](1) == Seq(expected))
          assert(row.getSeq[Int](2) == Seq(4326))
          assert(row.getSeq[Int](3) == Seq(4269))
        }
      }
  }

  test("DBSCAN and the distance band functions take a native geography") {
    // Ids 1 to 4 lie on both sides of the antimeridian and ids 5 to 7 at 80 degrees north, each
    // in a row, 333.585199 m and 386.176411 m apart. On the sphere, with 500 m and minPts 3, they
    // form two clusters with the core points 2, 3 and 6, and id 8 is an outlier, as sklearn's
    // DBSCAN gives on great-circle distances in meters. Automatic broadcasts are off in this
    // suite: both functions broadcast geographies themselves.
    val geographies = spark.sql("""
      SELECT id, ST_GeomToGeography(ST_SetSRID(ST_Point(x, y), 4326)) AS geog,
        named_struct('globe', ST_GeogFromEWKT('SRID=4269;POINT (1 2)')) AS payload
      FROM VALUES (1, 179.995D, 0D), (2, 179.998D, 0D), (3, -179.999D, 0D), (4, -179.996D, 0D),
        (5, 10D, 80D), (6, 10.02D, 80D), (7, 10.04D, 80D), (8, 10D, 10D) AS t(id, x, y)
    """)

    val clustered = DBSCAN
      .dbscan(geographies, 500.0, 3, geometry = "geog")
      .selectExpr("id", "cluster", "isCore", "ST_SRID(payload.globe)")
      .collect()
    assert(clustered.length == 8)
    val cluster = clustered.map(row => row.getInt(0) -> row.getLong(1)).toMap
    assert(Seq(1, 2, 3, 4).map(cluster).distinct.length == 1)
    assert(Seq(5, 6, 7).map(cluster).distinct.length == 1)
    assert(cluster(1) != -1 && cluster(5) != -1 && cluster(1) != cluster(5))
    assert(cluster(8) == -1)
    assert(clustered.filter(_.getBoolean(2)).map(_.getInt(0)).toSet == Set(2, 3, 6))
    assert(clustered.forall(_.getInt(3) == 4269))

    val weighted = geographies.selectExpr(
      "id",
      "ST_BinaryDistanceBandColumn(geog, 500D, true, false, struct(id, geog)) AS weights")
    val neighbor = weighted
      .schema("weights")
      .dataType
      .asInstanceOf[ArrayType]
      .elementType
      .asInstanceOf[StructType]("neighbor")
      .dataType
      .asInstanceOf[StructType]
    assert(neighbor("geog").dataType.isInstanceOf[GeographyType], neighbor)
    val neighbors = weighted
      .selectExpr("id", "array_sort(transform(weights, w -> w.neighbor.id))")
      .collect()
      .map(row => row.getInt(0) -> row.getSeq[Int](1))
      .toMap
    assert(
      neighbors == Map(
        1 -> Seq(2),
        2 -> Seq(1, 3),
        3 -> Seq(2, 4),
        4 -> Seq(3),
        5 -> Seq(6),
        6 -> Seq(5, 7),
        7 -> Seq(6),
        8 -> Seq()))
  }

  test("LOF and its SQL physical function accept native payload hashing") {
    val result = LocalOutlierFactor.localOutlierFactor(points, k = 1, geometry = "geometry")
    assert(
      result.select("id", "lof").collect().forall(row => math.abs(row.getDouble(1) - 1d) < 1e-9))
    val sql = points.selectExpr("id", "ST_LocalOutlierFactor(geometry, 1) AS lof")
    val rows = sql.collect()
    assert(rows.length == 4)
    assert(rows.forall(row => math.abs(row.getDouble(1) - 1d) < 1e-9))
  }

  test("LOF ranks and measures a native geography on the sphere") {
    // Points between 70 and 72 degrees north. Expected from sklearn's LocalOutlierFactor with
    // n_neighbors=4 on great-circle distances in meters; in the plane, in degrees, the point
    // with id 2 gets other neighbors and a factor of about 1.0218.
    val points = spark.sql("""
      SELECT id, ST_SetSRID(ST_Point(x, y), 4326) AS geometry
      FROM VALUES (0, 1.6D, 70.889D), (1, 3.826D, 71.585D), (2, 3.879D, 70.074D),
        (3, 2.907D, 70.466D), (4, 1.1D, 71.986D), (5, 0.302D, 70.611D), (6, 3.952D, 71.929D),
        (7, 0.057D, 71.764D), (8, 0.852D, 71.918D), (9, 0.292D, 71.229D), (10, 0.088D, 71.072D),
        (11, 6.0D, 71.0D) AS t(id, x, y)
    """)
    def lofOfPointTwo(data: DataFrame, column: String): Double =
      LocalOutlierFactor
        .localOutlierFactor(data, k = 4, geometry = column)
        .where("id = 2")
        .select("lof")
        .head()
        .getDouble(0)
    val onTheSphere =
      lofOfPointTwo(points.selectExpr("id", "ST_GeomToGeography(geometry) AS geog"), "geog")
    val expected = 1.302791139998935
    assert(math.abs(onTheSphere - expected) < 1e-9, onTheSphere)
    assert(math.abs(lofOfPointTwo(points, "geometry") - expected) > 0.1)
    val places = spark.sparkContext.getCheckpointDir.get + "/places"
    points.selectExpr("*", "repeat('x', 8192) AS payload").write.parquet(places)
    val sql = spark.read
      .parquet(places)
      .selectExpr(
        "id",
        "ST_LocalOutlierFactor(ST_GeomToGeography(ST_SetSRID(geometry, 4326)), 4) AS lof")
    val input = physicalInputSchema(sql)
    assert(input.length == 2, input.treeString)
    assert(input("id").dataType == IntegerType)
    assert(input.fields.count(_.dataType.isInstanceOf[GeographyType]) == 1)
    val computed = sql
      .collect()
      .map(row => row.getInt(0) -> row.getDouble(1))
      .toMap
    assert(math.abs(computed(2) - expected) < 1e-9, computed(2))
  }

  test("LOF and its SQL physical function take a native geography") {
    // Automatic broadcasts are off in this suite: a geography KNN join runs only as one
    val geographies = points.selectExpr("id", "ST_GeomToGeography(geometry) AS geog", "payload")
    val result = LocalOutlierFactor.localOutlierFactor(geographies, k = 1, geometry = "geog")
    val lofs = result.select("lof").collect().map(_.getDouble(0))
    assert(lofs.length == 4)
    assert(lofs.forall(lof => math.abs(lof - 1d) < 1e-9), lofs.mkString(", "))
    val sql = geographies
      .select("id", "geog")
      .checkpoint()
      .selectExpr("id", "ST_LocalOutlierFactor(geog, 1) AS lof")
    assert(physicalInputSchema(sql).fieldNames.toSeq == Seq("id", "geog"))
    val rows = sql.collect()
    assert(rows.length == 4)
    assert(rows.forall(row => math.abs(row.getDouble(1) - 1d) < 1e-9), rows.mkString(", "))
  }

  test(
    "LOF keeps the native rows that share a location when the query selects only the location") {
    // Spark hands the function only the columns the query uses, so without id the three rows at
    // POINT (0 0) reach it alike
    spark
      .range(6)
      .selectExpr(
        "id",
        "CASE WHEN id < 3 THEN 0D ELSE CAST(id AS DOUBLE) END AS x",
        "CASE WHEN id < 3 THEN 0D ELSE id * 2D END AS y")
      .createOrReplaceTempView("native_observations")
    for (shape <- Seq(
        "ST_SetSRID(ST_Point(x, y), 4326)",
        "ST_GeomToGeography(ST_SetSRID(ST_Point(x, y), 4326))")) {
      val located = s"(SELECT id, $shape AS shape FROM native_observations)"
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
}
