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

import org.apache.spark.sql.catalyst.expressions.Literal
import org.apache.spark.sql.functions.col
import org.apache.spark.sql.sedona_sql.UDT.GeometryUDT
import org.apache.spark.sql.sedona_sql.expressions.st_constructors.ST_GeomFromText
import org.apache.spark.sql.sedona_sql.expressions.st_predicates.ST_KNN
import org.apache.spark.sql.sedona_sql.strategy.join.{BroadcastObjectSideKNNJoinExec, BroadcastQuerySideKNNJoinExec, KNNJoinExec}
import org.apache.spark.sql.types.{IntegerType, StringType, StructField, StructType}
import org.apache.spark.sql.{Column, DataFrame, Row, SparkSession}
import org.apache.spark.sql.functions.expr
import org.scalatest.matchers.must.Matchers.{be, include}
import org.scalatest.matchers.should.Matchers.convertToAnyShouldWrapper
import org.scalatest.prop.TableDrivenPropertyChecks
import org.apache.spark.sql.functions._

import java.nio.file.Files
import java.util.Random

/**
 * Test suite for KNN spatial join SQLs
 *
 * This test suite validates the KNN spatial join SQLs for Sedona-SQL module. The main purpose of
 * this test suite is to validate the KNN spatial join SQLs but not the validation of the join
 * results.
 *
 * The join results are validated in the Sedona core module with the unit tests.
 */
class KnnJoinSuite extends TestBaseScala with TableDrivenPropertyChecks {

  val testDataDelimiter = "\t"
  val knnPointsLocationQueries: String = resourceFolder + "knn/queries.csv"
  val knnPointsLocationObjects: String = resourceFolder + "knn/objects.csv"
  val knnPointsLocationSkewedObjects: String = resourceFolder + "knn/queries-large-skewed.csv"
  val knnPointsLocationMultipleSkewedObjects: String =
    resourceFolder + "knn/queries-large-skewed-multiple.csv"
  val numPartitions = 4
  val numSkewPartitions = 100

  override def beforeAll(): Unit = {
    super.beforeAll()
    prepareTempViewsForTestData()
    prepareTempViewsForDifferentPartitionsTestData()
    prepareTempViewsForSkewedTestData()
  }

  describe("KNN spatial join SQLs should be parsed correctly") {
    it("KNN Join with exact algorithms based on euclidean distance") {
      val df = sparkSession.sql(
        s"SELECT QUERIES.ID, OBJECTS.ID FROM QUERIES JOIN OBJECTS ON ST_KNN(QUERIES.GEOM, OBJECTS.GEOM, 3)")

      validateQueryPlan(
        df,
        numNeighbors = 3,
        useApproximate = false,
        expressionSize = 4,
        mustInclude = "")
    }

    it("KNN Join does not take use_spheroid") {
      // ST_KNN ranks geometries by their distance in the plane. The argument of 1.x that ranked
      // them by a distance on the sphere is removed: the fourth argument is include_tie_breakers,
      // and there is no fifth.
      val exception = intercept[Throwable] {
        sparkSession
          .sql("SELECT QUERIES.ID, OBJECTS.ID FROM QUERIES JOIN OBJECTS " +
            "ON ST_KNN(QUERIES.GEOM, OBJECTS.GEOM, 3, false, true)")
          .queryExecution
          .sparkPlan
      }
      val message = Iterator
        .iterate[Throwable](exception)(_.getCause)
        .takeWhile(_ != null)
        .map(_.getMessage)
        .mkString(" | ")
        .toLowerCase(java.util.Locale.ROOT)
      assert(message.contains("st_knn"), message)
      assert(message.contains("no overloaded function accepts 5 arguments"), message)
    }

    it("KNN Join based on single point on left side should not be supported") {
      val exception = intercept[UnsupportedOperationException] {
        val df = sparkSession.sql(
          s"SELECT QUERIES.ID, OBJECTS.ID FROM QUERIES JOIN OBJECTS ON ST_KNN(ST_MakePoint(100, 100, 1), OBJECTS.GEOM, 3)")
        validateQueryPlan(
          df,
          numNeighbors = 3,
          useApproximate = true,
          expressionSize = 4,
          mustInclude = "")
      }
      exception.getMessage should include("ST_KNN filter is not yet supported in the join query")
    }

    it("KNN Join based on single point on right side should not be supported") {
      val exception = intercept[UnsupportedOperationException] {
        val df = sparkSession.sql(
          s"SELECT QUERIES.ID, OBJECTS.ID FROM QUERIES JOIN OBJECTS ON ST_KNN(OBJECTS.GEOM, ST_MakePoint(100, 100, 1), 3)")
        validateQueryPlan(
          df,
          numNeighbors = 3,
          useApproximate = true,
          expressionSize = 4,
          mustInclude = "")
      }
      exception.getMessage should include("ST_KNN filter is not yet supported in the join query")
    }

    it("KNN Join based with complex join conditions using integer columns") {
      val df = sparkSession.sql(
        s"SELECT QUERIES.ID, OBJECTS.ID FROM QUERIES JOIN OBJECTS ON ST_KNN(QUERIES.GEOM, OBJECTS.GEOM, 3) AND QUERIES.ID <= 88")
      validateQueryPlan(
        df,
        numNeighbors = 3,
        useApproximate = true,
        expressionSize = 4,
        mustInclude = "as int) <= 88))")
    }

    it("KNN Join based with complex join conditions using text columns") {
      val df = sparkSession.sql(
        s"SELECT QUERIES.ID, OBJECTS.ID FROM QUERIES JOIN OBJECTS ON ST_KNN(QUERIES.GEOM, OBJECTS.GEOM, 3) AND QUERIES.SHAPE = 'point'")
      validateQueryPlan(
        df,
        numNeighbors = 3,
        useApproximate = true,
        expressionSize = 4,
        mustInclude = "= point))")
    }

    it("KNN Join based with complex join conditions using text columns and using where clause") {
      val df = sparkSession.sql(
        s"SELECT QUERIES.ID, OBJECTS.ID FROM QUERIES JOIN OBJECTS ON ST_KNN(QUERIES.GEOM, OBJECTS.GEOM, 3) WHERE QUERIES.SHAPE = 'point'")
      validateQueryPlan(
        df,
        numNeighbors = 3,
        useApproximate = true,
        expressionSize = 4,
        mustInclude = "= point))")
    }

    it("KNN Join should work with dataframe containing 0 partitions") {
      val df = sparkSession.sql(
        s"SELECT QUERIES.ID, EMPTYTABLE.ID FROM QUERIES JOIN EMPTYTABLE ON ST_KNN(QUERIES.GEOM, EMPTYTABLE.GEOM, 3)")
      validateQueryPlan(
        df,
        numNeighbors = 3,
        useApproximate = true,
        expressionSize = 4,
        mustInclude = "")
    }
  }

  describe("KNN spatial join SQLs should be executed correctly") {
    it("KNN Join with exact algorithms based on EUCLIDEAN distance") {
      val df = sparkSession.sql(
        s"SELECT QUERIES.ID, OBJECTS.ID FROM QUERIES JOIN OBJECTS ON ST_KNN(QUERIES.GEOM, OBJECTS.GEOM, 4)")
      val resultAll = df.collect().sortBy(row => (row.getInt(0), row.getInt(1)))
      resultAll.length should be(3 * 4) // 3 queries and 4 neighbors each
      resultAll.mkString should be(
        "[1,3][1,6][1,13][1,16][2,1][2,5][2,11][2,15][3,3][3,9][3,13][3,19]")
    }

    it("KNN Join should support broadcast join hints - left") {
      val df = sparkSession.sql(
        s"SELECT /*+ BROADCAST(QUERIES) */ QUERIES.ID, OBJECTS.ID FROM QUERIES JOIN OBJECTS ON ST_KNN(QUERIES.GEOM, OBJECTS.GEOM, 4)")
      val resultAll = df.collect().sortBy(row => (row.getInt(0), row.getInt(1)))
      resultAll.length should be(3 * 4) // 3 queries and 4 neighbors each
      resultAll.mkString should be(
        "[1,3][1,6][1,13][1,16][2,1][2,5][2,11][2,15][3,3][3,9][3,13][3,19]")
    }

    it("KNN Join should support broadcast join hints - right") {
      val df = sparkSession.sql(
        s"SELECT /*+ BROADCAST(OBJECTS) */ QUERIES.ID, OBJECTS.ID FROM QUERIES JOIN OBJECTS ON ST_KNN(QUERIES.GEOM, OBJECTS.GEOM, 4)")
      val resultAll = df.collect().sortBy(row => (row.getInt(0), row.getInt(1)))
      resultAll.length should be(3 * 4) // 3 queries and 4 neighbors each
      resultAll.mkString should be(
        "[1,3][1,6][1,13][1,16][2,1][2,5][2,11][2,15][3,3][3,9][3,13][3,19]")
    }

    it("KNN Join should support broadcast join hints with different partitions - left") {
      val df = sparkSession.sql(
        s"SELECT /*+ BROADCAST(QUERIES_PAR2) */ QUERIES_PAR2.ID, OBJECTS_PAR4.ID FROM QUERIES_PAR2 JOIN OBJECTS_PAR4 ON ST_KNN(QUERIES_PAR2.GEOM, OBJECTS_PAR4.GEOM, 4)")
      val resultAll = df.collect().sortBy(row => (row.getInt(0), row.getInt(1)))
      resultAll.length should be(3 * 4) // 3 queries and 4 neighbors each
      resultAll.mkString should be(
        "[1,3][1,6][1,13][1,16][2,1][2,5][2,11][2,15][3,3][3,9][3,13][3,19]")
    }

    it("KNN Join should support broadcast join hints with different partitions - right") {
      val df = sparkSession.sql(
        s"SELECT /*+ BROADCAST(OBJECTS_PAR4) */ QUERIES_PAR2.ID, OBJECTS_PAR4.ID FROM QUERIES_PAR2 JOIN OBJECTS_PAR4 ON ST_KNN(QUERIES_PAR2.GEOM, OBJECTS_PAR4.GEOM, 4)")
      val resultAll = df.collect().sortBy(row => (row.getInt(0), row.getInt(1)))
      resultAll.length should be(3 * 4) // 3 queries and 4 neighbors each
      resultAll.mkString should be(
        "[1,3][1,6][1,13][1,16][2,1][2,5][2,11][2,15][3,3][3,9][3,13][3,19]")
    }

    it("KNN Join should verify the correct parameter k is passed to the join function") {
      val df = sparkSession
        .range(0, 1)
        .toDF("id")
        .withColumn("geom", expr("ST_Point(id, id)"))
        .repartition(1)
      df.createOrReplaceTempView("df1")
      val exception = intercept[IllegalArgumentException] {
        sparkSession
          .sql(s"SELECT A.ID, B.ID FROM df1 A JOIN df1 B ON ST_KNN(A.GEOM, B.GEOM, 0)")
          .collect()
      }
      exception.getMessage should include(
        "The number of neighbors (k) must be equal or greater than 1.")
    }

    it("KNN Join with exact algorithms with additional join conditions on id") {
      val df = sparkSession.sql(
        s"SELECT QUERIES.ID, OBJECTS.ID FROM QUERIES JOIN OBJECTS ON ST_KNN(QUERIES.GEOM, OBJECTS.GEOM, 4) AND QUERIES.ID > 1")
      val resultAll = df.collect().sortBy(row => (row.getInt(0), row.getInt(1)))
      resultAll.length should be(8) // 2 queries (filtered out 1) and 4 neighbors each
      resultAll.mkString should be("[2,1][2,5][2,11][2,15][3,3][3,9][3,13][3,19]")
    }

    it("Should throw KNN predicate is not supported exception") {
      intercept[Exception] {
        sparkSession.sql("SELECT ST_KNN(ST_Point(0.0, 0.0), ST_Point(0.0, 0.0), 1)").show()
      }
    }
  }

  describe("KNN spatial join SQLs should be executed correctly with complex join conditions") {
    it(
      "KNN Join with approximate algorithms based on EUCLIDEAN distance with no additional join conditions") {
      val df = sparkSession.sql(
        s"SELECT QUERIES.ID, OBJECTS.ID FROM QUERIES JOIN OBJECTS ON ST_KNN(QUERIES.GEOM, OBJECTS.GEOM, 4)")
      val resultAll = df.collect().sortBy(row => (row.getInt(0), row.getInt(1)))
      resultAll.length should be(3 * 4) // 3 queries and 4 neighbors each
      resultAll.mkString should be(
        "[1,3][1,6][1,13][1,16][2,1][2,5][2,11][2,15][3,3][3,9][3,13][3,19]")
    }

    it(
      "KNN Join with exact algorithms based on EUCLIDEAN distance with additional inequality (<) join conditions") {
      val df = sparkSession.sql(
        s"SELECT QUERIES.ID, OBJECTS.ID FROM QUERIES JOIN OBJECTS ON ST_KNN(QUERIES.GEOM, OBJECTS.GEOM, 4) AND QUERIES.ID < OBJECTS.ID")
      val resultAll = df.collect().sortBy(row => (row.getInt(0), row.getInt(1)))
      resultAll.length should be(10)
      resultAll.mkString should be("[1,3][1,6][1,13][1,16][2,5][2,11][2,15][3,9][3,13][3,19]")
    }

    it(
      "KNN Join with exact algorithms based on EUCLIDEAN distance with additional inequality (!=)  join conditions") {
      val df = sparkSession.sql(
        s"SELECT QUERIES.ID, OBJECTS.ID FROM QUERIES JOIN OBJECTS ON ST_KNN(QUERIES.GEOM, OBJECTS.GEOM, 4) AND QUERIES.ID != OBJECTS.ID")
      val resultAll = df.collect().sortBy(row => (row.getInt(0), row.getInt(1)))
      resultAll.length should be(11)
      resultAll.mkString should be(
        "[1,3][1,6][1,13][1,16][2,1][2,5][2,11][2,15][3,9][3,13][3,19]")
    }

    it(
      "KNN Join with exact algorithms based on EUCLIDEAN distance with additional equality (=) join conditions") {
      withOptimizationMode("all") {
        val df = sparkSession.sql(
          s"SELECT QUERIES.ID, OBJECTS.ID FROM QUERIES JOIN OBJECTS ON ST_KNN(QUERIES.GEOM, OBJECTS.GEOM, 4) AND QUERIES.ID = OBJECTS.ID")
        val resultAll = df.collect().sortBy(row => (row.getInt(0), row.getInt(1)))
        resultAll.length should be(1)
        resultAll.mkString should be("[3,3]")
      }
    }

    it("KNN Join should respect export partitioner info - single cluster of points") {
      var tempDir =
        Files
          .createTempDirectory("spatial_partitioner_export")
          .toString // Create temporary directory
      withSpatialPartitionerExport(tempDir) {
        val df = sparkSession.sql(
          s"SELECT QUERIES_SKEWED.ID, OBJECTS_SKEWED.ID FROM QUERIES_SKEWED JOIN OBJECTS_SKEWED ON ST_KNN(QUERIES_SKEWED.GEOM, OBJECTS_SKEWED.GEOM, 4)")
        val resultAll = df.collect().sortBy(row => (row.getInt(0), row.getInt(1)))
        assert(resultAll.length > 0)
      }
    }

    it("KNN Join should respect export partitioner info - multiple clusters of points") {
      var tempDir =
        Files
          .createTempDirectory("spatial_partitioner_export")
          .toString // Create temporary directory
      withSpatialPartitionerExport(tempDir) {
        val df = sparkSession.sql(
          s"SELECT QUERIES_SKEWED_MULTIPLE.ID, OBJECTS_SKEWED_MULTIPLE.ID FROM QUERIES_SKEWED_MULTIPLE JOIN OBJECTS_SKEWED_MULTIPLE ON ST_KNN(QUERIES_SKEWED_MULTIPLE.GEOM, OBJECTS_SKEWED_MULTIPLE.GEOM, 4)")
        val resultAll = df.collect().sortBy(row => (row.getInt(0), row.getInt(1)))
        assert(resultAll.length > 0)
      }
    }

    it("AKNN Join should correctly match the join side and swap them if necessary") {
      val df1 =
        sparkSession.range(0, 100).toDF("id1").withColumn("geometry", expr("ST_Point(id1, id1)"))
      val df2 =
        sparkSession
          .range(0, 100)
          .toDF("id2")
          .withColumn("geometry", expr("ST_Point(id2 + 0.1, id2 + 0.1)"))
          .withColumn("id2", expr("concat('str', id2)"))
      df1.createOrReplaceTempView("df1")
      df2.createOrReplaceTempView("df2")

      var dfResult = sparkSession.sql(
        "SELECT df1.id1, df2.id2 FROM df1 JOIN df2 ON ST_KNN(df1.geometry, df2.geometry, 1)")
      println("ST_KNN(df1.geometry, df2.geometry, 1)")
      var resultAll = dfResult.orderBy("id1").take(1)
      resultAll.mkString should be("[0,str0]")

      dfResult = sparkSession.sql(
        "SELECT df1.id1, df2.id2 FROM df1 JOIN df2 ON ST_KNN(df2.geometry, df1.geometry, 1)")
      resultAll = dfResult.orderBy("id1").take(1)
      resultAll.mkString should be("[0,str0]")
    }

    it("KNN Join with exact algorithms based on EUCLIDEAN distance using random data") {
      val queryNumRows = 200
      val objectNumRows = 10000
      val seed = 12345L
      val coordRange = (-50.0, 50.0)
      val (df1, df2) = generateRandomPointsDataFrames(
        sparkSession,
        queryNumRows,
        objectNumRows,
        seed,
        coordRange)

      df1.repartition(numPartitions).createOrReplaceTempView("QUERIES")
      df2.repartition(numPartitions).createOrReplaceTempView("OBJECTS")

      val df = sparkSession.sql(
        s"SELECT QUERIES.ID, OBJECTS.ID FROM QUERIES JOIN OBJECTS ON ST_KNN(QUERIES.GEOM, OBJECTS.GEOM, 4)")
      val resultAll = df.collect().sortBy(row => (row.getInt(0), row.getInt(1)))
      resultAll.length should be(queryNumRows * 4)
    }

    it("KNN Join with exact algorithms based on EUCLIDEAN distance using manually generated data") {
      val points1 = Seq(
        (0, "POINT(2.0 2.0)", "0"),
        (1, "POINT(2.0 3.0)", "1"),
        (2, "POINT(3.0 3.0)", "2"),
        (3, "POINT(3.0 2.0)", "3"),
        (4, "POINT(3.0 1.0)", "4"),
        (5, "POINT(2.0 1.0)", "5"),
        (6, "POINT(1.0 1.0)", "6"),
        (7, "POINT(1.0 2.0)", "7"),
        (8, "POINT(1.0 3.0)", "8"),
        (9, "POINT(0.0 2.0)", "9"),
        (10, "POINT(4.0 2.0)", "10"))

      val points2 = Seq(
        (0, "POINT(2.0 2.0)", "0"),
        (1, "POINT(2.0 3.0)", "1"),
        (2, "POINT(3.0 3.0)", "2"),
        (3, "POINT(3.0 2.0)", "3"),
        (4, "POINT(3.0 1.0)", "4"),
        (5, "POINT(2.0 1.0)", "5"),
        (6, "POINT(1.0 1.0)", "6"),
        (7, "POINT(1.0 2.0)", "7"),
        (8, "POINT(1.0 3.0)", "8"),
        (9, "POINT(0.0 2.0)", "9"),
        (10, "POINT(4.0 2.0)", "10"))

      val (df1, df2) = createPointsDataFrames(sparkSession, points1, points2)

      df1.createOrReplaceTempView("QUERIES")
      df2.createOrReplaceTempView("OBJECTS")

      val df = sparkSession.sql(
        s"SELECT QUERIES.ID as qid, OBJECTS.ID as oid FROM QUERIES JOIN OBJECTS ON ST_KNN(QUERIES.GEOM, OBJECTS.GEOM, 5)")

      val df_group =
        df.groupBy("qid").agg(collect_list("oid").as("collected_points")).orderBy("qid")

      val resultAll = df.collect().sortBy(row => (row.getInt(0), row.getInt(1)))
      resultAll.length should be(points1.size * 5)
    }

    it("KNN Join with exact algorithms with ties exported") {
      val points1 = Seq((0, "POINT(1.0 1.0)", "0"))

      val points2 = Seq(
        (0, "POINT(2.0 2.0)", "0"),
        (1, "POINT(2.0 3.0)", "1"),
        (2, "POINT(3.0 3.0)", "2"),
        (3, "POINT(3.0 2.0)", "3"),
        (4, "POINT(3.0 1.0)", "4"),
        (5, "POINT(2.0 1.0)", "5"),
        (6, "POINT(1.0 1.0)", "6"),
        (7, "POINT(1.0 2.0)", "7"),
        (8, "POINT(1.0 3.0)", "8"),
        (9, "POINT(0.0 2.0)", "9"),
        (10, "POINT(4.0 2.0)", "10"))

      val (df1, df2) = createPointsDataFrames(sparkSession, points1, points2)

      df1.createOrReplaceTempView("QUERIES")
      df2.createOrReplaceTempView("OBJECTS")

      withExportTies(export = true) {
        val df = sparkSession.sql(
          s"SELECT QUERIES.ID as qid, OBJECTS.ID as oid FROM QUERIES JOIN OBJECTS ON ST_KNN(QUERIES.GEOM, OBJECTS.GEOM, 2)")

        val df_group =
          df.groupBy("qid").agg(collect_list("oid").as("collected_points")).orderBy("qid")

        val resultAll = df.collect().sortBy(row => (row.getInt(0), row.getInt(1)))
        print(resultAll.mkString)
        resultAll.length should be(3)
        resultAll.mkString should be("[0,5][0,6][0,7]")
      }

      withExportTies(export = false) {
        val df = sparkSession.sql(
          s"SELECT QUERIES.ID as qid, OBJECTS.ID as oid FROM QUERIES JOIN OBJECTS ON ST_KNN(QUERIES.GEOM, OBJECTS.GEOM, 2)")

        val df_group =
          df.groupBy("qid").agg(collect_list("oid").as("collected_points")).orderBy("qid")

        val resultAll = df.collect().sortBy(row => (row.getInt(0), row.getInt(1)))
        print(resultAll.mkString)
        resultAll.length should be(2)
        resultAll.mkString should be("[0,6][0,7]")
      }
    }

    it("KNN Join returns a neighbor once when objects lie across partition cells") {
      // Squares around the points of a grid. The join splits the objects into cells, and the
      // squares in the middle of the grid lie across them.
      val side = 21
      val x = s"CAST(id % $side AS DOUBLE)"
      val y = s"CAST(FLOOR(id / $side) AS DOUBLE)"
      assertKnnJoinMatchesRanking(
        s"SELECT CAST(id AS INT) AS id, ST_Point($x, $y) AS g FROM range(${side * side})",
        s"SELECT CAST(id AS INT) AS id, ST_PolygonFromEnvelope($x - 0.25D, $y - 0.25D, " +
          s"$x + 0.25D, $y + 0.25D) AS g FROM range(${side * side})")
    }

    it("KNN Join returns a neighbor once when points lie on the edges of partition cells") {
      // The points of a grid from 0 to 19, and one more point that takes the bounds to 19.99.
      // The join adds 0.01 to the largest x and y before it splits the bounds into cells, so
      // the cells meet at x = 10 and y = 10, where points of the grid lie.
      val side = 20
      val points =
        s"SELECT CAST(id AS INT) AS id, ST_Point(CAST(id % $side AS DOUBLE), " +
          s"CAST(FLOOR(id / $side) AS DOUBLE)) AS g FROM range(${side * side})"
      assertKnnJoinMatchesRanking(
        points,
        s"$points UNION ALL SELECT 9999 AS id, ST_Point(19.99D, 19.99D) AS g")
    }

    it("KNN Join with exact algorithms should not fail with null geometries") {
      val queries = sparkSession
        .createDataFrame(sc.parallelize(Seq(Tuple1("POINT (0.0 0.0)"), Tuple1(null: String))))
        .toDF("wkt")
      val objects = sparkSession
        .createDataFrame(sc.parallelize(Seq(Tuple1("POINT (0.0 0.0)"))))
        .toDF("wkt")
      val df1 = queries.selectExpr("ST_GeomFromWKT(wkt) AS geom1")
      val df2 = objects.selectExpr("ST_GeomFromWKT(wkt) AS geom2")
      df1.join(df2, expr("ST_KNN(geom1, geom2, 1)")).count() should be(1)
    }

    it("KNN Join with exact algorithms should not fail with empty geometries") {
      val queries = sparkSession
        .createDataFrame(sc.parallelize(Seq(Tuple1("POINT EMPTY"))))
        .toDF("wkt")
      val objects = sparkSession
        .createDataFrame(sc.parallelize(Seq(Tuple1("POINT (0.0 0.0)"))))
        .toDF("wkt")
      val df1 = queries.selectExpr("ST_GeomFromWKT(wkt) AS geom1")
      val df2 = objects.selectExpr("ST_GeomFromWKT(wkt) AS geom2")
      df1.join(df2, expr("ST_KNN(geom1, geom2, 1)")).count() should be(0)
    }

    it("KNN Join using spider data source") {
      val dfRandomSquares = sparkSession.read
        .format("spider")
        .option("n", "10000")
        .option("distribution", "parcel")
        .option("dither", "0.5")
        .option("splitRange", "0.5")
        .load()

      dfRandomSquares.createOrReplaceTempView("df_random_squares")

      val dfRandomPoints = sparkSession.read
        .format("spider")
        .option("n", "1000")
        .option("distribution", "uniform")
        .load()

      dfRandomPoints.createOrReplaceTempView("df_random_points")

      // Execute a KNN join query: attribute points to the nearest square
      val knnJoined = sparkSession.sql("""SELECT sq.id, pt.id
          |FROM df_random_squares sq
          |JOIN df_random_points pt
          |ON ST_KNN(sq.geometry, pt.geometry, 1)""".stripMargin)

      assert(knnJoined.count() > 0)
    }

    val residualJoinStrategies: Seq[(String, String, Class[_])] = Seq(
      ("regular", "", classOf[KNNJoinExec]),
      ("broadcast query", "/*+ BROADCAST(q) */", classOf[BroadcastQuerySideKNNJoinExec]),
      ("broadcast object", "/*+ BROADCAST(o) */", classOf[BroadcastObjectSideKNNJoinExec]))
    val knnPredicate = "ST_KNN(q.g, o.g, 1)"
    val scorePredicate = "q.score > o.score"
    val ceilingPredicate = "q.ceiling > o.floor"
    val residualConditions = Seq(
      (
        "single residual with default distance metric",
        s"ST_KNN(q.g, o.g, 1) AND $scorePredicate",
        Seq((1, 101), (4, 104))),
      ("KNN first", s"($knnPredicate AND $scorePredicate) AND $ceilingPredicate", Seq((1, 101))),
      ("KNN middle", s"$scorePredicate AND ($knnPredicate AND $ceilingPredicate)", Seq((1, 101))),
      ("KNN last", s"($scorePredicate AND $ceilingPredicate) AND $knnPredicate", Seq((1, 101))),
      (
        "spatial residual with KNN first",
        s"$knnPredicate AND ST_DWithin(q.g, o.g, CAST(q.id AS DOUBLE))",
        Seq((2, 102), (3, 103), (4, 104))))

    for {
      (strategy, hint, expectedPlan) <- residualJoinStrategies
      queriesFirst <- Seq(true, false)
      (conditionName, condition, expected) <- residualConditions
    } {
      it(s"KNN residuals: $strategy, queriesFirst=$queriesFirst, $conditionName") {
        withKnnResidualInputs {
          val relations = if (queriesFirst) {
            "knn_pred_queries q JOIN knn_pred_objects o"
          } else {
            "knn_pred_objects o JOIN knn_pred_queries q"
          }
          val joined = sparkSession.sql(s"SELECT $hint q.id, o.id FROM $relations ON $condition")
          val plan = joined.queryExecution.executedPlan
          assert(plan.find(_.getClass == expectedPlan).isDefined, plan.toString)
          val pairs = joined.collect().map(row => (row.getInt(0), row.getInt(1))).sorted.toSeq
          pairs should be(expected)
        }
      }
    }

    for ((strategy, hint, expectedPlan) <- residualJoinStrategies) {
      it(s"KNN Join should skip empty geometries: $strategy") {
        sparkSession
          .sql("""SELECT id, ST_GeomFromWKT(wkt) AS geom FROM VALUES
                 |(1, 'POINT (0 0)'), (2, 'POLYGON EMPTY'), (3, 'POINT (10 10)'), (4, 'POINT EMPTY')
                 |AS t(id, wkt)""".stripMargin)
          .createOrReplaceTempView("knn_empty_queries")
        sparkSession
          .sql("""SELECT id, ST_GeomFromWKT(wkt) AS geom FROM VALUES
                 |(10, 'POINT (0.1 0.1)'), (11, 'POLYGON EMPTY'), (12, 'POINT (9 9)'),
                 |(13, 'POINT EMPTY'), (14, 'POINT (5 5)')
                 |AS t(id, wkt)""".stripMargin)
          .createOrReplaceTempView("knn_empty_objects")
        val joined = sparkSession.sql(
          s"SELECT $hint q.id, o.id FROM knn_empty_queries q " +
            s"JOIN knn_empty_objects o ON ST_KNN(q.geom, o.geom, 2)")
        val plan = joined.queryExecution.sparkPlan
        assert(plan.find(_.getClass == expectedPlan).isDefined, plan.toString)
        // Empty query geometries get no neighbors and empty objects are never neighbors
        val pairs = joined.collect().map(row => (row.getInt(0), row.getInt(1))).sorted.toSeq
        pairs should be(Seq((1, 10), (1, 14), (3, 12), (3, 14)))
      }
    }

    // Each query has one nearest object and two more objects tied for second place, so k = 2
    // returns two objects per query without tie breakers and three with them.
    val nearestPairs = Seq((0, 6), (1, 20))
    val tiedPairs = Seq((0, 5), (0, 6), (0, 7), (1, 20), (1, 21), (1, 22))
    for {
      (strategy, hint, expectedPlan) <- residualJoinStrategies
      sessionValue <- Seq(false, true)
      argument <- Seq(None, Some(false), Some(true))
    } {
      val argumentName = argument.map(_.toString).getOrElse("omitted")
      it(
        s"KNN Join include_tie_breakers: $strategy, session=$sessionValue, " +
          s"argument=$argumentName") {
        withKnnTieInputs(sessionValue) {
          val tieArgument = argument.map(value => s", $value").getOrElse("")
          val joined = sparkSession.sql(
            s"SELECT $hint q.id, o.id FROM knn_tie_queries q JOIN knn_tie_objects o " +
              s"ON ST_KNN(q.g, o.g, 2$tieArgument)")
          val plan = joined.queryExecution.executedPlan
          assert(plan.find(_.getClass == expectedPlan).isDefined, plan.toString)
          val pairs = joined.collect().map(row => (row.getInt(0), row.getInt(1))).sorted.toSeq
          // The argument decides where it is given, the session's setting where it is not
          if (argument.getOrElse(sessionValue)) {
            pairs should be(tiedPairs)
          } else {
            // Each query gets its nearest object and one of the two tied for second place
            assert(pairs.size == 4, pairs)
            for ((query, nearest) <- nearestPairs) {
              val objects = pairs.filter(_._1 == query).map(_._2)
              val runnersUp = objects.filter(_ != nearest)
              assert(objects.size == 2 && runnersUp.size == 1, pairs)
              assert(tiedPairs.contains((query, runnersUp.head)), pairs)
            }
          }
        }
      }
    }

    for ((strategy, hint, expectedPlan) <- residualJoinStrategies) {
      it(s"KNN Join include_tie_breakers returns each row of a repeated point: $strategy") {
        // Objects 10 and 11 are two rows at one point, and so are 30 and 31. Object 32 is as
        // far from the query as 30 and 31, on its other side.
        withKnnPointInputs(
          queries = "(0, 0.0D, 80.0D)",
          objects = "(10, 1.0D, 80.0D), (11, 1.0D, 80.0D), (30, 3.0D, 80.0D), " +
            "(31, 3.0D, 80.0D), (32, -3.0D, 80.0D), (40, 9.0D, 80.0D)") {
          def neighbors(arguments: String): Seq[Int] =
            knnPointPairs(hint, expectedPlan, arguments).map(_._2)
          neighbors("1, true") should be(Seq(10, 11))
          neighbors("2, true") should be(Seq(10, 11))
          neighbors("3, true") should be(Seq(10, 11, 30, 31, 32))
          // More neighbors than there are objects
          neighbors("9, true") should be(Seq(10, 11, 30, 31, 32, 40))
          val withoutTies = neighbors("1, false")
          assert(withoutTies.size == 1 && Seq(10, 11).contains(withoutTies.head), withoutTies)
        }
      }

      it(s"KNN Join include_tie_breakers finds neighbors past a rounded box: $strategy") {
        // The box within the distance of the k-th neighbor, rounded, does not reach it: the x of
        // query 0 less 2.0 is 0.7000000000000002, not 0.7, and 1 - 2.3 is -1.2999999999999998.
        withKnnPointInputs(
          queries = "(0, 2.7D, 1.1D)",
          objects = "(1, 0.7D, 1.1D), (2, 3.3D, 2.9D)") {
          knnPointPairs(hint, expectedPlan, "2, true") should be(Seq((0, 1), (0, 2)))
        }
        withKnnPointInputs(
          queries = "(0, 1.0D, 1.0D)",
          objects = "(1, -1.3D, 1.0D), (2, 1.0D, -1.3D), (3, 4.0D, 4.0D)") {
          knnPointPairs(hint, expectedPlan, "1, true") should be(Seq((0, 1), (0, 2)))
        }
      }

      it(s"KNN Join include_tie_breakers returns every tie of a grid: $strategy") {
        // A grid of one degree cells, joined with itself. The nearest object is the query's own
        // point, and the next ones are its neighbors in the four directions, all one degree away.
        val side = 5
        val cells = for (row <- 0 until side; column <- 0 until side) yield (row, column)
        def id(cell: (Int, Int)): Int = cell._1 * side + cell._2
        val grid = cells
          .map(cell => s"(${id(cell)}, ${cell._2}.0D, ${40 + cell._1}.0D)")
          .mkString(", ")
        val expected =
          (for (query <- cells; neighbor <- cells
            if math.abs(query._1 - neighbor._1) + math.abs(query._2 - neighbor._2) <= 1)
            yield (id(query), id(neighbor))).sorted
        withKnnPointInputs(queries = grid, objects = grid) {
          knnPointPairs(hint, expectedPlan, "2, true") should be(expected)
        }
      }
    }

    for (argument <- Seq("q.id > 0", "CAST(NULL AS BOOLEAN)")) {
      it(s"KNN Join rejects include_tie_breakers that is not a constant true or false: $argument") {
        withKnnTieInputs(sessionIncludesTies = false) {
          val exception = intercept[IllegalArgumentException] {
            sparkSession
              .sql("SELECT q.id, o.id FROM knn_tie_queries q JOIN knn_tie_objects o " +
                s"ON ST_KNN(q.g, o.g, 2, $argument)")
              .queryExecution
              .executedPlan
          }
          exception.getMessage should include("include_tie_breakers")
        }
      }
    }

    it("KNN Join include_tie_breakers in the DataFrame API") {
      withKnnTieInputs(sessionIncludesTies = false) {
        val queries = sparkSession.table("knn_tie_queries").as("q")
        val objects = sparkSession.table("knn_tie_objects").as("o")
        val conditions =
          Seq(ST_KNN(col("q.g"), col("o.g"), lit(2), lit(true)), ST_KNN("q.g", "o.g", 2, true))
        for (condition <- conditions) {
          val joined = queries.join(objects, condition).select("q.id", "o.id")
          val pairs = joined.collect().map(row => (row.getInt(0), row.getInt(1))).sorted.toSeq
          pairs should be(tiedPairs)
        }
        // The number of neighbors of the form with column names is an integer, not a fraction
        assertTypeError("""ST_KNN("q.g", "o.g", 1.5, true)""")
      }
    }

    val additionalKnnPredicates = Seq(
      ("different k", s"ST_KNN(q.g, o.g, 2) AND $knnPredicate"),
      ("reciprocal", s"$knnPredicate AND ST_KNN(o.g, q.g, 1)"),
      ("nested in OR", s"$knnPredicate AND (ST_KNN(q.g, o.g, 2) OR $scorePredicate)"))
    for {
      (strategy, hint, _) <- residualJoinStrategies
      (conditionName, condition) <- additionalKnnPredicates
    } {
      it(s"KNN residuals reject multiple predicates during planning: $strategy, $conditionName") {
        withKnnResidualInputs {
          val exception = intercept[UnsupportedOperationException] {
            sparkSession
              .sql(s"SELECT $hint q.id, o.id FROM knn_pred_queries q JOIN knn_pred_objects o " +
                s"ON $condition")
              .queryExecution
              .executedPlan
          }
          exception.getMessage should be(
            "Only one ST_KNN predicate is supported per join condition")
        }
      }
    }

    val spatialPredicatesBeforeKnn =
      Seq("ST_Intersects(ST_Buffer(q.g, 2), o.g)", "ST_DWithin(q.g, o.g, 2)")
    for {
      (strategy, hint, _) <- residualJoinStrategies
      spatialPredicate <- spatialPredicatesBeforeKnn
    } {
      it(s"KNN residuals reject KNN after $spatialPredicate during planning: $strategy") {
        withKnnResidualInputs {
          val exception = intercept[UnsupportedOperationException] {
            sparkSession
              .sql(s"SELECT $hint q.id, o.id FROM knn_pred_queries q JOIN knn_pred_objects o " +
                s"ON $spatialPredicate AND $knnPredicate")
              .queryExecution
              .executedPlan
          }
          exception.getMessage should include(
            "Place ST_KNN before other spatial predicates in the join condition")
        }
      }
    }
  }

  private def withKnnResidualInputs(body: => Unit): Unit = {
    withConf(
      Map(
        "spark.sql.adaptive.enabled" -> "false",
        "spark.sql.autoBroadcastJoinThreshold" -> "-1",
        "spark.sedona.join.autoBroadcastJoinThreshold" -> "-1",
        "spark.sedona.join.knn.includeTieBreakers" -> "false")) {
      try {
        sparkSession
          .sql("""
            |SELECT id, ST_Point(x, x) AS g, score, ceiling
            |FROM VALUES
            |  (1, 0.0D, 30, 100),
            |  (2, 10.0D, 10, 100),
            |  (3, 20.0D, CAST(NULL AS INT), 100),
            |  (4, 30.0D, 30, 0)
            |AS q(id, x, score, ceiling)
            |""".stripMargin)
          .coalesce(1)
          .createOrReplaceTempView("knn_pred_queries")
        // Different column layouts expose incorrectly bound residual attributes. Query 2's
        // nearest object fails its score predicate; the farther passing object must not replace it.
        sparkSession
          .sql("""
            |SELECT 'object' AS label, score, ST_Point(x, x) AS g, id, floor
            |FROM VALUES
            |  (101, 1.0D, 20, 50),
            |  (102, 11.0D, 20, 50),
            |  (103, 21.0D, 20, 50),
            |  (104, 31.0D, 20, 50),
            |  (105, 12.0D, 0, 50)
            |AS o(id, x, score, floor)
            |""".stripMargin)
          .coalesce(1)
          .createOrReplaceTempView("knn_pred_objects")
        body
      } finally {
        sparkSession.catalog.dropTempView("knn_pred_queries")
        sparkSession.catalog.dropTempView("knn_pred_objects")
      }
    }
  }

  /**
   * Joins the queries and objects, two SQL queries that return an id and a geometry g, on
   * ST_KNN(q.g, o.g, 3) with the partitioned plan. Checks the result against a ranking of all
   * pairs by ST_Distance, with tie breakers and without.
   */
  private def assertKnnJoinMatchesRanking(queries: String, objects: String): Unit = {
    withConf(
      Map(
        "spark.sql.adaptive.enabled" -> "false",
        "spark.sql.autoBroadcastJoinThreshold" -> "-1",
        "spark.sedona.join.autoBroadcastJoinThreshold" -> "-1")) {
      try {
        sparkSession.sql(queries).repartition(4).createOrReplaceTempView("knn_cell_queries")
        sparkSession.sql(objects).repartition(4).createOrReplaceTempView("knn_cell_objects")
        // Every object that is as near as the third nearest one, from a ranking of all pairs
        val ranked = sparkSession
          .sql("""SELECT qid, oid FROM (
                 |  SELECT q.id AS qid, o.id AS oid,
                 |    RANK() OVER (PARTITION BY q.id ORDER BY ST_Distance(q.g, o.g)) AS position
                 |  FROM knn_cell_queries q CROSS JOIN knn_cell_objects o)
                 |WHERE position <= 3""".stripMargin)
          .collect()
          .map(row => (row.getInt(0), row.getInt(1)))
          .sorted
          .toSeq
        def pairs(includeTieBreakers: Boolean): Seq[(Int, Int)] =
          withConf(
            Map("spark.sedona.join.knn.includeTieBreakers" -> includeTieBreakers.toString)) {
            val joined = sparkSession.sql(
              "SELECT q.id, o.id FROM knn_cell_queries q JOIN knn_cell_objects o " +
                "ON ST_KNN(q.g, o.g, 3)")
            val plan = joined.queryExecution.executedPlan
            assert(plan.find(_.getClass == classOf[KNNJoinExec]).isDefined, plan.toString)
            joined.collect().map(row => (row.getInt(0), row.getInt(1))).sorted.toSeq
          }
        pairs(includeTieBreakers = true) should be(ranked)
        val withoutTies = pairs(includeTieBreakers = false)
        withoutTies.size should be(sparkSession.table("knn_cell_queries").count().toInt * 3)
        // A pair that the join returns twice is left over here
        withoutTies.diff(ranked) should be(Seq.empty)
      } finally {
        sparkSession.catalog.dropTempView("knn_cell_queries")
        sparkSession.catalog.dropTempView("knn_cell_objects")
      }
    }
  }

  /**
   * Runs body with the temp views knn_point_queries and knn_point_objects. Each view has an id
   * and a point g, and is built from VALUES rows of (id, x, y). The session returns no tie
   * breakers, and a join is broadcast only where a hint asks for it.
   */
  private def withKnnPointInputs(queries: String, objects: String)(body: => Unit): Unit = {
    withConf(
      Map(
        "spark.sql.adaptive.enabled" -> "false",
        "spark.sql.autoBroadcastJoinThreshold" -> "-1",
        "spark.sedona.join.autoBroadcastJoinThreshold" -> "-1",
        "spark.sedona.join.knn.includeTieBreakers" -> "false")) {
      try {
        for ((view, rows) <- Seq(
            "knn_point_queries" -> queries,
            "knn_point_objects" -> objects)) {
          sparkSession
            .sql(s"SELECT id, ST_Point(x, y) AS g FROM VALUES $rows AS t(id, x, y)")
            .coalesce(1)
            .createOrReplaceTempView(view)
        }
        body
      } finally {
        sparkSession.catalog.dropTempView("knn_point_queries")
        sparkSession.catalog.dropTempView("knn_point_objects")
      }
    }
  }

  /**
   * Joins the views of withKnnPointInputs on ST_KNN(q.g, o.g, arguments) and returns the sorted
   * (query id, object id) pairs. Fails if the plan has no node of the expected class.
   */
  private def knnPointPairs(
      hint: String,
      expectedPlan: Class[_],
      arguments: String): Seq[(Int, Int)] = {
    val joined = sparkSession.sql(
      s"SELECT $hint q.id, o.id FROM knn_point_queries q JOIN knn_point_objects o " +
        s"ON ST_KNN(q.g, o.g, $arguments)")
    val plan = joined.queryExecution.executedPlan
    assert(plan.find(_.getClass == expectedPlan).isDefined, plan.toString)
    joined.collect().map(row => (row.getInt(0), row.getInt(1))).sorted.toSeq
  }

  private def withKnnTieInputs(sessionIncludesTies: Boolean)(body: => Unit): Unit = {
    withConf(
      Map(
        "spark.sql.adaptive.enabled" -> "false",
        "spark.sql.autoBroadcastJoinThreshold" -> "-1",
        "spark.sedona.join.autoBroadcastJoinThreshold" -> "-1",
        "spark.sedona.join.knn.includeTieBreakers" -> sessionIncludesTies.toString)) {
      try {
        sparkSession
          .sql("""
            |SELECT id, ST_Point(x, y) AS g
            |FROM VALUES (0, 1.0D, 1.0D), (1, 101.0D, 101.0D) AS q(id, x, y)
            |""".stripMargin)
          .coalesce(1)
          .createOrReplaceTempView("knn_tie_queries")
        sparkSession
          .sql("""
            |SELECT id, ST_Point(x, y) AS g
            |FROM VALUES
            |  (5, 2.0D, 1.0D),
            |  (6, 1.0D, 1.0D),
            |  (7, 1.0D, 2.0D),
            |  (8, 4.0D, 4.0D),
            |  (20, 101.0D, 101.0D),
            |  (21, 102.0D, 101.0D),
            |  (22, 101.0D, 102.0D),
            |  (23, 104.0D, 104.0D)
            |AS o(id, x, y)
            |""".stripMargin)
          .coalesce(1)
          .createOrReplaceTempView("knn_tie_objects")
        body
      } finally {
        sparkSession.catalog.dropTempView("knn_tie_queries")
        sparkSession.catalog.dropTempView("knn_tie_objects")
      }
    }
  }

  private def withOptimizationMode(mode: String)(body: => Unit): Unit = {
    withConf(Map("sedona.join.optimizationmode" -> mode))(body)
  }

  private def withExportTies(export: Boolean)(body: => Unit): Unit = {
    if (export) {
      withConf(Map("spark.sedona.join.knn.includeTieBreakers" -> "true"))(body)
    } else {
      withConf(Map("spark.sedona.join.knn.includeTieBreakers" -> "false"))(body)
    }
  }

  private def withSpatialPartitionerExport(path: String)(body: => Unit): Unit = {
    withConf(Map("spark.sedona.join.debug.spatialPartitionerSavePath" -> path))(body)
  }

  def validateQueryPlan(
      df: DataFrame,
      numNeighbors: Int,
      useApproximate: Boolean,
      expressionSize: Int,
      mustInclude: String): Unit = {
    print(df.queryExecution.executedPlan.toString)
    df.queryExecution.executedPlan.toString should include("KNNJoin")
    Option(mustInclude).filter(_.nonEmpty).foreach { text =>
      df.queryExecution.executedPlan.toString should include(text)
    }
    df.queryExecution.executedPlan.collect { case p: KNNJoinExec =>
      p.k should be(Literal(numNeighbors))
      p.expressions.size should be(expressionSize)
    }
  }

  private def prepareTempViewsForTestData(): (DataFrame, DataFrame) = {
    val df1 = sparkSession.read
      .format("csv")
      .option("header", "false")
      .option("delimiter", testDataDelimiter)
      .load(knnPointsLocationQueries)
      .withColumn("id", col("_c0").cast(IntegerType))
      .withColumn("geom", ST_GeomFromText(new Column("_c1")))
      .withColumn("shape", col("_c1"))
      .select("id", "geom", "shape")
    val df2 = sparkSession.read
      .format("csv")
      .option("header", "false")
      .option("delimiter", testDataDelimiter)
      .load(knnPointsLocationObjects)
      .withColumn("id", col("_c0").cast(IntegerType))
      .withColumn("geom", ST_GeomFromText(new Column("_c1")))
      .withColumn("shape", col("_c1"))
      .select("id", "geom", "shape")
    df1.createOrReplaceTempView("df1")
    df2.createOrReplaceTempView("df2")
    sparkSession.table("df1").repartition(numPartitions).createOrReplaceTempView("queries")
    sparkSession.table("df2").repartition(numPartitions).createOrReplaceTempView("objects")

    val emptyRdd = sparkSession.sparkContext.emptyRDD[Row]
    val emptyDf = sparkSession.createDataFrame(
      emptyRdd,
      StructType(Seq(StructField("id", IntegerType), StructField("geom", GeometryUDT()))))
    emptyDf.createOrReplaceTempView("EMPTYTABLE")

    df1.createOrReplaceTempView("df1")
    df2.createOrReplaceTempView("df2")
    (df1, df2)
  }

  private def prepareTempViewsForDifferentPartitionsTestData(): (DataFrame, DataFrame) = {
    val df1 = sparkSession.read
      .format("csv")
      .option("header", "false")
      .option("delimiter", testDataDelimiter)
      .load(knnPointsLocationQueries)
      .withColumn("id", col("_c0").cast(IntegerType))
      .withColumn("geom", ST_GeomFromText(new Column("_c1")))
      .withColumn("shape", col("_c1"))
      .select("id", "geom", "shape")
    val df2 = sparkSession.read
      .format("csv")
      .option("header", "false")
      .option("delimiter", testDataDelimiter)
      .load(knnPointsLocationObjects)
      .withColumn("id", col("_c0").cast(IntegerType))
      .withColumn("geom", ST_GeomFromText(new Column("_c1")))
      .withColumn("shape", col("_c1"))
      .select("id", "geom", "shape")
    df1.repartition(2).createOrReplaceTempView("queries_par2")
    df2.repartition(4).createOrReplaceTempView("objects_par4")
    (df1, df2)
  }

  private def prepareTempViewsForSkewedTestData() = {
    val df1 = sparkSession.read
      .format("csv")
      .option("header", "false")
      .option("delimiter", testDataDelimiter)
      .load(knnPointsLocationSkewedObjects)
      .withColumn("id", col("_c0").cast(IntegerType))
      .withColumn("geom", ST_GeomFromText(new Column("_c1")))
      .withColumn("shape", col("_c1"))
      .select("id", "geom", "shape")
    df1.repartition(numSkewPartitions).createOrReplaceTempView("queries_skewed")
    df1.repartition(numSkewPartitions).createOrReplaceTempView("objects_skewed")

    val df2 = sparkSession.read
      .format("csv")
      .option("header", "false")
      .option("delimiter", testDataDelimiter)
      .load(knnPointsLocationMultipleSkewedObjects)
      .withColumn("id", col("_c0").cast(IntegerType))
      .withColumn("geom", ST_GeomFromText(new Column("_c1")))
      .withColumn("shape", col("_c1"))
      .select("id", "geom", "shape")
    df2.repartition(numSkewPartitions).createOrReplaceTempView("queries_skewed_multiple")
    df2.repartition(numSkewPartitions).createOrReplaceTempView("objects_skewed_multiple")
  }

  def generateRandomPointsDataFrames(
      sparkSession: SparkSession,
      numRows1: Int,
      numRows2: Int,
      seed: Long,
      coordRange: (Double, Double)): (DataFrame, DataFrame) = {
    val schema = StructType(
      Seq(
        StructField("id", IntegerType, nullable = false),
        StructField("geom", StringType, nullable = false),
        StructField("shape", StringType, nullable = false)))

    def generateRandomData(numRows: Int, seed: Long, coordRange: (Double, Double)): Seq[Row] = {
      val random = new Random(seed)
      val (minCoord, maxCoord) = coordRange
      (1 to numRows).map { id =>
        val x =
          minCoord + random
            .nextDouble() * (maxCoord - minCoord) // Random x coordinate in the range
        val y =
          minCoord + random
            .nextDouble() * (maxCoord - minCoord) // Random y coordinate in the range
        val geom = s"POINT($x $y)"
        val shape = s"bank$id"
        Row(id, geom, shape)
      }
    }

    val data1 = generateRandomData(numRows1, seed, coordRange)
    val data2 = generateRandomData(
      numRows2,
      seed + 1,
      coordRange
    ) // Use a different seed for the second DataFrame

    val rdd1 = sparkSession.sparkContext.parallelize(data1)
    val rdd2 = sparkSession.sparkContext.parallelize(data2)

    val df1 = sparkSession
      .createDataFrame(rdd1, schema)
      .withColumn("geom", expr("ST_GeomFromText(geom)"))

    val df2 = sparkSession
      .createDataFrame(rdd2, schema)
      .withColumn("geom", expr("ST_GeomFromText(geom)"))

    (df1, df2)
  }

  def createPointsDataFrames(
      sparkSession: SparkSession,
      points1: Seq[(Int, String, String)],
      points2: Seq[(Int, String, String)]): (DataFrame, DataFrame) = {
    val schema = StructType(
      Seq(
        StructField("id", IntegerType, nullable = false),
        StructField("geom", StringType, nullable = false),
        StructField("shape", StringType, nullable = false)))

    def createDataFrame(points: Seq[(Int, String, String)]): DataFrame = {
      val rows = points.map { case (id, geom, shape) => Row(id, geom, shape) }
      val rdd = sparkSession.sparkContext.parallelize(rows)
      val df = sparkSession
        .createDataFrame(rdd, schema)
        .withColumn("geom", expr("ST_GeomFromText(geom)"))
      df
    }

    val df1 = createDataFrame(points1)
    val df2 = createDataFrame(points2)

    (df1, df2)
  }
}
