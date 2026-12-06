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
        s"SELECT QUERIES.ID, OBJECTS.ID FROM QUERIES JOIN OBJECTS ON ST_KNN(QUERIES.GEOM, OBJECTS.GEOM, 3, true)")

      validateQueryPlan(
        df,
        numNeighbors = 3,
        useApproximate = false,
        expressionSize = 4,
        isGeography = true,
        mustInclude = "")
    }

    it("KNN Join based on single point on left side should not be supported") {
      val exception = intercept[UnsupportedOperationException] {
        val df = sparkSession.sql(
          s"SELECT QUERIES.ID, OBJECTS.ID FROM QUERIES JOIN OBJECTS ON ST_KNN(ST_MakePoint(100, 100, 1), OBJECTS.GEOM, 3, false)")
        validateQueryPlan(
          df,
          numNeighbors = 3,
          useApproximate = true,
          expressionSize = 4,
          isGeography = false,
          mustInclude = "")
      }
      exception.getMessage should include("ST_KNN filter is not yet supported in the join query")
    }

    it("KNN Join based on single point on right side should not be supported") {
      val exception = intercept[UnsupportedOperationException] {
        val df = sparkSession.sql(
          s"SELECT QUERIES.ID, OBJECTS.ID FROM QUERIES JOIN OBJECTS ON ST_KNN(OBJECTS.GEOM, ST_MakePoint(100, 100, 1), 3, false)")
        validateQueryPlan(
          df,
          numNeighbors = 3,
          useApproximate = true,
          expressionSize = 4,
          isGeography = false,
          mustInclude = "")
      }
      exception.getMessage should include("ST_KNN filter is not yet supported in the join query")
    }

    it("KNN Join based with complex join conditions using integer columns") {
      val df = sparkSession.sql(
        s"SELECT QUERIES.ID, OBJECTS.ID FROM QUERIES JOIN OBJECTS ON ST_KNN(QUERIES.GEOM, OBJECTS.GEOM, 3, false) AND QUERIES.ID <= 88")
      validateQueryPlan(
        df,
        numNeighbors = 3,
        useApproximate = true,
        expressionSize = 4,
        isGeography = false,
        mustInclude = "as int) <= 88))")
    }

    it("KNN Join based with complex join conditions using text columns") {
      val df = sparkSession.sql(
        s"SELECT QUERIES.ID, OBJECTS.ID FROM QUERIES JOIN OBJECTS ON ST_KNN(QUERIES.GEOM, OBJECTS.GEOM, 3, false) AND QUERIES.SHAPE = 'point'")
      validateQueryPlan(
        df,
        numNeighbors = 3,
        useApproximate = true,
        expressionSize = 4,
        isGeography = false,
        mustInclude = "= point))")
    }

    it("KNN Join based with complex join conditions using text columns and using where clause") {
      val df = sparkSession.sql(
        s"SELECT QUERIES.ID, OBJECTS.ID FROM QUERIES JOIN OBJECTS ON ST_KNN(QUERIES.GEOM, OBJECTS.GEOM, 3, false) WHERE QUERIES.SHAPE = 'point'")
      validateQueryPlan(
        df,
        numNeighbors = 3,
        useApproximate = true,
        expressionSize = 4,
        isGeography = false,
        mustInclude = "= point))")
    }

    it("KNN Join should work with dataframe containing 0 partitions") {
      val df = sparkSession.sql(
        s"SELECT QUERIES.ID, EMPTYTABLE.ID FROM QUERIES JOIN EMPTYTABLE ON ST_KNN(QUERIES.GEOM, EMPTYTABLE.GEOM, 3, false)")
      validateQueryPlan(
        df,
        numNeighbors = 3,
        useApproximate = true,
        expressionSize = 4,
        isGeography = false,
        mustInclude = "")
    }
  }

  describe("KNN spatial join SQLs should be executed correctly") {
    it("KNN Join with exact algorithms based on EUCLIDEAN distance") {
      val df = sparkSession.sql(
        s"SELECT QUERIES.ID, OBJECTS.ID FROM QUERIES JOIN OBJECTS ON ST_KNN(QUERIES.GEOM, OBJECTS.GEOM, 4, false)")
      val resultAll = df.collect().sortBy(row => (row.getInt(0), row.getInt(1)))
      resultAll.length should be(3 * 4) // 3 queries and 4 neighbors each
      resultAll.mkString should be(
        "[1,3][1,6][1,13][1,16][2,1][2,5][2,11][2,15][3,3][3,9][3,13][3,19]")
    }

    it("KNN Join with exact algorithms based on SPHEROID distance") {
      val df = sparkSession.sql(
        s"SELECT QUERIES.ID, OBJECTS.ID FROM QUERIES JOIN OBJECTS ON ST_KNN(QUERIES.GEOM, OBJECTS.GEOM, 4, true)")
      val resultAll = df.collect().sortBy(row => (row.getInt(0), row.getInt(1)))
      resultAll.length should be(3 * 4) // 3 queries and 4 neighbors each
      resultAll.mkString should be(
        "[1,3][1,6][1,13][1,16][2,1][2,5][2,11][2,15][3,3][3,9][3,13][3,19]")
    }

    it("KNN Join should support broadcast join hints - left") {
      val df = sparkSession.sql(
        s"SELECT /*+ BROADCAST(QUERIES) */ QUERIES.ID, OBJECTS.ID FROM QUERIES JOIN OBJECTS ON ST_KNN(QUERIES.GEOM, OBJECTS.GEOM, 4, true)")
      val resultAll = df.collect().sortBy(row => (row.getInt(0), row.getInt(1)))
      resultAll.length should be(3 * 4) // 3 queries and 4 neighbors each
      resultAll.mkString should be(
        "[1,3][1,6][1,13][1,16][2,1][2,5][2,11][2,15][3,3][3,9][3,13][3,19]")
    }

    it("KNN Join should support broadcast join hints - right") {
      val df = sparkSession.sql(
        s"SELECT /*+ BROADCAST(OBJECTS) */ QUERIES.ID, OBJECTS.ID FROM QUERIES JOIN OBJECTS ON ST_KNN(QUERIES.GEOM, OBJECTS.GEOM, 4, true)")
      val resultAll = df.collect().sortBy(row => (row.getInt(0), row.getInt(1)))
      resultAll.length should be(3 * 4) // 3 queries and 4 neighbors each
      resultAll.mkString should be(
        "[1,3][1,6][1,13][1,16][2,1][2,5][2,11][2,15][3,3][3,9][3,13][3,19]")
    }

    it("KNN Join should support broadcast join hints with different partitions - left") {
      val df = sparkSession.sql(
        s"SELECT /*+ BROADCAST(QUERIES_PAR2) */ QUERIES_PAR2.ID, OBJECTS_PAR4.ID FROM QUERIES_PAR2 JOIN OBJECTS_PAR4 ON ST_KNN(QUERIES_PAR2.GEOM, OBJECTS_PAR4.GEOM, 4, true)")
      val resultAll = df.collect().sortBy(row => (row.getInt(0), row.getInt(1)))
      resultAll.length should be(3 * 4) // 3 queries and 4 neighbors each
      resultAll.mkString should be(
        "[1,3][1,6][1,13][1,16][2,1][2,5][2,11][2,15][3,3][3,9][3,13][3,19]")
    }

    it("KNN Join should support broadcast join hints with different partitions - right") {
      val df = sparkSession.sql(
        s"SELECT /*+ BROADCAST(OBJECTS_PAR4) */ QUERIES_PAR2.ID, OBJECTS_PAR4.ID FROM QUERIES_PAR2 JOIN OBJECTS_PAR4 ON ST_KNN(QUERIES_PAR2.GEOM, OBJECTS_PAR4.GEOM, 4, true)")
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
          .sql(s"SELECT A.ID, B.ID FROM df1 A JOIN df1 B ON ST_KNN(A.GEOM, B.GEOM, 0, false)")
          .collect()
      }
      exception.getMessage should include(
        "The number of neighbors (k) must be equal or greater than 1.")
    }

    it("KNN Join with exact algorithms with additional join conditions on id") {
      val df = sparkSession.sql(
        s"SELECT QUERIES.ID, OBJECTS.ID FROM QUERIES JOIN OBJECTS ON ST_KNN(QUERIES.GEOM, OBJECTS.GEOM, 4, false) AND QUERIES.ID > 1")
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
        s"SELECT QUERIES.ID, OBJECTS.ID FROM QUERIES JOIN OBJECTS ON ST_KNN(QUERIES.GEOM, OBJECTS.GEOM, 4, false)")
      val resultAll = df.collect().sortBy(row => (row.getInt(0), row.getInt(1)))
      resultAll.length should be(3 * 4) // 3 queries and 4 neighbors each
      resultAll.mkString should be(
        "[1,3][1,6][1,13][1,16][2,1][2,5][2,11][2,15][3,3][3,9][3,13][3,19]")
    }

    it(
      "KNN Join with exact algorithms based on EUCLIDEAN distance with additional inequality (<) join conditions") {
      val df = sparkSession.sql(
        s"SELECT QUERIES.ID, OBJECTS.ID FROM QUERIES JOIN OBJECTS ON ST_KNN(QUERIES.GEOM, OBJECTS.GEOM, 4, false) AND QUERIES.ID < OBJECTS.ID")
      val resultAll = df.collect().sortBy(row => (row.getInt(0), row.getInt(1)))
      resultAll.length should be(10)
      resultAll.mkString should be("[1,3][1,6][1,13][1,16][2,5][2,11][2,15][3,9][3,13][3,19]")
    }

    it(
      "KNN Join with exact algorithms based on EUCLIDEAN distance with additional inequality (!=)  join conditions") {
      val df = sparkSession.sql(
        s"SELECT QUERIES.ID, OBJECTS.ID FROM QUERIES JOIN OBJECTS ON ST_KNN(QUERIES.GEOM, OBJECTS.GEOM, 4, false) AND QUERIES.ID != OBJECTS.ID")
      val resultAll = df.collect().sortBy(row => (row.getInt(0), row.getInt(1)))
      resultAll.length should be(11)
      resultAll.mkString should be(
        "[1,3][1,6][1,13][1,16][2,1][2,5][2,11][2,15][3,9][3,13][3,19]")
    }

    it(
      "KNN Join with exact algorithms based on EUCLIDEAN distance with additional equality (=) join conditions") {
      withOptimizationMode("all") {
        val df = sparkSession.sql(
          s"SELECT QUERIES.ID, OBJECTS.ID FROM QUERIES JOIN OBJECTS ON ST_KNN(QUERIES.GEOM, OBJECTS.GEOM, 4, false) AND QUERIES.ID = OBJECTS.ID")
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
          s"SELECT QUERIES_SKEWED.ID, OBJECTS_SKEWED.ID FROM QUERIES_SKEWED JOIN OBJECTS_SKEWED ON ST_KNN(QUERIES_SKEWED.GEOM, OBJECTS_SKEWED.GEOM, 4, false)")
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
          s"SELECT QUERIES_SKEWED_MULTIPLE.ID, OBJECTS_SKEWED_MULTIPLE.ID FROM QUERIES_SKEWED_MULTIPLE JOIN OBJECTS_SKEWED_MULTIPLE ON ST_KNN(QUERIES_SKEWED_MULTIPLE.GEOM, OBJECTS_SKEWED_MULTIPLE.GEOM, 4, false)")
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
        s"SELECT QUERIES.ID, OBJECTS.ID FROM QUERIES JOIN OBJECTS ON ST_KNN(QUERIES.GEOM, OBJECTS.GEOM, 4, false)")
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
        s"SELECT QUERIES.ID as qid, OBJECTS.ID as oid FROM QUERIES JOIN OBJECTS ON ST_KNN(QUERIES.GEOM, OBJECTS.GEOM, 5, false)")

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
          s"SELECT QUERIES.ID as qid, OBJECTS.ID as oid FROM QUERIES JOIN OBJECTS ON ST_KNN(QUERIES.GEOM, OBJECTS.GEOM, 2, false)")

        val df_group =
          df.groupBy("qid").agg(collect_list("oid").as("collected_points")).orderBy("qid")

        val resultAll = df.collect().sortBy(row => (row.getInt(0), row.getInt(1)))
        print(resultAll.mkString)
        resultAll.length should be(3)
        resultAll.mkString should be("[0,5][0,6][0,7]")
      }

      withExportTies(export = false) {
        val df = sparkSession.sql(
          s"SELECT QUERIES.ID as qid, OBJECTS.ID as oid FROM QUERIES JOIN OBJECTS ON ST_KNN(QUERIES.GEOM, OBJECTS.GEOM, 2, false)")

        val df_group =
          df.groupBy("qid").agg(collect_list("oid").as("collected_points")).orderBy("qid")

        val resultAll = df.collect().sortBy(row => (row.getInt(0), row.getInt(1)))
        print(resultAll.mkString)
        resultAll.length should be(2)
        resultAll.mkString should be("[0,6][0,7]")
      }
    }

    it("KNN Join returns a neighbor once when objects lie across partition cells") {
      withConf(
        Map(
          "spark.sql.adaptive.enabled" -> "false",
          "spark.sql.autoBroadcastJoinThreshold" -> "-1",
          "spark.sedona.join.autoBroadcastJoinThreshold" -> "-1")) {
        try {
          // Squares around the points of a grid, in four partitions. The join splits the
          // objects into cells, and the squares in the middle of the grid lie across them.
          val side = 21
          val x = s"CAST(id % $side AS DOUBLE)"
          val y = s"CAST(FLOOR(id / $side) AS DOUBLE)"
          sparkSession
            .sql(
              s"SELECT CAST(id AS INT) AS id, ST_Point($x, $y) AS g FROM range(${side * side})")
            .repartition(4)
            .createOrReplaceTempView("knn_cell_queries")
          sparkSession
            .sql(
              s"SELECT CAST(id AS INT) AS id, ST_PolygonFromEnvelope($x - 0.25D, $y - 0.25D, " +
                s"$x + 0.25D, $y + 0.25D) AS g FROM range(${side * side})")
            .repartition(4)
            .createOrReplaceTempView("knn_cell_objects")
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
                  "ON ST_KNN(q.g, o.g, 3, false)")
              val plan = joined.queryExecution.executedPlan
              assert(plan.find(_.getClass == classOf[KNNJoinExec]).isDefined, plan.toString)
              joined.collect().map(row => (row.getInt(0), row.getInt(1))).sorted.toSeq
            }
          pairs(includeTieBreakers = true) should be(ranked)
          val withoutTies = pairs(includeTieBreakers = false)
          withoutTies.size should be(side * side * 3)
          // A pair that the join returns twice is left over here
          withoutTies.diff(ranked) should be(Seq.empty)
        } finally {
          sparkSession.catalog.dropTempView("knn_cell_queries")
          sparkSession.catalog.dropTempView("knn_cell_objects")
        }
      }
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
          |ON ST_KNN(sq.geometry, pt.geometry, 1, TRUE)""".stripMargin)

      assert(knnJoined.count() > 0)
    }

    val residualJoinStrategies: Seq[(String, String, Class[_])] = Seq(
      ("regular", "", classOf[KNNJoinExec]),
      ("broadcast query", "/*+ BROADCAST(q) */", classOf[BroadcastQuerySideKNNJoinExec]),
      ("broadcast object", "/*+ BROADCAST(o) */", classOf[BroadcastObjectSideKNNJoinExec]))
    val knnPredicate = "ST_KNN(q.g, o.g, 1, false)"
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

    for ((strategy, hint, expectedPlan) <- residualJoinStrategies;
      useSpheroid <- Seq(false, true)) {
      it(s"KNN Join should skip empty geometries: $strategy, useSpheroid=$useSpheroid") {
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
            s"JOIN knn_empty_objects o ON ST_KNN(q.geom, o.geom, 2, $useSpheroid)")
        val plan = joined.queryExecution.sparkPlan
        assert(plan.find(_.getClass == expectedPlan).isDefined, plan.toString)
        // Empty query geometries get no neighbors and empty objects are never neighbors
        val pairs = joined.collect().map(row => (row.getInt(0), row.getInt(1))).sorted.toSeq
        pairs should be(Seq((1, 10), (1, 14), (3, 12), (3, 14)))
      }
    }

    val additionalKnnPredicates = Seq(
      ("different k", s"ST_KNN(q.g, o.g, 2, false) AND $knnPredicate"),
      ("reciprocal", s"$knnPredicate AND ST_KNN(o.g, q.g, 1, false)"),
      ("nested in OR", s"$knnPredicate AND (ST_KNN(q.g, o.g, 2, false) OR $scorePredicate)"))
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
      isGeography: Boolean,
      mustInclude: String): Unit = {
    print(df.queryExecution.executedPlan.toString)
    df.queryExecution.executedPlan.toString should include("KNNJoin")
    Option(mustInclude).filter(_.nonEmpty).foreach { text =>
      df.queryExecution.executedPlan.toString should include(text)
    }
    df.queryExecution.executedPlan.collect { case p: KNNJoinExec =>
      p.k should be(Literal(numNeighbors))
      p.isGeography should be(isGeography)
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
