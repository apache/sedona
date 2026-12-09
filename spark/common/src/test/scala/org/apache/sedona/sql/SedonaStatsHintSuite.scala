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

import org.apache.sedona.stats.Weighting
import org.apache.sedona.stats.autocorrelation.Moran
import org.apache.sedona.stats.clustering.DBSCAN
import org.apache.sedona.stats.hotspotDetection.GetisOrd
import org.apache.sedona.stats.outlierDetection.LocalOutlierFactor
import org.apache.spark.sql.{DataFrame, Row, SparkSession}
import org.apache.spark.sql.catalyst.analysis.UnresolvedAttribute
import org.apache.spark.sql.catalyst.expressions.Literal
import org.apache.spark.sql.catalyst.plans.logical.Filter
import org.apache.spark.sql.catalyst.optimizer.BuildRight
import org.apache.spark.sql.execution.joins.BroadcastHashJoinExec
import org.apache.spark.sql.functions.{col, expr, lit, size, struct, transform}
import org.apache.spark.sql.sedona_sql.stats.{SedonaStats, SedonaStatsCall, SedonaStatsExec}
import org.apache.spark.unsafe.types.UTF8String

class SedonaStatsHintSuite extends TestBaseScala {

  /**
   * A session with SedonaSqlExtensions, as a Spark Connect server has. It shares the SparkContext
   * of the suite. The active and default sessions are restored, so other suites keep theirs.
   */
  private lazy val ext: SparkSession = {
    sparkSession
    val active = SparkSession.getActiveSession
    val default = SparkSession.getDefaultSession
    SparkSession.clearActiveSession()
    SparkSession.clearDefaultSession()
    val session =
      try SparkSession.builder().withExtensions(new SedonaSqlExtensions).getOrCreate()
      finally {
        default.foreach(SparkSession.setDefaultSession)
        active.foreach(SparkSession.setActiveSession)
      }
    // The first query registers Sedona's functions in the session.
    session.sql("SELECT 1").collect()
    session
  }

  /** Runs `body` with `session` as the active session of this thread. */
  private def asActive[T](session: SparkSession)(body: => T): T = {
    val previous = SparkSession.getActiveSession
    SparkSession.setActiveSession(session)
    try body
    finally previous.fold(SparkSession.clearActiveSession())(SparkSession.setActiveSession)
  }

  /**
   * Applies the hint as a Spark Connect server does: the server builds a new DataFrame from the
   * plan. `Dataset.hint` keeps the row encoder of its input, so `toDF` gives the encoder of the
   * resolved columns.
   */
  private def hinted(df: DataFrame, function: String, args: Map[String, Any]): DataFrame =
    df.hint(SedonaStatsCall.HintName, SedonaStatsCall.encode(function, args)).toDF()

  private def records(rows: Seq[(Int, Double, Double)]): DataFrame = {
    val session = ext
    import session.implicits._
    rows.toDF("id", "x", "y")
  }

  private def points: DataFrame =
    records(
      Seq(
        (10, 1.0, 1.8),
        (11, 1.0, 1.9),
        (12, 1.0, 2.0),
        (13, 1.0, 2.1),
        (14, 2.0, 2.0),
        (15, 3.0, 1.9),
        (16, 3.0, 2.0),
        (17, 3.0, 2.1),
        (18, 3.0, 2.2)))
      .withColumn("geometry", expr("ST_Point(x, y)"))

  /** Three points: ids 1 and 2 are close to each other, id 3 is far away. */
  private def threePoints: DataFrame =
    records(Seq((1, 0.0, 0.0), (2, 0.5, 0.0), (3, 10.0, 0.0)))

  private def dbscanArgs(
      epsilon: Double,
      minPts: Int,
      includeOutliers: Boolean = true,
      isCore: String = "isCore",
      cluster: String = "cluster"): Map[String, Any] = Map(
    "epsilon" -> epsilon,
    "minPts" -> minPts,
    "geometry" -> null,
    "includeOutliers" -> includeOutliers,
    "useSpheroid" -> false,
    "isCoreColumnName" -> isCore,
    "clusterColumnName" -> cluster)

  /** Rows as (id, core, cluster), each cluster named by the smallest id in it. */
  private def clusters(
      df: DataFrame,
      isCore: String,
      cluster: String): Set[(Int, Boolean, Long)] = {
    val rows = df
      .select(col("id"), col(isCore), col(cluster))
      .collect()
      .map(r => (r.getInt(0), r.getBoolean(1), r.getLong(2)))
      .toSeq
    val names = rows
      .filter(_._3 != -1)
      .groupBy(_._3)
      .map { case (c, members) => c -> members.map(_._1).min.toLong }
    rows.map { case (id, core, c) => (id, core, if (c == -1) -1L else names(c)) }.toSet
  }

  describe("payload") {
    it("decodes all three parameter forms") {
      val hex = SedonaStatsCall.encode(
        "moran",
        Map("idColumn" -> "a.b`c", "valueColumn" -> "värde", "twoTailed" -> true))
      Seq(
        SedonaStatsCall.decode(Seq(Literal(UTF8String.fromString(hex)))),
        SedonaStatsCall.decode(Seq(UnresolvedAttribute(Seq(hex)))),
        SedonaStatsCall.decode(Seq(hex))).foreach { call =>
        assert(call.function == "moran")
        assert(call.string("idColumn") == "a.b`c")
        assert(call.string("valueColumn") == "värde")
        assert(call.bool("twoTailed"))
      }
    }

    it("reads nulls, integers and string lists") {
      val call = SedonaStatsCall.decode(
        Seq(
          SedonaStatsCall.encode(
            "distance_band",
            Map(
              "geometry" -> null,
              "minPts" -> 2,
              "epsilon" -> 1,
              "savedAttributes" -> Seq("id", "geometry")))))
      assert(call.stringOrNull("geometry") == null)
      assert(call.int("minPts") == 2)
      assert(call.double("epsilon") == 1.0)
      assert(call.stringsOrNull("savedAttributes") == Seq("id", "geometry"))
    }

    it("rejects bad parameters") {
      val noParameter = intercept[IllegalArgumentException](SedonaStatsCall.decode(Seq.empty))
      assert(noParameter.getMessage == "sedona_stats takes one string parameter")

      val notHex = intercept[IllegalArgumentException](SedonaStatsCall.decode(Seq("zz")))
      assert(notHex.getMessage == "sedona_stats parameter is not a hex-encoded JSON object")

      val call =
        SedonaStatsCall.decode(Seq(SedonaStatsCall.encode("dbscan", Map("minPts" -> 2.5))))
      val notInteger = intercept[IllegalArgumentException](call.int("minPts"))
      assert(notInteger.getMessage == "dbscan argument minPts must be an integer")

      val missing = intercept[IllegalArgumentException](call.string("x"))
      assert(missing.getMessage == "dbscan needs argument x")
    }
  }

  describe("hint") {
    it("resolves the probe") {
      val probe =
        hinted(ext.range(0).toDF(), "probe", Map())
      assert(probe.columns.toSeq == Seq(SedonaStatsCall.ProbeColumn))
    }

    it("dbscan matches the direct call") {
      Seq((true, "isCore", "cluster"), (false, "core", "label")).foreach {
        case (includeOutliers, isCore, cluster) =>
          val viaHint =
            hinted(points, "dbscan", dbscanArgs(1.0, 4, includeOutliers, isCore, cluster))
          val direct =
            DBSCAN.dbscan(points, 1.0, 4, null, includeOutliers, false, isCore, cluster)
          assert(viaHint.columns.toSeq == direct.columns.toSeq)
          assert(clusters(viaHint, isCore, cluster) == clusters(direct, isCore, cluster))
      }
    }

    it("dbscan keeps every row when only the cluster is selected") {
      val df = records(Seq((1, 0.0, 0.0), (2, 0.0, 0.0), (3, 10.0, 0.0)))
        .withColumn("geometry", expr("ST_Point(x, y)"))
        .repartition(2)
      assert(hinted(df, "dbscan", dbscanArgs(0.1, 2)).select("cluster").count() == 3)
    }

    it("dbscan takes a computed geometry") {
      val df = threePoints.selectExpr("id", "ST_Point(x, 0.0) AS geometry")
      val result = clusters(hinted(df, "dbscan", dbscanArgs(1.0, 2)), "isCore", "cluster")
      assert(result == Set((1, true, 1L), (2, true, 1L), (3, false, -1L)))
    }

    it("dbscan keeps an input column named __isCore") {
      val df = threePoints.selectExpr(
        "id",
        "ST_Point(x, 0.0) AS geometry",
        "CASE id WHEN 1 THEN 'a' WHEN 2 THEN 'b' ELSE 'c' END AS __isCore")
      val result = hinted(df, "dbscan", dbscanArgs(1.0, 2))
      val values = result.select("__isCore").collect().map(_.getString(0))
      assert(values.sorted.toSeq == Seq("a", "b", "c"))
      assert(
        clusters(result, "isCore", "cluster") == Set(
          (1, true, 1L),
          (2, true, 1L),
          (3, false, -1L)))
    }

    it("a filter above the node is not pushed below it") {
      val filtered = hinted(points, "dbscan", dbscanArgs(1.0, 4)).filter(col("id") === 10)
      val plan = filtered.queryExecution.optimizedPlan
      assert(plan.collect { case Filter(_, _: SedonaStats) => true }.nonEmpty)
      val direct = DBSCAN.dbscan(points, 1.0, 4).filter(col("id") === 10)
      assert(filtered.select("isCore").collect().toSeq == direct.select("isCore").collect().toSeq)
    }

    it("works inside a join with AQE on") {
      ext.conf.set("spark.sql.adaptive.enabled", "true")
      val joined = hinted(points, "dbscan", dbscanArgs(1.0, 4)).join(points.select("id"), "id")
      assert(joined.count() == 9)
      assert(
        clusters(joined, "isCore", "cluster") ==
          clusters(DBSCAN.dbscan(points, 1.0, 4), "isCore", "cluster"))
    }

    it("gives an empty result for an empty input") {
      val empty = points.limit(0)
      val viaHint = hinted(empty, "dbscan", dbscanArgs(1.0, 4))
      assert(viaHint.columns.toSeq == DBSCAN.dbscan(empty, 1.0, 4).columns.toSeq)
      assert(viaHint.count() == 0)
    }

    it("fails at the action on a negative epsilon") {
      val result = hinted(points, "dbscan", dbscanArgs(-1.0, 4))
      val error = intercept[IllegalArgumentException](result.collect())
      assert(error.getMessage.contains("epsilon must not be negative"))
    }

    it("distance band matches the direct call") {
      def weights(df: DataFrame): Set[(Int, Seq[(Int, Double)])] =
        df.collect()
          .map { r =>
            val neighbors = r
              .getAs[scala.collection.Seq[Row]]("weights")
              .map(w => (w.getAs[Row]("neighbor").getAs[Int]("id"), w.getAs[Double]("value")))
              .sorted
              .toList
            (r.getAs[Int]("id"), neighbors)
          }
          .toSet
      for (saved <- Seq(null, Seq("id")); binary <- Seq(true, false)) {
        val args = Map[String, Any](
          "threshold" -> 1.0,
          "binary" -> binary,
          "alpha" -> -1.0,
          "includeZeroDistanceNeighbors" -> false,
          "includeSelf" -> false,
          "selfWeight" -> 1.0,
          "geometry" -> null,
          "useSpheroid" -> false,
          "savedAttributes" -> saved,
          "resultName" -> "weights")
        val viaHint = hinted(points, "distance_band", args)
        val direct = Weighting.addDistanceBandColumn(
          points,
          1.0,
          binary,
          -1.0,
          false,
          false,
          1.0,
          null,
          false,
          saved,
          "weights")
        assert(viaHint.schema == direct.schema)
        assert(weights(viaHint) == weights(direct))
      }
    }

    /** Asserts that two doubles are equal within `tolerance`, or both NaN. */
    def assertClose(actual: Double, expected: Double, tolerance: Double): Unit =
      assert(
        (actual.isNaN && expected.isNaN) || math.abs(actual - expected) <= tolerance,
        s"$actual is not within $tolerance of $expected")

    it("lof matches the direct call") {
      // Without equal distances, so that the k nearest neighbors of every point are fixed.
      val scattered = records((1 to 30).map { i =>
        (i, (i * 37 % 101) / 7.3 + i * 0.0131, (i * 53 % 89) / 5.1 + i * 0.0077)
      }).withColumn("geometry", expr("ST_Point(x, y)"))
      for (k <- Seq(2, 4); handleTies <- Seq(false, true)) {
        val args = Map[String, Any](
          "k" -> k,
          "geometry" -> null,
          "handleTies" -> handleTies,
          "useSphere" -> false,
          "resultColumnName" -> "lof")
        val viaHint = hinted(scattered, "local_outlier_factor", args)
        // LocalOutlierFactor switches ties on in the active session, so the session of the data
        // must be active, as it is in an application with one session.
        val direct = asActive(ext) {
          LocalOutlierFactor.localOutlierFactor(scattered, k, null, handleTies, false, "lof")
        }
        assert(viaHint.columns.toSeq == direct.columns.toSeq)
        val expected = asActive(ext) {
          direct.select("id", "lof").collect().map(r => r.getInt(0) -> r.getDouble(1)).toMap
        }
        val actual =
          viaHint.select("id", "lof").collect().map(r => r.getInt(0) -> r.getDouble(1)).toMap
        assert(actual.keySet == expected.keySet)
        actual.foreach { case (id, lof) => assertClose(lof, expected(id), 1e-9) }
      }
    }

    it("g_local matches the direct call") {
      // The points of GetisOrdTest: every point has a neighbor and a point that is not one.
      val session = ext
      import session.implicits._
      val grid = Seq(
        (0, 2.0, 2.0, 0.9),
        (1, 2.0, 3.0, 1.2),
        (2, 3.0, 3.0, 1.2),
        (3, 3.0, 2.0, 1.2),
        (4, 3.0, 1.0, 1.2),
        (5, 2.0, 1.0, 2.2),
        (6, 1.0, 1.0, 1.2),
        (7, 1.0, 2.0, 0.2),
        (8, 1.0, 3.0, 1.2),
        (9, 0.0, 2.0, 1.0),
        (10, 4.0, 2.0, 1.2))
        .toDF("id", "x", "y", "value")
        .withColumn("geometry", expr("ST_Point(x, y)"))
      for (star <- Seq(false, true); extraW <- Seq(false, true)) {
        val weighted = Weighting.addBinaryDistanceBandColumn(
          grid,
          1.0,
          includeSelf = star,
          savedAttributes = Seq("id", "value"))
        val input = if (extraW) weighted.withColumn("W", lit(7.0)) else weighted
        val args = Map[String, Any](
          "x" -> "value",
          "weights" -> "weights",
          "permutations" -> 0,
          "star" -> star,
          "islandWeight" -> 0.0)
        val viaHint = hinted(input, "g_local", args)
        val direct = GetisOrd.gLocal(input, "value", "weights", 0, star, 0.0)
        assert(viaHint.columns.toSeq == direct.columns.toSeq)
        assert(!viaHint.columns.contains("W"))
        val names = Seq("G", "EG", "VG", "Z", "P")
        def byId(df: DataFrame): Map[Int, Seq[Double]] =
          df.select((col("id") +: names.map(col)): _*)
            .collect()
            .map(r => r.getInt(0) -> names.indices.map(i => r.getDouble(i + 1)))
            .toMap
        val expected = byId(direct)
        val actual = byId(viaHint)
        assert(actual.keySet == expected.keySet)
        actual.foreach { case (id, values) =>
          values.zip(expected(id)).foreach { case (a, e) => assertClose(a, e, 1e-9) }
        }
      }
    }

    it("moran matches the direct call, with dotted column names") {
      val session = ext
      import session.implicits._
      val frame = Seq(
        (1, 1.0, 1.0, 8.5),
        (2, 1.5, 1.2, 8.2),
        (3, 1.3, 1.8, 8.7),
        (4, 1.7, 1.6, 7.9),
        (5, 4.0, 1.5, 6.2),
        (6, 4.2, 1.7, 6.5),
        (7, 4.5, 1.3, 5.9),
        (8, 4.7, 1.8, 6.0),
        (9, 1.8, 4.3, 3.1),
        (10, 1.5, 4.5, 3.4),
        (11, 1.2, 4.7, 3.0),
        (12, 1.6, 4.2, 3.3),
        (13, 1.9, 4.8, 2.8),
        (14, 4.3, 4.2, 1.2),
        (15, 4.5, 4.5, 1.5),
        (16, 4.7, 4.8, 1.0),
        (17, 4.1, 4.6, 1.3),
        (18, 4.8, 4.3, 1.1),
        (19, 4.2, 4.9, 1.4),
        (20, 4.6, 4.1, 1.6))
        .toDF("id", "x", "y", "value")
        .selectExpr("id", "ST_MakePoint(x, y) AS geometry", "value")
      val weights = Weighting
        .addDistanceBandColumn(frame, 1.0, savedAttributes = Seq("id", "value"))
        .select(
          col("id").alias("a.id"),
          col("geometry"),
          col("value").alias("b.value"),
          transform(
            col("weights"),
            weight =>
              struct(
                struct(
                  weight.getField("neighbor").getField("id").alias("a.id"),
                  weight.getField("neighbor").getField("value").alias("b.value"))
                  .alias("neighbor"),
                (weight.getField("value") / size(col("weights"))).alias("value")))
            .alias("weights"))
      val args =
        Map[String, Any]("twoTailed" -> true, "idColumn" -> "a.id", "valueColumn" -> "b.value")
      val viaHint = hinted(weights, "moran", args)
      assert(viaHint.columns.toSeq == Seq("i", "p_norm", "z_norm"))
      val rows = viaHint.collect()
      assert(rows.length == 1)
      val direct = Moran.getGlobal(weights, true, "a.id", "b.value")
      assertClose(rows(0).getDouble(0), direct.getI, 1e-12)
      assertClose(rows(0).getDouble(1), direct.getPNorm, 1e-12)
      assertClose(rows(0).getDouble(2), direct.getZNorm, 1e-12)
    }

    it("a hinted result joins with itself") {
      val h = hinted(points, "dbscan", dbscanArgs(1.0, 4))
      assert(h.alias("a").join(h.alias("b"), col("a.id") === col("b.id")).count() == 9)
    }

    it("a distance band takes a hinted result as its input") {
      val clustered = hinted(points, "dbscan", dbscanArgs(1.0, 4))
      val args = Map[String, Any](
        "threshold" -> 1.0,
        "binary" -> true,
        "alpha" -> -1.0,
        "includeZeroDistanceNeighbors" -> false,
        "includeSelf" -> false,
        "selfWeight" -> 1.0,
        "geometry" -> null,
        "useSpheroid" -> false,
        "savedAttributes" -> Seq("id", "cluster"),
        "resultName" -> "weights")
      val weighted = hinted(clustered, "distance_band", args)
      assert(weighted.count() == 9)
      assert(weighted.columns.toSeq.takeRight(3) == Seq("isCore", "cluster", "weights"))
    }

    it("is not broadcast into a join") {
      // The range is larger than the broadcast threshold, so only the hinted side could be broadcast.
      val large = ext.range(10000000L).toDF("id")
      val joined = large.join(hinted(points, "dbscan", dbscanArgs(1.0, 4)), "id")
      val broadcastStats = joined.queryExecution.sparkPlan
        .collect {
          case j: BroadcastHashJoinExec if j.buildSide == BuildRight => j.right
          case j: BroadcastHashJoinExec => j.left
        }
        .filter(_.find(_.isInstanceOf[SedonaStatsExec]).isDefined)
      assert(broadcastStats.isEmpty)
    }

    it("dbscan gives the columns of the direct call for an input column named ID") {
      val df = points.withColumnRenamed("id", "ID")
      val viaHint = hinted(df, "dbscan", dbscanArgs(1.0, 4))
      val direct = DBSCAN.dbscan(df, 1.0, 4)
      assert(viaHint.columns.toSeq == direct.columns.toSeq)
      assert(viaHint.count() == direct.count())
    }
  }
}
