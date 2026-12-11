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
package org.apache.sedona.sql.geography

import org.apache.sedona.sql.TestBaseScala
import org.apache.spark.sql.functions.{broadcast, expr}
import org.apache.spark.sql.sedona_sql.strategy.join.BroadcastIndexJoinExec

class BroadcastIndexJoinGeographySuite extends TestBaseScala {

  // Three unit-square polygons centred at integer offsets.
  private lazy val polygonGeogDf = {
    val rows = (0 until 3).map { i =>
      (i, s"POLYGON((${i} ${i}, ${i + 1} ${i}, ${i + 1} ${i + 1}, ${i} ${i + 1}, ${i} ${i}))")
    }
    import sparkSession.implicits._
    rows
      .toDF("poly_id", "wkt")
      .selectExpr("poly_id", "ST_GeogFromWKT(wkt, 4326) AS poly_geog")
  }

  // One point inside each of the three polygons (3 hits) plus three points outside.
  private lazy val pointGeogDf = {
    val rows = Seq(
      (0, "POINT(0.5 0.5)"), // in polygon 0
      (1, "POINT(1.5 1.5)"), // in polygon 1
      (2, "POINT(2.5 2.5)"), // in polygon 2
      (3, "POINT(10 10)"), // outside
      (4, "POINT(20 20)"), // outside
      (5, "POINT(30 30)") // outside
    )
    import sparkSession.implicits._
    rows
      .toDF("pt_id", "wkt")
      .selectExpr("pt_id", "ST_GeogFromWKT(wkt, 4326) AS pt_geog")
  }

  private def planUsesBroadcastIndexJoin(df: org.apache.spark.sql.DataFrame): Boolean =
    df.queryExecution.sparkPlan.collect { case p: BroadcastIndexJoinExec => p }.nonEmpty

  describe("Geography broadcast spatial join (ST_Contains)") {

    it("plans BroadcastIndexJoinExec when the polygon side is broadcast") {
      val joined =
        pointGeogDf.join(broadcast(polygonGeogDf), expr("ST_Contains(poly_geog, pt_geog)"))
      assert(planUsesBroadcastIndexJoin(joined))
      assert(joined.count() === 3)
    }

    it("plans BroadcastIndexJoinExec when the point side is broadcast") {
      val joined =
        polygonGeogDf.join(broadcast(pointGeogDf), expr("ST_Contains(poly_geog, pt_geog)"))
      assert(planUsesBroadcastIndexJoin(joined))
      assert(joined.count() === 3)
    }

    it("returns the correct (poly_id, pt_id) pairs") {
      val rows = pointGeogDf
        .join(broadcast(polygonGeogDf), expr("ST_Contains(poly_geog, pt_geog)"))
        .selectExpr("poly_id", "pt_id")
        .collect()
        .map(r => (r.getInt(0), r.getInt(1)))
        .toSet
      assert(rows === Set((0, 0), (1, 1), (2, 2)))
    }

    it("handles antimeridian-spanning polygons correctly") {
      // Polygon spanning longitude 170 → -170 (5° wide across the antimeridian on each side).
      // The lat/lng rect is "inverted" so we expand to the full longitude range as a coarse
      // filter; the S2 refine step is what guarantees the correct answer here.
      import sparkSession.implicits._
      val polyDf = Seq((100, "POLYGON((170 -1, -170 -1, -170 1, 170 1, 170 -1))"))
        .toDF("poly_id", "wkt")
        .selectExpr("poly_id", "ST_GeogFromWKT(wkt, 4326) AS poly_geog")

      val ptDf = Seq(
        (1, "POINT(175 0)"), // inside on the +180 side
        (2, "POINT(-175 0)"), // inside on the −180 side
        (3, "POINT(0 0)") // far outside
      ).toDF("pt_id", "wkt")
        .selectExpr("pt_id", "ST_GeogFromWKT(wkt, 4326) AS pt_geog")

      val joined = ptDf.join(broadcast(polyDf), expr("ST_Contains(poly_geog, pt_geog)"))
      assert(planUsesBroadcastIndexJoin(joined))
      val matched = joined.selectExpr("pt_id").collect().map(_.getInt(0)).toSet
      assert(matched === Set(1, 2))
    }

    it("auto-broadcasts the small side when sedona.join.autoBroadcastJoinThreshold permits") {
      // Bump the threshold so the small Geography frames qualify for auto-broadcast.
      withConf(Map("sedona.join.autoBroadcastJoinThreshold" -> "10485760")) {
        val joined = polygonGeogDf.join(pointGeogDf, expr("ST_Contains(poly_geog, pt_geog)"))
        assert(planUsesBroadcastIndexJoin(joined))
        assert(joined.count() === 3)
      }
    }

    it("supports LEFT OUTER with the polygon side broadcast") {
      val joined = pointGeogDf
        .join(broadcast(polygonGeogDf), expr("ST_Contains(poly_geog, pt_geog)"), "left_outer")
      assert(planUsesBroadcastIndexJoin(joined))
      // 6 stream rows; 3 match a polygon, 3 are emitted with NULL polygon columns.
      assert(joined.count() === 6)
      val nullPolygonCount =
        joined.where("poly_id IS NULL").count()
      assert(nullPolygonCount === 3)
    }

    it("supports RIGHT OUTER with the polygon side broadcast (build = left)") {
      // For RIGHT OUTER the planner requires broadcastLeft, so we broadcast the polygon side
      // and stream the points. Every right-side (point) row must appear; unmatched points
      // come back with NULL polygon columns.
      val joined = broadcast(polygonGeogDf)
        .join(pointGeogDf, expr("ST_Contains(poly_geog, pt_geog)"), "right_outer")
      assert(planUsesBroadcastIndexJoin(joined))
      assert(joined.count() === 6)
      val unmatchedPoints =
        joined.where("poly_id IS NULL").selectExpr("pt_id").collect().map(_.getInt(0)).toSet
      assert(unmatchedPoints === Set(3, 4, 5))
    }

    it("does NOT plan BroadcastIndexJoinExec without a broadcast hint") {
      // autoBroadcastJoinThreshold = -1 in TestBaseScala, so neither side auto-broadcasts.
      // Geography ST_Contains has no partition/range-join path, so Spark falls back to a
      // row-by-row evaluation (BroadcastNestedLoopJoinExec). The result must still be
      // correct.
      val joined = polygonGeogDf.join(pointGeogDf, expr("ST_Contains(poly_geog, pt_geog)"))
      assert(!planUsesBroadcastIndexJoin(joined))
      val pairs = joined
        .selectExpr("poly_id", "pt_id")
        .collect()
        .map(r => (r.getInt(0), r.getInt(1)))
        .toSet
      assert(pairs === Set((0, 0), (1, 1), (2, 2)))
    }
  }

  describe("Geography broadcast spatial join (ST_Within)") {

    it("plans BroadcastIndexJoinExec when the polygon side is broadcast") {
      val joined =
        pointGeogDf.join(broadcast(polygonGeogDf), expr("ST_Within(pt_geog, poly_geog)"))
      assert(planUsesBroadcastIndexJoin(joined))
      assert(joined.count() === 3)
    }

    it("plans BroadcastIndexJoinExec when the point side is broadcast") {
      val joined =
        polygonGeogDf.join(broadcast(pointGeogDf), expr("ST_Within(pt_geog, poly_geog)"))
      assert(planUsesBroadcastIndexJoin(joined))
      assert(joined.count() === 3)
    }

    it("returns the correct (poly_id, pt_id) pairs") {
      val rows = pointGeogDf
        .join(broadcast(polygonGeogDf), expr("ST_Within(pt_geog, poly_geog)"))
        .selectExpr("poly_id", "pt_id")
        .collect()
        .map(r => (r.getInt(0), r.getInt(1)))
        .toSet
      assert(rows === Set((0, 0), (1, 1), (2, 2)))
    }

    it("supports LEFT OUTER with the polygon side broadcast") {
      val joined = pointGeogDf
        .join(broadcast(polygonGeogDf), expr("ST_Within(pt_geog, poly_geog)"), "left_outer")
      assert(planUsesBroadcastIndexJoin(joined))
      assert(joined.count() === 6)
      assert(joined.where("poly_id IS NULL").count() === 3)
    }
  }

  describe("Geography broadcast spatial join (ST_Intersects)") {

    it("plans BroadcastIndexJoinExec when the polygon side is broadcast") {
      val joined =
        pointGeogDf.join(broadcast(polygonGeogDf), expr("ST_Intersects(poly_geog, pt_geog)"))
      assert(planUsesBroadcastIndexJoin(joined))
      assert(joined.count() === 3)
    }

    it("returns the correct (poly_id, pt_id) pairs") {
      val rows = pointGeogDf
        .join(broadcast(polygonGeogDf), expr("ST_Intersects(poly_geog, pt_geog)"))
        .selectExpr("poly_id", "pt_id")
        .collect()
        .map(r => (r.getInt(0), r.getInt(1)))
        .toSet
      assert(rows === Set((0, 0), (1, 1), (2, 2)))
    }

    it("handles antimeridian-spanning polygons correctly") {
      import sparkSession.implicits._
      val polyDf = Seq((100, "POLYGON((170 -1, -170 -1, -170 1, 170 1, 170 -1))"))
        .toDF("poly_id", "wkt")
        .selectExpr("poly_id", "ST_GeogFromWKT(wkt, 4326) AS poly_geog")

      val ptDf = Seq((1, "POINT(175 0)"), (2, "POINT(-175 0)"), (3, "POINT(0 0)"))
        .toDF("pt_id", "wkt")
        .selectExpr("pt_id", "ST_GeogFromWKT(wkt, 4326) AS pt_geog")

      val joined = ptDf.join(broadcast(polyDf), expr("ST_Intersects(poly_geog, pt_geog)"))
      assert(planUsesBroadcastIndexJoin(joined))
      val matched = joined.selectExpr("pt_id").collect().map(_.getInt(0)).toSet
      assert(matched === Set(1, 2))
    }
  }

  private lazy val pointsLeftDf = {
    import sparkSession.implicits._
    Seq((0, "POINT(0 0)"), (1, "POINT(1 1)"), (2, "POINT(2 2)"), (3, "POINT(99 80)"))
      .toDF("id_l", "wkt")
      .selectExpr("id_l", "ST_GeogFromWKT(wkt, 4326) AS geog_l")
  }
  private lazy val pointsRightDf = {
    import sparkSession.implicits._
    Seq((10, "POINT(0 0)"), (11, "POINT(1 1)"), (12, "POINT(2 2)"), (13, "POINT(50 50)"))
      .toDF("id_r", "wkt")
      .selectExpr("id_r", "ST_GeogFromWKT(wkt, 4326) AS geog_r")
  }

  describe("Geography broadcast spatial join (ST_Equals)") {

    it("plans BroadcastIndexJoinExec and matches identical points") {
      val joined =
        pointsLeftDf.join(broadcast(pointsRightDf), expr("ST_Equals(geog_l, geog_r)"))
      assert(planUsesBroadcastIndexJoin(joined))
      val pairs = joined
        .selectExpr("id_l", "id_r")
        .collect()
        .map(r => (r.getInt(0), r.getInt(1)))
        .toSet
      assert(pairs === Set((0, 10), (1, 11), (2, 12)))
    }
  }

  private lazy val pointsADf = {
    import sparkSession.implicits._
    Seq((0, "POINT(0 0)"), (1, "POINT(1 0)"), (2, "POINT(2 0)"))
      .toDF("id_a", "wkt")
      .selectExpr("id_a", "ST_GeogFromWKT(wkt, 4326) AS geog_a")
  }
  private lazy val pointsBDf = {
    import sparkSession.implicits._
    Seq(
      (10, "POINT(0 0)"), // 0 m from (0,0)
      (11, "POINT(1 0)"), // 0 m from (1,0)
      (12, "POINT(0 1)") // ~111 km north of (0,0)
    ).toDF("id_b", "wkt")
      .selectExpr("id_b", "ST_GeogFromWKT(wkt, 4326) AS geog_b")
  }

  describe("Geography broadcast spatial join (ST_DWithin)") {

    it("plans BroadcastIndexJoinExec when the right side is broadcast") {
      val joined =
        pointsADf.join(broadcast(pointsBDf), expr("ST_DWithin(geog_a, geog_b, 1000.0)"))
      assert(planUsesBroadcastIndexJoin(joined))
    }

    it("returns only same-location pairs at a tight threshold (1 km)") {
      val pairs = pointsADf
        .join(broadcast(pointsBDf), expr("ST_DWithin(geog_a, geog_b, 1000.0)"))
        .selectExpr("id_a", "id_b")
        .collect()
        .map(r => (r.getInt(0), r.getInt(1)))
        .toSet
      assert(pairs === Set((0, 10), (1, 11)))
    }

    it("returns the additional cross-row pair at a wide threshold (200 km)") {
      // 200 km covers the ~111 km north neighbour from (0,0) -> (0,1) and the ~111 km
      // east-west neighbours.
      val pairs = pointsADf
        .join(broadcast(pointsBDf), expr("ST_DWithin(geog_a, geog_b, 200000.0)"))
        .selectExpr("id_a", "id_b")
        .collect()
        .map(r => (r.getInt(0), r.getInt(1)))
        .toSet
      // (0,0)↔(0,0), (0,0)↔(1,0), (0,0)↔(0,1)
      // (1,0)↔(0,0), (1,0)↔(1,0), (1,0)↔(0,1)
      // (2,0)↔(1,0)  (only one within 200 km — (0,0) is ~222 km, (0,1) is ~244 km)
      assert(pairs.contains((0, 10)))
      assert(pairs.contains((0, 11)))
      assert(pairs.contains((0, 12)))
      assert(pairs.contains((1, 10)))
      assert(pairs.contains((1, 11)))
      assert(pairs.contains((1, 12)))
      assert(pairs.contains((2, 11)))
      assert(!pairs.contains((2, 10)))
    }

    it("supports a per-row column-distance threshold") {
      import sparkSession.implicits._
      val withRadius =
        Seq((0, "POINT(0 0)", 1000.0), (1, "POINT(1 0)", 1.0), (2, "POINT(2 0)", 200000.0))
          .toDF("id_a", "wkt", "radius_m")
          .selectExpr("id_a", "ST_GeogFromWKT(wkt, 4326) AS geog_a", "radius_m")

      val joined =
        withRadius.join(broadcast(pointsBDf), expr("ST_DWithin(geog_a, geog_b, radius_m)"))
      assert(planUsesBroadcastIndexJoin(joined))
      val pairs = joined
        .selectExpr("id_a", "id_b")
        .collect()
        .map(r => (r.getInt(0), r.getInt(1)))
        .toSet
      // id_a=0 with 1 km: only (0,0) self-match — id_b=10
      // id_a=1 with 1 m: only (1,0) self-match — id_b=11
      // id_a=2 with 200 km: only (1,0) at ~111 km — id_b=11
      assert(pairs === Set((0, 10), (1, 11), (2, 11)))
    }

    it("supports LEFT OUTER with the right side broadcast") {
      val joined = pointsADf.join(
        broadcast(pointsBDf),
        expr("ST_DWithin(geog_a, geog_b, 1000.0)"),
        "left_outer")
      assert(planUsesBroadcastIndexJoin(joined))
      // id_a=2 has no match within 1km -> NULL right side. Counts: (0,10),(1,11),(2,NULL).
      assert(joined.count() === 3)
      assert(joined.where("id_b IS NULL").count() === 1)
    }

    it("matches points at the literal-radius boundary (single-side build expansion)") {
      // (0,0) and (0,1) are ~111 km apart on WGS-84. With a literal radius of 200 km
      // they must match. Regression check for the literal-radius coarse filter: only
      // the build side is expanded by `d` (mirroring the geometry path); the stream
      // envelope is left unexpanded but the radius is still carried in
      // GeographyJoinShape for the refiner.
      import sparkSession.implicits._
      val a = Seq((0, "POINT(0 0)"))
        .toDF("id_a", "wkt")
        .selectExpr("id_a", "ST_GeogFromWKT(wkt, 4326) AS geog_a")
      val b = Seq((10, "POINT(0 1)"))
        .toDF("id_b", "wkt")
        .selectExpr("id_b", "ST_GeogFromWKT(wkt, 4326) AS geog_b")
      val joined = a.join(broadcast(b), expr("ST_DWithin(geog_a, geog_b, 200000.0)"))
      assert(planUsesBroadcastIndexJoin(joined))
      assert(joined.count() === 1)
    }

    it("filters out NULL geographies on either side from the inner join") {
      import sparkSession.implicits._
      val a = Seq((0, "POINT(0 0)"), (1, "POINT(1 0)"), (98, null))
        .toDF("id_a", "wkt")
        .selectExpr("id_a", "ST_GeogFromWKT(wkt, 4326) AS geog_a")
      val b = Seq((10, "POINT(0 0)"), (11, "POINT(1 0)"), (99, null))
        .toDF("id_b", "wkt")
        .selectExpr("id_b", "ST_GeogFromWKT(wkt, 4326) AS geog_b")
      val joined = a.join(broadcast(b), expr("ST_DWithin(geog_a, geog_b, 1000.0)"))
      assert(planUsesBroadcastIndexJoin(joined))
      val pairs = joined
        .selectExpr("id_a", "id_b")
        .collect()
        .map(r => (r.getInt(0), r.getInt(1)))
        .toSet
      assert(pairs === Set((0, 10), (1, 11)))
    }

    it("LEFT OUTER preserves stream rows whose geography is NULL") {
      import sparkSession.implicits._
      val a = Seq((0, "POINT(0 0)"), (1, "POINT(1 0)"), (98, null))
        .toDF("id_a", "wkt")
        .selectExpr("id_a", "ST_GeogFromWKT(wkt, 4326) AS geog_a")
      val b = Seq((10, "POINT(0 0)"), (11, "POINT(1 0)"))
        .toDF("id_b", "wkt")
        .selectExpr("id_b", "ST_GeogFromWKT(wkt, 4326) AS geog_b")
      val joined = a.join(broadcast(b), expr("ST_DWithin(geog_a, geog_b, 1000.0)"), "left_outer")
      assert(planUsesBroadcastIndexJoin(joined))
      // 2 matches + 1 NULL stream row preserved with NULL right side.
      assert(joined.count() === 3)
      val nullRightIds = joined
        .where("id_b IS NULL")
        .selectExpr("id_a")
        .collect()
        .map(_.getInt(0))
        .toSet
      assert(nullRightIds === Set(98))
    }

    it("rejects ST_DWithin(geog, geog, dist, useSpheroid) at analysis time") {
      // The 4-arg ST_DWithin is geometry-only; passing Geography arguments fails at
      // analysis time with a DATATYPE_MISMATCH before the planner runs. There is no
      // Geography overload of the 4-arg form because Geography is always spheroidal.
      val ex = intercept[Throwable] {
        pointsADf
          .join(broadcast(pointsBDf), expr("ST_DWithin(geog_a, geog_b, 1000.0, true)"))
          .queryExecution
          .sparkPlan
      }
      val msg = Iterator
        .iterate[Throwable](ex)(t => if (t == null) null else t.getCause)
        .takeWhile(_ != null)
        .map(_.getMessage)
        .mkString(" | ")
      // Normalize for cross-version stability: assert on either the stable Spark
      // error class (`DATATYPE_MISMATCH`) or the human-readable text.
      val normalizedMsg = msg.toLowerCase(java.util.Locale.ROOT)
      assert(
        normalizedMsg.contains("st_dwithin") &&
          (normalizedMsg.contains("datatype_mismatch") ||
            normalizedMsg.contains("data type mismatch")),
        s"expected analysis-time DATATYPE_MISMATCH on st_dwithin; got: $msg")
    }
  }

  // ---- NULL geography & empty-input coverage for the non-distance predicates ----
  //
  // The relation refiner path (ST_Within / ST_Intersects / ST_Equals) shares the
  // non-distance stream-shape constructor in BroadcastIndexJoinExec, so one test
  // per predicate is sufficient for NULL filtering; empty inputs are covered once
  // per direction (build / stream) since they exercise the same broadcast index
  // build code path regardless of predicate.

  private lazy val polygonGeogDfWithNulls = {
    import sparkSession.implicits._
    Seq(
      (0, "POLYGON((0 0, 1 0, 1 1, 0 1, 0 0))"),
      (1, "POLYGON((1 1, 2 1, 2 2, 1 2, 1 1))"),
      (99, null) // NULL geography on the build side
    ).toDF("poly_id", "wkt")
      .selectExpr("poly_id", "ST_GeogFromWKT(wkt, 4326) AS poly_geog")
  }

  private lazy val pointGeogDfWithNulls = {
    import sparkSession.implicits._
    Seq(
      (0, "POINT(0.5 0.5)"), // matches polygon 0
      (1, "POINT(1.5 1.5)"), // matches polygon 1
      (98, null) // NULL geography on the stream side
    ).toDF("pt_id", "wkt")
      .selectExpr("pt_id", "ST_GeogFromWKT(wkt, 4326) AS pt_geog")
  }

  private lazy val emptyPolygonGeogDf = {
    import sparkSession.implicits._
    Seq
      .empty[(Int, String)]
      .toDF("poly_id", "wkt")
      .selectExpr("poly_id", "ST_GeogFromWKT(wkt, 4326) AS poly_geog")
  }

  private lazy val emptyPointGeogDf = {
    import sparkSession.implicits._
    Seq
      .empty[(Int, String)]
      .toDF("pt_id", "wkt")
      .selectExpr("pt_id", "ST_GeogFromWKT(wkt, 4326) AS pt_geog")
  }

  describe("Geography broadcast spatial join (NULL geographies and empty inputs)") {

    it("ST_Within: NULL geographies on either side are filtered from inner join") {
      val joined = pointGeogDfWithNulls.join(
        broadcast(polygonGeogDfWithNulls),
        expr("ST_Within(pt_geog, poly_geog)"))
      assert(planUsesBroadcastIndexJoin(joined))
      val pairs = joined
        .selectExpr("poly_id", "pt_id")
        .collect()
        .map(r => (r.getInt(0), r.getInt(1)))
        .toSet
      assert(pairs === Set((0, 0), (1, 1)))
    }

    it("ST_Intersects: NULL geographies on either side are filtered from inner join") {
      val joined = pointGeogDfWithNulls.join(
        broadcast(polygonGeogDfWithNulls),
        expr("ST_Intersects(poly_geog, pt_geog)"))
      assert(planUsesBroadcastIndexJoin(joined))
      assert(joined.count() === 2)
    }

    it("ST_Equals: NULL geographies on either side are filtered from inner join") {
      import sparkSession.implicits._
      val left = Seq((0, "POINT(0 0)"), (1, "POINT(1 1)"), (98, null))
        .toDF("id_l", "wkt")
        .selectExpr("id_l", "ST_GeogFromWKT(wkt, 4326) AS geog_l")
      val right = Seq((10, "POINT(0 0)"), (11, "POINT(1 1)"), (99, null))
        .toDF("id_r", "wkt")
        .selectExpr("id_r", "ST_GeogFromWKT(wkt, 4326) AS geog_r")
      val joined = left.join(broadcast(right), expr("ST_Equals(geog_l, geog_r)"))
      assert(planUsesBroadcastIndexJoin(joined))
      val pairs = joined
        .selectExpr("id_l", "id_r")
        .collect()
        .map(r => (r.getInt(0), r.getInt(1)))
        .toSet
      assert(pairs === Set((0, 10), (1, 11)))
    }

    it("LEFT OUTER preserves stream rows with NULL geography (ST_Within)") {
      val joined = pointGeogDfWithNulls.join(
        broadcast(polygonGeogDfWithNulls),
        expr("ST_Within(pt_geog, poly_geog)"),
        "left_outer")
      assert(planUsesBroadcastIndexJoin(joined))
      assert(joined.count() === 3)
      val nullPolyIds = joined
        .where("poly_id IS NULL")
        .selectExpr("pt_id")
        .collect()
        .map(_.getInt(0))
        .toSet
      assert(nullPolyIds === Set(98))
    }

    // An empty geography matches nothing, as an empty geometry has no envelope in a planar index.
    def geographies(id: String, geog: String, rows: (Int, String)*) = {
      import sparkSession.implicits._
      rows.toDF(id, "wkt").selectExpr(id, s"ST_GeogFromWKT(wkt, 4326) AS $geog")
    }

    it("ST_DWithin: empty geographies on either side are filtered from inner join") {
      val a = geographies(
        "id_a",
        "geog_a",
        (0, "POINT(0 0)"),
        (1, "POINT(1 0)"),
        (96, "POINT EMPTY"),
        (97, "LINESTRING EMPTY"))
      val b = geographies(
        "id_b",
        "geog_b",
        (10, "POINT(0 0)"),
        (11, "POINT(1 0)"),
        (98, "POINT EMPTY"),
        (99, "POLYGON EMPTY"))
      val joined = a.join(broadcast(b), expr("ST_DWithin(geog_a, geog_b, 1000.0)"))
      assert(planUsesBroadcastIndexJoin(joined))
      val pairs = joined
        .selectExpr("id_a", "id_b")
        .collect()
        .map(r => (r.getInt(0), r.getInt(1)))
        .toSet
      assert(pairs === Set((0, 10), (1, 11)))
    }

    it("ST_Intersects: empty geographies on either side are filtered from inner join") {
      val points = geographies(
        "pt_id",
        "pt_geog",
        (0, "POINT(0.5 0.5)"),
        (96, "POINT EMPTY"),
        (97, "MULTIPOINT EMPTY"))
      val polygons = geographies(
        "poly_id",
        "poly_geog",
        (0, "POLYGON((0 0, 1 0, 1 1, 0 1, 0 0))"),
        (98, "POLYGON EMPTY"),
        (99, "POINT EMPTY"))
      val joined = points.join(broadcast(polygons), expr("ST_Intersects(poly_geog, pt_geog)"))
      assert(planUsesBroadcastIndexJoin(joined))
      val pairs = joined
        .selectExpr("poly_id", "pt_id")
        .collect()
        .map(r => (r.getInt(0), r.getInt(1)))
        .toSet
      assert(pairs === Set((0, 0)))
    }

    it("LEFT OUTER preserves stream rows whose geography is empty (ST_DWithin)") {
      val a = geographies(
        "id_a",
        "geog_a",
        (0, "POINT(0 0)"),
        (96, "POINT EMPTY"),
        (97, "LINESTRING EMPTY"))
      val b = geographies("id_b", "geog_b", (10, "POINT(0 0)"), (98, "POINT EMPTY"))
      val joined = a.join(broadcast(b), expr("ST_DWithin(geog_a, geog_b, 1000.0)"), "left_outer")
      assert(planUsesBroadcastIndexJoin(joined))
      assert(joined.count() === 3)
      val nullRightIds = joined
        .where("id_b IS NULL")
        .selectExpr("id_a")
        .collect()
        .map(_.getInt(0))
        .toSet
      assert(nullRightIds === Set(96, 97))
    }

    // Empty-input tests do NOT assert planUsesBroadcastIndexJoin: when one side of the
    // join is statically empty, Spark's logical optimizer (PropagateEmptyRelation /
    // ReplaceEmptyRelation) replaces the join with a LocalRelation/EmptyRelation
    // before the spatial-join strategy runs, so there is no BroadcastIndexJoinExec
    // to assert on. The intent of these tests is correctness, not plan shape.

    it("Empty broadcast side: inner join returns 0 rows") {
      val joined =
        pointGeogDf.join(broadcast(emptyPolygonGeogDf), expr("ST_Within(pt_geog, poly_geog)"))
      assert(joined.count() === 0)
    }

    it("Empty broadcast side: LEFT OUTER preserves all stream rows with NULL right side") {
      val joined = pointGeogDf.join(
        broadcast(emptyPolygonGeogDf),
        expr("ST_Within(pt_geog, poly_geog)"),
        "left_outer")
      assert(joined.count() === 6)
      assert(joined.where("poly_id IS NULL").count() === 6)
    }

    it("Empty stream side: inner join returns 0 rows") {
      val joined =
        emptyPointGeogDf.join(broadcast(polygonGeogDf), expr("ST_Intersects(poly_geog, pt_geog)"))
      assert(joined.count() === 0)
    }
  }
}
