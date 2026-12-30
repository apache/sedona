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
package org.apache.spark.sql.sedona_sql.expressions

import org.apache.sedona.sql.TestBaseScala

class StrictExpressionSuite extends TestBaseScala {
  it("propagates nullable GeoJSON inputs without losing valid rows") {
    val rows = sparkSession
      .sql("""
      |SELECT ST_AsText(ST_GeomFromGeoJSON(json)), ST_GeomFromGeoJSON(json) IS NULL
      |FROM (SELECT id, CASE WHEN id = 1 THEN '{"type":"Point","coordinates":[1,2]}' END AS json
      |      FROM range(2)) ORDER BY id
      |""".stripMargin)
      .collect()
    assert(rows(0).isNullAt(0) && rows(0).getBoolean(1))
    assert(rows(1).getString(0) == "POINT (1 2)" && !rows(1).getBoolean(1))
  }

  it("distinguishes omitted WKB SRIDs and validation flags from explicit nulls") {
    val rows = sparkSession
      .sql("""
      |SELECT ST_PointFromWKB(p, n), ST_LineFromWKB(l, n), ST_LinestringFromWKB(l, n),
      |       ST_IsValidDetail(ST_Point(1, 2), n),
      |       ST_SRID(ST_PointFromWKB(p)), ST_IsValidDetail(ST_Point(1, 2)).valid
      |FROM (SELECT id, CASE WHEN id = 1 THEN 0 END AS n,
      |             ST_AsBinary(ST_Point(1, 2)) AS p,
      |             ST_AsBinary(ST_GeomFromWKT('LINESTRING (0 0, 2 2)')) AS l
      |      FROM range(2)) ORDER BY id
      |""".stripMargin)
      .collect()
    assert((0 until 4).forall(rows(0).isNullAt))
    assert(rows(0).getInt(4) == 0 && rows(0).getBoolean(5))
    assert(!rows(1).anyNull)
  }

  it("checks null arguments before generating points or exploding a subdivision") {
    val data = """
      |FROM (SELECT id, CASE WHEN id = 1 THEN 8 END AS n,
      |             ST_GeomFromWKT('POLYGON ((0 0, 0 1, 1 1, 1 0, 0 0))') AS geom
      |      FROM range(2))
      |""".stripMargin
    val points = sparkSession
      .sql(s"""SELECT ST_GeneratePoints(geom, n), ST_GeneratePoints(geom, 1, n),
         |       ST_GeneratePoints(CASE WHEN id = 1 THEN geom END, 1)
         |$data ORDER BY id""".stripMargin)
      .collect()
    assert(points(0).toSeq.forall(_ == null))
    assert(!points(1).anyNull)
    val parts = sparkSession.sql(s"SELECT id, ST_SubDivideExplode(geom, n) $data").collect()
    assert(parts.map(_.getLong(0)).toSeq == Seq(1L))
  }

  it("keeps a null raster array length or value distinct from zero") {
    val rows = sparkSession
      .sql("""
      |SELECT RS_Array(n, 0D), RS_Array(1, v), RS_Array(n, v) IS NULL
      |FROM (SELECT id, CASE WHEN id = 1 THEN 1 END AS n,
      |             CASE WHEN id = 1 THEN 0D END AS v FROM range(2)) ORDER BY id
      |""".stripMargin)
      .collect()
    assert(rows(0).isNullAt(0) && rows(0).isNullAt(1) && rows(0).getBoolean(2))
    assert(rows(1).getSeq[Double](0) == Seq(0.0))
    assert(rows(1).getSeq[Double](1) == Seq(0.0))
    assert(!rows(1).getBoolean(2))
  }

  it("propagates null raster arguments before invoking pixel and statistics functions") {
    val rows = sparkSession
      .sql("""
      |SELECT RS_PixelAsPoints(r, band), RS_PixelAsPolygons(r, band), RS_PixelAsCentroids(r, band),
      |       RS_SummaryStatsAll(r, band), RS_SummaryStatsAll(r, 1, flag),
      |       RS_ZonalStatsAll(r, roi, band), RS_ZonalStatsAll(r, roi, 1, flag),
      |       RS_ZonalStatsAll(r, roi, 1, false, flag),
      |       RS_ZonalStatsAll(r, roi, 1, false, true, flag),
      |       RS_ZonalStatsAll(r, CASE WHEN id = 1 THEN roi END),
      |       RS_SummaryStatsAll(r).count
      |FROM (SELECT id, CASE WHEN id = 1 THEN 1 END AS band,
      |             CASE WHEN id = 1 THEN true END AS flag,
      |             RS_MakeEmptyRaster(1, 1, 1, 0.0, 1.0, 1.0) AS r,
      |             ST_GeomFromWKT('POLYGON ((0 0, 0 1, 1 1, 1 0, 0 0))') AS roi
      |      FROM range(2)) ORDER BY id
      |""".stripMargin)
      .collect()
    assert((0 until 10).forall(rows(0).isNullAt))
    assert(rows(0).getDouble(10) == 1.0)
    assert(!rows(1).anyNull)
  }
}
