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

import org.apache.sedona.spark.SedonaContext
import org.apache.sedona.sql.TestBaseScala
import org.apache.spark.sql.sedona_sql.expressions.st_constructors.ST_MakePoint
import org.apache.spark.sql.{DataFrame, SparkSession, functions => f}

class LocalOutlierFactorTest extends TestBaseScala {

  case class Point(id: Int, x: Double, y: Double, expected_lof: Double)

  def get_data(session: SparkSession = sparkSession): DataFrame = {
    // expected pulled from sklearn.neighbors.LocalOutlierFactor
    session
      .createDataFrame(
        Seq(
          Point(0, 2.0, 2.0, 0.8747092756023607),
          Point(1, 2.0, 3.0, 0.9460678118688717),
          Point(2, 3.0, 3.0, 1.0797104443580348),
          Point(3, 3.0, 2.0, 1.0517766952923475),
          Point(4, 3.0, 1.0, 1.0797104443580348),
          Point(5, 2.0, 1.0, 0.9460678118688719),
          Point(6, 1.0, 1.0, 1.0797104443580348),
          Point(7, 1.0, 2.0, 1.0517766952923475),
          Point(8, 1.0, 3.0, 1.0797104443580348),
          Point(9, 0.0, 2.0, 1.0517766952923475),
          Point(10, 4.0, 2.0, 1.0517766952923475)))
      .withColumn("geometry", ST_MakePoint("x", "y"))
      .drop("x", "y")
  }

  case class GeoPoint(id: Int, lon: Option[Double], lat: Option[Double], expected_lof: Double)

  /**
   * Points between 70 and 72 degrees north, where a degree of longitude is about a third as long
   * as a degree of latitude.
   */
  def geography_points(): DataFrame = {
    // expected pulled from sklearn.neighbors.LocalOutlierFactor with n_neighbors=4, on great-circle
    // distances in meters (haversine_distances of the latitudes and longitudes in radians, times
    // 6371008). Distances in radians would not do: the 1e-10 that the factor adds to the mean
    // reachability distance shifts it by about 1e-9 at that scale.
    sparkSession.createDataFrame(
      Seq(
        GeoPoint(0, Some(1.6), Some(70.889), 1.0660878190244523),
        GeoPoint(1, Some(3.826), Some(71.585), 1.1299336938821118),
        GeoPoint(2, Some(3.879), Some(70.074), 1.302791139998935),
        GeoPoint(3, Some(2.907), Some(70.466), 1.1773412210168606),
        GeoPoint(4, Some(1.1), Some(71.986), 1.0859940448373513),
        GeoPoint(5, Some(0.302), Some(70.611), 0.9563840869203484),
        GeoPoint(6, Some(3.952), Some(71.929), 1.0552297395404129),
        GeoPoint(7, Some(0.057), Some(71.764), 1.0050190024503565),
        GeoPoint(8, Some(0.852), Some(71.918), 1.0431191856156956),
        GeoPoint(9, Some(0.292), Some(71.229), 0.9445050871833489),
        GeoPoint(10, Some(0.088), Some(71.072), 0.9136688193163266),
        GeoPoint(11, Some(6.0), Some(71.0), 1.0959419312160101)))
  }

  private val geographyOfPoint = "ST_GeomToGeography(ST_SetSRID(ST_MakePoint(lon, lat), 4326))"

  def get_geography_data(points: DataFrame = geography_points()): DataFrame =
    points.withColumn("geog", f.expr(geographyOfPoint)).drop("lon", "lat")

  def get_planar_data(points: DataFrame = geography_points()): DataFrame =
    points.withColumn("geometry", f.expr("ST_MakePoint(lon, lat)")).drop("lon", "lat")

  private def lofById(result: DataFrame): Seq[(Int, Double)] =
    result
      .select("id", "lof")
      .collect()
      .map(row => (row.getInt(0), row.getDouble(1)))
      .sortBy(_._1)

  describe("LocalOutlierFactor") {
    it("returns correct results") {
      val resultDf = LocalOutlierFactor.localOutlierFactor(get_data(), 4)
      assert(resultDf.count() == 11)
      assert(
        resultDf
          .filter(f.abs(f.col("expected_lof") - f.col("lof")) < .00000001)
          .count() == 11)
    }

    it("ranks and measures geographies on the sphere") {
      val result =
        LocalOutlierFactor.localOutlierFactor(get_geography_data(), 4, geometry = "geog")
      assert(result.count() == 12)
      assert(
        result.filter(f.abs(f.col("expected_lof") - f.col("lof")) < 1e-9).count() == 12,
        lofById(result))
      // In the plane, in degrees, the same coordinates give other neighbors
      val planar = lofById(LocalOutlierFactor.localOutlierFactor(get_planar_data(), 4))
      val pointTwo = planar.find(_._1 == 2).get._2
      assert(math.abs(pointTwo - 1.302791139998935) > 0.1, planar)
    }

    it("finds a geography column by default") {
      val result = LocalOutlierFactor.localOutlierFactor(get_geography_data(), 4)
      assert(
        result.filter(f.abs(f.col("expected_lof") - f.col("lof")) < 1e-9).count() == 12,
        lofById(result))
      // With a geometry and a geography column, the one named geometry is used
      val withBoth = geography_points()
        .withColumn("geometry", f.expr("ST_MakePoint(lon, lat)"))
        .withColumn("geog", f.expr(geographyOfPoint))
        .drop("lon", "lat")
      val byDefault = lofById(LocalOutlierFactor.localOutlierFactor(withBoth, 4))
      val byName =
        lofById(LocalOutlierFactor.localOutlierFactor(withBoth, 4, geometry = "geometry"))
      // Spark may sum in another order, so compare to the last few bits
      assert(byDefault.map(_._1) == byName.map(_._1))
      assert(
        byDefault.zip(byName).forall { case ((_, a), (_, b)) => math.abs(a - b) < 1e-9 },
        (byDefault, byName))
      val exception = intercept[IllegalArgumentException] {
        LocalOutlierFactor.localOutlierFactor(withBoth.withColumnRenamed("geometry", "shape"), 4)
      }
      assert(exception.getMessage.contains("Multiple"), exception.getMessage)
    }

    it("takes a geography next to a column named geometry") {
      // The usual way to a geography: keep the geometry, and add its geography next to it
      val data = geography_points()
        .withColumn("geometry", f.expr("ST_MakePoint(lon, lat)"))
        .withColumn("geog", f.expr(geographyOfPoint))
        .drop("lon", "lat")
      val result = LocalOutlierFactor.localOutlierFactor(data, 4, geometry = "geog")
      assert(result.columns.toSeq == data.columns.toSeq :+ "lof")
      assert(
        result.filter(f.abs(f.col("expected_lof") - f.col("lof")) < 1e-9).count() == 12,
        lofById(result))
    }

    it("takes k neighbors when more than k + 1 rows are at distance zero") {
      // The polygon contains the five points, so with itself six rows are at distance zero from
      // it, more than the k + 1 that the join asks for. Whichever two points it takes, its factor
      // is one of these, computed from the distances by the definition of the factor.
      val shapes = sparkSession
        .createDataFrame(
          Seq(
            (0, "POLYGON ((0 0, 10 0, 10 10, 0 10, 0 0))"),
            (1, "POINT (1 1)"),
            (2, "POINT (2 5)"),
            (3, "POINT (8 8)"),
            (4, "POINT (9 2)"),
            (5, "POINT (4 9.5)")))
        .toDF("id", "wkt")
      // With ties, the polygon takes all five points, and its factor is the last value
      val cases = Seq(
        (
          "ST_GeomFromWKT(wkt)",
          Seq(1.9999999999514928, 1.9999999999531834, 2.000629334556228, 2.063089895438711,
            2.0765605007720906),
          2.0450909009150133),
        // Great-circle distances in meters
        (
          "ST_GeomToGeography(ST_SetSRID(ST_GeomFromWKT(wkt), 4326))",
          Seq(1.9999999999999996, 2.0003197850749856, 2.066811882486897, 2.076551480935106),
          2.046080938743032))
      cases.foreach { case (shape, factors, withTies) =>
        val data = shapes.withColumn("shape", f.expr(shape)).drop("wkt")
        def factorOfPolygon(): (Double, Seq[(Int, Double)]) = {
          val result = lofById(LocalOutlierFactor.localOutlierFactor(data, 2, geometry = "shape"))
          assert(result.length == 6, result)
          (result.find(_._1 == 0).get._2, result)
        }
        val (polygon, result) = factorOfPolygon()
        assert(factors.exists(factor => math.abs(factor - polygon) < 1e-9), (shape, result))
        // The join also finds ties where the session asks for them, and all of them are kept
        withConf(Map("spark.sedona.join.knn.includeTieBreakers" -> "true")) {
          val (polygon, result) = factorOfPolygon()
          assert(math.abs(withTies - polygon) < 1e-9, (shape, result))
        }
      }
    }

    it("follows the tie setting of the session of the dataframe") {
      // The session that the caller has active asks for no ties, and that of the dataframe does
      val withTies = sparkSession.newSession()
      withTies.conf.set("spark.sedona.join.knn.includeTieBreakers", "true")
      SedonaContext.create(withTies)
      try {
        val data = get_data(withTies)
        SparkSession.setActiveSession(sparkSession)
        val result = lofById(LocalOutlierFactor.localOutlierFactor(data, 4))
        val expected =
          lofById(LocalOutlierFactor.localOutlierFactor(get_data(), 4, handleTies = true))
        val withoutTies = lofById(LocalOutlierFactor.localOutlierFactor(get_data(), 4))
        assert(expected != withoutTies)
        assert(result.map(_._1) == expected.map(_._1))
        assert(
          result.zip(expected).forall { case ((_, a), (_, b)) => math.abs(a - b) < 1e-9 },
          (result, expected))
      } finally {
        SparkSession.setActiveSession(sparkSession)
      }
    }

    it("leaves out a NULL geography as it leaves out a NULL geometry") {
      val withNull =
        geography_points().union(sparkSession.createDataFrame(Seq(GeoPoint(12, None, None, 0.0))))
      val geographyIds =
        lofById(LocalOutlierFactor.localOutlierFactor(get_geography_data(withNull), 4)).map(_._1)
      val geometryIds =
        lofById(LocalOutlierFactor.localOutlierFactor(get_planar_data(withNull), 4)).map(_._1)
      assert(geographyIds == geometryIds)
    }

    it(
      "rejects a column that is neither a geometry nor a geography and leaves the tie setting as it was") {
      val data = get_data().withColumn("label", f.lit("a"))
      val tieSetting = "spark.sedona.join.knn.includeTieBreakers"
      withConf(Map(tieSetting -> "false")) {
        val exception = intercept[IllegalArgumentException] {
          LocalOutlierFactor.localOutlierFactor(data, 4, geometry = "label", handleTies = true)
        }
        assert(exception.getMessage.contains("label"), exception.getMessage)
        assert(sparkSession.conf.get(tieSetting) == "false")
      }
    }

    it("rejects a name that matches no column and leaves the tie setting as it was") {
      // A name that matches no column renames none, and the column named geometry would be used
      val data = get_data()
        .withColumnRenamed("geometry", "shape")
        .withColumn("geometry", f.expr("ST_GeomToGeography(ST_SetSRID(shape, 4326))"))
      val tieSetting = "spark.sedona.join.knn.includeTieBreakers"
      withConf(Map(tieSetting -> "false")) {
        val exception = intercept[IllegalArgumentException] {
          LocalOutlierFactor.localOutlierFactor(data, 4, geometry = "shap", handleTies = true)
        }
        assert(exception.getMessage.contains("shap"), exception.getMessage)
        assert(sparkSession.conf.get(tieSetting) == "false")
      }
    }

    it("checks the column that Spark renames in a dataframe of another session") {
      // The session of the dataframe tells Shape and shape apart, and the active session does
      // not. Which of the two decides is up to the version of Spark, so ask Spark.
      val caseSensitive = sparkSession.newSession()
      caseSensitive.conf.set("spark.sql.caseSensitive", "true")
      SedonaContext.create(caseSensitive)
      try {
        val data = get_data(caseSensitive)
          .withColumnRenamed("geometry", "shape")
          .select(f.lit("a").as("Shape"), f.col("*"))
        SparkSession.setActiveSession(sparkSession)
        val renamed =
          data.withColumnRenamed("shape", "__renamed").schema.fieldNames.count(_ == "__renamed")
        if (renamed == 1) {
          val result = LocalOutlierFactor.localOutlierFactor(data, 4, geometry = "shape")
          assert(result.count() == 11)
        } else {
          val exception = intercept[IllegalArgumentException] {
            LocalOutlierFactor.localOutlierFactor(data, 4, geometry = "shape")
          }
          assert(exception.getMessage.contains("more than one"), exception.getMessage)
        }
      } finally {
        SparkSession.setActiveSession(sparkSession)
      }
    }
  }
}
