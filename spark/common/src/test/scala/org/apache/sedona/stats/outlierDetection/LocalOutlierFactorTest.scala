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
    // expected pulled from sklearn.neighbors.LocalOutlierFactor with n_neighbors=4 and
    // metric="haversine", on the latitudes and longitudes in radians
    sparkSession.createDataFrame(
      Seq(
        GeoPoint(0, Some(1.6), Some(70.889), 1.0660878184129703),
        GeoPoint(1, Some(3.826), Some(71.585), 1.1299336929554236),
        GeoPoint(2, Some(3.879), Some(70.074), 1.3027911378746695),
        GeoPoint(3, Some(2.907), Some(70.466), 1.177341219525584),
        GeoPoint(4, Some(1.1), Some(71.986), 1.0859940441192304),
        GeoPoint(5, Some(0.302), Some(70.611), 0.956384087122055),
        GeoPoint(6, Some(3.952), Some(71.929), 1.0552297390686864),
        GeoPoint(7, Some(0.057), Some(71.764), 1.0050190023549246),
        GeoPoint(8, Some(0.852), Some(71.918), 1.043119185233421),
        GeoPoint(9, Some(0.292), Some(71.229), 0.9445050875771731),
        GeoPoint(10, Some(0.088), Some(71.072), 0.9136688199463177),
        GeoPoint(11, Some(6.0), Some(71.0), 1.095941930662117)))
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
        result.filter(f.abs(f.col("expected_lof") - f.col("lof")) < 1e-8).count() == 12,
        lofById(result))
      // In the plane, in degrees, the same coordinates give other neighbors
      val planar = lofById(LocalOutlierFactor.localOutlierFactor(get_planar_data(), 4))
      val pointTwo = planar.find(_._1 == 2).get._2
      assert(math.abs(pointTwo - 1.3027911378746695) > 0.1, planar)
    }

    it("finds a geography column by default") {
      val result = LocalOutlierFactor.localOutlierFactor(get_geography_data(), 4)
      assert(
        result.filter(f.abs(f.col("expected_lof") - f.col("lof")) < 1e-8).count() == 12,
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
