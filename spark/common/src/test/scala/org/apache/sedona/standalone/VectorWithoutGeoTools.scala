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
package org.apache.sedona.standalone

import org.apache.sedona.core.enums.IndexType
import org.apache.sedona.core.spatialOperator.{KNNQuery, RangeQuery, SpatialPredicate}
import org.apache.sedona.core.spatialRDD.PointRDD
import org.apache.spark.sql.SparkSession
import org.locationtech.jts.geom.{Coordinate, GeometryFactory}

/** Run with spark-submit and the shaded jar, outside Maven's GeoTools test classpath. */
object VectorWithoutGeoTools {
  def main(args: Array[String]): Unit = {
    val loader = Thread.currentThread().getContextClassLoader
    require(loader.getResource("org/geotools/referencing/CRS.class") == null)
    val spark = SparkSession.builder().getOrCreate()
    try {
      spark
        .sql("SELECT ST_Point(CAST(id AS DOUBLE), 0D) AS p FROM range(10)")
        .createOrReplaceTempView("points")
      assert(
        spark
          .sql("SELECT * FROM points a JOIN points b ON ST_Intersects(a.p, b.p)")
          .count() == 10)
      assert(
        spark
          .sql("""WITH geogs AS (SELECT ST_GeomToGeography(ST_SetSRID(p, 4326)) AS g FROM points)
          |SELECT * FROM geogs a JOIN geogs b ON ST_Intersects(ST_Buffer(a.g, 100D), b.g)""".stripMargin)
          .count() == 10)

      // The line must exceed the vertex limit to exercise clipping.
      val parts = spark.sql("""SELECT ST_SubDivideExplode(
          |  ST_GeomFromWKT('LINESTRING (0 0, 1 1, 2 0, 3 1, 4 0, 5 1)'), 5) AS part""".stripMargin)
      assert(parts.count() > 1)

      val shapes = spark.read
        .format("shapefile")
        .load("spark/common/src/test/resources/shapefiles/datatypes")
      assert(shapes.filter("ST_SRID(geometry) = 4269").count() == 9)

      val factory = new GeometryFactory()
      val origin = factory.createPoint(new Coordinate(0, 0))
      val query = factory.createPoint(new Coordinate(1, 1))
      val rdd = new PointRDD(spark.sparkContext.parallelize(Seq(origin, query)).toJavaRDD())
      assert(KNNQuery.SpatialKnnQuery(rdd, query, 1, false).get(0).equalsExact(query))

      rdd.CRSTransform("EPSG:4326", "EPSG:3857")
      rdd.buildIndex(IndexType.RTREE, false)
      val nearest = KNNQuery.SpatialKnnQuery(rdd, query, 1, true).get(0)
      assert(math.abs(nearest.getX - 111319.49) < 0.01)
      assert(
        RangeQuery.SpatialRangeQuery(rdd, query, SpatialPredicate.INTERSECTS, true).count() == 1)
    } finally {
      spark.stop()
    }
  }
}
