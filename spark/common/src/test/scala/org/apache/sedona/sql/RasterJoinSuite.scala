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

import org.apache.sedona.common.raster.{RasterConstructors, RasterEditors, RasterPredicates}
import org.apache.sedona.common.raster.serde.CRSSerializer
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.sedona_sql.strategy.join.{BroadcastIndexJoinExec, DistanceJoinExec, RangeJoinExec}
import org.geotools.coverage.grid.GridCoverage2D
import org.locationtech.jts.geom.Geometry
import org.locationtech.jts.io.WKTReader
import org.scalatest.prop.TableDrivenPropertyChecks

import java.nio.file.Files

class RasterJoinSuite extends TestBaseScala with TableDrivenPropertyChecks {

  private val spatialJoinPartitionSideConfKey = "sedona.join.spatitionside"

  // The plans of a join of `a` with `b`: a name, the configuration and the hint
  private val plansOfAJoin: Seq[(String, Map[String, String], String)] = Seq(
    ("left side as dominant side", Map(spatialJoinPartitionSideConfKey -> "left"), ""),
    ("right side as dominant side", Map(spatialJoinPartitionSideConfKey -> "right"), ""),
    ("broadcast left", Map.empty[String, String], "/*+ BROADCAST(a) */"),
    ("broadcast right", Map.empty[String, String], "/*+ BROADCAST(b) */"))

  private val rasters: Seq[(GridCoverage2D, Int)] = Seq(
    // Japan
    makeRaster(774, 787, 301485, 4106715, 300, 32654),
    // US
    makeRaster(751, 742, 332385, 4258815, 300, 32610),
    // China
    makeRaster(1098, 1098, 399960, 4100040, 100, 32649),
    // Europe
    makeRaster(100, 100, 5418900, 4440600, 1000, 3035),
    // Crossing the anti-meridian
    makeRaster(428, 419, 306210, 7840890, 600, 32601),
    // Covering the north pole
    makeRaster(256, 256, -345000.000, 345000.000, 2000, 3996)).zipWithIndex

  private val geometries: Seq[(Geometry, Int)] = Seq(
    // Containing the raster in Japan
    makeGeometry(
      """Polygon ((15446517.35428962484002113 4497568.35138410236686468,
        |15363592.98878422006964684 4155302.09768042247742414,
        |15848131.43820795789361 4070751.76422393182292581,
        |15871707.97349870949983597 4495942.38343301601707935,
        |15446517.35428962484002113 4497568.35138410236686468))
        |""".stripMargin,
      3857),

    // Within the raster in US
    makeGeometry(
      """Polygon ((-123.82577135452658013 37.61258454574337406,
        |-123.92028577870047457 37.24286636670893103,
        |-123.19217465913880005 37.48769634283748786,
        |-123.82577135452658013 37.61258454574337406))
        |""".stripMargin,
      4326),

    // Intersects with the raster in China
    makeGeometry(
      """Polygon ((365263.47518765379209071 4063668.33383210469037294,
        |399451.69224443659186363 3941531.93014299822971225,
        |460336.44393422664143145 4039658.63395863398909569,
        |365263.47518765379209071 4063668.33383210469037294))
        |""".stripMargin,
      32649),
    makeGeometry(
      """Polygon ((365263.47518765379209071 4063668.33383210469037294,
        |399451.69224443659186363 3941531.93014299822971225,
        |460336.44393422664143145 4039658.63395863398909569,
        |365263.47518765379209071 4063668.33383210469037294))
        |""".stripMargin,
      32649),

    // Within the raster in Europe. EPSG:3035 is in northing/easting axis order.
    makeGeometry("POINT (5484765 4366950)", 3035),
    // The same point in WGS84 lon/lat order
    makeGeometry("POINT (31.69291306160833 60.778101471493095)", 4326),

    // Intersects with the raster crossing the anti-meridian
    makeGeometry(
      """Polygon ((19881508.42966464906930923 11095342.82182723470032215,
        |19721217.12711662799119949 11011121.96794607117772102,
        |19704916.31668801605701447 10649787.33677849918603897,
        |20033649.32699836418032646 10611752.11244506947696209,
        |20020065.31830785423517227 10978520.34708884730935097,
        |19881508.42966464906930923 11095342.82182723470032215))""".stripMargin,
      3857),
    makeGeometry(
      """Polygon ((480448.66039875813294202 7820337.926456643268466,
        |439091.24477483704686165 7744293.64611588511615992,
        |463772.2831310480250977 7678255.19213575311005116,
        |549155.33474172384012491 7620888.45433483086526394,
        |659219.42470861051697284 7688261.01849637925624847,
        |582508.08927714405581355 7840349.57917789556086063,
        |480448.66039875813294202 7820337.926456643268466))""".stripMargin,
      32601),
    makeGeometry(
      """Polygon ((-179.79160719945980418 72.40167640805925942,
        |-179.88457658759955393 67.24187536630319073,
        |-177.60682657817568497 67.35808710147787792,
        |-179.79160719945980418 72.40167640805925942))
        |""".stripMargin,
      4326),
    // Contains the raster crossing the anti-meridian
    makeGeometry(
      """Polygon ((228229.14750097354408354 7980499.11379990447312593,
        |166496.77378122112713754 7523416.85732173826545477,
        |760178.32529883971437812 7453803.75504201743751764,
        |810089.60617863957304507 7954230.01860001031309366,
        |228229.14750097354408354 7980499.11379990447312593))
        |""".stripMargin,
      32601),

    // Within the raster crossing the anti-meridian
    makeGeometry(
      """Polygon ((400291.72106028313282877 7727823.2543459190055728,
        |396351.35678029892733321 7689733.06630607135593891,
        |438381.90910013020038605 7676598.51870612427592278,
        |400291.72106028313282877 7727823.2543459190055728))""".stripMargin,
      32601),

    // Within the raster covering the north pole, this geometry is also covering the north pole.
    makeGeometry(
      """Polygon ((-92518.3246073299087584 55224.08376963355112821,
        |-29188.48167539271526039 -131950.78534031414892524,
        |132654.45026178006082773 101665.96858638746198267,
        |-92518.3246073299087584 55224.08376963355112821))""".stripMargin,
      3996),

    // Intersects with the raster covering the north pole
    makeGeometry(
      """Polygon ((-362725.6544502618489787 202993.71727748692501336,
        |-160070.15706806292291731 378909.94764397910330445,
        |-438721.46596858644625172 416907.85340314143104479,
        |-362725.6544502618489787 202993.71727748692501336))""".stripMargin,
      3996),
    makeGeometry(
      """Polygon ((14135017.69104760140180588 21873587.49849328026175499,
        |13762089.41573194414377213 27976050.18547679483890533,
        |19796746.96174897253513336 24857013.7010185532271862,
        |14135017.69104760140180588 21873587.49849328026175499))""".stripMargin,
      3857)).zipWithIndex

  override def beforeAll(): Unit = {
    super.beforeAll()
    prepareTempViewsForTestData()
  }

  describe("Sedona-SQL Spatial Join Test") {
    val joinConditions = Table(
      "join condition",
      ("df1 JOIN df2", "RS_Intersects(df1.rast, df2.geom)"),
      ("df1 JOIN df2", "RS_Intersects(df2.geom, df1.rast)"),
      ("df2 JOIN df1", "RS_Intersects(df1.rast, df2.geom)"),
      ("df2 JOIN df1", "RS_Intersects(df2.geom, df1.rast)"),
      ("df1 JOIN df2", "RS_Contains(df1.rast, df2.geom)"),
      ("df1 JOIN df2", "RS_Contains(df2.geom, df1.rast)"),
      ("df2 JOIN df1", "RS_Contains(df1.rast, df2.geom)"),
      ("df2 JOIN df1", "RS_Contains(df2.geom, df1.rast)"),
      ("df1 JOIN df2", "RS_Within(df1.rast, df2.geom)"),
      ("df1 JOIN df2", "RS_Within(df2.geom, df1.rast)"),
      ("df2 JOIN df1", "RS_Within(df1.rast, df2.geom)"),
      ("df2 JOIN df1", "RS_Within(df2.geom, df1.rast)"))

    forAll(joinConditions) { case (joinClause, joinCondition) =>
      val expected = buildExpectedResult(joinCondition)
      it(s"$joinClause ON $joinCondition, with left side as dominant side") {
        withConf(Map(spatialJoinPartitionSideConfKey -> "left")) {
          val result =
            sparkSession.sql(s"SELECT df1.id, df2.id FROM $joinClause ON $joinCondition")
          verifyResult(expected, result)
        }
      }
      it(s"$joinClause ON $joinCondition, with right side as dominant side") {
        withConf(Map(spatialJoinPartitionSideConfKey -> "right")) {
          val result =
            sparkSession.sql(s"SELECT df1.id, df2.id FROM $joinClause ON $joinCondition")
          verifyResult(expected, result)
        }
      }
      it(s"$joinClause ON $joinCondition, broadcast df1") {
        val result = sparkSession.sql(
          s"SELECT /*+ BROADCAST(df1) */ df1.id, df2.id FROM $joinClause ON $joinCondition")
        verifyResult(expected, result)
      }
      it(s"$joinClause ON $joinCondition, broadcast df2") {
        val result = sparkSession.sql(
          s"SELECT /*+ BROADCAST(df2) */ df1.id, df2.id FROM $joinClause ON $joinCondition")
        verifyResult(expected, result)
      }
    }
  }

  describe("raster-raster join") {
    val expected = rasters.flatMap { case (rast, id1) =>
      rasters.flatMap { case (otherRast, id2) =>
        if (RasterPredicates.rsIntersects(rast, otherRast)) Some((id1, id2)) else None
      }
    }
    it("raster-raster join, with left side as dominant side") {
      withConf(Map(spatialJoinPartitionSideConfKey -> "left")) {
        val result = sparkSession.sql(
          "SELECT df1.id, df3.id FROM df1 JOIN df3 ON RS_Intersects(df1.rast, df3.rast)")
        verifyResult(expected, result)
      }
    }
    it("raster-raster join, with right side as dominant side") {
      withConf(Map(spatialJoinPartitionSideConfKey -> "right")) {
        val result = sparkSession.sql(
          "SELECT df1.id, df3.id FROM df1 JOIN df3 ON RS_Intersects(df1.rast, df3.rast)")
        verifyResult(expected, result)
      }
    }
    it("raster-raster join, broadcast left") {
      val result = sparkSession.sql(
        "SELECT /*+ BROADCAST(df1) */ df1.id, df3.id FROM df1 JOIN df3 ON RS_Intersects(df1.rast, df3.rast)")
      verifyResult(expected, result)
    }
    it("raster-raster join, broadcast right") {
      val result = sparkSession.sql(
        "SELECT /*+ BROADCAST(df3) */ df1.id, df3.id FROM df1 JOIN df3 ON RS_Intersects(df1.rast, df3.rast)")
      verifyResult(expected, result)
    }
  }

  describe("values without a CRS") {
    import sparkSession.implicits._

    // Rasters and geometries without a CRS, in coordinates that are no longitudes and latitudes
    val plainRasters = Seq(
      (makeRaster(100, 100, 1000, 2000, 10, 0), 0),
      (makeRaster(100, 100, 5000, 6000, 10, 0), 1))
    val plainGeometries = Seq(
      (makeGeometry("POINT (1500 1500)", 0), 0),
      (makeGeometry("POLYGON ((1400 1400, 1600 1400, 1600 1600, 1400 1600, 1400 1400))", 0), 1),
      (makeGeometry("LINESTRING (900 1500, 2100 1500)", 0), 2),
      (makeGeometry("POINT (5500 5500)", 0), 3),
      (makeGeometry("POINT (9000 9000)", 0), 4))
    // A raster and a point with a CRS, far from where any reading of the numbers above puts them
    val rasterInUtm = (makeRaster(100, 100, 500000, 4060000, 600, 32610), 2)
    val pointInWGS84 = (makeGeometry("POINT (-122.9 36.5)", 4326), 5)

    def views(rasters: Seq[(GridCoverage2D, Int)], geometries: Seq[(Geometry, Int)]): Unit = {
      rasters.toDF("rast", "id").createOrReplaceTempView("crs_rasters")
      geometries.toDF("geom", "id").createOrReplaceTempView("crs_geometries")
    }

    def join(hint: String, condition: String): DataFrame = {
      val df = sparkSession.sql(
        s"SELECT $hint r.id, g.id FROM crs_rasters r JOIN crs_geometries g ON $condition")
      assert(isUsingOptimizedSpatialJoin(df))
      df
    }

    // None of these values is near a value of the other kind
    def assertJoinFails(hint: String, condition: String): Unit =
      assertTheJoinFails(join(hint, condition))

    val plans = Seq(
      ("left side as dominant side", Map(spatialJoinPartitionSideConfKey -> "left"), ""),
      ("right side as dominant side", Map(spatialJoinPartitionSideConfKey -> "right"), ""),
      ("broadcast rasters", Map.empty[String, String], "/*+ BROADCAST(r) */"),
      ("broadcast geometries", Map.empty[String, String], "/*+ BROADCAST(g) */"))

    for ((plan, conf, hint) <- plans) {
      it(s"no value has a CRS: the coordinates are compared as they are, $plan") {
        views(plainRasters, plainGeometries)
        withConf(conf) {
          val pairs = (df: DataFrame) =>
            df.collect().map(row => (row.getInt(0), row.getInt(1))).sorted.toSeq
          assert(
            pairs(join(hint, "RS_Intersects(r.rast, g.geom)")) == Seq(
              (0, 0),
              (0, 1),
              (0, 2),
              (1, 3)))
          assert(pairs(join(hint, "RS_Contains(r.rast, g.geom)")) == Seq((0, 0), (0, 1), (1, 3)))
          assert(pairs(join(hint, "RS_Within(g.geom, r.rast)")) == Seq((0, 0), (0, 1), (1, 3)))
        }
      }

      it(s"a raster with a CRS among rasters without one fails the join, $plan") {
        views(plainRasters :+ rasterInUtm, plainGeometries)
        withConf(conf) {
          assertJoinFails(hint, "RS_Intersects(r.rast, g.geom)")
        }
      }

      it(s"a geometry with an SRID among geometries without one fails the join, $plan") {
        views(plainRasters, plainGeometries :+ pointInWGS84)
        withConf(conf) {
          assertJoinFails(hint, "RS_Contains(r.rast, g.geom)")
        }
      }

      it(s"rasters with a CRS and geometries without an SRID fail the join, $plan") {
        views(Seq(rasterInUtm), plainGeometries)
        withConf(conf) {
          assertJoinFails(hint, "RS_Intersects(g.geom, r.rast)")
        }
      }

      it(s"rasters without a CRS and geometries with an SRID fail the join, $plan") {
        views(plainRasters, Seq(pointInWGS84))
        withConf(conf) {
          assertJoinFails(hint, "RS_Within(g.geom, r.rast)")
        }
      }

      it(s"RS_DWithin needs a CRS on every value, $plan") {
        withConf(conf) {
          views(plainRasters, plainGeometries)
          assertJoinFails(hint, "RS_DWithin(r.rast, g.geom, 10)")
          views(Seq(rasterInUtm), plainGeometries)
          assertJoinFails(hint, "RS_DWithin(r.rast, g.geom, 10)")
          views(plainRasters, Seq(pointInWGS84))
          assertJoinFails(hint, "RS_DWithin(g.geom, r.rast, 10)")
        }
      }
    }

    it("two raster columns: all without a CRS are compared as they are, and a mix fails") {
      plainRasters.toDF("rast", "id").createOrReplaceTempView("crs_rasters")
      (plainRasters :+ ((makeRaster(10, 10, 1400, 1600, 10, 0), 3)))
        .toDF("rast", "id")
        .createOrReplaceTempView("crs_other_rasters")
      val sql =
        "SELECT a.id, b.id FROM crs_rasters a JOIN crs_other_rasters b ON RS_Intersects(a.rast, b.rast)"
      val pairs =
        sparkSession.sql(sql).collect().map(row => (row.getInt(0), row.getInt(1))).sorted.toSeq
      assert(pairs == Seq((0, 0), (0, 3), (1, 1)))

      (plainRasters :+ rasterInUtm)
        .toDF("rast", "id")
        .createOrReplaceTempView("crs_other_rasters")
      val error = intercept[Exception](sparkSession.sql(sql).collect())
      assert(error.getMessage.contains("A join on"), error)
    }
  }

  describe("rasters without a CRS that were stored") {
    import sparkSession.implicits._

    for ((plan, conf, hint) <- plansOfAJoin) {
      it(s"are without a CRS where another JVM reads them, $plan") {
        // The JVM that stored a raster keeps the object of its CRS, so only another JVM reads
        // the CRS from what is stored. An empty cache of the serializer is that other JVM.
        val path = Files.createTempDirectory("rasters-without-a-crs").resolve("rasters").toString
        Seq(
          (makeRaster(100, 100, 1000, 2000, 10, 0), 0),
          (makeRaster(100, 100, 5000, 6000, 10, 0), 1))
          .toDF("rast", "id")
          .write
          .parquet(path)
        Seq(
          (makeGeometry("POINT (1500 1500)", 0), 0),
          (makeGeometry("POINT (5500 5500)", 0), 1),
          (makeGeometry("POINT (9000 9000)", 0), 2))
          .toDF("geom", "id")
          .createOrReplaceTempView("stored_geometries")
        CRSSerializer.invalidateCache()
        sparkSession.read.parquet(path).createOrReplaceTempView("stored_rasters")
        withConf(conf) {
          val df = sparkSession.sql(
            s"SELECT $hint a.id, b.id FROM stored_rasters a JOIN stored_geometries b " +
              "ON RS_Intersects(a.rast, b.geom)")
          assert(isUsingOptimizedSpatialJoin(df))
          assert(pairsOf(df) == Seq((0, 0), (1, 1)))
        }
      }
    }
  }

  describe("rasters in a local CRS") {
    import sparkSession.implicits._

    val site = "LOCAL_CS[\"site grid\", LOCAL_DATUM[\"site datum\", 0], UNIT[\"metre\", 1], " +
      "AXIS[\"x\", EAST], AXIS[\"y\", NORTH]]"

    def onSite(
        size: Int,
        upperLeftX: Double,
        upperLeftY: Double,
        crs: String = site): GridCoverage2D =
      RasterEditors.setCrs(makeRaster(size, size, upperLeftX, upperLeftY, 10, 0), crs)

    val tiles = Seq((onSite(100, 1000, 2000), 0), (onSite(100, 5000, 6000), 1))
    val patches =
      Seq((onSite(10, 1400, 1600), 0), (onSite(10, 5400, 5600), 1), (onSite(10, 9000, 9000), 2))
    // Rasters that are in another CRS, and far from every number above
    val onAnotherSite = (onSite(10, 20000, 20000, site.replace("site", "other site")), 3)
    val inWGS84 = (makeRaster(10, 10, 100, 50, 0.1, 4326), 4)
    val withoutACRS = (makeRaster(10, 10, 30000, 30000, 10, 0), 5)

    def join(
        hint: String,
        left: Seq[(GridCoverage2D, Int)],
        right: DataFrame,
        condition: String): DataFrame = {
      left.toDF("rast", "id").createOrReplaceTempView("local_tiles")
      right.createOrReplaceTempView("local_others")
      val df = sparkSession.sql(
        s"SELECT $hint a.id, b.id FROM local_tiles a JOIN local_others b ON $condition")
      assert(isUsingOptimizedSpatialJoin(df))
      df
    }

    for ((plan, conf, hint) <- plansOfAJoin) {
      it(s"rasters in the same local CRS are compared by their coordinates as they are, $plan") {
        withConf(conf) {
          val others = patches.toDF("rast", "id")
          assert(
            pairsOf(join(hint, tiles, others, "RS_Intersects(a.rast, b.rast)")) ==
              Seq((0, 0), (1, 1)))
          assert(
            pairsOf(join(hint, tiles, others, "RS_Contains(a.rast, b.rast)")) ==
              Seq((0, 0), (1, 1)))
        }
      }

      it(s"a raster in another CRS fails the join, wherever it lies, $plan") {
        withConf(conf) {
          for (other <- Seq(onAnotherSite, inWGS84, withoutACRS)) {
            assertTheJoinFails(
              join(
                hint,
                tiles,
                (patches :+ other).toDF("rast", "id"),
                "RS_Intersects(a.rast, b.rast)"))
            assertTheJoinFails(
              join(
                hint,
                tiles :+ other,
                patches.toDF("rast", "id"),
                "RS_Intersects(a.rast, b.rast)"))
          }
          assertTheJoinFails(
            join(hint, tiles, Seq(inWGS84).toDF("rast", "id"), "RS_Intersects(a.rast, b.rast)"))
        }
      }

      it(s"rasters in local CRSs that differ by their name only fail the join, $plan") {
        // Two sites laid out from one template: the same datum, unit and axes, and another
        // name. The rasters lie on the same coordinates.
        val siteA = "LOCAL_CS[\"Site A\", LOCAL_DATUM[\"Unknown\", 0], UNIT[\"metre\", 1], " +
          "AXIS[\"x\", EAST], AXIS[\"y\", NORTH]]"
        val onSiteA = Seq((onSite(100, 1000, 2000, siteA), 0))
        withConf(conf) {
          val alsoOnSiteA = Seq((onSite(10, 1400, 1600, siteA), 0)).toDF("rast", "id")
          assert(
            pairsOf(join(hint, onSiteA, alsoOnSiteA, "RS_Intersects(a.rast, b.rast)")) ==
              Seq((0, 0)))
          val onSiteB =
            Seq((onSite(10, 1400, 1600, siteA.replace("Site A", "Site B")), 0)).toDF("rast", "id")
          assertTheJoinFails(join(hint, onSiteA, onSiteB, "RS_Intersects(a.rast, b.rast)"))
        }
      }

      it(s"geometries fail the join, with an SRID and without one, $plan") {
        withConf(conf) {
          for (srid <- Seq(0, 4326)) {
            val points = Seq((makeGeometry("POINT (40000 40000)", srid), 0)).toDF("geom", "id")
            assertTheJoinFails(join(hint, tiles, points, "RS_Intersects(a.rast, b.geom)"))
          }
        }
      }

      it(s"RS_DWithin fails the join, $plan") {
        withConf(conf) {
          assertTheJoinFails(
            join(hint, tiles, patches.toDF("rast", "id"), "RS_DWithin(a.rast, b.rast, 10)"))
        }
      }
    }
  }

  describe("how often a join on a raster predicate reads its inputs") {
    import sparkSession.implicits._

    // Eight rasters of 10 by 10 degrees side by side, the same areas as polygons, and a point
    // in each. Each row that is read is counted.
    def rasters(read: org.apache.spark.util.LongAccumulator): DataFrame =
      sparkSession.sparkContext
        .parallelize(0 until 8, 2)
        .map { i =>
          read.add(1)
          (RasterConstructors.makeEmptyRaster(1, "B", 10, 10, i * 10.0, 10, 1, -1, 0, 0, 4326), i)
        }
        .toDF("shape", "id")

    def geometries(read: org.apache.spark.util.LongAccumulator, polygons: Boolean): DataFrame =
      sparkSession.sparkContext
        .parallelize(0 until 8, 2)
        .map { i =>
          read.add(1)
          val x = i * 10
          val geometry = new WKTReader().read(
            if (polygons) s"POLYGON (($x 0, ${x + 10} 0, ${x + 10} 10, $x 10, $x 0))"
            else s"POINT (${x + 5} 5)")
          geometry.setSRID(4326)
          (geometry, i)
        }
        .toDF("shape", "id")

    // How many rows the join reads from its left input and from its right input
    def rowsRead(ofRasters: Boolean, hint: String): (Long, Long) = {
      val ofTheLeft = sparkSession.sparkContext.longAccumulator
      val ofTheRight = sparkSession.sparkContext.longAccumulator
      (if (ofRasters) rasters(ofTheLeft) else geometries(ofTheLeft, polygons = true))
        .createOrReplaceTempView("read_left")
      geometries(ofTheRight, polygons = false).createOrReplaceTempView("read_right")
      val predicate = if (ofRasters) "RS_Intersects" else "ST_Intersects"
      val df = sparkSession.sql(
        s"SELECT $hint a.id, b.id FROM read_left a JOIN read_right b " +
          s"ON $predicate(a.shape, b.shape)")
      assert(isUsingOptimizedSpatialJoin(df))
      assert(pairsOf(df) == (0 until 8).map(i => (i, i)))
      (ofTheLeft.sum, ofTheRight.sum)
    }

    for (side <- Seq("left", "right")) {
      it(s"as often as a join on a geometry predicate does, with the $side side as dominant side") {
        withConf(Map(spatialJoinPartitionSideConfKey -> side)) {
          val ofGeometries = rowsRead(ofRasters = false, hint = "")
          assert(rowsRead(ofRasters = true, hint = "") == ofGeometries)
        }
      }
    }

    for (broadcast <- Seq("a", "b")) {
      it(s"once, with $broadcast broadcast") {
        assert(rowsRead(ofRasters = true, hint = s"/*+ BROADCAST($broadcast) */") == ((8, 8)))
      }
    }
  }

  describe("a join on a key and a raster predicate") {
    import sparkSession.implicits._

    // The raster of key 0 is in EPSG:4326, and the raster of key 1 has no CRS
    val keyedRasters =
      Seq((makeRaster(10, 10, 0, 10, 1, 4326), 0), (makeRaster(10, 10, 0, 10, 1, 0), 1))
    val inTheRasterOfKey0 = (makeGeometry("POINT (5 5)", 4326), 0)

    def join(mode: String, geometries: Seq[(Geometry, Int)]): DataFrame = {
      keyedRasters.toDF("rast", "id").createOrReplaceTempView("keyed_rasters")
      geometries.toDF("geom", "id").createOrReplaceTempView("keyed_geometries")
      withConf(Map("sedona.join.optimizationmode" -> mode)) {
        val df = sparkSession.sql(
          "SELECT r.id, g.id FROM keyed_rasters r JOIN keyed_geometries g " +
            "ON r.id = g.id AND RS_Intersects(r.rast, g.geom)")
        assert(isUsingOptimizedSpatialJoin(df) == (mode == "all"))
        df.collect()
        df
      }
    }

    it("is a join of Spark by the key in the mode nonequi: the predicate compares its pairs") {
      // Spark pairs the rows by their keys and has no index of the two columns, so no pair is
      // dropped by coordinates that do not belong together. The predicate is asked of each
      // pair with equal keys, and it is the predicate that fails for a pair it cannot compare.
      assert(pairsOf(join("nonequi", Seq(inTheRasterOfKey0))) == Seq((0, 0)))
      val error = intercept[Exception](
        join("nonequi", Seq(inTheRasterOfKey0, (makeGeometry("POINT (5 5)", 4326), 1))))
      val messages =
        Iterator.iterate[Throwable](error)(_.getCause).takeWhile(_ != null).map(_.getMessage)
      assert(messages.exists(m => m != null && m.contains("the raster has no CRS")), error)
    }

    it("is a join of Sedona by the predicate in the mode all: the two columns are checked") {
      assertTheJoinFails(join("all", Seq(inTheRasterOfKey0)))
    }
  }

  describe("raster around the north pole") {
    // A square of 2,000 km around the pole in EPSG:3413. Its outline runs through every
    // longitude, so the area it lies in in WGS84 is everything north of its corners, which are
    // near 77 degrees north. The first four points are inside the raster, 132 km or more from its
    // sides, and the last is more than 1,300 km outside it.
    it("points in the raster's CRS, as a filter and as a join condition") {
      assertPointsInRaster(
        makeRaster(20, 20, -1000000, 1000000, 100000, 3413),
        "RS_MakeEmptyRaster(1, 'B', 20, 20, -1000000, 1000000, 100000, -100000, 0, 0, 3413)",
        Seq(
          "POINT (867972 0)",
          "POINT (-383228 383228)",
          "POINT (383228 -383228)",
          "POINT (383228 383228)",
          "POINT (2349829 -2349829)"),
        3413,
        inside = Seq(0, 1, 2, 3))
    }

    // The same five points. In longitude and latitude the pole and the points around it are
    // north of the straight lines between the raster's four corners.
    it("points in longitude and latitude, as a filter and as a join condition") {
      assertPointsInRaster(
        makeRaster(20, 20, -1000000, 1000000, 100000, 3413),
        "RS_MakeEmptyRaster(1, 'B', 20, 20, -1000000, 1000000, 100000, -100000, 0, 0, 3413)",
        Seq("POINT (45 82)", "POINT (180 85)", "POINT (0 85)", "POINT (90 85)", "POINT (0 60)"),
        4326,
        inside = Seq(0, 1, 2, 3))
    }
  }

  describe("raster wider than half the globe") {
    // Web Mercator from 100 degrees west to 100 degrees east, and from 83 degrees south to 41
    // degrees north. The envelope of such a raster in longitude and latitude is wider than 180
    // degrees, which is also what the envelope of a raster across the antimeridian looks like.
    // The first four points are inside the raster, and the last is 50 degrees east of it.
    it("points in the raster's CRS, as a filter and as a join condition") {
      assertPointsInRaster(
        makeRaster(100, 100, -11131949, 5000000, 222638.98, 3857),
        "RS_MakeEmptyRaster(1, 'B', 100, 100, -11131949, 5000000, 222638.98, -222638.98, 0, 0, 3857)",
        Seq(
          "POINT (0 0)",
          "POINT (10018754 3503550)",
          "POINT (-10018754 -8399738)",
          "POINT (-11020630 1118890)",
          "POINT (16697924 0)"),
        3857,
        inside = Seq(0, 1, 2, 3))
    }

    // The same five points in longitude and latitude.
    it("points in longitude and latitude, as a filter and as a join condition") {
      assertPointsInRaster(
        makeRaster(100, 100, -11131949, 5000000, 222638.98, 3857),
        "RS_MakeEmptyRaster(1, 'B', 100, 100, -11131949, 5000000, 222638.98, -222638.98, 0, 0, 3857)",
        Seq("POINT (0 0)", "POINT (90 30)", "POINT (-90 -60)", "POINT (-99 10)", "POINT (150 0)"),
        4326,
        inside = Seq(0, 1, 2, 3))
    }

    // The same places, and one more outside the raster. Whichever of them the predicate
    // accepts, a join returns the same rows as a filter.
    it("points in longitude and latitude: a join returns what the filter returns") {
      val accepted = assertJoinReturnsWhatTheFilterReturns(
        makeRaster(100, 100, -11131949, 5000000, 222638.98, 3857),
        "RS_MakeEmptyRaster(1, 'B', 100, 100, -11131949, 5000000, 222638.98, -222638.98, 0, 0, 3857)",
        Seq(
          "POINT (0 0)",
          "POINT (90 30)",
          "POINT (-90 -60)",
          "POINT (-99 10)",
          "POINT (150 0)",
          "POINT (-150 -69)"),
        4326)
      assert(accepted.nonEmpty)
    }
  }

  describe("raster in longitude and latitude that counts longitudes from 0 to 360") {
    // A tile from 230 to 240 degrees east and from the equator to 10 degrees north. The predicate
    // compares its coordinates with those of a geometry in longitude and latitude as numbers. The
    // first four points are in the tile, and the last is the first one counted from -180 to 180.
    it("points in the same coordinates, as a filter and as a join condition") {
      assertPointsInRaster(
        makeRaster(100, 100, 230, 10, 0.1, 4326),
        "RS_MakeEmptyRaster(1, 'B', 100, 100, 230, 10, 0.1, -0.1, 0, 0, 4326)",
        Seq(
          "POINT (235 5)",
          "POINT (230.5 0.5)",
          "POINT (239.5 9.5)",
          "POINT (232 8)",
          "POINT (-125 5)"),
        4326,
        inside = Seq(0, 1, 2, 3))
    }

    // The middle of the tile in Web Mercator, at 125 degrees west and at 235 degrees east, which
    // is 6,000 km past the end of the usual world. In WGS84, where a join looks for a point,
    // both are at 125 degrees west, so neither is in the tile, as a filter and as a join.
    it("points in Web Mercator: a join returns what the filter returns") {
      val accepted = assertJoinReturnsWhatTheFilterReturns(
        makeRaster(100, 100, 230, 10, 0.1, 4326),
        "RS_MakeEmptyRaster(1, 'B', 100, 100, 230, 10, 0.1, -0.1, 0, 0, 4326)",
        Seq("POINT (-13914936.35 557305.26)", "POINT (26160080.33641929 557305.2572745768)"),
        3857)
      assert(accepted.isEmpty)
    }
  }

  describe("raster that runs past the antimeridian of its CRS") {
    // A Web Mercator mosaic from 170 to 190 degrees east and from 40 to 60 degrees north. Its
    // eastern half is past the end of the usual world. The first two points are in it, on either
    // side of the antimeridian, and the others are beside it.
    it("points in longitude and latitude, as a filter and as a join condition") {
      assertPointsInRaster(
        RasterConstructors.makeEmptyRaster(
          1,
          "B",
          100,
          100,
          18924313.43,
          8399737.89,
          22263.898,
          -35337.956,
          0,
          0,
          3857),
        "RS_MakeEmptyRaster(1, 'B', 100, 100, 18924313.43, 8399737.89, 22263.898, -35337.956, " +
          "0, 0, 3857)",
        Seq("POINT (175 50)", "POINT (-175 50)", "POINT (165 50)", "POINT (-165 50)"),
        4326,
        inside = Seq(0, 1))
    }

    // The place at 175 degrees west in UTM zone 1, a place east of the mosaic and one south of it.
    it("points in a UTM zone, as a filter and as a join condition") {
      assertPointsInRaster(
        RasterConstructors.makeEmptyRaster(
          1,
          "B",
          100,
          100,
          18924313.43,
          8399737.89,
          22263.898,
          -35337.956,
          0,
          0,
          3857),
        "RS_MakeEmptyRaster(1, 'B', 100, 100, 18924313.43, 8399737.89, 22263.898, -35337.956, " +
          "0, 0, 3857)",
        Seq(
          "POINT (643329.1238847242 5540547.369936055)",
          "POINT (1358875.9757713254 5607994.602010613)",
          "POINT (692915.105178961 3320469.2864979077)"),
        32601,
        inside = Seq(0))
    }
  }

  describe("two tiles that share a side") {
    // Two Web Mercator tiles on either side of the equator, and a point on the equator. GeoTools
    // takes it less than a nanometre south of the side the tiles share. It is on that side: both
    // tiles intersect it, as a filter and as a join condition, and neither contains it.
    it("a point on the side, as a filter and as a join condition") {
      import sparkSession.implicits._
      Seq(
        (makeRaster(256, 256, -500000, 1000000, 3906.25, 3857), 0),
        (makeRaster(256, 256, -500000, 0, 3906.25, 3857), 1))
        .toDF("rast", "id")
        .createOrReplaceTempView("two_tiles")
      Seq((makeGeometry("POINT (0 0)", 4326), 0))
        .toDF("geom", "id")
        .createOrReplaceTempView("point_on_the_side")
      def ids(df: DataFrame): Seq[Int] = df.collect().map(_.getInt(0)).sorted.toSeq

      val point = "ST_GeomFromText('POINT (0 0)', 4326)"
      assert(
        ids(
          sparkSession.sql(
            s"SELECT id FROM two_tiles WHERE RS_Intersects(rast, $point)")) === Seq(0, 1))
      assert(
        ids(
          sparkSession.sql(s"SELECT id FROM two_tiles WHERE RS_Contains(rast, $point)")).isEmpty)
      for (hint <- Seq("", "/*+ BROADCAST(t) */", "/*+ BROADCAST(p) */")) {
        val intersecting = sparkSession.sql(
          s"SELECT $hint t.id FROM two_tiles t JOIN point_on_the_side p " +
            "ON RS_Intersects(t.rast, p.geom)")
        assert(isUsingOptimizedSpatialJoin(intersecting), hint)
        assert(ids(intersecting) === Seq(0, 1), hint)
        val containing = sparkSession.sql(
          s"SELECT $hint t.id FROM two_tiles t JOIN point_on_the_side p " +
            "ON RS_Contains(t.rast, p.geom)")
        assert(ids(containing).isEmpty, hint)
      }
    }
  }

  describe("raster in longitude and latitude on another datum") {
    // NAD83 from 170 to 230 degrees east and from 45 to 65 degrees north. The way from another
    // datum to WGS84 counts longitudes from -180 to 180, so in WGS84 the raster is from 170 to 180
    // and from -180 to -130. The first four points are in the raster and the last is west of it.
    it("points in the raster's CRS across 180 degrees, as a filter and as a join condition") {
      assertPointsInRaster(
        makeRaster(300, 100, 170, 65, 0.2, 4269),
        "RS_MakeEmptyRaster(1, 'B', 300, 100, 170, 65, 0.2, -0.2, 0, 0, 4269)",
        Seq(
          "POINT (185 55)",
          "POINT (175 50)",
          "POINT (229 64)",
          "POINT (181 46)",
          "POINT (165 55)"),
        4269,
        inside = Seq(0, 1, 2, 3))
    }

    // A point in WGS84 is taken to the raster's CRS and compared with the raster there, where
    // the raster is from 170 to 230 degrees: the point at 175 degrees is in it, and the one at
    // -175 is not, as it was not before. Whatever the predicate accepts, a join returns the same
    // rows as a filter.
    it("points in WGS84: a join returns what the filter returns") {
      val accepted = assertJoinReturnsWhatTheFilterReturns(
        makeRaster(300, 100, 170, 65, 0.2, 4269),
        "RS_MakeEmptyRaster(1, 'B', 300, 100, 170, 65, 0.2, -0.2, 0, 0, 4269)",
        Seq(
          "POINT (0 55)",
          "POINT (100 50)",
          "POINT (-175 55)",
          "POINT (185 55)",
          "POINT (175 55)",
          "POINT (-150 50)"),
        4326)
      assert(accepted.nonEmpty)
    }

    // Two lines in NAD27 from 120 to 80 degrees west, the first along the parallel of 40 degrees
    // north, through a raster of the same datum that is a hundred-thousandth of a degree wide at
    // 102 degrees west, and the second a tenth of a degree north of it. The shift to WGS84 takes
    // the parallel further north at the raster than at either end of the line.
    it("lines along a parallel and a small raster on one of them, as a join condition") {
      import sparkSession.implicits._
      Seq((makeRaster(10, 10, -102, 40.000005, 0.000001, 4267), 0))
        .toDF("rast", "id")
        .createOrReplaceTempView("one_raster")
      Seq(
        (makeGeometry("LINESTRING (-120 40, -80 40)", 4267), 0),
        (makeGeometry("LINESTRING (-120 40.1, -80 40.1)", 4267), 1))
        .toDF("geom", "id")
        .createOrReplaceTempView("lines_along_a_parallel")
      val filtered = sparkSession.sql(
        "SELECT id FROM lines_along_a_parallel WHERE RS_Intersects(" +
          "RS_MakeEmptyRaster(1, 'B', 10, 10, -102, 40.000005, 0.000001, -0.000001, 0, 0, 4267), " +
          "geom)")
      assert(filtered.collect().map(_.getInt(0)).toSeq === Seq(0))
      for (hint <- Seq("", "/*+ BROADCAST(r) */", "/*+ BROADCAST(l) */")) {
        val joined = sparkSession.sql(
          s"SELECT $hint l.id FROM one_raster r " +
            "JOIN lines_along_a_parallel l ON RS_Intersects(r.rast, l.geom)")
        assert(isUsingOptimizedSpatialJoin(joined), hint)
        assert(joined.collect().map(_.getInt(0)).toSeq === Seq(0), hint)
      }
    }
  }

  describe("points and a raster on different datums") {
    // A square of 2,000 km around the north pole in EPSG:3408, which is on a sphere, and points of
    // WGS84 in it, poleward of the straight lines between its corners in WGS84. The last point is
    // south of it.
    it("points around a pole on a sphere: a join returns what the filter returns") {
      val accepted = assertJoinReturnsWhatTheFilterReturns(
        makeRaster(100, 100, -1000000, 1000000, 20000, 3408),
        "RS_MakeEmptyRaster(1, 'B', 100, 100, -1000000, 1000000, 20000, -20000, 0, 0, 3408)",
        Seq(
          "POINT (45 82)",
          "POINT (180 85)",
          "POINT (0 85)",
          "POINT (90 85)",
          "POINT (-135 79)",
          "POINT (0 60)"),
        4326)
      assert(accepted === (0 until 5))
    }

    // A tile of 1 m in EPSG:3785, on a sphere as well. The first point is 11.5 m north of it in
    // its CRS, where it is on its side as near as the way there and the way back differ, and 21.8 m
    // north of it in WGS84. The second is 45 km away.
    it(
      "a point on the side of a small tile on a sphere: a join returns what the filter returns") {
      val accepted = assertJoinReturnsWhatTheFilterReturns(
        makeRaster(100, 100, -11950050, 3050001, 0.01, 3785),
        "RS_MakeEmptyRaster(1, 'B', 100, 100, -11950050, 3050001, 0.01, -0.01, 0, 0, 3785)",
        Seq("POINT (-107.349121118348 26.564124652032)", "POINT (-107 26.3)"),
        4326)
      assert(accepted === Seq(0))
    }

    // Points of NAD27 and a raster of WGS84 of the whole world. The first point, at 184.93
    // degrees west, is in no raster: the way from NAD27 to WGS84 takes it to 175.07 degrees east.
    it("points with a longitude outside -180 to 180: a join returns what the filter returns") {
      val accepted = assertJoinReturnsWhatTheFilterReturns(
        makeRaster(360, 180, -180, 90, 1, 4326),
        "RS_MakeEmptyRaster(1, 'B', 360, 180, -180, 90, 1, -1, 0, 0, 4326)",
        Seq("POINT (-184.93 57.2)", "POINT (175.07 57.2)", "POINT (-122 37)"),
        4267)
      assert(accepted === Seq(1, 2))
    }

    // EPSG:4979 is WGS84 with a height. A point has two coordinates in it all the same.
    it("points in a CRS with a height: a join returns what the filter returns") {
      val accepted = assertJoinReturnsWhatTheFilterReturns(
        makeRaster(100, 100, 500000, 4060000, 600, 32610),
        "RS_MakeEmptyRaster(1, 'B', 100, 100, 500000, 4060000, 600, -600, 0, 0, 32610)",
        Seq("POINT (-122.7 36.4)", "POINT (-120 36.4)"),
        4979)
      assert(accepted === Seq(0))
    }

    // EPSG:5498 is NAD83 with a height, whose horizontal part GeoTools gives with its latitude
    // first. A point in it has its longitude first: the first point is in the tile at 70 degrees
    // west and 40 north, and the second, with the two swapped, in the tile at 40 east and 70 south.
    it("points in a compound CRS with a height: a join returns what the filter returns") {
      val points = Seq("POINT Z (-70 40 235)", "POINT Z (40 -70 235)")
      val there = assertJoinReturnsWhatTheFilterReturns(
        makeRaster(100, 100, -70.5, 40.5, 0.01, 4326),
        "RS_MakeEmptyRaster(1, 'B', 100, 100, -70.5, 40.5, 0.01, -0.01, 0, 0, 4326)",
        points,
        5498)
      assert(there === Seq(0))
      val transposed = assertJoinReturnsWhatTheFilterReturns(
        makeRaster(100, 100, 39.5, -69.5, 0.01, 4326),
        "RS_MakeEmptyRaster(1, 'B', 100, 100, 39.5, -69.5, 0.01, -0.01, 0, 0, 4326)",
        points,
        5498)
      assert(transposed === Seq(1))
    }
  }

  describe("raster across the antimeridian") {
    // UTM zone 60 from 173.6 degrees east to 179.6 degrees west, so the area it lies in in WGS84
    // is in two parts. The first four points are inside the raster, the second of them east of
    // the antimeridian, and the last is 50 km east of the raster.
    it("points in the raster's CRS, as a filter and as a join condition") {
      assertPointsInRaster(
        makeRaster(100, 100, 300000, 6400000, 4000, 32660),
        "RS_MakeEmptyRaster(1, 'B', 100, 100, 300000, 6400000, 4000, -4000, 0, 0, 32660)",
        Seq(
          "POINT (400000 6200000)",
          "POINT (695000 6200000)",
          "POINT (500000 6050000)",
          "POINT (310000 6390000)",
          "POINT (750000 6200000)"),
        32660,
        inside = Seq(0, 1, 2, 3))
    }

    // Two lines in Web Mercator from 170 to 179.5 degrees east, the first along the parallel of
    // 56 degrees north, through the raster, and the second along that of 40.9 degrees north,
    // south of it. The envelope of such a line has no height, and the area it lies in in WGS84
    // is two lines, one on either side of the antimeridian.
    it("lines along a parallel in Web Mercator, as a join condition") {
      import sparkSession.implicits._
      Seq((makeRaster(100, 100, 300000, 6400000, 4000, 32660), 0))
        .toDF("rast", "id")
        .createOrReplaceTempView("one_raster")
      Seq(
        (makeGeometry("LINESTRING (18924313 7558416, 19981849 7558416)", 3857), 0),
        (makeGeometry("LINESTRING (18924313 5000000, 19981849 5000000)", 3857), 1))
        .toDF("geom", "id")
        .createOrReplaceTempView("lines_along_a_parallel")
      for (hint <- Seq("", "/*+ BROADCAST(r) */", "/*+ BROADCAST(l) */")) {
        val joined = sparkSession.sql(
          s"SELECT $hint l.id FROM one_raster r " +
            "JOIN lines_along_a_parallel l ON RS_Intersects(r.rast, l.geom)")
        assert(isUsingOptimizedSpatialJoin(joined), hint)
        assert(joined.collect().map(_.getInt(0)).toSeq === Seq(0), hint)
      }
    }
  }

  /**
   * Asserts which points a raster is found to hold: by RS_Intersects and RS_Contains as a filter,
   * and by RS_Intersects as the condition of a join, partitioned and broadcast on either side. A
   * join pairs a raster and a geometry by the areas they lie in in WGS84 before it asks the
   * predicate, so it returns what the filter returns only if that area holds the raster.
   *
   * @param raster
   *   the raster, for the join
   * @param rasterSql
   *   the same raster as a SQL expression, for the filter
   */
  private def assertPointsInRaster(
      raster: GridCoverage2D,
      rasterSql: String,
      points: Seq[String],
      pointSrid: Int,
      inside: Seq[Int]): Unit = {
    import sparkSession.implicits._
    Seq((raster, 0)).toDF("rast", "id").createOrReplaceTempView("one_raster")
    points.zipWithIndex
      .map { case (wkt, id) => (makeGeometry(wkt, pointSrid), id) }
      .toDF("geom", "id")
      .createOrReplaceTempView("points_of_one_raster")
    def ids(df: DataFrame): Seq[Int] = df.collect().map(_.getInt(0)).sorted.toSeq

    for (predicate <- Seq("RS_Intersects", "RS_Contains")) {
      val filtered = sparkSession.sql(
        s"SELECT id FROM points_of_one_raster WHERE $predicate($rasterSql, geom)")
      assert(ids(filtered) === inside, predicate)
    }
    for (hint <- Seq("", "/*+ BROADCAST(r) */", "/*+ BROADCAST(p) */")) {
      val joined = sparkSession.sql(
        s"SELECT $hint p.id FROM one_raster r " +
          "JOIN points_of_one_raster p ON RS_Intersects(r.rast, p.geom)")
      assert(isUsingOptimizedSpatialJoin(joined), hint)
      assert(ids(joined) === inside, hint)
    }
  }

  /**
   * Asserts that RS_Intersects as the condition of a join, partitioned and broadcast on either
   * side, returns the points that it returns as a filter, whichever they are.
   *
   * @return
   *   the points the filter returns
   */
  private def assertJoinReturnsWhatTheFilterReturns(
      raster: GridCoverage2D,
      rasterSql: String,
      points: Seq[String],
      pointSrid: Int): Seq[Int] = {
    import sparkSession.implicits._
    Seq((raster, 0)).toDF("rast", "id").createOrReplaceTempView("one_raster")
    points.zipWithIndex
      .map { case (wkt, id) => (makeGeometry(wkt, pointSrid), id) }
      .toDF("geom", "id")
      .createOrReplaceTempView("points_of_one_raster")
    def ids(df: DataFrame): Seq[Int] = df.collect().map(_.getInt(0)).sorted.toSeq

    val filtered = ids(
      sparkSession.sql(
        s"SELECT id FROM points_of_one_raster WHERE RS_Intersects($rasterSql, geom)"))
    for (hint <- Seq("", "/*+ BROADCAST(r) */", "/*+ BROADCAST(p) */")) {
      val joined = sparkSession.sql(
        s"SELECT $hint p.id FROM one_raster r " +
          "JOIN points_of_one_raster p ON RS_Intersects(r.rast, p.geom)")
      assert(isUsingOptimizedSpatialJoin(joined), hint)
      assert(ids(joined) === filtered, hint)
    }
    filtered
  }

  private def prepareTempViewsForTestData(): Unit = {
    import sparkSession.implicits._
    rasters.toDF("rast", "id").createOrReplaceTempView("df1")
    geometries.toDF("geom", "id").createOrReplaceTempView("df2")
    rasters.toDF("rast", "id").createOrReplaceTempView("df3")
  }

  private def makeRaster(
      width: Int,
      height: Int,
      upperLeftX: Double,
      upperLeftY: Double,
      pixelSize: Double,
      srid: Int): GridCoverage2D =
    RasterConstructors.makeEmptyRaster(
      1,
      "B",
      width,
      height,
      upperLeftX,
      upperLeftY,
      pixelSize,
      -pixelSize,
      0,
      0,
      srid)

  private def makeGeometry(wkt: String, srid: Int): Geometry = {
    val wktReader = new WKTReader()
    val geom = wktReader.read(wkt)
    geom.setSRID(srid)
    geom
  }

  private def buildExpectedResult(joinCondition: String): Seq[(Int, Int)] = {
    val evaluate = joinCondition match {
      case "RS_Intersects(df1.rast, df2.geom)" | "RS_Intersects(df2.geom, df1.rast)" =>
        (r: GridCoverage2D, g: Geometry) => RasterPredicates.rsIntersects(r, g)
      case "RS_Contains(df1.rast, df2.geom)" | "RS_Within(df2.geom, df1.rast)" =>
        (r: GridCoverage2D, g: Geometry) => RasterPredicates.rsContains(r, g)
      case "RS_Contains(df2.geom, df1.rast)" | "RS_Within(df1.rast, df2.geom)" =>
        (r: GridCoverage2D, g: Geometry) => RasterPredicates.rsWithin(r, g)
    }
    rasters.flatMap { case (rast, rastId) =>
      geometries.flatMap { case (geom, geomId) =>
        if (evaluate(rast, geom)) {
          Some((rastId, geomId))
        } else {
          None
        }
      }
    }
  }

  private def verifyResult(expected: Seq[(Int, Int)], result: DataFrame): Unit = {
    isUsingOptimizedSpatialJoin(result)
    val actual = result.collect().map(row => (row.getInt(0), row.getInt(1))).sorted
    assert(actual.nonEmpty)
    assert(actual === expected)
  }

  // The join itself refuses its two columns, whichever pairs would have matched
  private def assertTheJoinFails(df: => DataFrame): Unit = {
    val error = intercept[Exception](df.collect())
    val messages =
      Iterator.iterate[Throwable](error)(_.getCause).takeWhile(_ != null).map(_.getMessage)
    assert(messages.exists(m => m != null && m.contains("A join on")), error)
  }

  private def pairsOf(df: DataFrame): Seq[(Int, Int)] =
    df.collect().map(row => (row.getInt(0), row.getInt(1))).sorted.toSeq

  private def isUsingOptimizedSpatialJoin(df: DataFrame): Boolean = {
    df.queryExecution.executedPlan.collect {
      case _: BroadcastIndexJoinExec | _: RangeJoinExec | _: DistanceJoinExec =>
        true
    }.nonEmpty
  }

  describe("RS_DWithin distance join") {
    // Reuse the shared `rasters` / `geometries` set used by the RS_Intersects table above so the
    // distance-join path is exercised against the same polar / antimeridian-crossing inputs. The world-envelope fallback in `TraitJoinQueryBase.expandRasterFilterEnvelope`
    // guarantees the R-tree filter never excludes a pair that the per-row S2 predicate would
    // match for those footprints.
    val testDistance = 100000.0

    def expectedDWithinPairs: Seq[(Int, Int)] =
      rasters.flatMap { case (rast, rastId) =>
        geometries.flatMap { case (geom, geomId) =>
          if (RasterPredicates.rsDWithin(rast, geom, testDistance)) Some((rastId, geomId))
          else None
        }
      }

    it("non-broadcast distance join, raster-left geometry-right, left dominant") {
      withConf(Map(spatialJoinPartitionSideConfKey -> "left")) {
        val result = sparkSession.sql(
          s"SELECT df1.id, df2.id FROM df1 JOIN df2 ON RS_DWithin(df1.rast, df2.geom, $testDistance)")
        assert(result.queryExecution.executedPlan.collect { case p: DistanceJoinExec =>
          p
        }.nonEmpty)
        verifyResult(expectedDWithinPairs, result)
      }
    }

    it("non-broadcast distance join, raster-left geometry-right, right dominant") {
      withConf(Map(spatialJoinPartitionSideConfKey -> "right")) {
        val result = sparkSession.sql(
          s"SELECT df1.id, df2.id FROM df1 JOIN df2 ON RS_DWithin(df1.rast, df2.geom, $testDistance)")
        assert(result.queryExecution.executedPlan.collect { case p: DistanceJoinExec =>
          p
        }.nonEmpty)
        verifyResult(expectedDWithinPairs, result)
      }
    }

    it("non-broadcast distance join, geometry-left raster-right (swapped operands)") {
      val result = sparkSession.sql(
        s"SELECT df1.id, df2.id FROM df2 JOIN df1 ON RS_DWithin(df2.geom, df1.rast, $testDistance)")
      assert(result.queryExecution.executedPlan.collect { case p: DistanceJoinExec =>
        p
      }.nonEmpty)
      verifyResult(expectedDWithinPairs, result)
    }

    it("non-broadcast distance join, raster-raster") {
      val expected = rasters.flatMap { case (rast, id1) =>
        rasters.flatMap { case (otherRast, id2) =>
          if (RasterPredicates.rsDWithin(rast, otherRast, testDistance)) Some((id1, id2))
          else None
        }
      }
      val result = sparkSession.sql(
        s"SELECT df1.id, df3.id FROM df1 JOIN df3 ON RS_DWithin(df1.rast, df3.rast, $testDistance)")
      assert(result.queryExecution.executedPlan.collect { case p: DistanceJoinExec =>
        p
      }.nonEmpty)
      val actual = result.collect().map(row => (row.getInt(0), row.getInt(1))).sorted
      assert(actual === expected.sorted)
    }

    // 2,000 km long, 4 km wide and turned by 10 degrees, in Albers for the contiguous states.
    // RS_DWithin measures to the great circles between the corners of a raster. The first point
    // is on the one between the northern corners, 160 m north of the raster's own side, which is
    // straight in Albers. The second is 25 km further north.
    it("skewed raster and a point on the great circle between its corners") {
      import sparkSession.implicits._
      val raster = RasterConstructors.makeEmptyRaster(
        1,
        "B",
        256,
        256,
        -2484460,
        2675618,
        7693.81,
        -15.3876,
        -2.71325,
        -1356.63,
        5070)
      val rasterSql = "RS_MakeEmptyRaster(1, 'B', 256, 256, -2484460, 2675618, " +
        "7693.81, -15.3876, -2.71325, -1356.63, 5070)"
      Seq((raster, 0)).toDF("rast", "id").createOrReplaceTempView("skewed_raster")
      Seq("POINT (-113.67348 44.26914)", "POINT (-113.67348 44.5)").zipWithIndex
        .map { case (wkt, id) => (makeGeometry(wkt, 4326), id) }
        .toDF("geom", "id")
        .createOrReplaceTempView("points_by_a_skewed_raster")
      def ids(df: DataFrame): Seq[Int] = df.collect().map(_.getInt(0)).sorted.toSeq

      val filtered = sparkSession.sql(
        s"SELECT id FROM points_by_a_skewed_raster WHERE RS_DWithin($rasterSql, geom, 50)")
      assert(ids(filtered) === Seq(0))
      for (hint <- Seq("", "/*+ BROADCAST(r) */", "/*+ BROADCAST(p) */")) {
        val joined = sparkSession.sql(
          s"SELECT $hint p.id FROM skewed_raster r " +
            "JOIN points_by_a_skewed_raster p ON RS_DWithin(r.rast, p.geom, 50)")
        assert(isUsingOptimizedSpatialJoin(joined), hint)
        assert(ids(joined) === Seq(0), hint)
      }
    }

    Seq(
      (
        "a line along a parallel",
        "10, 10, 0.4999, 60.0010, 0.00002, -0.00002",
        "LINESTRING (0 60, 1 60)"),
      (
        "a point north of a wide raster",
        "100, 1, 0, 60.001, 0.01, -0.001",
        "POINT (0.5 60.0019)"),
      (
        "a line in the southern hemisphere",
        "10, 10, 0.4999, -60.0008, 0.00002, -0.00002",
        "LINESTRING (0 -60, 1 -60)"),
      ("a point near the pole", "100, 1, 0, 85.001, 0.1, -0.001", "POINT (5 85.0195)"),
      (
        "a point on the antimeridian",
        "100, 1, 179.5, 60.001, 0.01, -0.001",
        "POINT (-180 60.0019)")).foreach { case (name, grid, wkt) =>
      it(s"great circles between points on a parallel: $name") {
        val raster = s"RS_MakeEmptyRaster(1, 'B', $grid, 0, 0, 4326)"
        import sparkSession.implicits._
        Seq(50d)
          .toDF("d")
          .selectExpr(s"$raster AS rast", "d")
          .createOrReplaceTempView("rasters_by_a_parallel")
        Seq(50d)
          .toDF("d")
          .selectExpr(s"ST_GeomFromText('$wkt', 4326) AS geom", "d")
          .createOrReplaceTempView("geometries_by_a_parallel")
        assert(
          sparkSession
            .sql(s"SELECT RS_DWithin($raster, geom, 50) FROM geometries_by_a_parallel")
            .head()
            .getBoolean(0))
        for {
          hint <- Seq("", "/*+ BROADCAST(r) */", "/*+ BROADCAST(g) */")
          distance <- Seq("0", "50", "r.d", "g.d")
        } {
          val joined = sparkSession.sql(
            s"SELECT $hint * FROM rasters_by_a_parallel r " +
              s"JOIN geometries_by_a_parallel g ON RS_DWithin(r.rast, g.geom, $distance)")
          assert(isUsingOptimizedSpatialJoin(joined), s"$hint $distance")
          assert(joined.count() === 1, s"$hint $distance")
        }
      }
    }
  }
}
