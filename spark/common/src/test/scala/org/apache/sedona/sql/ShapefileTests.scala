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

import org.apache.spark.sql.sedona_sql.types.SpatialTypeSupport
import org.apache.commons.io.FileUtils
import org.apache.hadoop.fs.{FSDataInputStream, LocalFileSystem, Path}
import org.apache.log4j.{AppenderSkeleton, Level, Logger}
import org.apache.log4j.spi.LoggingEvent
import org.apache.sedona.sql.datasources.shapefile.ShapefilePartitionReader
import org.apache.spark.sql.sedona_sql.UDT.GeometryUDT
import org.apache.spark.sql.types.{DateType, DoubleType, LongType, StringType, StructField, StructType, TimestampType}
import org.locationtech.jts.geom.{Geometry, MultiPolygon, Point, Polygon}
import org.locationtech.jts.io.{WKTReader, WKTWriter}
import org.scalatest.BeforeAndAfterAll

import java.io.File
import java.nio.{ByteBuffer, ByteOrder}
import java.nio.charset.StandardCharsets
import java.nio.file.Files
import java.util.concurrent.atomic.AtomicInteger
import java.util.{ArrayList => JList}
import scala.collection.mutable

class ShapefileTests extends TestBaseScala with BeforeAndAfterAll {
  val temporaryLocation: String = resourceFolder + "shapefiles/tmp"

  override def beforeAll(): Unit = {
    super.beforeAll()
    FileUtils.deleteDirectory(new File(temporaryLocation))
    Files.createDirectory(new File(temporaryLocation).toPath)
  }

  override def afterAll(): Unit = FileUtils.deleteDirectory(new File(temporaryLocation))

  /**
   * Copy gis_osm_pois_free_1 to the temporary location with its .shx rewritten by `modify`, and
   * check that reading the copy returns the same rows as reading the original.
   */
  private def assertReadsLikeOriginalWithShx(modify: ByteBuffer => Unit): Unit = {
    FileUtils.cleanDirectory(new File(temporaryLocation))
    val source = resourceFolder + "shapefiles/gis_osm_pois_free_1"
    Seq("shp", "dbf", "prj", "cpg").foreach { ext =>
      FileUtils.copyFile(
        new File(s"$source/gis_osm_pois_free_1.$ext"),
        new File(s"$temporaryLocation/gis_osm_pois_free_1.$ext"))
    }
    val shx =
      ByteBuffer.wrap(Files.readAllBytes(new File(s"$source/gis_osm_pois_free_1.shx").toPath))
    modify(shx)
    Files.write(new File(s"$temporaryLocation/gis_osm_pois_free_1.shx").toPath, shx.array())

    val expected = sparkSession.read.format("shapefile").load(source).collect()
    val actual = sparkSession.read.format("shapefile").load(temporaryLocation).collect()
    assert(actual.length == 12873)
    assert(actual.sameElements(expected))
  }

  /**
   * Write a shapefile with one point and one attribute record to the temporary location. Each
   * field is (name, type, width, decimals, text), and the text goes to the .dbf file unchanged
   * except for the spaces that right-align it.
   */
  private def writeShapefile(
      fileName: String,
      fields: Seq[(String, Char, Int, Int, String)]): Unit = {
    val shp = ByteBuffer.allocate(128)
    shp.putInt(0, 9994).putInt(24, shp.capacity / 2)
    shp.putInt(100, 1).putInt(104, 10)
    shp.order(ByteOrder.LITTLE_ENDIAN).putInt(28, 1000).putInt(32, 1).putInt(108, 1)
    Files.write(new File(s"$temporaryLocation/$fileName.shp").toPath, shp.array())

    val headerLength = 32 + 32 * fields.length + 1
    val recordLength = 1 + fields.map(_._3).sum
    val dbf =
      ByteBuffer.allocate(headerLength + recordLength + 1).order(ByteOrder.LITTLE_ENDIAN)
    dbf.put(0, 3.toByte).putInt(4, 1)
    dbf.putShort(8, headerLength.toShort).putShort(10, recordLength.toShort)
    fields.zipWithIndex.foreach { case ((name, fieldType, width, decimals, _), i) =>
      dbf.position(32 + 32 * i)
      dbf.put(name.getBytes(StandardCharsets.US_ASCII))
      dbf.put(32 + 32 * i + 11, fieldType.toByte)
      dbf.put(32 + 32 * i + 16, width.toByte).put(32 + 32 * i + 17, decimals.toByte)
    }
    dbf.position(headerLength - 1)
    dbf.put(0x0d.toByte).put(' '.toByte)
    fields.foreach { case (_, _, width, _, text) =>
      dbf.put((" " * (width - text.length) + text).getBytes(StandardCharsets.US_ASCII))
    }
    dbf.put(0x1a.toByte)
    Files.write(new File(s"$temporaryLocation/$fileName.dbf").toPath, dbf.array())
  }

  describe("Shapefile read tests") {
    it("skips the projection file when the geometry column is pruned") {
      val df = sparkSession.read
        .format("shapefile")
        .option("fs.file.impl", classOf[CountingPrjFileSystem].getName)
        .option("fs.file.impl.disable.cache", "true")
        .load(resourceFolder + "shapefiles/datatypes/datatypes1.shp")

      CountingPrjFileSystem.opens.set(0)
      assert(df.select("aInt").collect().length == 5)
      assert(CountingPrjFileSystem.opens.get() == 0)
      assert(df.count() == 5)
      assert(CountingPrjFileSystem.opens.get() == 0)

      val rows = df.select("geometry").collect()
      assert(rows.head.getJtsGeometry("geometry").getSRID == 4269)
      assert(CountingPrjFileSystem.opens.get() == 1)
    }

    it("identifies ESRI projection files without an authority code using proj4sedona") {
      def srid(path: String): Int = {
        val prj = new File(resourceFolder + "shapefiles/" + path)
        ShapefilePartitionReader.proj4Srid(FileUtils.readFileToString(prj, "UTF-8"))
      }
      assert(srid("gis_osm_pois_free_1/gis_osm_pois_free_1.prj") == 4326)
      assert(srid("datatypes/datatypes1.prj") == 4269)
    }

    it("leaves the SRID unknown when a custom CRS has an EPSG-like display name") {
      val wkt =
        """GEOGCS["EPSG:12345",DATUM["D_Custom",SPHEROID["Custom",6300000,300]],
          |PRIMEM["Greenwich",0],UNIT["Degree",0.0174532925199433]]""".stripMargin
      assert(ShapefilePartitionReader.proj4Srid(wkt) == 0)
    }

    it("uses the CRS authority rather than a nested datum authority") {
      val wkt =
        """GEOGCS["NAD83(HARN)",DATUM["NAD83_High_Accuracy_Reference_Network",
          |SPHEROID["GRS 1980",6378137,298.257222101],AUTHORITY["EPSG","6152"]],
          |PRIMEM["Greenwich",0],UNIT["degree",0.0174532925199433],AUTHORITY["EPSG","4152"]]""".stripMargin
      assert(ShapefilePartitionReader.proj4Srid(wkt) == 4152)
      assert(ShapefilePartitionReader.proj4Srid(wkt.replace("AUTHORITY", "Authority")) == 4152)
    }

    it("recognizes a lowercase WKT2 id for three-dimensional WGS 84") {
      val wkt =
        """GEOGCRS["WGS 84",DATUM["World Geodetic System 1984",ELLIPSOID["WGS 84",6378137,298.257223563]],
          |CS[ellipsoidal,3],AXIS["Latitude",north,ANGLEUNIT["degree",0.0174532925199433]],
          |AXIS["Longitude",east,ANGLEUNIT["degree",0.0174532925199433]],
          |AXIS["Height",up,LENGTHUNIT["metre",1]],id["EPSG",4979]]""".stripMargin
      assert(ShapefilePartitionReader.proj4Srid(wkt) == 4979)
    }

    it("does not infer a degree-based CRS for geographic coordinates in radians") {
      val wkt1 =
        """GEOGCS["Custom_WGS_Radians",DATUM["D_WGS_1984",SPHEROID["WGS_1984",6378137,298.257223563]],
          |PRIMEM["Greenwich",0],UNIT["Radian",1]]""".stripMargin
      val wkt2 =
        """GEOGCRS["Custom WGS",DATUM["World Geodetic System 1984",ELLIPSOID["WGS 84",6378137,298.257223563]],
          |CS[ellipsoidal,2],AXIS["Latitude",north,ANGLEUNIT["degree",0.0174532925199433]],
          |AXIS["Longitude",east,ANGLEUNIT["radian",1]]]""".stripMargin
      assert(ShapefilePartitionReader.proj4Srid(wkt1) == 0)
      assert(ShapefilePartitionReader.proj4Srid(wkt2) == 0)
    }

    it("read gis_osm_pois_free_1") {
      val shapefileDf = sparkSession.read
        .format("shapefile")
        .load(resourceFolder + "shapefiles/gis_osm_pois_free_1")
      val schema = shapefileDf.schema
      assert(schema.find(_.name == "geometry").get.dataType == SpatialTypeSupport.geometryType)
      assert(schema.find(_.name == "osm_id").get.dataType == StringType)
      assert(schema.find(_.name == "code").get.dataType == LongType)
      assert(schema.find(_.name == "fclass").get.dataType == StringType)
      assert(schema.find(_.name == "name").get.dataType == StringType)
      assert(schema.length == 5)
      assert(shapefileDf.count == 12873)

      shapefileDf.collect().foreach { row =>
        val geom = row.getJtsGeometry("geometry")
        assert(geom.isInstanceOf[Point])
        assert(geom.getSRID == 4326)
        assert(row.getAs[String]("osm_id").nonEmpty)
        assert(row.getAs[Long]("code") > 0)
        assert(row.getAs[String]("fclass").nonEmpty)
        assert(row.getAs[String]("name") != null)
      }

      // with projection, selecting geometry and attribute fields
      shapefileDf.select("geometry", "code").take(10).foreach { row =>
        assert(row.getJtsGeometry("geometry").isInstanceOf[Point])
        assert(row.getAs[Long]("code") > 0)
      }

      // with projection, selecting geometry fields
      shapefileDf.select("geometry").take(10).foreach { row =>
        assert(row.getJtsGeometry("geometry").isInstanceOf[Point])
      }

      // with projection, selecting attribute fields
      shapefileDf.select("code", "osm_id").take(10).foreach { row =>
        assert(row.getAs[Long]("code") > 0)
        assert(row.getAs[String]("osm_id").nonEmpty)
      }

      // with transformation
      shapefileDf
        .selectExpr("ST_Buffer(geometry, 0.001) AS geom", "code", "osm_id as id")
        .take(10)
        .foreach { row =>
          assert(row.getJtsGeometry("geom").isInstanceOf[Polygon])
          assert(row.getAs[Long]("code") > 0)
          assert(row.getAs[String]("id").nonEmpty)
        }
    }

    it("read dbf") {
      val shapefileDf = sparkSession.read
        .format("shapefile")
        .load(resourceFolder + "shapefiles/dbf")
      val schema = shapefileDf.schema
      assert(schema.find(_.name == "geometry").get.dataType == SpatialTypeSupport.geometryType)
      assert(schema.find(_.name == "STATEFP").get.dataType == StringType)
      assert(schema.find(_.name == "COUNTYFP").get.dataType == StringType)
      assert(schema.find(_.name == "COUNTYNS").get.dataType == StringType)
      assert(schema.find(_.name == "AFFGEOID").get.dataType == StringType)
      assert(schema.find(_.name == "GEOID").get.dataType == StringType)
      assert(schema.find(_.name == "NAME").get.dataType == StringType)
      assert(schema.find(_.name == "LSAD").get.dataType == StringType)
      assert(schema.find(_.name == "ALAND").get.dataType == LongType)
      assert(schema.find(_.name == "AWATER").get.dataType == LongType)
      assert(schema.length == 10)
      assert(shapefileDf.count() == 3220)

      shapefileDf.collect().foreach { row =>
        val geom = row.getJtsGeometry("geometry")
        assert(geom.getSRID == 0)
        assert(geom.isInstanceOf[Polygon] || geom.isInstanceOf[MultiPolygon])
        assert(row.getAs[String]("STATEFP").nonEmpty)
        assert(row.getAs[String]("COUNTYFP").nonEmpty)
        assert(row.getAs[String]("COUNTYNS").nonEmpty)
        assert(row.getAs[String]("AFFGEOID").nonEmpty)
        assert(row.getAs[String]("GEOID").nonEmpty)
        assert(row.getAs[String]("NAME").nonEmpty)
        assert(row.getAs[String]("LSAD").nonEmpty)
        assert(row.getAs[Long]("ALAND") > 0)
        assert(row.getAs[Long]("AWATER") >= 0)
      }
    }

    it("read multipleshapefiles") {
      val shapefileDf = sparkSession.read
        .format("shapefile")
        .load(resourceFolder + "shapefiles/multipleshapefiles")
      val schema = shapefileDf.schema
      assert(schema.find(_.name == "geometry").get.dataType == SpatialTypeSupport.geometryType)
      assert(schema.find(_.name == "STATEFP").get.dataType == StringType)
      assert(schema.find(_.name == "COUNTYFP").get.dataType == StringType)
      assert(schema.find(_.name == "COUNTYNS").get.dataType == StringType)
      assert(schema.find(_.name == "AFFGEOID").get.dataType == StringType)
      assert(schema.find(_.name == "GEOID").get.dataType == StringType)
      assert(schema.find(_.name == "NAME").get.dataType == StringType)
      assert(schema.find(_.name == "LSAD").get.dataType == StringType)
      assert(schema.find(_.name == "ALAND").get.dataType == LongType)
      assert(schema.find(_.name == "AWATER").get.dataType == LongType)
      assert(schema.length == 10)
      assert(shapefileDf.count() == 3220)
    }

    it("read missing") {
      val shapefileDf = sparkSession.read
        .format("shapefile")
        .load(resourceFolder + "shapefiles/missing")
      val schema = shapefileDf.schema
      assert(schema.find(_.name == "geometry").get.dataType == SpatialTypeSupport.geometryType)
      assert(schema.find(_.name == "id").get.dataType == LongType)
      assert(schema.find(_.name == "a").get.dataType == StringType)
      assert(schema.find(_.name == "b").get.dataType == StringType)
      assert(schema.find(_.name == "c").get.dataType == StringType)
      assert(schema.find(_.name == "d").get.dataType == StringType)
      assert(schema.find(_.name == "e").get.dataType == StringType)
      assert(schema.length == 7)
      val rows = shapefileDf.collect()
      assert(rows.length == 3)
      rows.foreach { row =>
        val a = row.getAs[String]("a")
        val b = row.getAs[String]("b")
        val c = row.getAs[String]("c")
        val d = row.getAs[String]("d")
        val e = row.getAs[String]("e")
        if (a.isEmpty) {
          assert(b == "First")
          assert(c == "field")
          assert(d == "is")
          assert(e == "empty")
        } else if (e.isEmpty) {
          assert(a == "Last")
          assert(b == "field")
          assert(c == "is")
          assert(d == "empty")
        } else {
          assert(a == "Are")
          assert(b == "fields")
          assert(c == "are")
          assert(d == "not")
          assert(e == "empty")
        }
      }
    }

    it("read unsupported") {
      val shapefileDf = sparkSession.read
        .format("shapefile")
        .load(resourceFolder + "shapefiles/unsupported")
      val schema = shapefileDf.schema
      assert(schema.find(_.name == "geometry").get.dataType == SpatialTypeSupport.geometryType)
      val rows = shapefileDf.collect()
      assert(rows.length == 10)
      rows.foreach { row =>
        assert(row.getJtsGeometry("geometry") == null)
        assert(!row.isNullAt(row.fieldIndex("id")))
      }
    }

    it("read bad_shx") {
      var shapefileDf = sparkSession.read
        .format("shapefile")
        .load(resourceFolder + "shapefiles/bad_shx")
      val schema = shapefileDf.schema
      assert(schema.find(_.name == "geometry").get.dataType == SpatialTypeSupport.geometryType)
      assert(schema.find(_.name == "field_1").get.dataType == LongType)
      var rows = shapefileDf.collect()
      assert(rows.length == 2)
      rows.foreach { row =>
        val geom = row.getJtsGeometry("geometry")
        if (geom == null) {
          assert(row.getAs[Long]("field_1") == 3)
        } else {
          assert(geom.isInstanceOf[Point])
          assert(row.getAs[Long]("field_1") == 2)
        }
      }

      // Copy the .shp and .dbf files to temporary location, and read the same shapefiles without .shx
      FileUtils.cleanDirectory(new File(temporaryLocation))
      FileUtils.copyFile(
        new File(resourceFolder + "shapefiles/bad_shx/bad_shx.shp"),
        new File(temporaryLocation + "/bad_shx.shp"))
      FileUtils.copyFile(
        new File(resourceFolder + "shapefiles/bad_shx/bad_shx.dbf"),
        new File(temporaryLocation + "/bad_shx.dbf"))
      shapefileDf = sparkSession.read
        .format("shapefile")
        .load(temporaryLocation)
      rows = shapefileDf.collect()
      assert(rows.length == 2)
      rows.foreach { row =>
        val geom = row.getJtsGeometry("geometry")
        if (geom == null) {
          assert(row.getAs[Long]("field_1") == 3)
        } else {
          assert(geom.isInstanceOf[Point])
          assert(row.getAs[Long]("field_1") == 2)
        }
      }
    }

    it("read shapefile whose .shx content lengths include the record header") {
      // Some writers store each .shx content length as the .shp content length plus the 4-word
      // record header, which violates the shapefile spec.
      assertReadsLikeOriginalWithShx { shx =>
        (100 until shx.limit() by 8).foreach { offset =>
          shx.putInt(offset + 4, shx.getInt(offset + 4) + 4)
        }
      }
    }

    it("read shapefile whose .shx repeats an earlier record offset") {
      // Moving back to a record that was already read would pair its geometry with the next
      // .dbf row.
      assertReadsLikeOriginalWithShx { shx =>
        shx.putInt(108, shx.getInt(100))
      }
    }

    it("read contains_null_geom") {
      val shapefileDf = sparkSession.read
        .format("shapefile")
        .load(resourceFolder + "shapefiles/contains_null_geom")
      val schema = shapefileDf.schema
      assert(schema.find(_.name == "geometry").get.dataType == SpatialTypeSupport.geometryType)
      assert(schema.find(_.name == "fInt").get.dataType == LongType)
      assert(schema.find(_.name == "fFloat").get.dataType == DoubleType)
      assert(schema.find(_.name == "fString").get.dataType == StringType)
      assert(schema.length == 4)
      val rows = shapefileDf.collect()
      assert(rows.length == 10)
      rows.foreach { row =>
        val fInt = row.getAs[Long]("fInt")
        val fFloat = row.getAs[Double]("fFloat")
        val fString = row.getAs[String]("fString")
        val geom = row.getJtsGeometry("geometry")
        if (fInt == 2 || fInt == 5) {
          assert(geom == null)
        } else {
          assert(geom.isInstanceOf[Point])
          assert(geom.getCoordinate.x == fInt)
          assert(geom.getCoordinate.y == fInt)
        }
        assert(Math.abs(fFloat - 3.14159 * fInt) < 1e-4)
        assert(fString == s"str_$fInt")
      }
    }

    it("read test_datatypes") {
      val shapefileDf = sparkSession.read
        .format("shapefile")
        .load(resourceFolder + "shapefiles/datatypes")
      val schema = shapefileDf.schema
      assert(schema.find(_.name == "geometry").get.dataType == SpatialTypeSupport.geometryType)
      assert(schema.find(_.name == "id").get.dataType == LongType)
      assert(schema.find(_.name == "aInt").get.dataType == LongType)
      assert(schema.find(_.name == "aUnicode").get.dataType == StringType)
      assert(schema.find(_.name == "aDecimal").get.dataType == DoubleType)
      assert(schema.find(_.name == "aDecimal2").get.dataType == DoubleType)
      assert(schema.find(_.name == "aDate").get.dataType == DateType)
      assert(schema.length == 7)

      val rows = shapefileDf.collect()
      assert(rows.length == 9)
      rows.foreach { row =>
        val geom = row.getJtsGeometry("geometry")
        assert(geom.isInstanceOf[Point])
        assert(geom.getSRID == 4269)
        val idIndex = row.fieldIndex("id")
        if (row.isNullAt(idIndex)) {
          assert(row.isNullAt(row.fieldIndex("aInt")))
          assert(row.getAs[String]("aUnicode").isEmpty)
          assert(row.isNullAt(row.fieldIndex("aDecimal")))
          assert(row.isNullAt(row.fieldIndex("aDecimal2")))
          assert(row.isNullAt(row.fieldIndex("aDate")))
        } else {
          val id = row.getLong(idIndex)
          assert(row.getAs[Long]("aInt") == id)
          assert(row.getAs[String]("aUnicode") == s"测试$id")
          if (id < 10) {
            val decimal = row.getDouble(row.fieldIndex("aDecimal"))
            assert((decimal * 10).toInt == id * 10 + id)
            assert(row.isNullAt(row.fieldIndex("aDecimal2")))
            assert(row.getAs[java.sql.Date]("aDate").toString == s"202$id-0$id-0$id")
          } else {
            assert(row.isNullAt(row.fieldIndex("aDecimal")))
            val decimal = row.getDouble(row.fieldIndex("aDecimal2"))
            assert((decimal * 100).toInt == id * 100 + id)
            assert(row.isNullAt(row.fieldIndex("aDate")))
          }
        }
      }
    }

    it("read numbers that do not fit the width and decimals of their field") {
      FileUtils.cleanDirectory(new File(temporaryLocation))
      val fields = Seq(
        // ArcGIS writes areas and lengths in scientific notation
        ("arcgis", 'F', 19, 11, "3.57583543179e+011") -> 357583543179.0,
        ("arcgis_13", 'F', 13, 11, "1.23400e+002") -> 123.4,
        // GDAL and GeoPandas declare N(24,15) for floating point columns
        ("gdal", 'N', 24, 15, "1000000000.2500000000000") -> 1000000000.25,
        ("wide", 'N', 33, 31, "325912.28898800000000000000000000") -> 325912.288988,
        // More decimals than the field declares
        ("small", 'F', 19, 11, "1.23456789012e-006") -> 1.23456789012e-6,
        ("fits", 'F', 19, 11, "9.99999999990e+007") -> 99999999.999)
      writeShapefile("numbers", fields.map(_._1))

      val shapefileDf = sparkSession.read.format("shapefile").load(temporaryLocation)
      val row = shapefileDf.collect().head
      fields.foreach { case ((name, _, _, _, text), expected) =>
        assert(row.get(row.fieldIndex(name)) == expected, s"for $name with the text $text")
        assert(shapefileDf.schema(name).dataType == DoubleType)
      }
    }

    it("read with .shp path specified") {
      val shapefileDf = sparkSession.read
        .format("shapefile")
        .load(resourceFolder + "shapefiles/datatypes/datatypes1.shp")
      val schema = shapefileDf.schema
      assert(schema.find(_.name == "geometry").get.dataType == SpatialTypeSupport.geometryType)
      assert(schema.find(_.name == "id").get.dataType == LongType)
      assert(schema.find(_.name == "aInt").get.dataType == LongType)
      assert(schema.find(_.name == "aUnicode").get.dataType == StringType)
      assert(schema.find(_.name == "aDecimal").get.dataType == DoubleType)
      assert(schema.find(_.name == "aDate").get.dataType == DateType)
      assert(schema.length == 6)

      val rows = shapefileDf.collect()
      assert(rows.length == 5)
      rows.foreach { row =>
        assert(row.getJtsGeometry("geometry").isInstanceOf[Point])
        val idIndex = row.fieldIndex("id")
        if (row.isNullAt(idIndex)) {
          assert(row.isNullAt(row.fieldIndex("aInt")))
          assert(row.getAs[String]("aUnicode").isEmpty)
          assert(row.isNullAt(row.fieldIndex("aDecimal")))
          assert(row.isNullAt(row.fieldIndex("aDate")))
        } else {
          val id = row.getLong(idIndex)
          assert(row.getAs[Long]("aInt") == id)
          assert(row.getAs[String]("aUnicode") == s"测试$id")
          val decimal = row.getDouble(row.fieldIndex("aDecimal"))
          assert((decimal * 10).toInt == id * 10 + id)
          assert(row.getAs[java.sql.Date]("aDate").toString == s"202$id-0$id-0$id")
        }
      }
    }

    it("read with glob path specified") {
      val shapefileDf = sparkSession.read
        .format("shapefile")
        .load(resourceFolder + "shapefiles/datatypes/datatypes2.*")
      val schema = shapefileDf.schema
      assert(schema.find(_.name == "geometry").get.dataType == SpatialTypeSupport.geometryType)
      assert(schema.find(_.name == "id").get.dataType == LongType)
      assert(schema.find(_.name == "aInt").get.dataType == LongType)
      assert(schema.find(_.name == "aUnicode").get.dataType == StringType)
      assert(schema.find(_.name == "aDecimal2").get.dataType == DoubleType)
      assert(schema.length == 5)

      val rows = shapefileDf.collect()
      assert(rows.length == 4)
      rows.foreach { row =>
        assert(row.getJtsGeometry("geometry").isInstanceOf[Point])
        val id = row.getAs[Long]("id")
        assert(row.getAs[Long]("aInt") == id)
        assert(row.getAs[String]("aUnicode") == s"测试$id")
        val decimal = row.getDouble(row.fieldIndex("aDecimal2"))
        assert((decimal * 100).toInt == id * 100 + id)
      }
    }

    it("read without shx") {
      FileUtils.cleanDirectory(new File(temporaryLocation))
      FileUtils.copyFile(
        new File(resourceFolder + "shapefiles/gis_osm_pois_free_1/gis_osm_pois_free_1.shp"),
        new File(temporaryLocation + "/gis_osm_pois_free_1.shp"))
      FileUtils.copyFile(
        new File(resourceFolder + "shapefiles/gis_osm_pois_free_1/gis_osm_pois_free_1.dbf"),
        new File(temporaryLocation + "/gis_osm_pois_free_1.dbf"))

      val shapefileDf = sparkSession.read
        .format("shapefile")
        .load(temporaryLocation)
      val rows = shapefileDf.collect()
      assert(rows.length == 12873)
      rows.foreach { row =>
        val geom = row.getJtsGeometry("geometry")
        assert(geom.isInstanceOf[Point])
        assert(geom.getSRID == 0)
        assert(row.getAs[String]("osm_id").nonEmpty)
        assert(row.getAs[Long]("code") > 0)
        assert(row.getAs[String]("fclass").nonEmpty)
        assert(row.getAs[String]("name") != null)
      }
    }

    it("read without dbf") {
      FileUtils.cleanDirectory(new File(temporaryLocation))
      FileUtils.copyFile(
        new File(resourceFolder + "shapefiles/gis_osm_pois_free_1/gis_osm_pois_free_1.shp"),
        new File(temporaryLocation + "/gis_osm_pois_free_1.shp"))
      val shapefileDf = sparkSession.read
        .format("shapefile")
        .load(temporaryLocation)
      val schema = shapefileDf.schema
      assert(schema.find(_.name == "geometry").get.dataType == SpatialTypeSupport.geometryType)
      assert(schema.length == 1)

      val rows = shapefileDf.collect()
      assert(rows.length == 12873)
      rows.foreach { row =>
        val geom = row.getJtsGeometry("geometry")
        assert(geom.isInstanceOf[Point])
      }
    }

    it("read without shp") {
      FileUtils.cleanDirectory(new File(temporaryLocation))
      FileUtils.copyFile(
        new File(resourceFolder + "shapefiles/gis_osm_pois_free_1/gis_osm_pois_free_1.dbf"),
        new File(temporaryLocation + "/gis_osm_pois_free_1.dbf"))
      FileUtils.copyFile(
        new File(resourceFolder + "shapefiles/gis_osm_pois_free_1/gis_osm_pois_free_1.shx"),
        new File(temporaryLocation + "/gis_osm_pois_free_1.shx"))
      intercept[Exception] {
        sparkSession.read
          .format("shapefile")
          .load(temporaryLocation)
          .count()
      }

      intercept[Exception] {
        sparkSession.read
          .format("shapefile")
          .load(resourceFolder + "shapefiles/gis_osm_pois_free_1/gis_osm_pois_free_1.shx")
          .count()
      }
    }

    it("read directory containing missing .shp files") {
      FileUtils.cleanDirectory(new File(temporaryLocation))
      // Missing .shp file for datatypes1
      FileUtils.copyFile(
        new File(resourceFolder + "shapefiles/datatypes/datatypes1.dbf"),
        new File(temporaryLocation + "/datatypes1.dbf"))
      FileUtils.copyFile(
        new File(resourceFolder + "shapefiles/datatypes/datatypes2.shp"),
        new File(temporaryLocation + "/datatypes2.shp"))
      FileUtils.copyFile(
        new File(resourceFolder + "shapefiles/datatypes/datatypes2.dbf"),
        new File(temporaryLocation + "/datatypes2.dbf"))
      FileUtils.copyFile(
        new File(resourceFolder + "shapefiles/datatypes/datatypes2.cpg"),
        new File(temporaryLocation + "/datatypes2.cpg"))

      val shapefileDf = sparkSession.read
        .format("shapefile")
        .load(temporaryLocation)
      val rows = shapefileDf.collect()
      assert(rows.length == 4)
      rows.foreach { row =>
        assert(row.getJtsGeometry("geometry").isInstanceOf[Point])
        val id = row.getAs[Long]("id")
        assert(row.getAs[Long]("aInt") == id)
        assert(row.getAs[String]("aUnicode") == s"测试$id")
        val decimal = row.getDouble(row.fieldIndex("aDecimal2"))
        assert((decimal * 100).toInt == id * 100 + id)
      }
    }

    it("read partitioned directory") {
      FileUtils.cleanDirectory(new File(temporaryLocation))
      Files.createDirectory(new File(temporaryLocation + "/part=1").toPath)
      Files.createDirectory(new File(temporaryLocation + "/part=2").toPath)
      FileUtils.copyFile(
        new File(resourceFolder + "shapefiles/datatypes/datatypes1.shp"),
        new File(temporaryLocation + "/part=1/datatypes1.shp"))
      FileUtils.copyFile(
        new File(resourceFolder + "shapefiles/datatypes/datatypes1.dbf"),
        new File(temporaryLocation + "/part=1/datatypes1.dbf"))
      FileUtils.copyFile(
        new File(resourceFolder + "shapefiles/datatypes/datatypes1.cpg"),
        new File(temporaryLocation + "/part=1/datatypes1.cpg"))
      FileUtils.copyFile(
        new File(resourceFolder + "shapefiles/datatypes/datatypes2.shp"),
        new File(temporaryLocation + "/part=2/datatypes2.shp"))
      FileUtils.copyFile(
        new File(resourceFolder + "shapefiles/datatypes/datatypes2.dbf"),
        new File(temporaryLocation + "/part=2/datatypes2.dbf"))
      FileUtils.copyFile(
        new File(resourceFolder + "shapefiles/datatypes/datatypes2.cpg"),
        new File(temporaryLocation + "/part=2/datatypes2.cpg"))

      val shapefileDf = sparkSession.read
        .format("shapefile")
        .load(temporaryLocation)
        .select("part", "id", "aInt", "aUnicode", "geometry")
      val rows = shapefileDf.collect()
      assert(rows.length == 9)
      rows.foreach { row =>
        assert(row.getJtsGeometry("geometry").isInstanceOf[Point])
        val id = row.getAs[Long]("id")
        assert(row.getAs[Long]("aInt") == id)
        if (id < 10) {
          assert(row.getAs[Int]("part") == 1)
        } else {
          assert(row.getAs[Int]("part") == 2)
        }
        if (id > 0) {
          assert(row.getAs[String]("aUnicode") == s"测试$id")
        }
      }

      // Using partition filters
      val filteredRows = shapefileDf.where("part = 2").collect()
      assert(filteredRows.length == 4)
      filteredRows.foreach { row =>
        assert(row.getJtsGeometry("geometry").isInstanceOf[Point])
        assert(row.getAs[Int]("part") == 2)
        val id = row.getAs[Long]("id")
        assert(id > 10)
        assert(row.getAs[Long]("aInt") == id)
        assert(row.getAs[String]("aUnicode") == s"测试$id")
      }
    }

    it("read with recursiveFileLookup") {
      FileUtils.cleanDirectory(new File(temporaryLocation))
      Files.createDirectory(new File(temporaryLocation + "/part1").toPath)
      Files.createDirectory(new File(temporaryLocation + "/part2").toPath)
      FileUtils.copyFile(
        new File(resourceFolder + "shapefiles/datatypes/datatypes1.shp"),
        new File(temporaryLocation + "/part1/datatypes1.shp"))
      FileUtils.copyFile(
        new File(resourceFolder + "shapefiles/datatypes/datatypes1.dbf"),
        new File(temporaryLocation + "/part1/datatypes1.dbf"))
      FileUtils.copyFile(
        new File(resourceFolder + "shapefiles/datatypes/datatypes1.cpg"),
        new File(temporaryLocation + "/part1/datatypes1.cpg"))
      FileUtils.copyFile(
        new File(resourceFolder + "shapefiles/datatypes/datatypes2.shp"),
        new File(temporaryLocation + "/part2/datatypes2.shp"))
      FileUtils.copyFile(
        new File(resourceFolder + "shapefiles/datatypes/datatypes2.dbf"),
        new File(temporaryLocation + "/part2/datatypes2.dbf"))
      FileUtils.copyFile(
        new File(resourceFolder + "shapefiles/datatypes/datatypes2.cpg"),
        new File(temporaryLocation + "/part2/datatypes2.cpg"))

      val shapefileDf = sparkSession.read
        .format("shapefile")
        .option("recursiveFileLookup", "true")
        .load(temporaryLocation)
        .select("id", "aInt", "aUnicode", "geometry")
      val rows = shapefileDf.collect()
      assert(rows.length == 9)
      rows.foreach { row =>
        assert(row.getJtsGeometry("geometry").isInstanceOf[Point])
        val id = row.getAs[Long]("id")
        assert(row.getAs[Long]("aInt") == id)
        if (id > 0) {
          assert(row.getAs[String]("aUnicode") == s"测试$id")
        }
      }
    }

    it("read with custom geometry column name") {
      val shapefileDf = sparkSession.read
        .format("shapefile")
        .option("geometry.name", "geom")
        .load(resourceFolder + "shapefiles/gis_osm_pois_free_1")
      val schema = shapefileDf.schema
      assert(schema.find(_.name == "geom").get.dataType == SpatialTypeSupport.geometryType)
      assert(schema.find(_.name == "osm_id").get.dataType == StringType)
      assert(schema.find(_.name == "code").get.dataType == LongType)
      assert(schema.find(_.name == "fclass").get.dataType == StringType)
      assert(schema.find(_.name == "name").get.dataType == StringType)
      assert(schema.length == 5)
      val rows = shapefileDf.collect()
      assert(rows.length == 12873)
      rows.foreach { row =>
        val geom = row.getJtsGeometry("geom")
        assert(geom.isInstanceOf[Point])
        assert(row.getAs[String]("osm_id").nonEmpty)
        assert(row.getAs[Long]("code") > 0)
        assert(row.getAs[String]("fclass").nonEmpty)
        assert(row.getAs[String]("name") != null)
      }

      val exception = intercept[Exception] {
        sparkSession.read
          .format("shapefile")
          .option("geometry.name", "osm_id")
          .load(resourceFolder + "shapefiles/gis_osm_pois_free_1")
      }
      assert(
        exception.getMessage.contains(
          "osm_id is reserved for geometry but appears in non-spatial attributes"))
    }

    it("read with shape key column") {
      val shapefileDf = sparkSession.read
        .format("shapefile")
        .option("key.name", "fid")
        .load(resourceFolder + "shapefiles/datatypes")
        .select("id", "fid", "geometry", "aUnicode")
      val schema = shapefileDf.schema
      assert(schema.find(_.name == "geometry").get.dataType == SpatialTypeSupport.geometryType)
      assert(schema.find(_.name == "id").get.dataType == LongType)
      assert(schema.find(_.name == "fid").get.dataType == LongType)
      assert(schema.find(_.name == "aUnicode").get.dataType == StringType)
      val rows = shapefileDf.collect()
      assert(rows.length == 9)
      rows.foreach { row =>
        val geom = row.getJtsGeometry("geometry")
        assert(geom.isInstanceOf[Point])
        val id = row.getAs[Long]("id")
        if (id > 0) {
          assert(row.getAs[Long]("fid") == id % 10)
          assert(row.getAs[String]("aUnicode") == s"测试$id")
        } else {
          assert(row.getAs[Long]("fid") == 5)
        }
      }
    }

    it("read with both custom geometry column and shape key column") {
      val shapefileDf = sparkSession.read
        .format("shapefile")
        .option("geometry.name", "g")
        .option("key.name", "fid")
        .load(resourceFolder + "shapefiles/datatypes")
        .select("id", "fid", "g", "aUnicode")
      val schema = shapefileDf.schema
      assert(schema.find(_.name == "g").get.dataType == SpatialTypeSupport.geometryType)
      assert(schema.find(_.name == "id").get.dataType == LongType)
      assert(schema.find(_.name == "fid").get.dataType == LongType)
      assert(schema.find(_.name == "aUnicode").get.dataType == StringType)
      val rows = shapefileDf.collect()
      assert(rows.length == 9)
      rows.foreach { row =>
        val geom = row.getJtsGeometry("g")
        assert(geom.isInstanceOf[Point])
        val id = row.getAs[Long]("id")
        if (id > 0) {
          assert(row.getAs[Long]("fid") == id % 10)
          assert(row.getAs[String]("aUnicode") == s"测试$id")
        } else {
          assert(row.getAs[Long]("fid") == 5)
        }
      }
    }

    it("read with invalid shape key column") {
      val exception = intercept[Exception] {
        sparkSession.read
          .format("shapefile")
          .option("geometry.name", "g")
          .option("key.name", "aDate")
          .load(resourceFolder + "shapefiles/datatypes")
      }
      assert(
        exception.getMessage.contains(
          "aDate is reserved for shape key but appears in non-spatial attributes"))

      val exception2 = intercept[Exception] {
        sparkSession.read
          .format("shapefile")
          .option("geometry.name", "g")
          .option("key.name", "g")
          .load(resourceFolder + "shapefiles/datatypes")
      }
      assert(exception2.getMessage.contains("geometry.name and key.name cannot be the same"))
    }

    it("read with custom charset") {
      FileUtils.cleanDirectory(new File(temporaryLocation))
      FileUtils.copyFile(
        new File(resourceFolder + "shapefiles/datatypes/datatypes2.shp"),
        new File(temporaryLocation + "/datatypes2.shp"))
      FileUtils.copyFile(
        new File(resourceFolder + "shapefiles/datatypes/datatypes2.dbf"),
        new File(temporaryLocation + "/datatypes2.dbf"))

      val shapefileDf = sparkSession.read
        .format("shapefile")
        .option("charset", "GB2312")
        .load(temporaryLocation)
      val rows = shapefileDf.collect()
      assert(rows.length == 4)
      rows.foreach { row =>
        assert(row.getJtsGeometry("geometry").isInstanceOf[Point])
        val id = row.getAs[Long]("id")
        assert(row.getAs[Long]("aInt") == id)
        assert(row.getAs[String]("aUnicode") == s"测试$id")
        val decimal = row.getDouble(row.fieldIndex("aDecimal2"))
        assert((decimal * 100).toInt == id * 100 + id)
      }
    }

    it("read with custom schema") {
      val customSchema = StructType(
        Seq(
          StructField("osm_id", StringType),
          StructField("code2", LongType),
          StructField("geometry", GeometryUDT())))
      val shapefileDf = sparkSession.read
        .format("shapefile")
        .schema(customSchema)
        .load(resourceFolder + "shapefiles/gis_osm_pois_free_1")
      assert(shapefileDf.schema == customSchema)
      val rows = shapefileDf.collect()
      assert(rows.length == 12873)
      rows.foreach { row =>
        val geom = row.getJtsGeometry("geometry")
        assert(geom.isInstanceOf[Point])
        assert(row.getAs[String]("osm_id").nonEmpty)
        assert(row.isNullAt(row.fieldIndex("code2")))
      }
    }

    it("should read shapes of various types") {
      // There are multiple directories under shapefiles/shapetypes, each containing a shapefile.
      // We'll iterate over each directory and read the shapefile within it.
      val shapeTypesDir = new File(resourceFolder + "shapefiles/shapetypes")
      val shapeTypeDirs = shapeTypesDir.listFiles().filter(_.isDirectory)
      shapeTypeDirs.foreach { shapeTypeDir =>
        val fileName = shapeTypeDir.getName
        val hasZ = fileName.endsWith("zm") || fileName.endsWith("z")
        val hasM = fileName.endsWith("zm") || fileName.endsWith("m")
        val shapeType =
          if (fileName.startsWith("point")) "POINT"
          else if (fileName.startsWith("linestring")) "LINESTRING"
          else if (fileName.startsWith("multipoint")) "MULTIPOINT"
          else "POLYGON"
        val expectedWktPrefix =
          if (!hasZ && !hasM) shapeType
          else {
            shapeType + " " + (if (hasZ) "Z" else "") + (if (hasM) "M" else "")
          }

        val shapefileDf = sparkSession.read
          .format("shapefile")
          .load(shapeTypeDir.getAbsolutePath)
        val schema = shapefileDf.schema
        assert(schema.find(_.name == "geometry").get.dataType == SpatialTypeSupport.geometryType)
        val rows = shapefileDf.collect()
        assert(rows.length > 0)

        // Validate the geometry type and WKT prefix
        val wktWriter = new WKTWriter(4)
        val rowsMap = mutable.Map[String, Geometry]()
        rows.foreach { row =>
          val id = row.getAs[String]("id")
          val geom = row.getJtsGeometry("geometry")
          val wkt = wktWriter.write(geom)
          assert(wkt.startsWith(expectedWktPrefix))
          assert(geom != null)
          rowsMap.put(id, geom)
        }

        // Validate the geometry values by reading the CSV file containing the same data
        val csvDf = sparkSession.read
          .format("csv")
          .option("header", "true")
          .load(shapeTypeDir.getAbsolutePath + "/*.csv")
        val wktReader = new WKTReader()
        csvDf.collect().foreach { row =>
          val id = row.getAs[String]("id")
          val wkt = row.getAs[String]("wkt")
          val geom = wktReader.read(wkt)
          assert(rowsMap(id).equals(geom))
        }
      }
    }

    it("should expose _metadata struct with all expected fields") {
      val df = sparkSession.read
        .format("shapefile")
        .load(resourceFolder + "shapefiles/gis_osm_pois_free_1")
      val metaDf = df.select("_metadata")
      val metaSchema = metaDf.schema("_metadata").dataType.asInstanceOf[StructType]
      val expectedFields =
        Seq(
          "file_path",
          "file_name",
          "file_size",
          "file_block_start",
          "file_block_length",
          "file_modification_time")
      assert(metaSchema.fieldNames.toSeq == expectedFields)
      assert(metaSchema("file_path").dataType == StringType)
      assert(metaSchema("file_name").dataType == StringType)
      assert(metaSchema("file_size").dataType == LongType)
      assert(metaSchema("file_block_start").dataType == LongType)
      assert(metaSchema("file_block_length").dataType == LongType)
      assert(metaSchema("file_modification_time").dataType == TimestampType)
    }

    it("should not include _metadata in select(*)") {
      val df = sparkSession.read
        .format("shapefile")
        .load(resourceFolder + "shapefiles/gis_osm_pois_free_1")
      val columns = df.columns
      assert(!columns.contains("_metadata"))
    }

    it("should return correct file_path and file_name in _metadata") {
      val df = sparkSession.read
        .format("shapefile")
        .load(resourceFolder + "shapefiles/gis_osm_pois_free_1")
      val metaRows = df.select("_metadata.file_path", "_metadata.file_name").distinct().collect()
      assert(metaRows.length == 1)
      val filePath = metaRows.head.getString(0)
      val fileName = metaRows.head.getString(1)
      assert(filePath.endsWith("gis_osm_pois_free_1.shp"))
      assert(fileName == "gis_osm_pois_free_1.shp")
    }

    it("should return actual file_size matching the .shp file on disk") {
      val shpFile =
        new File(resourceFolder + "shapefiles/gis_osm_pois_free_1/gis_osm_pois_free_1.shp")
      val expectedSize = shpFile.length()
      val df = sparkSession.read
        .format("shapefile")
        .load(resourceFolder + "shapefiles/gis_osm_pois_free_1")
      val sizes = df.select("_metadata.file_size").distinct().collect()
      assert(sizes.length == 1)
      assert(sizes.head.getLong(0) == expectedSize)
    }

    it(
      "should return file_block_start=0 and file_block_length=file_size for non-splittable shapefiles") {
      val shpFile =
        new File(resourceFolder + "shapefiles/gis_osm_pois_free_1/gis_osm_pois_free_1.shp")
      val expectedSize = shpFile.length()
      val df = sparkSession.read
        .format("shapefile")
        .load(resourceFolder + "shapefiles/gis_osm_pois_free_1")
      val rows = df
        .select("_metadata.file_block_start", "_metadata.file_block_length")
        .distinct()
        .collect()
      assert(rows.length == 1)
      assert(rows.head.getLong(0) == 0L) // file_block_start
      assert(rows.head.getLong(1) == expectedSize) // file_block_length
    }

    it("should return file_modification_time matching the .shp file on disk") {
      val shpFile =
        new File(resourceFolder + "shapefiles/gis_osm_pois_free_1/gis_osm_pois_free_1.shp")
      // File.lastModified() returns milliseconds, Spark TimestampType stores microseconds
      val expectedModTimeMs = shpFile.lastModified()
      val df = sparkSession.read
        .format("shapefile")
        .load(resourceFolder + "shapefiles/gis_osm_pois_free_1")
      val times =
        df.select("_metadata.file_modification_time").distinct().collect()
      assert(times.length == 1)
      val modTime = times.head.getTimestamp(0)
      assert(modTime != null)
      // Timestamp.getTime() returns milliseconds
      assert(modTime.getTime == expectedModTimeMs)
    }

    it("should return correct metadata values per file when reading multiple shapefiles") {
      val map1Shp =
        new File(resourceFolder + "shapefiles/multipleshapefiles/map1.shp")
      val map2Shp =
        new File(resourceFolder + "shapefiles/multipleshapefiles/map2.shp")
      val df = sparkSession.read
        .format("shapefile")
        .load(resourceFolder + "shapefiles/multipleshapefiles")
      val metaRows = df
        .select(
          "_metadata.file_name",
          "_metadata.file_size",
          "_metadata.file_block_start",
          "_metadata.file_block_length")
        .distinct()
        .collect()
      assert(metaRows.length == 2)
      val byName = metaRows.map(r => r.getString(0) -> r).toMap
      // map1.shp
      assert(byName("map1.shp").getLong(1) == map1Shp.length())
      assert(byName("map1.shp").getLong(2) == 0L)
      assert(byName("map1.shp").getLong(3) == map1Shp.length())
      // map2.shp
      assert(byName("map2.shp").getLong(1) == map2Shp.length())
      assert(byName("map2.shp").getLong(2) == 0L)
      assert(byName("map2.shp").getLong(3) == map2Shp.length())
    }

    it("should allow filtering on _metadata fields") {
      val df = sparkSession.read
        .format("shapefile")
        .load(resourceFolder + "shapefiles/multipleshapefiles")
      val totalCount = df.count()
      val map1Df = df.filter(df("_metadata.file_name") === "map1.shp")
      val map2Df = df.filter(df("_metadata.file_name") === "map2.shp")
      assert(map1Df.count() > 0)
      assert(map2Df.count() > 0)
      assert(map1Df.count() + map2Df.count() == totalCount)
    }

    it("should select _metadata along with data columns") {
      val df = sparkSession.read
        .format("shapefile")
        .load(resourceFolder + "shapefiles/gis_osm_pois_free_1")
      val result = df.select("osm_id", "_metadata.file_name").collect()
      assert(result.length == 12873)
      result.foreach { row =>
        assert(row.getString(0).nonEmpty)
        assert(row.getString(1) == "gis_osm_pois_free_1.shp")
      }
    }

    it("should return correct metadata for each file in multi-shapefile directory") {
      val dt1Shp = new File(resourceFolder + "shapefiles/datatypes/datatypes1.shp")
      val dt2Shp = new File(resourceFolder + "shapefiles/datatypes/datatypes2.shp")
      val df = sparkSession.read
        .format("shapefile")
        .load(resourceFolder + "shapefiles/datatypes")
      val result = df
        .select(
          "_metadata.file_path",
          "_metadata.file_name",
          "_metadata.file_size",
          "_metadata.file_block_start",
          "_metadata.file_block_length",
          "_metadata.file_modification_time")
        .distinct()
        .collect()
      assert(result.length == 2)
      val byName = result.map(r => r.getString(1) -> r).toMap
      // datatypes1.shp
      val r1 = byName("datatypes1.shp")
      assert(r1.getString(0).endsWith("datatypes1.shp"))
      assert(r1.getLong(2) == dt1Shp.length())
      assert(r1.getLong(3) == 0L)
      assert(r1.getLong(4) == dt1Shp.length())
      assert(r1.getTimestamp(5).getTime == dt1Shp.lastModified())
      // datatypes2.shp
      val r2 = byName("datatypes2.shp")
      assert(r2.getString(0).endsWith("datatypes2.shp"))
      assert(r2.getLong(2) == dt2Shp.length())
      assert(r2.getLong(3) == 0L)
      assert(r2.getLong(4) == dt2Shp.length())
      assert(r2.getTimestamp(5).getTime == dt2Shp.lastModified())
    }

    it("reading shapefile by .shp path should not produce FileStreamSink metadata warning") {
      // GH-2650: When reading shapefiles by .shp path, ShapefileDataSource.transformPaths
      // converts it to a glob pattern (e.g., "file.???"). Without the fix, Spark's
      // FileTable.fileIndex calls FileStreamSink.hasMetadata which tries to stat the glob
      // path as a directory, causing a FileNotFoundException and a spurious WARN log:
      // "Assume no metadata directory. Error while looking for metadata directory..."
      val capturedWarnings = new JList[String]()
      val appender = new AppenderSkeleton {
        override def append(event: LoggingEvent): Unit = {
          val msg = event.getRenderedMessage
          if (msg != null && msg.contains("Assume no metadata directory")) {
            capturedWarnings.add(msg)
          }
        }
        override def close(): Unit = {}
        override def requiresLayout(): Boolean = false
      }
      appender.setThreshold(Level.WARN)
      val rootLogger = Logger.getRootLogger
      rootLogger.addAppender(appender)
      try {
        val df = sparkSession.read
          .format("shapefile")
          .load(resourceFolder + "shapefiles/datatypes/datatypes1.shp")
        df.collect()
        assert(
          capturedWarnings.isEmpty,
          "FileStreamSink metadata warning should not be emitted when reading shapefiles " +
            "by .shp path. This warning is caused by FileStreamSink.hasMetadata trying to " +
            "stat the glob path as a directory. Captured warnings: " + capturedWarnings)
      } finally {
        rootLogger.removeAppender(appender)
      }
    }
  }
}

private class CountingPrjFileSystem extends LocalFileSystem {
  override def open(path: Path, bufferSize: Int): FSDataInputStream = {
    if (path.getName.endsWith(".prj")) CountingPrjFileSystem.opens.incrementAndGet()
    super.open(path, bufferSize)
  }
}

private object CountingPrjFileSystem {
  val opens = new AtomicInteger()
}
