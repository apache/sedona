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
import org.apache.sedona.sql.UDF.Catalog
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{Expression, Literal}
import org.apache.spark.sql.sedona_sql.UDT.GeometryUDT
import org.apache.spark.sql.types.{ArrayType, DataType}

import scala.io.Source

class NullInputSuite extends TestBaseScala {
  private lazy val policies = {
    val source = Source.fromResource("empty-geometry-policies.txt")
    try {
      source
        .getLines()
        .map(_.trim)
        .filterNot(line => line.isEmpty || line.startsWith("#"))
        .map { line =>
          val Array(name, policy, engines) = line.split("\\s+")
          (name, policy, engines.split(","))
        }
        .collect {
          case (name, policy, engines) if engines.contains("spark") =>
            name.toLowerCase(java.util.Locale.ROOT) -> policy
        }
        .toMap
    } finally {
      source.close()
    }
  }

  it("executes every Spark NULL_ON_EMPTY policy with a valid empty input") {
    val names = policies.collect { case (name, "NULL_ON_EMPTY") => name }.toSeq.sorted
    assert(names.nonEmpty)
    val expressions = names.map { name =>
      val args = name match {
        case "rs_value" | "rs_worldtorastercoord" | "rs_worldtorastercoordx" |
            "rs_worldtorastercoordy" =>
          "rast, p"
        case "st_3ddistance" | "st_3dmakebox" | "st_azimuth" | "st_distance" |
            "st_distancesphere" | "st_distancespheroid" | "st_frechetdistance" |
            "st_hausdorffdistance" | "st_longestline" | "st_makebox2d" | "st_maxdistance" |
            "st_shortestline" =>
          "p, q"
        case "st_approximatemedialaxis" | "st_straightskeleton" => "poly"
        case "st_generatepoints" => "poly, 1"
        case "st_geohash" => "p, 5"
        case "st_addpoint" | "st_linelocatepoint" | "st_interpolatepoint" => "measured, p"
        case "st_offsetcurve" => "emptyLine, 1.0"
        case "st_project" => "p, 1.0, 0.0"
        case "st_setpoint" => "measured, 0, p"
        case _ => "p"
      }
      s"$name($args) IS NULL"
    }
    val row = sparkSession
      .sql(s"""
      |SELECT ${expressions.mkString(", ")}
      |FROM (SELECT ST_GeomFromWKT('POINT EMPTY') AS p, ST_Point(1, 2) AS q,
      |             ST_GeomFromWKT('LINESTRING EMPTY') AS emptyLine,
      |             ST_GeomFromWKT('LINESTRING M (0 0 10, 2 0 20)') AS measured,
      |             ST_GeomFromWKT('POLYGON EMPTY') AS poly,
      |             RS_MakeEmptyRaster(1, 2, 2, 0, 2, 1) AS rast)
      |""".stripMargin)
      .head()
    names.indices.foreach(i => assert(row.getBoolean(i), names(i)))
  }

  it("checks geometry inputs and SQL NULL propagation across inferred overloads") {
    Catalog.expressions.foreach { case (identifier, info, _) =>
      val cls = Class.forName(info.getClassName)
      if (classOf[InferredExpression].isAssignableFrom(cls)) {
        // Construct directly so the catalog does not select a single overload or fill defaults.
        val expression = cls
          .getConstructor(classOf[Seq[Expression]])
          .newInstance(Seq.empty[Expression])
          .asInstanceOf[InferredExpression]
        val hasGeometry = expression.fSeq.exists(_.sparkInputTypes.exists {
          case ArrayType(element, _) => element == GeometryUDT()
          case t => t == GeometryUDT()
        })
        val policy = policies(identifier.funcName.toLowerCase(java.util.Locale.ROOT))
        assert(hasGeometry == (policy != "NO_GEOMETRY"), identifier.funcName)
        expression.fSeq.foreach { f =>
          withClue(s"${identifier.funcName}${f.sparkInputTypes}") {
            val extractors = f.argExtractorBuilders
              .zip(f.sparkInputTypes)
              .map { case (extract, dataType) =>
                extract(Literal.create(null, dataType.asInstanceOf[DataType]))
              }
              .toArray
            extractors.foreach(extract => assert(extract(InternalRow.empty) == null))
            val result = f.evaluatorBuilder(extractors)(InternalRow.empty)
            assert(f.serializer(result) == null)
          }
        }
      }
    }
  }

  it("distinguishes SQL NULL from empty geometries at evaluation time") {
    val rows = sparkSession
      .sql("""
        |SELECT ST_Azimuth(p, q), ST_Azimuth(q, p), ST_IsEmpty(p), ST_Area(p), ST_GeoHash(p, 5)
        |FROM (
        |  SELECT id, CASE id
        |    WHEN 0 THEN ST_GeomFromWKT('POINT (0 0)')
        |    WHEN 1 THEN ST_GeomFromWKT('POINT EMPTY')
        |  END AS p, ST_GeomFromWKT('POINT (1 1)') AS q
        |  FROM range(3)
        |) ORDER BY id
        |""".stripMargin)
      .collect()
    assert(math.abs(rows(0).getDouble(0) - math.Pi / 4) < 1e-12)
    assert(rows(0).getString(4) == "s0000")
    assert(rows(1).isNullAt(0) && rows(1).isNullAt(1))
    assert(rows(1).getBoolean(2))
    assert(rows(1).getDouble(3) == 0.0)
    assert(rows(1).isNullAt(4))
    assert(rows(2).toSeq.forall(_ == null))
  }

  it("ignores empty members when computing Hausdorff distance") {
    val row = sparkSession
      .sql("""
        |SELECT ST_HausdorffDistance(points, origin), ST_HausdorffDistance(origin, points, 0.5),
        |       ST_HausdorffDistance(ST_GeomFromWKT('MULTIPOINT EMPTY'), origin)
        |FROM (SELECT ST_GeomFromWKT('MULTIPOINT (EMPTY, (3 4))') AS points,
        |             ST_Point(0, 0) AS origin)
        |""".stripMargin)
      .head()
    assert(row.getDouble(0) == 5.0 && row.getDouble(1) == 5.0)
    assert(row.isNullAt(2))
  }

  it("distinguishes absent ordinates from explicit NaN after Spark serialization") {
    val rows = sparkSession
      .sql("""
        |SELECT ST_Point(id, 2) AS xy, ST_PointZ(id, 2, CAST('NaN' AS DOUBLE)) AS xyz,
        |       ST_MakePoint(id, 2, CAST('NaN' AS DOUBLE)) AS made,
        |       ST_GeomFromWKT(concat('POINT M (', id, ' 2 NaN)')) AS xym
        |FROM range(2)
        |""".stripMargin)
      .repartition(2)
      .selectExpr(
        "ST_Z(xy)",
        "ST_M(xy)",
        "ST_M(xyz)",
        "ST_Z(xym)",
        "ST_Z(xyz)",
        "ST_Z(made)",
        "ST_M(xym)")
      .collect()
    assert(rows.length == 2)
    rows.foreach { row =>
      assert((0 until 4).forall(row.isNullAt))
      assert((4 until 7).forall(i => row.getDouble(i).isNaN))
    }
  }

  it("returns null when projection, interpolation or line editing needs a missing coordinate") {
    val row = sparkSession
      .sql("""
        |SELECT ST_Project(emptyPoint, 2, 0), ST_Project(emptyPoint, 2, 0, true),
        |       ST_InterpolatePoint(measured, emptyPoint), ST_InterpolatePoint(emptyLine, p),
        |       ST_AddPoint(line, emptyPoint), ST_AddPoint(emptyLine, p, 0),
        |       ST_SetPoint(line, 0, emptyPoint), ST_SetPoint(emptyLine, 0, p),
        |       ST_Y(ST_Project(p, 2, 0)), ST_InterpolatePoint(measured, p),
        |       ST_AsText(ST_AddPoint(line, p)), ST_AsText(ST_SetPoint(line, 0, p))
        |FROM (SELECT ST_GeomFromWKT('POINT EMPTY') AS emptyPoint,
        |             ST_GeomFromWKT('LINESTRING EMPTY') AS emptyLine,
        |             ST_GeomFromWKT('POINT (1 1)') AS p,
        |             ST_GeomFromWKT('LINESTRING (0 0, 2 0)') AS line,
        |             ST_GeomFromWKT('LINESTRING M (0 0 10, 2 0 20)') AS measured)
        |""".stripMargin)
      .head()
    assert((0 until 8).forall(row.isNullAt))
    assert(row.getDouble(8) == 3.0)
    assert(row.getDouble(9) == 15.0)
    assert(row.getString(10) == "LINESTRING (0 0, 2 0, 1 1)")
    assert(row.getString(11) == "LINESTRING (1 1, 2 0)")
  }

  it("validates ST_InterpolatePoint types and SRIDs even when the point is empty") {
    val cases = Seq(
      ("POINT (1 2)", "POINT EMPTY", "First argument is of type Point"),
      (
        "SRID=4326;LINESTRING M (0 0 0, 2 0 2)",
        "SRID=3857;POINT EMPTY",
        "The Line has SRID 4326 and Point has SRID 3857"))
    cases.foreach { case (line, point, message) =>
      val error = intercept[Exception] {
        sparkSession
          .sql(s"SELECT ST_InterpolatePoint(ST_GeomFromEWKT('$line'), ST_GeomFromEWKT('$point'))")
          .head()
      }
      assert(error.getMessage.contains(message))
    }
  }

  it("returns null for empty inscribed circles but preserves defined empty geometry results") {
    val row = sparkSession
      .sql("""
        |SELECT ST_MaximumInscribedCircle(emptyPolygon),
        |       ST_MaximumInscribedCircle(emptyPolygon, 0.1),
        |       ST_AsText(ST_MakeLine(emptyPoint, ST_Point(1, 2))),
        |       ST_AsText(ST_MakeLine(emptyPoint, emptyPoint)),
        |       ST_AsText(ST_VoronoiPolygons(points, 0.0, emptyPolygon))
        |FROM (SELECT ST_GeomFromWKT('POLYGON EMPTY') AS emptyPolygon,
        |             ST_GeomFromWKT('POINT EMPTY') AS emptyPoint,
        |             ST_GeomFromWKT('MULTIPOINT ((0 0), (1 1))') AS points)
        |""".stripMargin)
      .head()
    assert(row.isNullAt(0) && row.isNullAt(1))
    assert(row.getString(2) == "LINESTRING (1 2, 1 2)")
    assert(row.getString(3) == "LINESTRING EMPTY")
    assert(row.getString(4) == "GEOMETRYCOLLECTION EMPTY")
  }

  it("propagates null coordinates and tolerances while preserving optional arguments") {
    val row = sparkSession
      .sql("""
        |SELECT ST_Area(ST_MakePolygon(ST_GeomFromWKT('LINESTRING (0 0, 0 2, 2 2, 0 0)'), NULL)),
        |       ST_MakePoint(NULL, 1), ST_MakePoint(1, NULL), ST_X(ST_MakePoint(1, 1, NULL, NULL)),
        |       ST_VoronoiPolygons(points, NULL, NULL), ST_NumGeometries(ST_VoronoiPolygons(points))
        |FROM (SELECT ST_GeomFromWKT('MULTIPOINT ((0 0), (1 1))') AS points)
        |""".stripMargin)
      .head()
    assert(row.getDouble(0) == 2.0)
    assert(row.isNullAt(1) && row.isNullAt(2) && row.getDouble(3) == 1.0)
    assert(row.isNullAt(4) && row.getInt(5) == 2)
  }

  it("requires map algebra scripts and source rasters") {
    val row = sparkSession
      .sql("""
        |SELECT RS_MapAlgebra(r, NULL, NULL),
        |       RS_MapAlgebra(NULL, NULL, 'out = rast[0];', NULL),
        |       RS_MapAlgebra(r, NULL, NULL, 'out = rast[0];', NULL)
        |FROM (SELECT RS_MakeEmptyRaster(1, 1, 1, 0.0, 0.0, 1.0) AS r)
        |""".stripMargin)
      .head()
    assert(row.toSeq.forall(_ == null))
  }

  it("propagates null arrays in raster expressions") {
    val row = sparkSession
      .sql("""
        |SELECT RS_Mean(CAST(NULL AS ARRAY<DOUBLE>)),
        |       RS_Add(array(1D), CAST(NULL AS ARRAY<DOUBLE>)),
        |       RS_FetchRegion(array(1D), CAST(NULL AS ARRAY<INT>), array(1, 1)),
        |       RS_Band(RS_MakeEmptyRaster(1, 1, 1, 0.0, 0.0, 1.0), CAST(NULL AS ARRAY<INT>))
        |""".stripMargin)
      .head()
    assert(row.toSeq.forall(_ == null))
  }

  it("allows null no-data values and resampling algorithms while guarding required inputs") {
    val row = sparkSession
      .sql("""
        |SELECT RS_AddBandFromArray(r, NULL, 1),
        |       RS_AddBandFromArray(r, NULL, 1, NULL),
        |       RS_Resample(NULL, r, false, NULL),
        |       RS_Resample(r, NULL, 1, false, NULL),
        |       RS_Resample(r, 1, 1, NULL, 0, false, NULL),
        |       RS_NumBands(RS_AddBandFromArray(r, array(1D), 1, NULL)),
        |       RS_NumBands(RS_Resample(r, 1, 1, false, NULL))
        |FROM (SELECT RS_MakeEmptyRaster(1, 1, 1, 0.0, 0.0, 1.0) AS r)
        |""".stripMargin)
      .head()
    assert(row.toSeq.take(5).forall(_ == null))
    assert(row.getInt(5) == 1 && row.getInt(6) == 1)
  }

  it("requires tile dimensions but accepts null band indices and padding values") {
    val raster = sparkSession.sql("SELECT RS_MakeEmptyRaster(1, 1, 2, 0.0, 0.0, 1.0) AS r")
    val row = raster
      .selectExpr(
        "RS_Tile(r, NULL, 1)",
        "RS_Tile(r, NULL, NULL, 1, false, NULL)",
        "size(RS_Tile(r, NULL, 1, 1, false, NULL))")
      .head()
    assert(row.isNullAt(0) && row.isNullAt(1) && row.getInt(2) == 2)
    assert(raster.selectExpr("RS_TileExplode(r, NULL, 1)").collect().isEmpty)
  }

  it("distinguishes null padding from a missing tile height in RS_TileExplode") {
    val raster = sparkSession.sql("SELECT RS_MakeEmptyRaster(1, 2, 2, 0.0, 0.0, 1.0) AS r")
    assert(raster.selectExpr("RS_TileExplode(r, 1, 1, CAST(NULL AS BOOLEAN), 0D)").count() == 4)
    assert(raster.selectExpr("RS_TileExplode(r, 1, 1, NULL, 0D)").count() == 4)
    assert(raster.selectExpr("RS_TileExplode(r, 1, 1, NULL, false)").count() == 0)
  }
}
