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
package org.apache.sedona.common;

import static org.apache.sedona.common.Constructors.geomFromEWKT;
import static org.apache.sedona.common.Constructors.geomFromWKT;
import static org.junit.Assert.*;

import com.google.common.geometry.S2CellId;
import com.google.common.math.DoubleMath;
import com.sun.net.httpserver.HttpServer;
import com.uber.h3core.exceptions.H3Exception;
import java.net.InetSocketAddress;
import java.util.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BiFunction;
import java.util.function.BinaryOperator;
import java.util.stream.Collectors;
import org.apache.sedona.common.geometryObjects.Box2D;
import org.apache.sedona.common.geometryObjects.Circle;
import org.apache.sedona.common.geometrySerde.GeometrySerializer;
import org.apache.sedona.common.sphere.Haversine;
import org.apache.sedona.common.sphere.Spheroid;
import org.apache.sedona.common.utils.*;
import org.datasyslab.proj4sedona.Proj4;
import org.datasyslab.proj4sedona.defs.Defs;
import org.datasyslab.proj4sedona.transform.Converter;
import org.geotools.api.referencing.FactoryException;
import org.geotools.api.referencing.operation.TransformException;
import org.geotools.referencing.CRS;
import org.geotools.referencing.operation.projection.ProjectionException;
import org.junit.Test;
import org.locationtech.jts.geom.*;
import org.locationtech.jts.geom.LinearRing;
import org.locationtech.jts.geom.impl.CoordinateArraySequenceFactory;
import org.locationtech.jts.geom.impl.PackedCoordinateSequenceFactory;
import org.locationtech.jts.geom.prep.PreparedGeometry;
import org.locationtech.jts.geom.prep.PreparedGeometryFactory;
import org.locationtech.jts.io.ParseException;
import org.locationtech.jts.io.WKTReader;
import org.locationtech.jts.io.WKTWriter;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class FunctionsTest extends TestBase {
  private static final Logger log = LoggerFactory.getLogger(FunctionsTest.class);
  public static final GeometryFactory GEOMETRY_FACTORY = new GeometryFactory();

  protected static final double FP_TOLERANCE = 1e-12;
  protected static final double FP_TOLERANCE2 = 1e-4;
  protected static final double IOU_TOLERANCE = 1E-8;
  protected static final CoordinateSequenceComparator COORDINATE_SEQUENCE_COMPARATOR =
      new CoordinateSequenceComparator(2) {
        @Override
        protected int compareCoordinate(
            CoordinateSequence s1, CoordinateSequence s2, int i, int dimension) {
          for (int d = 0; d < dimension; d++) {
            double ord1 = s1.getOrdinate(i, d);
            double ord2 = s2.getOrdinate(i, d);
            int comp = DoubleMath.fuzzyCompare(ord1, ord2, FP_TOLERANCE);
            if (comp != 0) return comp;
          }
          return 0;
        }
      };

  private final WKTReader wktReader = new WKTReader();

  @Test
  public void labelPoint() throws Exception {
    Geometry geom =
        Constructors.geomFromWKT(
            "POLYGON ((-112.637484 33.440546, -112.546852 33.477209, -112.489177 33.550488, -112.41777 33.751684, -111.956371 33.719707, -111.766868 33.616843, -111.775107 33.527595, -111.640533 33.504695, -111.440044 33.463462, -111.415326 33.374055, -111.514197 33.309809, -111.643279 33.222542, -111.893203 33.174278, -111.96461 33.250109, -112.123903 33.261593, -112.252985 33.35341, -112.406784 33.346527, -112.667694 33.316695, -112.637484 33.440546))",
            4326);
    String labelPoint = Functions.asEWKT(Functions.labelPoint(geom));
    String expected = "SRID=4326;POINT (-112.04278737349767 33.46420809489905)";
    assertEquals(expected, labelPoint);

    geom =
        Constructors.geomFromWKT(
            "GEOMETRYCOLLECTION(POLYGON ((-112.840785 33.435962, -112.840785 33.708284, -112.409597 33.708284, -112.409597 33.435962, -112.840785 33.435962)), POLYGON ((-112.309264 33.398167, -112.309264 33.746007, -111.787444 33.746007, -111.787444 33.398167, -112.309264 33.398167)))",
            4326);
    labelPoint = Functions.asEWKT(Functions.labelPoint(geom, 32));
    expected = "SRID=4326;POINT (-112.04835399999999 33.57208699999999)";
    assertEquals(expected, labelPoint);

    geom =
        Constructors.geomFromWKT(
            "POLYGON ((-112.654072 33.114485, -112.313516 33.653431, -111.63515 33.314399, -111.497829 33.874913, -111.692825 33.431378, -112.376684 33.788215, -112.654072 33.114485))",
            4326);
    labelPoint = Functions.asEWKT(Functions.labelPoint(geom, 32, 0.01));
    expected = "SRID=4326;POINT (-112.0722602222832 33.53914975012836)";
    assertEquals(expected, labelPoint);

    geom =
        Constructors.geomFromWKT(
            "GEOMETRYCOLLECTION(GEOMETRYCOLLECTION(POLYGON ((-112.840785 33.435962, -112.840785 33.708284, -112.409597 33.708284, -112.409597 33.435962, -112.840785 33.435962)), POLYGON ((-112.309264 33.398167, -112.309264 33.746007, -111.787444 33.746007, -111.787444 33.398167, -112.309264 33.398167))), POLYGON ((-113.001222 33.223156, -112.991385 33.565242, -112.650316 33.452315, -113.001222 33.223156)))",
            4326);
    labelPoint = Functions.asEWKT(Functions.labelPoint(geom));
    expected = "SRID=4326;POINT (-112.04835399999999 33.57208699999999)";
    assertEquals(expected, labelPoint);
  }

  @Test
  public void labelPointKeepsTheSridWhenTheGridSearchPicksThePoint() throws Exception {
    // A C shape: its centroid lies in the gap, so the label point is a point of the grid search.
    Geometry geom =
        Constructors.geomFromWKT(
            "POLYGON ((0 0, 10 0, 10 2, 2 2, 2 8, 10 8, 10 10, 0 10, 0 0))", 4326);
    Geometry labelPoint = Functions.labelPoint(geom);
    assertFalse(labelPoint.equalsExact(geom.getCentroid()));
    assertEquals(4326, labelPoint.getSRID());
  }

  @Test
  public void asWKTWritesEveryDigitOfTheCoordinate() throws Exception {
    GeometryFactory geometryFactory = new GeometryFactory(new PrecisionModel(), 4326);
    Geometry line =
        geometryFactory.createLineString(
            new Coordinate[] {
              new Coordinate(0, 0),
              new Coordinate(1e-17, 0.1 + 0.2),
              new Coordinate(0.39452545497198344, 1e20)
            });
    String wkt =
        "LINESTRING (0 0, 0.00000000000000001 0.30000000000000004, 0.39452545497198344 100000000000000000000)";
    assertEquals(wkt, Functions.asWKT(line));
    assertEquals("SRID=4326;" + wkt, Functions.asEWKT(line));
    assertEquals(line, geomFromWKT(wkt, 4326));
    assertEquals(line, geomFromEWKT(Functions.asEWKT(line)));
  }

  @Test
  public void asEWKT() throws Exception {
    GeometryFactory geometryFactory = new GeometryFactory(new PrecisionModel(), 4236);
    Geometry geometry = geometryFactory.createPoint(new Coordinate(1.0, 2.0));
    String actualResult = Functions.asEWKT(geometry);
    String expectedResult = "SRID=4236;POINT (1 2)";
    Geometry actual = geomFromEWKT(expectedResult);
    assertEquals(geometry, actual);
    assertEquals(expectedResult, actualResult);

    geometry = geometryFactory.createPoint(new Coordinate(1.0, 2.0, 3.0));
    actualResult = Functions.asEWKT(geometry);
    expectedResult = "SRID=4236;POINT Z(1 2 3)";
    actual = geomFromEWKT(expectedResult);
    assertEquals(geometry, actual);
    assertEquals(expectedResult, actualResult);

    geometry = geometryFactory.createPoint(new CoordinateXYM(1.0, 2.0, 3.0));
    actualResult = Functions.asEWKT(geometry);
    expectedResult = "SRID=4236;POINT M(1 2 3)";
    actual = geomFromEWKT(expectedResult);
    assertEquals(geometry, actual);
    assertEquals(expectedResult, actualResult);

    geometry = geometryFactory.createPoint(new CoordinateXYZM(1.0, 2.0, 3.0, 4.0));
    actualResult = Functions.asEWKT(geometry);
    expectedResult = "SRID=4236;POINT ZM(1 2 3 4)";
    actual = geomFromEWKT(expectedResult);
    assertEquals(geometry, actual);
    assertEquals(expectedResult, actualResult);
  }

  @Test
  public void asGMLAndAsKMLWithEmptyPoints() throws ParseException {
    // As in PostGIS: null for an empty geometry, where JTS threw a NullPointerException for a point
    for (String wkt :
        new String[] {
          "POINT EMPTY", "LINESTRING EMPTY", "POLYGON EMPTY", "GEOMETRYCOLLECTION (POINT EMPTY)"
        }) {
      Geometry empty = geomFromWKT(wkt, 0);
      assertNull(wkt, Functions.asGML(empty));
      assertNull(wkt, Functions.asKML(empty));
    }

    // An empty point in a geometry that is not empty has no coordinates, so it is left out
    Geometry multiPoint = geomFromWKT("MULTIPOINT (EMPTY, (1 2))", 0);
    assertEquals(
        "<gml:MultiPoint>\n"
            + "  <gml:pointMember>\n"
            + "    <gml:Point>\n"
            + "      <gml:coordinates>\n"
            + "        1.0,2.0 \n"
            + "      </gml:coordinates>\n"
            + "    </gml:Point>\n"
            + "  </gml:pointMember>\n"
            + "</gml:MultiPoint>\n",
        Functions.asGML(multiPoint));
    assertEquals(
        "<MultiGeometry>\n"
            + "  <Point>\n"
            + "    <coordinates>1.0,2.0</coordinates>\n"
            + "  </Point>\n"
            + "</MultiGeometry>\n",
        Functions.asKML(multiPoint));

    Geometry collection =
        geomFromWKT(
            "GEOMETRYCOLLECTION (POINT EMPTY, LINESTRING (0 0, 1 1), MULTIPOINT (EMPTY, (1 2)))",
            0);
    Geometry withoutEmptyPoints =
        geomFromWKT("GEOMETRYCOLLECTION (LINESTRING (0 0, 1 1), MULTIPOINT ((1 2)))", 0);
    assertEquals(Functions.asGML(withoutEmptyPoints), Functions.asGML(collection));
    assertEquals(Functions.asKML(withoutEmptyPoints), Functions.asKML(collection));
  }

  @Test
  public void asWKT() throws Exception {
    Geometry geometry = GEOMETRY_FACTORY.createPoint(new Coordinate(1.0, 2.0));
    String actualResult = Functions.asWKT(geometry);
    String expectedResult = "POINT (1 2)";
    Geometry actual = geomFromEWKT(expectedResult);
    assertEquals(geometry, actual);
    assertEquals(expectedResult, actualResult);

    geometry = GEOMETRY_FACTORY.createPoint(new Coordinate(1.0, 2.0, 3.0));
    actualResult = Functions.asWKT(geometry);
    expectedResult = "POINT Z(1 2 3)";
    actual = geomFromEWKT(expectedResult);
    assertEquals(geometry, actual);
    assertEquals(expectedResult, actualResult);

    geometry = GEOMETRY_FACTORY.createPoint(new CoordinateXYM(1.0, 2.0, 3.0));
    actualResult = Functions.asWKT(geometry);
    expectedResult = "POINT M(1 2 3)";
    actual = geomFromEWKT(expectedResult);
    assertEquals(geometry, actual);
    assertEquals(expectedResult, actualResult);

    geometry = GEOMETRY_FACTORY.createPoint(new CoordinateXYZM(1.0, 2.0, 3.0, 4.0));
    actualResult = Functions.asWKT(geometry);
    expectedResult = "POINT ZM(1 2 3 4)";
    actual = geomFromEWKT(expectedResult);
    assertEquals(geometry, actual);
    assertEquals(expectedResult, actualResult);
  }

  @Test
  public void box2dAsText() {
    assertEquals("BOX(1.0 2.0, 4.0 5.0)", Functions.box2dAsText(new Box2D(1.0, 2.0, 4.0, 5.0)));
    assertEquals(
        "BOX(-180.0 -90.0, 180.0 90.0)",
        Functions.box2dAsText(new Box2D(-180.0, -90.0, 180.0, 90.0)));
    assertNull(Functions.box2dAsText(null));
  }

  @Test
  public void expandBox2D() {
    Box2D box = new Box2D(1.0, 2.0, 4.0, 5.0);

    Box2D uniform = Functions.expand(box, 1.0);
    assertEquals(0.0, uniform.getXMin(), 0.0);
    assertEquals(1.0, uniform.getYMin(), 0.0);
    assertEquals(5.0, uniform.getXMax(), 0.0);
    assertEquals(6.0, uniform.getYMax(), 0.0);

    Box2D perAxis = Functions.expand(box, 2.0, 0.5);
    assertEquals(-1.0, perAxis.getXMin(), 0.0);
    assertEquals(1.5, perAxis.getYMin(), 0.0);
    assertEquals(6.0, perAxis.getXMax(), 0.0);
    assertEquals(5.5, perAxis.getYMax(), 0.0);

    // Negative deltas may produce a degenerate bbox (xmin > xmax); we return as-is.
    Box2D shrunkPastZero = Functions.expand(new Box2D(0.0, 0.0, 1.0, 1.0), -2.0);
    assertTrue(shrunkPastZero.getXMin() > shrunkPastZero.getXMax());

    assertNull(Functions.expand((Box2D) null, 1.0));
    assertNull(Functions.expand((Box2D) null, 1.0, 1.0));
  }

  @Test
  public void asWKB() throws Exception {
    Geometry geometry = GEOMETRY_FACTORY.createPoint(new Coordinate(1.0, 2.0));
    byte[] actualResult = Functions.asWKB(geometry);
    Geometry expected = Constructors.geomFromWKB(actualResult);
    assertEquals(expected, geometry);

    geometry = GEOMETRY_FACTORY.createPoint(new Coordinate(1.0, 2.0, 3.0));
    actualResult = Functions.asWKB(geometry);
    expected = Constructors.geomFromWKB(actualResult);
    assertEquals(expected, geometry);
  }

  @Test
  public void asHexEWKB() throws ParseException {
    String[] geoms = {
      "POINT(1 2)",
      "LINESTRING (30 20, 20 25, 20 15, 30 20)",
      "POLYGON ((0 0, 10 0, 10 10, 0 10, 0 0), (5 5, 5 8, 8 8, 8 5, 5 5))"
    };
    String[] expected = {
      // NDR - little endian
      "0101000000000000000000F03F0000000000000040",
      "0102000000040000000000000000003E4000000000000034400000000000003440000000000000394000000000000034400000000000002E400000000000003E400000000000003440",
      "010300000002000000050000000000000000000000000000000000000000000000000024400000000000000000000000000000244000000000000024400000000000000000000000000000244000000000000000000000000000000000050000000000000000001440000000000000144000000000000014400000000000002040000000000000204000000000000020400000000000002040000000000000144000000000000014400000000000001440",

      // XDR - big endian
      "00000000013FF00000000000004000000000000000",
      "000000000200000004403E0000000000004034000000000000403400000000000040390000000000004034000000000000402E000000000000403E0000000000004034000000000000",
      "000000000300000002000000050000000000000000000000000000000040240000000000000000000000000000402400000000000040240000000000000000000000000000402400000000000000000000000000000000000000000000000000054014000000000000401400000000000040140000000000004020000000000000402000000000000040200000000000004020000000000000401400000000000040140000000000004014000000000000"
    };
    testAsHexEWKB(geoms, expected);
  }

  public void testAsHexEWKB(String[] geoms, String[] expected) throws ParseException {
    String[] endians = {"NDR", "XDR"};
    int offset = 0;
    for (String e : endians) {
      for (int i = 0; i < geoms.length; i++) {
        assertEquals(
            expected[i + offset], Functions.asHexEWKB(Constructors.geomFromWKT(geoms[i], 0), e));
      }
      offset = 3;
    }
  }

  @Test
  public void pointFromWKB() throws Exception {
    Geometry geometry = GEOMETRY_FACTORY.createPoint(new Coordinate(1.0, 2.0));
    byte[] wkbGeom = Functions.asWKB(geometry);
    Geometry result = Constructors.pointFromWKB(wkbGeom);
    assertEquals(geometry, result);

    geometry = GEOMETRY_FACTORY.createPoint(new Coordinate(1.0, 2.0, 3.0));
    wkbGeom = Functions.asWKB(geometry);
    result = Constructors.pointFromWKB(wkbGeom, 4326);
    assertEquals(geometry, result);
    assertEquals(4326, Objects.requireNonNull(result).getSRID());

    geometry = GEOMETRY_FACTORY.createLineString(coordArray(0.0, 0.0, 1.5, 1.5, 2.0, 2.0));
    wkbGeom = Functions.asWKB(geometry);
    result = Constructors.pointFromWKB(wkbGeom, 0);
    assertNull(result);
  }

  @Test
  public void lineFromWKB() throws Exception {
    Geometry geometry = GEOMETRY_FACTORY.createPoint(new Coordinate(1.0, 2.0));
    byte[] wkbGeom = Functions.asWKB(geometry);
    Geometry result = Constructors.lineFromWKB(wkbGeom);
    assertNull(result);

    geometry = GEOMETRY_FACTORY.createLineString(coordArray(0.0, 0.0, 5.0, 5.0, 5.0, 2.0));
    wkbGeom = Functions.asWKB(geometry);
    result = Constructors.lineFromWKB(wkbGeom, 4326);
    assertEquals(geometry, result);
    assertEquals(4326, Objects.requireNonNull(result).getSRID());

    geometry = GEOMETRY_FACTORY.createLineString(coordArray(0.0, 0.0, 1.5, 1.5, 2.0, 2.0));
    wkbGeom = Functions.asWKB(geometry);
    result = Constructors.lineFromWKB(wkbGeom);
    assertEquals(geometry, result);
    assertEquals(0, Objects.requireNonNull(result).getSRID());
  }

  @Test
  public void splitLineStringByMultipoint() {
    LineString lineString =
        GEOMETRY_FACTORY.createLineString(coordArray(0.0, 0.0, 1.5, 1.5, 2.0, 2.0));
    MultiPoint multiPoint =
        GEOMETRY_FACTORY.createMultiPointFromCoords(coordArray(0.5, 0.5, 1.0, 1.0));

    String actualResult = Functions.split(lineString, multiPoint).norm().toText();
    String expectedResult = "MULTILINESTRING ((0 0, 0.5 0.5), (0.5 0.5, 1 1), (1 1, 1.5 1.5, 2 2))";

    assertEquals(actualResult, expectedResult);
  }

  @Test
  public void splitMultiLineStringByMultiPoint() {
    LineString[] lineStrings =
        new LineString[] {
          GEOMETRY_FACTORY.createLineString(coordArray(0.0, 0.0, 1.5, 1.5, 2.0, 2.0)),
          GEOMETRY_FACTORY.createLineString(coordArray(3.0, 3.0, 4.5, 4.5, 5.0, 5.0))
        };
    MultiLineString multiLineString = GEOMETRY_FACTORY.createMultiLineString(lineStrings);
    MultiPoint multiPoint =
        GEOMETRY_FACTORY.createMultiPointFromCoords(
            coordArray(0.5, 0.5, 1.0, 1.0, 3.5, 3.5, 4.0, 4.0));

    String actualResult = Functions.split(multiLineString, multiPoint).norm().toText();
    String expectedResult =
        "MULTILINESTRING ((0 0, 0.5 0.5), (0.5 0.5, 1 1), (1 1, 1.5 1.5, 2 2), (3 3, 3.5 3.5), (3.5 3.5, 4 4), (4 4, 4.5 4.5, 5 5))";

    assertEquals(actualResult, expectedResult);
  }

  @Test
  public void splitLineStringByMultiPointWithReverseOrder() {
    LineString lineString =
        GEOMETRY_FACTORY.createLineString(coordArray(0.0, 0.0, 1.5, 1.5, 2.0, 2.0));
    MultiPoint multiPoint =
        GEOMETRY_FACTORY.createMultiPointFromCoords(coordArray(1.0, 1.0, 0.5, 0.5));

    String actualResult = Functions.split(lineString, multiPoint).norm().toText();
    String expectedResult = "MULTILINESTRING ((0 0, 0.5 0.5), (0.5 0.5, 1 1), (1 1, 1.5 1.5, 2 2))";

    assertEquals(actualResult, expectedResult);
  }

  @Test
  public void splitLineStringWithReverseOrderByMultiPoint() {
    LineString lineString =
        GEOMETRY_FACTORY.createLineString(coordArray(2.0, 2.0, 1.5, 1.5, 0.0, 0.0));
    MultiPoint multiPoint =
        GEOMETRY_FACTORY.createMultiPointFromCoords(coordArray(0.5, 0.5, 1.0, 1.0));

    String actualResult = Functions.split(lineString, multiPoint).norm().toText();
    String expectedResult = "MULTILINESTRING ((0 0, 0.5 0.5), (0.5 0.5, 1 1), (1 1, 1.5 1.5, 2 2))";

    assertEquals(actualResult, expectedResult);
  }

  @Test
  public void splitLineStringWithVerticalSegmentByMultiPoint() {
    LineString lineString =
        GEOMETRY_FACTORY.createLineString(coordArray(1.5, 0.0, 1.5, 1.5, 2.0, 2.0));
    MultiPoint multiPoint =
        GEOMETRY_FACTORY.createMultiPointFromCoords(coordArray(1.5, 0.5, 1.5, 1.0));

    String actualResult = Functions.split(lineString, multiPoint).norm().toText();
    String expectedResult =
        "MULTILINESTRING ((1.5 0, 1.5 0.5), (1.5 0.5, 1.5 1), (1.5 1, 1.5 1.5, 2 2))";

    assertEquals(actualResult, expectedResult);
  }

  @Test
  public void splitLineStringAtExistingDecimalVertex() {
    LineString line = GEOMETRY_FACTORY.createLineString(coordArray(0, 1, 0.7, 0.1, 3, 0));
    Point vertex = line.getPointN(1);

    assertEquals(
        "MULTILINESTRING ((0 1, 0.7 0.1), (0.7 0.1, 3 0))", Functions.split(line, vertex).toText());
  }

  @Test
  public void splitAtStartPreservesMeasure() throws ParseException {
    Geometry line = wktReader.read("LINESTRING M (0.7 0.1 40, 3 0 70)");
    Geometry result = Functions.split(line, wktReader.read("POINT (0.7 0.1)"));

    assertEquals(1, result.getNumGeometries());
    assertEquals(40, result.getCoordinate().getM(), 0);
  }

  @Test
  public void splitAtVertexPreservesLineZAndM() throws ParseException {
    Geometry line = wktReader.read("LINESTRING ZM (0 1 1 10, 0.7 0.1 4 40, 3 0 7 70)");
    Geometry result = Functions.split(line, wktReader.read("POINT ZM (0.7 0.1 99 999)"));

    assertEquals(2, result.getNumGeometries());
    Coordinate[] coords = result.getCoordinates();
    for (int i = 1; i <= 2; i++) {
      assertEquals(4, coords[i].getZ(), 0);
      assertEquals(40, coords[i].getM(), 0);
    }
  }

  @Test
  public void splitHorizontalLineStringByPointOutsideOfLine() {
    Point pastEnd = GEOMETRY_FACTORY.createPoint(new Coordinate(20.0, 0.0));
    Point beforeStart = GEOMETRY_FACTORY.createPoint(new Coordinate(-5.0, 0.0));
    LineString lineString = GEOMETRY_FACTORY.createLineString(coordArray(0.0, 0.0, 10.0, 0.0));
    LineString reversed = lineString.reverse();

    assertEquals("MULTILINESTRING ((0 0, 10 0))", Functions.split(lineString, pastEnd).toText());
    assertEquals(
        "MULTILINESTRING ((0 0, 10 0))", Functions.split(lineString, beforeStart).toText());
    assertEquals("MULTILINESTRING ((10 0, 0 0))", Functions.split(reversed, pastEnd).toText());
    assertEquals("MULTILINESTRING ((10 0, 0 0))", Functions.split(reversed, beforeStart).toText());
  }

  @Test
  public void splitLineStringWithTwoHorizontalSegmentsAtSameHeightByPoint() {
    LineString lineString =
        GEOMETRY_FACTORY.createLineString(
            coordArray(0.0, 0.0, 5.0, 0.0, 5.0, 5.0, 10.0, 5.0, 10.0, 0.0, 20.0, 0.0));
    Point point = GEOMETRY_FACTORY.createPoint(new Coordinate(15.0, 0.0));

    String actualResult = Functions.split(lineString, point).toText();
    String expectedResult = "MULTILINESTRING ((0 0, 5 0, 5 5, 10 5, 10 0, 15 0), (15 0, 20 0))";

    assertEquals(expectedResult, actualResult);
  }

  @Test
  public void splitLineStringByLineString() {
    LineString lineStringInput = GEOMETRY_FACTORY.createLineString(coordArray(0.0, 0.0, 2.0, 2.0));
    LineString lineStringBlade = GEOMETRY_FACTORY.createLineString(coordArray(1.0, 0.0, 1.0, 3.0));

    String actualResult = Functions.split(lineStringInput, lineStringBlade).norm().toText();
    String expectedResult = "MULTILINESTRING ((0 0, 1 1), (1 1, 2 2))";

    assertEquals(actualResult, expectedResult);
  }

  @Test
  public void splitLineStringByPolygon() {
    LineString lineString = GEOMETRY_FACTORY.createLineString(coordArray(0.0, 0.0, 2.0, 2.0));
    Polygon polygon =
        GEOMETRY_FACTORY.createPolygon(
            coordArray(1.0, 0.0, 1.0, 3.0, 3.0, 3.0, 3.0, 0.0, 1.0, 0.0));

    String actualResult = Functions.split(lineString, polygon).norm().toText();
    String expectedResult = "MULTILINESTRING ((0 0, 1 1), (1 1, 2 2))";

    assertEquals(actualResult, expectedResult);
  }

  @Test
  public void splitLineStringByPolygonalGeometryCollection() throws ParseException {
    Geometry input = wktReader.read("LINESTRING (0 0, 4 0)");
    Geometry polygon = wktReader.read("POLYGON ((1 -1, 1 1, 3 1, 3 -1, 1 -1))");
    Geometry expected = wktReader.read("MULTILINESTRING ((0 0, 1 0), (1 0, 3 0), (3 0, 4 0))");
    Geometry blade = GEOMETRY_FACTORY.createGeometryCollection(new Geometry[] {polygon});

    assertEquals(expected.norm(), Functions.split(input, blade).norm());
    assertEquals(Functions.split(input, polygon).norm(), Functions.split(input, blade).norm());
  }

  @Test
  public void splitPolygonByPolygonalGeometryCollection() throws ParseException {
    Geometry input = wktReader.read("POLYGON ((0 0, 4 0, 4 4, 0 4, 0 0))");
    Geometry blade =
        wktReader.read(
            "MULTIPOLYGON (((1 -1, 2 -1, 2 5, 1 5, 1 -1)), ((3 -1, 5 -1, 5 5, 3 5, 3 -1)))");
    Geometry collection =
        GEOMETRY_FACTORY.createGeometryCollection(
            new Geometry[] {blade.getGeometryN(0), blade.getGeometryN(1)});
    Geometry expected =
        wktReader.read(
            "MULTIPOLYGON (((0 0, 1 0, 1 4, 0 4, 0 0)), ((1 0, 2 0, 2 4, 1 4, 1 0)), ((2 0, 3 0, 3 4, 2 4, 2 0)), ((3 0, 4 0, 4 4, 3 4, 3 0)))");

    assertEquals(expected.norm(), Functions.split(input, collection).norm());
    assertEquals(Functions.split(input, blade).norm(), Functions.split(input, collection).norm());
  }

  @Test
  public void splitByPolygonalCollectionWithHolesAndEmptyMembers() throws ParseException {
    Geometry polygon =
        wktReader.read("POLYGON ((1 -2, 5 -2, 5 2, 1 2, 1 -2), (2 -1, 2 1, 4 1, 4 -1, 2 -1))");
    Geometry multiPolygon = GEOMETRY_FACTORY.createMultiPolygon(new Polygon[] {(Polygon) polygon});
    Geometry collection =
        GEOMETRY_FACTORY.createGeometryCollection(
            new Geometry[] {
              GEOMETRY_FACTORY.createPolygon(),
              GEOMETRY_FACTORY.createGeometryCollection(new Geometry[] {multiPolygon})
            });
    Geometry input = wktReader.read("LINESTRING (0 0, 6 0)");
    Geometry expected =
        wktReader.read(
            "MULTILINESTRING ((0 0, 1 0), (1 0, 2 0), (2 0, 4 0), (4 0, 5 0), (5 0, 6 0))");

    assertEquals(expected.norm(), Functions.split(input, collection).norm());
    assertEquals(
        Functions.split(input, multiPolygon).norm(), Functions.split(input, collection).norm());
  }

  @Test
  public void splitLineStringFpPrecisionIssue() {
    LineString lineString =
        GEOMETRY_FACTORY.createLineString(
            coordArray(
                -8.961173822708158, -3.93776773106963, -8.08908227533288, -3.8845245068873444));
    Polygon polygon =
        GEOMETRY_FACTORY.createPolygon(
            coordArray(
                -6.318936372442209, -6.44985859539768,
                -8.669092633645995, -3.0659222341103956,
                -6.264600073171498, -3.075347218794894,
                -5.3654318906014495, -3.1019726170919877,
                -5.488002156793005, -5.892626167859213,
                -6.318936372442209, -6.44985859539768));

    Geometry result = Functions.split(lineString, polygon);
    assertEquals(2, result.getNumGeometries());
    assertEquals(lineString.getLength(), result.getLength(), 1e-6);
  }

  @Test
  public void tempTest() {
    LineString lineString =
        GEOMETRY_FACTORY.createLineString(
            coordArray(
                -8.961173822708158, -3.93776773106963, -8.08908227533288, -3.8845245068873444));
    Point point =
        GEOMETRY_FACTORY.createPoint(new Coordinate(-8.100103048843774, -3.885197350829553));
    PreparedGeometryFactory factory = new PreparedGeometryFactory();
    PreparedGeometry prepLineString = factory.create(lineString);
    boolean intersects = prepLineString.intersects(point);
    log.debug("intersects: {}", intersects);
  }

  @Test
  public void splitPolygonByLineString() {
    Polygon polygon =
        GEOMETRY_FACTORY.createPolygon(
            coordArray(1.0, 1.0, 5.0, 1.0, 5.0, 5.0, 1.0, 5.0, 1.0, 1.0));
    LineString lineString = GEOMETRY_FACTORY.createLineString(coordArray(3.0, 0.0, 3.0, 6.0));

    String actualResult = Functions.split(polygon, lineString).norm().toText();
    String expectedResult =
        "MULTIPOLYGON (((1 1, 1 5, 3 5, 3 1, 1 1)), ((3 1, 3 5, 5 5, 5 1, 3 1)))";

    assertEquals(actualResult, expectedResult);
  }

  // // overlapping multipolygon by linestring
  @Test
  public void splitOverlappingMultiPolygonByLineString() {
    Polygon[] polygons =
        new Polygon[] {
          GEOMETRY_FACTORY.createPolygon(
              coordArray(1.0, 1.0, 5.0, 1.0, 5.0, 5.0, 1.0, 5.0, 1.0, 1.0)),
          GEOMETRY_FACTORY.createPolygon(
              coordArray(2.0, 1.0, 6.0, 1.0, 6.0, 5.0, 2.0, 5.0, 2.0, 1.0))
        };
    MultiPolygon multiPolygon = GEOMETRY_FACTORY.createMultiPolygon(polygons);
    LineString lineString = GEOMETRY_FACTORY.createLineString(coordArray(3.0, 0.0, 3.0, 6.0));

    String actualResult = Functions.split(multiPolygon, lineString).norm().toText();
    String expectedResult =
        "MULTIPOLYGON (((1 1, 1 5, 3 5, 3 1, 1 1)), ((2 1, 2 5, 3 5, 3 1, 2 1)), ((3 1, 3 5, 5 5, 5 1, 3 1)), ((3 1, 3 5, 6 5, 6 1, 3 1)))";

    assertEquals(actualResult, expectedResult);
  }

  @Test
  public void splitPolygonByInsideRing() {
    Polygon polygon =
        GEOMETRY_FACTORY.createPolygon(
            coordArray(1.0, 1.0, 5.0, 1.0, 5.0, 5.0, 1.0, 5.0, 1.0, 1.0));
    LineString lineString =
        GEOMETRY_FACTORY.createLineString(
            coordArray(2.0, 2.0, 3.0, 2.0, 3.0, 3.0, 2.0, 3.0, 2.0, 2.0));

    String actualResult = Functions.split(polygon, lineString).norm().toText();
    String expectedResult =
        "MULTIPOLYGON (((1 1, 1 5, 5 5, 5 1, 1 1), (2 2, 3 2, 3 3, 2 3, 2 2)), ((2 2, 2 3, 3 3, 3 2, 2 2)))";

    assertEquals(actualResult, expectedResult);
  }

  @Test
  public void splitPolygonByLineOutsideOfPolygon() {
    Polygon polygon =
        GEOMETRY_FACTORY.createPolygon(
            coordArray(1.0, 1.0, 5.0, 1.0, 5.0, 5.0, 1.0, 5.0, 1.0, 1.0));
    LineString lineString = GEOMETRY_FACTORY.createLineString(coordArray(10.0, 10.0, 11.0, 11.0));

    String actualResult = Functions.split(polygon, lineString).norm().toText();
    String expectedResult = "MULTIPOLYGON (((1 1, 1 5, 5 5, 5 1, 1 1)))";

    assertEquals(actualResult, expectedResult);
  }

  @Test
  public void splitPolygonByPolygon() {
    Polygon polygonInput =
        GEOMETRY_FACTORY.createPolygon(
            coordArray(0.0, 0.0, 4.0, 0.0, 4.0, 4.0, 0.0, 4.0, 0.0, 0.0));
    Polygon polygonBlade =
        GEOMETRY_FACTORY.createPolygon(
            coordArray(2.0, 0.0, 6.0, 0.0, 6.0, 4.0, 2.0, 4.0, 2.0, 0.0));

    String actualResult = Functions.split(polygonInput, polygonBlade).norm().toText();
    String expectedResult =
        "MULTIPOLYGON (((0 0, 0 4, 2 4, 2 0, 0 0)), ((2 0, 2 4, 4 4, 4 0, 2 0)))";

    assertEquals(actualResult, expectedResult);
  }

  @Test
  public void splitPolygonWithHoleByLineStringThroughHole() {
    LinearRing shell =
        GEOMETRY_FACTORY.createLinearRing(
            coordArray(0.0, 0.0, 4.0, 0.0, 4.0, 4.0, 0.0, 4.0, 0.0, 0.0));
    LinearRing[] holes =
        new LinearRing[] {
          GEOMETRY_FACTORY.createLinearRing(
              coordArray(1.0, 1.0, 1.0, 2.0, 2.0, 2.0, 2.0, 1.0, 1.0, 1.0))
        };
    Polygon polygon = GEOMETRY_FACTORY.createPolygon(shell, holes);
    LineString lineString = GEOMETRY_FACTORY.createLineString(coordArray(1.5, -1.0, 1.5, 5.0));

    String actualResult = Functions.split(polygon, lineString).norm().toText();
    String expectedResult =
        "MULTIPOLYGON (((0 0, 0 4, 1.5 4, 1.5 2, 1 2, 1 1, 1.5 1, 1.5 0, 0 0)), ((1.5 0, 1.5 1, 2 1, 2 2, 1.5 2, 1.5 4, 4 4, 4 0, 1.5 0)))";

    assertEquals(actualResult, expectedResult);
  }

  @Test
  public void splitPolygonWithHoleByLineStringNotThroughHole() {
    LinearRing shell =
        GEOMETRY_FACTORY.createLinearRing(
            coordArray(0.0, 0.0, 4.0, 0.0, 4.0, 4.0, 0.0, 4.0, 0.0, 0.0));
    LinearRing[] holes =
        new LinearRing[] {
          GEOMETRY_FACTORY.createLinearRing(
              coordArray(1.0, 1.0, 1.0, 2.0, 2.0, 2.0, 2.0, 1.0, 1.0, 1.0))
        };
    Polygon polygon = GEOMETRY_FACTORY.createPolygon(shell, holes);
    LineString lineString = GEOMETRY_FACTORY.createLineString(coordArray(3.0, -1.0, 3.0, 5.0));

    String actualResult = Functions.split(polygon, lineString).norm().toText();
    String expectedResult =
        "MULTIPOLYGON (((0 0, 0 4, 3 4, 3 0, 0 0), (1 1, 2 1, 2 2, 1 2, 1 1)), ((3 0, 3 4, 4 4, 4 0, 3 0)))";

    assertEquals(actualResult, expectedResult);
  }

  @Test
  public void splitHomogeneousLinealGeometryCollectionByMultiPoint() {
    LineString[] lineStrings =
        new LineString[] {
          GEOMETRY_FACTORY.createLineString(coordArray(0.0, 0.0, 1.5, 1.5, 2.0, 2.0)),
          GEOMETRY_FACTORY.createLineString(coordArray(3.0, 3.0, 4.5, 4.5, 5.0, 5.0))
        };
    GeometryCollection geometryCollection = GEOMETRY_FACTORY.createGeometryCollection(lineStrings);
    MultiPoint multiPoint =
        GEOMETRY_FACTORY.createMultiPointFromCoords(
            coordArray(0.5, 0.5, 1.0, 1.0, 3.5, 3.5, 4.0, 4.0));

    String actualResult = Functions.split(geometryCollection, multiPoint).norm().toText();
    String expectedResult =
        "MULTILINESTRING ((0 0, 0.5 0.5), (0.5 0.5, 1 1), (1 1, 1.5 1.5, 2 2), (3 3, 3.5 3.5), (3.5 3.5, 4 4), (4 4, 4.5 4.5, 5 5))";

    assertEquals(actualResult, expectedResult);
  }

  @Test
  public void splitLinealGeometryCollectionContainingMultiLineStringByPoint()
      throws ParseException {
    Geometry input = wktReader.read("GEOMETRYCOLLECTION (MULTILINESTRING ((0 0, 2 0)))");
    Geometry blade = wktReader.read("POINT (1 0)");

    assertEquals(
        "MULTILINESTRING ((0 0, 1 0), (1 0, 2 0))", Functions.split(input, blade).toText());
  }

  @Test
  public void splitNestedLinealGeometryCollectionByMultiPoint() throws ParseException {
    Geometry input =
        wktReader.read(
            "GEOMETRYCOLLECTION (LINESTRING (0 0, 2 0), "
                + "GEOMETRYCOLLECTION (MULTILINESTRING ((2 0, 4 0), (4 0, 6 0)), "
                + "LINESTRING EMPTY))");
    Geometry blade = wktReader.read("MULTIPOINT ((1 0), (3 0), (5 0))");

    assertEquals(
        "MULTILINESTRING ((0 0, 1 0), (1 0, 2 0), (2 0, 3 0), "
            + "(3 0, 4 0), (4 0, 5 0), (5 0, 6 0))",
        Functions.split(input, blade).toText());
  }

  @Test
  public void splitHeterogeneousGeometryCollection() {
    Geometry[] geometry =
        new Geometry[] {
          GEOMETRY_FACTORY.createLineString(coordArray(0.0, 0.0, 1.5, 1.5)),
          GEOMETRY_FACTORY.createPolygon(coordArray(0.0, 0.0, 1.0, 1.0, 1.0, 0.0, 0.0, 0.0))
        };
    GeometryCollection geometryCollection = GEOMETRY_FACTORY.createGeometryCollection(geometry);
    LineString lineString = GEOMETRY_FACTORY.createLineString(coordArray(0.5, 0.0, 0.5, 5.0));

    Geometry actualResult = Functions.split(geometryCollection, lineString);

    assertNull(actualResult);
  }

  @Test
  public void splitMultiPointByPolygon() {
    // Partition a MultiPoint into points inside and outside the polygon. The union of the two
    // MultiPoints reconstructs the original input.
    MultiPoint multiPoint =
        GEOMETRY_FACTORY.createMultiPointFromCoords(coordArray(1.0, 1.0, 5.0, 5.0, 15.0, 15.0));
    Polygon polygon =
        GEOMETRY_FACTORY.createPolygon(
            coordArray(0.0, 0.0, 10.0, 0.0, 10.0, 10.0, 0.0, 10.0, 0.0, 0.0));

    String actualResult = Functions.split(multiPoint, polygon).norm().toText();
    String expectedResult = "GEOMETRYCOLLECTION (MULTIPOINT ((1 1), (5 5)), MULTIPOINT ((15 15)))";

    assertEquals(expectedResult, actualResult);
  }

  @Test
  public void splitHomogeneousPuntalGeometryCollectionByPolygon() {
    // Nested puntal collection: GeometryCollection of a MultiPoint and a Point. Must be flattened
    // by walking coordinates rather than casting children to Point (which would ClassCastException
    // on the MultiPoint child).
    Geometry collection =
        GEOMETRY_FACTORY.createGeometryCollection(
            new Geometry[] {
              GEOMETRY_FACTORY.createMultiPointFromCoords(coordArray(1.0, 1.0, 5.0, 5.0)),
              GEOMETRY_FACTORY.createPoint(new Coordinate(15.0, 15.0))
            });
    Polygon polygon =
        GEOMETRY_FACTORY.createPolygon(
            coordArray(0.0, 0.0, 10.0, 0.0, 10.0, 10.0, 0.0, 10.0, 0.0, 0.0));

    String actualResult = Functions.split(collection, polygon).norm().toText();
    String expectedResult = "GEOMETRYCOLLECTION (MULTIPOINT ((1 1), (5 5)), MULTIPOINT ((15 15)))";

    assertEquals(expectedResult, actualResult);
  }

  @Test
  public void splitMultiPointAllInsidePolygon() {
    MultiPoint multiPoint =
        GEOMETRY_FACTORY.createMultiPointFromCoords(coordArray(1.0, 1.0, 5.0, 5.0));
    Polygon polygon =
        GEOMETRY_FACTORY.createPolygon(
            coordArray(0.0, 0.0, 10.0, 0.0, 10.0, 10.0, 0.0, 10.0, 0.0, 0.0));

    String actualResult = Functions.split(multiPoint, polygon).norm().toText();
    // Only the inside group is present — the outside group is omitted because it is empty.
    String expectedResult = "GEOMETRYCOLLECTION (MULTIPOINT ((1 1), (5 5)))";

    assertEquals(expectedResult, actualResult);
  }

  @Test
  public void splitMultiPointAllOutsidePolygon() {
    MultiPoint multiPoint =
        GEOMETRY_FACTORY.createMultiPointFromCoords(coordArray(20.0, 20.0, 30.0, 30.0));
    Polygon polygon =
        GEOMETRY_FACTORY.createPolygon(
            coordArray(0.0, 0.0, 10.0, 0.0, 10.0, 10.0, 0.0, 10.0, 0.0, 0.0));

    String actualResult = Functions.split(multiPoint, polygon).norm().toText();
    String expectedResult = "GEOMETRYCOLLECTION (MULTIPOINT ((20 20), (30 30)))";

    assertEquals(expectedResult, actualResult);
  }

  @Test
  public void splitMultiPointOnPolygonBoundaryGoesToInside() {
    // Points on the polygon boundary are covered by it, so they fall in the "inside" group.
    MultiPoint multiPoint =
        GEOMETRY_FACTORY.createMultiPointFromCoords(coordArray(0.0, 5.0, 5.0, 5.0, 20.0, 20.0));
    Polygon polygon =
        GEOMETRY_FACTORY.createPolygon(
            coordArray(0.0, 0.0, 10.0, 0.0, 10.0, 10.0, 0.0, 10.0, 0.0, 0.0));

    String actualResult = Functions.split(multiPoint, polygon).norm().toText();
    String expectedResult = "GEOMETRYCOLLECTION (MULTIPOINT ((0 5), (5 5)), MULTIPOINT ((20 20)))";

    assertEquals(expectedResult, actualResult);
  }

  @Test
  public void splitPointByPolygon() {
    // A single Point input is treated as a one-element MultiPoint.
    Point point = GEOMETRY_FACTORY.createPoint(new Coordinate(5.0, 5.0));
    Polygon polygon =
        GEOMETRY_FACTORY.createPolygon(
            coordArray(0.0, 0.0, 10.0, 0.0, 10.0, 10.0, 0.0, 10.0, 0.0, 0.0));

    String actualResult = Functions.split(point, polygon).norm().toText();
    String expectedResult = "GEOMETRYCOLLECTION (MULTIPOINT ((5 5)))";

    assertEquals(expectedResult, actualResult);
  }

  @Test
  public void splitPuntalByNonPolygonalBladeReturnsNull() {
    // Only polygonal blades are supported for puntal input. Lineal and puntal blades return null.
    Point point = GEOMETRY_FACTORY.createPoint(new Coordinate(5.0, 5.0));
    LineString lineBlade = GEOMETRY_FACTORY.createLineString(coordArray(0.0, 0.0, 10.0, 10.0));
    MultiPoint pointBlade = GEOMETRY_FACTORY.createMultiPointFromCoords(coordArray(5.0, 5.0));

    assertNull(Functions.split(point, lineBlade));
    assertNull(Functions.split(point, pointBlade));
  }

  @Test
  public void splitCircleInto2SemiCircles() throws ParseException {
    String polygonWkt =
        "POLYGON ((-117.76405581088967 34.111876749328026, -117.76407506132291 34.11170068822483, "
            + "-117.76413523652074 34.111531133837936, -117.76423402376724 34.11137460199335, -117.76436762657538 34.11123710803779, "
            + "-117.76453091060647 34.11112393568514, -117.76471760098879 34.11103943398174, -117.76492052345083 34.11098685019075, "
            + "-117.76513188000408 34.1109682050154, -117.76534354858369 34.11098421495394, -117.76554739513688 34.11103426476887, "
            + "-117.76573558617179 34.11111643112786, -117.76590088976099 34.111227556508084, -117.76603695343799 34.11136337052523, "
            + "-117.76613854831002 34.11151865402651, -117.76620177000793 34.11168743964393, -117.76622418874936 34.111863241103265, "
            + "-117.76620494274577 34.11203930247842, -117.76614477135817 34.11220885781403, -117.7660459867224 34.11236539113964, "
            + "-117.76591238492807 34.11250288688306, -117.7657491001595 34.11261606105824, -117.7655624074007 34.11270056434135, "
            + "-117.76535948128496 34.112753149228745, -117.76514812035703 34.11277179485027, -117.76493644734776 34.112755784639766, "
            + "-117.76473259698435 34.112705733876126, -117.76454440333869 34.11262356603611, -117.76437909873567 34.11251243886801, "
            + "-117.76424303579616 34.11237662302835, -117.76414144330062 34.112221337947354, -117.76407822525644 34.11205255123353, "
            + "-117.76405581088967 34.111876749328026))";
    String knifeWkt =
        "LINESTRING (-117.7640751398563 34.111535124121441, -117.76628486838135 34.112204866513046)";

    Geometry polygon = Constructors.geomFromWKT(polygonWkt, 4326);
    Geometry knife = Constructors.geomFromWKT(knifeWkt, 4326);
    Geometry resultPolygon = Functions.split(polygon, knife);
    assertEquals(2, resultPolygon.getNumGeometries());

    double circleArea = polygon.getArea();
    for (int i = 0; i < resultPolygon.getNumGeometries(); i++) {
      double actualArea = resultPolygon.getGeometryN(i).getArea();
      assertEquals(2.0, circleArea / actualArea, 0.1);
    }
  }

  @Test
  public void splitCircleExteriorRingInto2LineStrings() throws ParseException {
    String polygonWkt =
        "POLYGON ((-117.76405581088967 34.111876749328026, -117.76407506132291 34.11170068822483, "
            + "-117.76413523652074 34.111531133837936, -117.76423402376724 34.11137460199335, -117.76436762657538 34.11123710803779, "
            + "-117.76453091060647 34.11112393568514, -117.76471760098879 34.11103943398174, -117.76492052345083 34.11098685019075, "
            + "-117.76513188000408 34.1109682050154, -117.76534354858369 34.11098421495394, -117.76554739513688 34.11103426476887, "
            + "-117.76573558617179 34.11111643112786, -117.76590088976099 34.111227556508084, -117.76603695343799 34.11136337052523, "
            + "-117.76613854831002 34.11151865402651, -117.76620177000793 34.11168743964393, -117.76622418874936 34.111863241103265, "
            + "-117.76620494274577 34.11203930247842, -117.76614477135817 34.11220885781403, -117.7660459867224 34.11236539113964, "
            + "-117.76591238492807 34.11250288688306, -117.7657491001595 34.11261606105824, -117.7655624074007 34.11270056434135, "
            + "-117.76535948128496 34.112753149228745, -117.76514812035703 34.11277179485027, -117.76493644734776 34.112755784639766, "
            + "-117.76473259698435 34.112705733876126, -117.76454440333869 34.11262356603611, -117.76437909873567 34.11251243886801, "
            + "-117.76424303579616 34.11237662302835, -117.76414144330062 34.112221337947354, -117.76407822525644 34.11205255123353, "
            + "-117.76405581088967 34.111876749328026))";
    String knifeWkt =
        "LINESTRING (-117.7640751398563 34.111535124121441, -117.76628486838135 34.112204866513046)";

    Polygon polygon = (Polygon) Constructors.geomFromWKT(polygonWkt, 4326);
    Geometry knife = Constructors.geomFromWKT(knifeWkt, 4326);
    Geometry resultLineStrings = Functions.split(polygon.getExteriorRing(), knife);
    double perimeter = polygon.getExteriorRing().getLength();

    assertEquals(2, resultLineStrings.getNumGeometries());
    for (int i = 0; i < resultLineStrings.getNumGeometries(); i++) {
      double length = resultLineStrings.getGeometryN(i).getLength();
      assertEquals(2.0, perimeter / length, 0.1);
    }
  }

  @Test
  public void dimensionGeometry2D() {
    Point point = GEOMETRY_FACTORY.createPoint(new Coordinate(1, 2));
    Integer actualResult = Functions.dimension(point);
    Integer expectedResult = 0;
    assertEquals(actualResult, expectedResult);

    LineString lineString = GEOMETRY_FACTORY.createLineString(coordArray(0.0, 0.0, 1.5, 1.5));
    actualResult = Functions.dimension(lineString);
    expectedResult = 1;
    assertEquals(actualResult, expectedResult);

    Polygon polygon =
        GEOMETRY_FACTORY.createPolygon(coordArray(0.0, 0.0, 1.0, 1.0, 1.0, 0.0, 0.0, 0.0));
    actualResult = Functions.dimension(polygon);
    expectedResult = 2;
    assertEquals(actualResult, expectedResult);

    MultiPoint multiPoint =
        GEOMETRY_FACTORY.createMultiPointFromCoords(coordArray(0.0, 0.0, 1.0, 1.0));
    actualResult = Functions.dimension(multiPoint);
    expectedResult = 0;
    assertEquals(actualResult, expectedResult);

    LineString lineString2 = GEOMETRY_FACTORY.createLineString(coordArray(1.0, 1.0, 2.0, 2.0));
    MultiLineString multiLineString =
        GEOMETRY_FACTORY.createMultiLineString(new LineString[] {lineString, lineString2});
    actualResult = Functions.dimension(multiLineString);
    expectedResult = 1;
    assertEquals(actualResult, expectedResult);

    Polygon polygon2 =
        GEOMETRY_FACTORY.createPolygon(coordArray(0.0, 0.0, 2.0, 2.0, 1.0, 0.0, 0.0, 0.0));
    MultiPolygon multiPolygon =
        GEOMETRY_FACTORY.createMultiPolygon(new Polygon[] {polygon, polygon2});
    actualResult = Functions.dimension(multiPolygon);
    expectedResult = 2;
    assertEquals(actualResult, expectedResult);
  }

  @Test
  public void hasZ() throws ParseException {
    Geometry geom = Constructors.geomFromWKT("POINT ZM(1 2 3 4)", 0);
    assertTrue(Functions.hasZ(geom));

    geom = Constructors.geomFromWKT("POINT(1 2)", 0);
    assertFalse(Functions.hasZ(geom));

    geom = Constructors.geomFromWKT("POINT(34 25)", 0);
    assertFalse(Functions.hasZ(geom));

    geom =
        Constructors.geomFromWKT(
            "POLYGON ZM ((30 10 5 1, 40 40 10 2, 20 40 15 3, 10 20 20 4, 30 10 5 1))", 0);
    assertTrue(Functions.hasZ(geom));
  }

  @Test
  public void hasM() throws ParseException {
    Geometry geom = Constructors.geomFromWKT("POINT ZM(1 2 3 4)", 0);
    assertTrue(Functions.hasM(geom));

    geom = Constructors.geomFromWKT("POINT Z(1 2 3)", 0);
    assertFalse(Functions.hasM(geom));

    geom = Constructors.geomFromWKT("POINT(34 25)", 0);
    assertFalse(Functions.hasM(geom));

    geom =
        Constructors.geomFromWKT(
            "POLYGON ZM ((30 10 5 1, 40 40 10 2, 20 40 15 3, 10 20 20 4, 30 10 5 1))", 0);
    assertTrue(Functions.hasM(geom));
  }

  @Test
  public void testM() throws ParseException {
    Geometry geom = Constructors.geomFromWKT("POINT ZM(1 2 3 4)", 0);
    double actual = Functions.m(geom);
    double expected = 4;
    assertEquals(expected, actual, FP_TOLERANCE2);

    geom = Constructors.geomFromWKT("POINT M(1 2 3)", 0);
    actual = Functions.m(geom);
    expected = 3;
    assertEquals(expected, actual, FP_TOLERANCE2);

    geom = Constructors.geomFromWKT("POINT Z(1 2 3)", 0);
    actual = Functions.m(geom);
    assertTrue(Double.isNaN(actual));

    geom = Constructors.geomFromWKT("LINESTRING ZM(1 2 3 4, 2 3 4 5)", 0);
    Double actualRes = Functions.m(geom);
    assertNull(actualRes);
  }

  @Test
  public void testMMin() throws ParseException {
    Geometry geom =
        Constructors.geomFromWKT("LINESTRING ZM(1 1 1 1, 2 2 2 2, 3 3 3 3, -1 -1 -1 -1)", 0);
    Double actual = Functions.mMin(geom);
    Double expected = -1.0;
    assertEquals(expected, actual);

    geom = Constructors.geomFromWKT("LINESTRING(1 1 1, 2 2 2, 3 3 3, -1 -1 -1)", 0);
    actual = Functions.mMin(geom);
    assertNull(actual);
  }

  @Test
  public void testMMax() throws ParseException {
    Geometry geom =
        Constructors.geomFromWKT("LINESTRING ZM(1 1 1 1, 2 2 2 2, 3 3 3 3, -1 -1 -1 -1)", 0);
    Double actual = Functions.mMax(geom);
    Double expected = 3.0;
    assertEquals(expected, actual);

    geom = Constructors.geomFromWKT("LINESTRING(1 1 1, 2 2 2, 3 3 3, -1 -1 -1)", 0);
    actual = Functions.mMax(geom);
    assertNull(actual);
  }

  @Test
  public void dimensionGeometry3D() {
    Point point3D = GEOMETRY_FACTORY.createPoint(new Coordinate(1, 1, 1));
    Integer actualResult = Functions.dimension(point3D);
    Integer expectedResult = 0;
    assertEquals(actualResult, expectedResult);

    LineString lineString3D = GEOMETRY_FACTORY.createLineString(coordArray3d(1, 0, 1, 1, 1, 2));
    actualResult = Functions.dimension(lineString3D);
    expectedResult = 1;
    assertEquals(actualResult, expectedResult);

    Polygon polygon3D =
        GEOMETRY_FACTORY.createPolygon(coordArray3d(1, 1, 1, 2, 2, 2, 3, 3, 3, 1, 1, 1));
    actualResult = Functions.dimension(polygon3D);
    expectedResult = 2;
    assertEquals(actualResult, expectedResult);
  }

  @Test
  public void dimensionGeometryCollection() {
    Geometry[] geometry =
        new Geometry[] {
          GEOMETRY_FACTORY.createLineString(coordArray(0.0, 0.0, 1.5, 1.5)),
          GEOMETRY_FACTORY.createPolygon(coordArray(0.0, 0.0, 1.0, 1.0, 1.0, 0.0, 0.0, 0.0))
        };
    GeometryCollection geometryCollection = GEOMETRY_FACTORY.createGeometryCollection(geometry);

    Integer actualResult = Functions.dimension(geometryCollection);
    Integer expectedResult = 2;
    assertEquals(actualResult, expectedResult);
  }

  @Test
  public void dimensionGeometryEmpty() {
    GeometryCollection emptyGeometryCollection = GEOMETRY_FACTORY.createGeometryCollection();

    Integer actualResult = Functions.dimension(emptyGeometryCollection);
    Integer expectedResult = 0;
    assertEquals(actualResult, expectedResult);
  }

  @Test
  public void project() throws ParseException {
    Geometry point = GEOMETRY_FACTORY.createPoint(new Coordinate(0, 0));
    String actual = Functions.asWKT(Functions.project(point, 100000, Math.toRadians(45.0)));
    String expected = "POINT (70710.67811865476 70710.67811865475)";
    assertEquals(expected, actual);

    actual =
        Functions.asWKT(Functions.project(Constructors.makeEnvelope(0, 1, 0, 1), 10, 10, true));
    expected = "POINT EMPTY";
    assertEquals(expected, actual);

    point = Constructors.geomFromWKT("POINT Z(10 15 12)", 1111);
    Geometry actualPoint = Functions.project(point, 1000, Math.toRadians(300.0));
    actual = Functions.asWKT(actualPoint);
    expected = "POINT Z(-856.0254037844385 515.0000000000003 12)";
    assertEquals(expected, actual);
    assertEquals(1111, actualPoint.getSRID());

    point = Constructors.geomFromWKT("POINT M(10 15 12)", 1111);
    actual = Functions.asWKT(Functions.project(point, 1000, Math.toRadians(300.0)));
    expected = "POINT M(-856.0254037844385 515.0000000000003 12)";
    assertEquals(expected, actual);

    point = Constructors.geomFromWKT("POINT ZM(10 15 12 2)", 1111);
    actual = Functions.asWKT(Functions.project(point, 1000, Math.toRadians(300.0)));
    expected = "POINT ZM(-856.0254037844385 515.0000000000003 12 2)";
    assertEquals(expected, actual);

    point = Constructors.geomFromWKT("POINT(2 -1)", 0);
    actual = Functions.asWKT(Functions.project(point, 100, Math.toRadians(470)));
    expected = Functions.asWKT(Functions.project(point, 100, Math.toRadians(110)));
    assertEquals(expected, actual);
  }

  private static boolean intersects(Set<?> s1, Set<?> s2) {
    Set<?> copy = new HashSet<>(s1);
    copy.retainAll(s2);
    return !copy.isEmpty();
  }

  @Test
  public void convexAndConcaveHullSRID() throws ParseException {
    Geometry geom =
        Constructors.geomFromWKT(
            "POLYGON ((-92.8125 37.857507, -89.362793 36.013561, -92.548828 35.782171, -92.197266 34.669359, -94.614258 36.4036, -92.834473 36.580247, -92.8125 37.857507))",
            4326);
    Geometry convex = Functions.convexHull(geom);
    Geometry concave = Functions.concaveHull(geom, 1, false);
    assertEquals(4326, convex.getSRID());
    assertEquals(4326, concave.getSRID());
  }

  @Test
  public void envelopeEmptyGeometry() throws ParseException {
    // ST_Envelope of EMPTY should return same-type EMPTY (matching PostGIS behavior)
    Geometry emptyLineString = Constructors.geomFromWKT("LINESTRING EMPTY", 0);
    Geometry result = Functions.envelope(emptyLineString);
    assertTrue(result.isEmpty());
    assertEquals("LineString", result.getGeometryType());

    Geometry emptyPolygon = Constructors.geomFromWKT("POLYGON EMPTY", 0);
    result = Functions.envelope(emptyPolygon);
    assertTrue(result.isEmpty());
    assertEquals("Polygon", result.getGeometryType());

    Geometry emptyPoint = Constructors.geomFromWKT("POINT EMPTY", 0);
    result = Functions.envelope(emptyPoint);
    assertTrue(result.isEmpty());
    assertEquals("Point", result.getGeometryType());
  }

  @Test
  public void envelopeAndCentroidSRID() throws ParseException {
    Geometry geom = Constructors.geomFromWKT("POLYGON ((0 0, 0 1, 1 1, 1 0, 0 0))", 3857);
    Geometry envelope = Functions.envelope(geom);
    assertEquals(3857, envelope.getSRID());
    Geometry centroid = Functions.getCentroid(geom);
    assertEquals(3857, centroid.getSRID());
  }

  @Test
  public void orientedEnvelope() throws ParseException {
    Geometry axisAlignedRect = Constructors.geomFromWKT("POLYGON ((0 0, 4 0, 4 2, 0 2, 0 0))", 0);
    String actual = Functions.asWKT(Functions.orientedEnvelope(axisAlignedRect));
    String expected = "POLYGON ((0 0, 0 2, 4 2, 4 0, 0 0))";
    assertEquals(expected, actual);

    Geometry rotatedSquare = Constructors.geomFromWKT("POLYGON ((1 0, 2 1, 1 2, 0 1, 1 0))", 0);
    actual = Functions.asWKT(Functions.orientedEnvelope(rotatedSquare));
    expected = "POLYGON ((1 0, 0 1, 1 2, 2 1, 1 0))";
    assertEquals(expected, actual);

    Geometry diagonalPolygon = Constructors.geomFromWKT("POLYGON ((0 0, 1 0, 5 4, 4 4, 0 0))", 0);
    actual = Functions.asWKT(Functions.orientedEnvelope(diagonalPolygon));
    expected = "POLYGON ((0 0, 4.5 4.5, 5 4, 0.5 -0.5, 0 0))";
    assertEquals(expected, actual);

    Geometry narrowRect = Constructors.geomFromWKT("POLYGON ((0 0, 10 0, 10 1, 0 1, 0 0))", 0);
    actual = Functions.asWKT(Functions.orientedEnvelope(narrowRect));
    expected = "POLYGON ((0 0, 0 1, 10 1, 10 0, 0 0))";
    assertEquals(expected, actual);

    Geometry triangle = Constructors.geomFromWKT("POLYGON ((0 0, 4 0, 2 3, 0 0))", 0);
    actual = Functions.asWKT(Functions.orientedEnvelope(triangle));
    expected = "POLYGON ((4 0, 0 0, 0 3, 4 3, 4 0))";
    assertEquals(expected, actual);

    Geometry irregularPolygon =
        Constructors.geomFromWKT("POLYGON ((0 0, 3 1, 5 0, 4 4, 1 3, 0 0))", 0);
    actual =
        Functions.asWKT(Functions.reducePrecision(Functions.orientedEnvelope(irregularPolygon), 2));
    expected = "POLYGON ((5 0, 0.29 -1.18, -0.71 2.82, 4 4, 5 0))";
    assertEquals(expected, actual);

    Geometry point = Constructors.geomFromWKT("POINT (1 2)", 0);
    actual = Functions.asWKT(Functions.orientedEnvelope(point));
    expected = "POINT (1 2)";
    assertEquals(expected, actual);

    Geometry line = Constructors.geomFromWKT("LINESTRING (0 0, 10 0)", 0);
    actual = Functions.asWKT(Functions.orientedEnvelope(line));
    expected = "LINESTRING (0 0, 10 0)";
    assertEquals(expected, actual);

    Geometry diagonalLine = Constructors.geomFromWKT("LINESTRING (0 0, 5 5)", 0);
    actual = Functions.asWKT(Functions.orientedEnvelope(diagonalLine));
    expected = "LINESTRING (0 0, 5 5)";
    assertEquals(expected, actual);

    Geometry empty = Constructors.geomFromWKT("POLYGON EMPTY", 0);
    Geometry orientedEmpty = Functions.orientedEnvelope(empty);
    assertTrue(orientedEmpty.isEmpty());

    Geometry geomWithSRID = Constructors.geomFromWKT("POLYGON ((0 0, 1 0, 1 1, 0 1, 0 0))", 4326);
    Geometry orientedWithSRID = Functions.orientedEnvelope(geomWithSRID);
    assertEquals(4326, orientedWithSRID.getSRID());

    Geometry multiPoint = Constructors.geomFromWKT("MULTIPOINT ((0 0), (-1 -1), (3 2))", 0);
    actual = Functions.asWKT(Functions.reducePrecision(Functions.orientedEnvelope(multiPoint), 2));
    expected = "POLYGON ((-1 -1, -1.12 -0.84, 2.88 2.16, 3 2, -1 -1))";
    assertEquals(expected, actual);

    Geometry linestring = Constructors.geomFromWKT("LINESTRING (55 75, 125 150)", 0);
    Geometry pointGeom = Constructors.geomFromWKT("POINT (20 80)", 0);
    Geometry collection = linestring.union(pointGeom);
    actual = Functions.asWKT(Functions.reducePrecision(Functions.orientedEnvelope(collection), 2));
    expected = "POLYGON ((125 150, 138.08 130.38, 33.08 60.38, 20 80, 125 150))";
    assertEquals(expected, actual);
  }

  @Test
  public void getGoogleS2CellIDsPoint() {
    Point point = GEOMETRY_FACTORY.createPoint(new Coordinate(1, 2));
    Long[] cid = Functions.s2CellIDs(point, 30);
    Polygon reversedPolygon = S2Utils.toJTSPolygon(new S2CellId(cid[0]));
    // cast the cell to a rectangle, it must be able to cover the points
    assertTrue(reversedPolygon.contains(point));
  }

  @Test
  public void getGoogleS2CellIDsPolygon() {
    // polygon with holes
    Polygon target =
        GEOMETRY_FACTORY.createPolygon(
            GEOMETRY_FACTORY.createLinearRing(
                coordArray(0.1, 0.1, 0.5, 0.1, 1.0, 0.3, 1.0, 1.0, 0.1, 1.0, 0.1, 0.1)),
            new LinearRing[] {
              GEOMETRY_FACTORY.createLinearRing(
                  coordArray(0.2, 0.2, 0.5, 0.2, 0.6, 0.7, 0.2, 0.6, 0.2, 0.2))
            });
    // polygon inside the hole, shouldn't intersect with the polygon
    Polygon polygonInHole =
        GEOMETRY_FACTORY.createPolygon(coordArray(0.3, 0.3, 0.4, 0.3, 0.3, 0.4, 0.3, 0.3));
    // mbr of the polygon that cover all
    Geometry mbr = target.getEnvelope();
    HashSet<Long> targetCells = new HashSet<>(Arrays.asList(Functions.s2CellIDs(target, 10)));
    HashSet<Long> inHoleCells =
        new HashSet<>(Arrays.asList(Functions.s2CellIDs(polygonInHole, 10)));
    HashSet<Long> mbrCells = new HashSet<>(Arrays.asList(Functions.s2CellIDs(mbr, 10)));
    assert mbrCells.containsAll(targetCells);
    assert !intersects(targetCells, inHoleCells);
    assert mbrCells.containsAll(targetCells);
  }

  @Test
  public void getGoogleS2CellIDsLineString() {
    // polygon with holes
    LineString target = GEOMETRY_FACTORY.createLineString(coordArray(0.2, 0.2, 0.3, 0.4, 0.4, 0.6));
    LineString crossLine = GEOMETRY_FACTORY.createLineString(coordArray(0.4, 0.1, 0.1, 0.4));
    // mbr of the polygon that cover all
    Geometry mbr = target.getEnvelope();
    // cover the target polygon, and convert cells back to polygons
    HashSet<Long> targetCells = new HashSet<>(Arrays.asList(Functions.s2CellIDs(target, 15)));
    HashSet<Long> crossCells = new HashSet<>(Arrays.asList(Functions.s2CellIDs(crossLine, 15)));
    HashSet<Long> mbrCells = new HashSet<>(Arrays.asList(Functions.s2CellIDs(mbr, 15)));
    assert intersects(targetCells, crossCells);
    assert mbrCells.containsAll(targetCells);
  }

  @Test
  public void getGoogleS2CellIDsMultiPolygon() {
    // polygon with holes
    Polygon[] geoms =
        new Polygon[] {
          GEOMETRY_FACTORY.createPolygon(coordArray(0.1, 0.1, 0.5, 0.1, 0.1, 0.6, 0.1, 0.1)),
          GEOMETRY_FACTORY.createPolygon(
              coordArray(0.2, 0.1, 0.6, 0.3, 0.7, 0.6, 0.2, 0.5, 0.2, 0.1))
        };
    MultiPolygon target = GEOMETRY_FACTORY.createMultiPolygon(geoms);
    Geometry mbr = target.getEnvelope();
    HashSet<Long> targetCells = new HashSet<>(Arrays.asList(Functions.s2CellIDs(target, 10)));
    HashSet<Long> mbrCells = new HashSet<>(Arrays.asList(Functions.s2CellIDs(mbr, 10)));
    HashSet<Long> separateCoverCells = new HashSet<>();
    for (Geometry geom : geoms) {
      separateCoverCells.addAll(Arrays.asList(Functions.s2CellIDs(geom, 10)));
    }
    assert mbrCells.containsAll(targetCells);
    assert targetCells.equals(separateCoverCells);
  }

  @Test
  public void getGoogleS2CellIDsMultiLineString() {
    // polygon with holes
    MultiLineString target =
        GEOMETRY_FACTORY.createMultiLineString(
            new LineString[] {
              GEOMETRY_FACTORY.createLineString(coordArray(0.1, 0.1, 0.2, 0.1, 0.3, 0.4, 0.5, 0.9)),
              GEOMETRY_FACTORY.createLineString(coordArray(0.5, 0.1, 0.1, 0.5, 0.3, 0.1))
            });
    Geometry mbr = target.getEnvelope();
    Point outsidePoint = GEOMETRY_FACTORY.createPoint(new Coordinate(0.3, 0.7));
    HashSet<Long> targetCells = new HashSet<>(Arrays.asList(Functions.s2CellIDs(target, 10)));
    HashSet<Long> mbrCells = new HashSet<>(Arrays.asList(Functions.s2CellIDs(mbr, 10)));
    Long outsideCell = Functions.s2CellIDs(outsidePoint, 10)[0];
    // the cells should all be within mbr
    assert mbrCells.containsAll(targetCells);
    // verify point within mbr but shouldn't intersect with linestring
    assert mbrCells.contains(outsideCell);
    assert !targetCells.contains(outsideCell);
  }

  @Test
  public void getGoogleS2CellIDsMultiPoint() {
    // polygon with holes
    MultiPoint target =
        GEOMETRY_FACTORY.createMultiPoint(
            new Point[] {
              GEOMETRY_FACTORY.createPoint(new Coordinate(0.1, 0.1)),
              GEOMETRY_FACTORY.createPoint(new Coordinate(0.2, 0.1)),
              GEOMETRY_FACTORY.createPoint(new Coordinate(0.3, 0.2)),
              GEOMETRY_FACTORY.createPoint(new Coordinate(0.5, 0.4))
            });
    Geometry mbr = target.getEnvelope();
    Point outsidePoint = GEOMETRY_FACTORY.createPoint(new Coordinate(0.3, 0.7));
    HashSet<Long> targetCells = new HashSet<>(Arrays.asList(Functions.s2CellIDs(target, 10)));
    HashSet<Long> mbrCells = new HashSet<>(Arrays.asList(Functions.s2CellIDs(mbr, 10)));
    // the cells should all be within mbr
    assert mbrCells.containsAll(targetCells);
    assert targetCells.size() == 4;
  }

  @Test
  public void getGoogleS2CellIDsGeometryCollection() {
    // polygon with holes
    Geometry[] geoms =
        new Geometry[] {
          GEOMETRY_FACTORY.createLineString(coordArray(0.1, 0.1, 0.2, 0.1, 0.3, 0.4, 0.5, 0.9)),
          GEOMETRY_FACTORY.createPolygon(coordArray(0.1, 0.1, 0.5, 0.1, 0.1, 0.6, 0.1, 0.1)),
          GEOMETRY_FACTORY.createMultiPoint(
              new Point[] {
                GEOMETRY_FACTORY.createPoint(new Coordinate(0.1, 0.1)),
                GEOMETRY_FACTORY.createPoint(new Coordinate(0.2, 0.1)),
                GEOMETRY_FACTORY.createPoint(new Coordinate(0.3, 0.2)),
                GEOMETRY_FACTORY.createPoint(new Coordinate(0.5, 0.4))
              })
        };
    GeometryCollection target = GEOMETRY_FACTORY.createGeometryCollection(geoms);
    Geometry mbr = target.getEnvelope();
    HashSet<Long> targetCells = new HashSet<>(Arrays.asList(Functions.s2CellIDs(target, 10)));
    HashSet<Long> mbrCells = new HashSet<>(Arrays.asList(Functions.s2CellIDs(mbr, 10)));
    HashSet<Long> separateCoverCells = new HashSet<>();
    for (Geometry geom : geoms) {
      separateCoverCells.addAll(Arrays.asList(Functions.s2CellIDs(geom, 10)));
    }
    // the cells should all be within mbr
    assert mbrCells.containsAll(targetCells);
    // separately cover should return same result as covered together
    assert separateCoverCells.equals(targetCells);
  }

  @Test
  public void getGoogleS2CellIDsAllSameLevel() {
    // polygon with holes
    GeometryCollection target =
        GEOMETRY_FACTORY.createGeometryCollection(
            new Geometry[] {
              GEOMETRY_FACTORY.createPolygon(coordArray(0.3, 0.3, 0.4, 0.3, 0.3, 0.4, 0.3, 0.3)),
              GEOMETRY_FACTORY.createPoint(new Coordinate(0.7, 1.2))
            });
    Long[] cellIds = Functions.s2CellIDs(target, 10);
    HashSet<Integer> levels =
        Arrays.stream(cellIds)
            .map(c -> new S2CellId(c).level())
            .collect(Collectors.toCollection(HashSet::new));
    HashSet<Integer> expects = new HashSet<>();
    expects.add(10);
    assertEquals(expects, levels);
  }

  @Test
  public void testS2ToGeom() {
    Geometry target =
        GEOMETRY_FACTORY.createPolygon(
            coordArray(0.1, 0.1, 0.5, 0.1, 1.0, 0.3, 1.0, 1.0, 0.1, 1.0, 0.1, 0.1));
    Long[] cellIds = Functions.s2CellIDs(target, 10);
    Geometry[] polygons =
        Functions.s2ToGeom(Arrays.stream(cellIds).mapToLong(Long::longValue).toArray());
    assertTrue(polygons[0].intersects(target));
    assertTrue(polygons[20].intersects(target));
    assertTrue(polygons[100].intersects(target));
  }

  @Test
  public void testS2CoverageContainsInput() throws ParseException {
    String wkt =
        "POLYGON ((-102.060778 39.9999603, -102.0535384 40.0119065, -101.98532 40.0122906, "
            + "-95.30829 40.009008, -95.2456364 39.9564784, -95.1982467 39.9455019, "
            + "-95.1964657 39.9113444, -95.1460439 39.9142017, -95.1316877 39.8855881, "
            + "-95.087643 39.8717975, -95.0389987 39.8749063, -95.0146232 39.9088422, "
            + "-94.9403146 39.906409, -94.9183761 39.8846514, -94.9329504 39.8578468, "
            + "-94.8824331 39.8409102, -94.8675709 39.8227528, -94.878404 39.787242, "
            + "-94.9266292 39.7786779, -94.9070076 39.7679231, -94.8631596 39.779774, "
            + "-94.8497103 39.7604914, -94.8545514 39.7397163, -94.8985678 39.7150641, "
            + "-94.9584897 39.7331377, -94.9637588 39.6814526, -95.0187723 39.6615712, "
            + "-95.0456083 39.6252182, -95.0430365 39.5826542, -95.0650104 39.5677387, "
            + "-95.0985514 39.570063, -95.1012286 39.5462821, -95.0459187 39.5064755, "
            + "-95.0320969 39.4709074, -94.976457 39.4475392, -94.9362514 39.3964717, "
            + "-94.8781205 39.3949417, -94.8733156 39.3663291, -94.9014695 39.3495654, "
            + "-94.8963639 39.3135051, -94.8237994 39.2609956, -94.8194328 39.2178517, "
            + "-94.7789019 39.214907, -94.7398645 39.1789812, -94.6785238 39.1931279, "
            + "-94.6533801 39.1816662, -94.6517728 39.1640754, -94.605515 39.1696807, "
            + "-94.5791896 39.1504025, -94.5983384 39.1134256, -94.6095667 36.9948123, "
            + "-102.045765 36.9847897, -102.060778 39.9999603))";
    Geometry input = geomFromWKT(wkt, 0);
    Long[] cellIds = Functions.s2CellIDs(input, 12);
    Geometry[] polygons =
        Functions.s2ToGeom(Arrays.stream(cellIds).mapToLong(Long::longValue).toArray());
    Geometry coverage = Functions.union(polygons);
    if (!coverage.covers(input)) {
      // The union above is unavoidable for an exact containment check; we additionally
      // skip the (expensive, ~50k-cell) difference on the happy path and only compute it
      // on failure to surface a useful diagnostic.
      Geometry uncovered = input.difference(coverage);
      double uncoveredArea = uncovered.getArea();
      fail(
          String.format(
              "Coverage does not contain input. Missing %.8f deg^2 (%.6f%%)",
              uncoveredArea, (uncoveredArea / input.getArea()) * 100.0));
    }
  }

  @Test
  public void testS2CoverageContainsLineString() throws ParseException {
    // Long east-west line at mid-latitude. The great-circle arc bulges poleward of the JTS
    // chord, so before the buffer fix the cells along the parallel were missed in the middle.
    Geometry line = geomFromWKT("LINESTRING (-102 37, -94 37)", 0);
    Long[] cellIds = Functions.s2CellIDs(line, 12);
    Geometry[] cells =
        Functions.s2ToGeom(Arrays.stream(cellIds).mapToLong(Long::longValue).toArray());
    Geometry coverage = Functions.union(cells);
    assertTrue(
        "S2 cell coverage of LineString does not contain the line itself.", coverage.covers(line));
  }

  @Test
  public void testS2CoverageContainsMultiPolygon() throws ParseException {
    // Two disjoint polygons, both at mid-northern latitude with long east-west edges.
    String wkt =
        "MULTIPOLYGON ("
            + "((-102 37, -94 37, -94 40, -102 40, -102 37)),"
            + "((-90 50, -80 50, -80 53, -90 53, -90 50)))";
    Geometry input = geomFromWKT(wkt, 0);
    Long[] cellIds = Functions.s2CellIDs(input, 10);
    Geometry[] cells =
        Functions.s2ToGeom(Arrays.stream(cellIds).mapToLong(Long::longValue).toArray());
    Geometry coverage = Functions.union(cells);
    assertTrue(
        "S2 cell coverage does not contain every member of the MultiPolygon.",
        coverage.covers(input));
  }

  @Test
  public void testS2CoverageContainsMultiLineString() throws ParseException {
    // Three disjoint multi-segment lines: northern hemisphere, southern hemisphere, and a
    // diagonal climb. Each is decomposed and buffered independently before S2 covering.
    String wkt =
        "MULTILINESTRING ("
            + "(-102 37, -98 37, -94 37),"
            + "(-90 -42, -85 -42, -80 -42),"
            + "(-100 50, -95 55, -90 60))";
    Geometry input = geomFromWKT(wkt, 0);
    Long[] cellIds = Functions.s2CellIDs(input, 10);
    Geometry[] cells =
        Functions.s2ToGeom(Arrays.stream(cellIds).mapToLong(Long::longValue).toArray());
    Geometry coverage = Functions.union(cells);
    assertTrue(
        "S2 cell coverage does not contain every member of the MultiLineString.",
        coverage.covers(input));
  }

  @Test
  public void testS2CoverageContainsGeometryCollection() throws ParseException {
    String wkt =
        "GEOMETRYCOLLECTION ("
            + "POLYGON ((-102 37, -94 37, -94 40, -102 40, -102 37)),"
            + "LINESTRING (10 60, 20 60, 30 60))";
    Geometry input = geomFromWKT(wkt, 0);
    Long[] cellIds = Functions.s2CellIDs(input, 10);
    Geometry[] cells =
        Functions.s2ToGeom(Arrays.stream(cellIds).mapToLong(Long::longValue).toArray());
    Geometry coverage = Functions.union(cells);
    assertTrue(
        "S2 cell coverage does not contain every member of the GeometryCollection.",
        coverage.covers(input));
  }

  @Test
  public void testS2CoverageContainsPolygonWithHole() throws ParseException {
    // Outer ring at mid-latitude with long east-west edges; an inner hole. Both rings need
    // their great-circle bulge accounted for so the buffer applies to interior rings too.
    String wkt =
        "POLYGON ("
            + "(-102 37, -94 37, -94 40, -102 40, -102 37),"
            + "(-100 38, -96 38, -96 39, -100 39, -100 38))";
    Geometry input = geomFromWKT(wkt, 0);
    Long[] cellIds = Functions.s2CellIDs(input, 12);
    Geometry[] cells =
        Functions.s2ToGeom(Arrays.stream(cellIds).mapToLong(Long::longValue).toArray());
    Geometry coverage = Functions.union(cells);
    assertTrue("S2 cell coverage does not contain a polygon with a hole.", coverage.covers(input));
  }

  @Test
  public void testS2CoverageContainsAntimeridianLine() throws ParseException {
    // Edge crossing the antimeridian. The naive chord midpoint (a.x+b.x)/2 would land at
    // 0° longitude — the opposite side of the planet — and produce a ~180° bogus deviation.
    // Verify that the buffer stays small (so we don't blow up the cell count) and that the
    // returned cells still cover the line.
    Geometry line = geomFromWKT("LINESTRING (179 5, -179 5)", 0);
    Long[] cellIds = Functions.s2CellIDs(line, 12);
    Geometry[] cells =
        Functions.s2ToGeom(Arrays.stream(cellIds).mapToLong(Long::longValue).toArray());
    Geometry coverage = Functions.union(cells);
    // Sanity check: a 2°-long edge near the equator at level 12 should not produce
    // millions of cells. If antimeridian chord-midpoint handling is wrong the buffer
    // explodes by ~180° and the cell count would be enormous.
    assertTrue(
        "Antimeridian-spanning line produced too many cells (chord midpoint likely wrong): "
            + cellIds.length,
        cellIds.length < 5000);
    assertTrue(
        "S2 cell coverage of antimeridian-spanning LineString does not contain the line.",
        coverage.covers(line));
  }

  @Test
  public void testS2CoverageContainsWideNonAntimeridianPolygon() throws ParseException {
    // Polygon whose envelope spans 200° in longitude but every individual edge has
    // |Δlng| < 180°. An envelope-width-based antimeridian heuristic would skip the buffer
    // here and reintroduce GH-2857 miscoverage along the long east-west edges; the
    // per-edge heuristic correctly leaves the buffer on.  Intermediate vertices on the
    // east-west edges keep each segment under 180° of longitudinal span.
    String wkt = "POLYGON ((-100 30, -10 30, 100 30, 100 50, 10 50, -100 50, -100 30))";
    Geometry input = geomFromWKT(wkt, 0);
    Long[] cellIds = Functions.s2CellIDs(input, 6);
    Geometry[] cells =
        Functions.s2ToGeom(Arrays.stream(cellIds).mapToLong(Long::longValue).toArray());
    Geometry coverage = Functions.union(cells);
    assertTrue(
        "S2 cell coverage does not contain a wide non-antimeridian polygon (>180° lng span).",
        coverage.covers(input));
  }

  @Test
  public void testS2CoverageContainsHighLatitudePolygon() throws ParseException {
    // Polygon near 80°N with a long east-west edge: the great-circle/chord deviation grows
    // sharply with latitude, so the arc-chord bound has to stay correct without any rigid
    // cap on the buffer or latitude clamp on the deviation calculation.
    String wkt = "POLYGON ((-30 80, 30 80, 30 82, -30 82, -30 80))";
    Geometry input = geomFromWKT(wkt, 0);
    Long[] cellIds = Functions.s2CellIDs(input, 8);
    Geometry[] cells =
        Functions.s2ToGeom(Arrays.stream(cellIds).mapToLong(Long::longValue).toArray());
    Geometry coverage = Functions.union(cells);
    assertTrue(
        "S2 cell coverage does not contain a high-latitude polygon.", coverage.covers(input));
  }

  @Test
  public void overlaysRejectMixedSrids() throws ParseException {
    Map<String, BinaryOperator<Geometry>> overlays = new LinkedHashMap<>();
    overlays.put("ST_Union", Functions::union);
    overlays.put("ST_Union of an array", (a, b) -> Functions.union(new Geometry[] {a, b}));
    overlays.put("ST_Difference", Functions::difference);
    overlays.put("ST_SymDifference", Functions::symDifference);
    overlays.put("ST_Split", Functions::split);
    overlays.put("ST_Snap", (a, b) -> Functions.snap(a, b, 1));

    Geometry polygon = Constructors.geomFromWKT("POLYGON ((0 0, 10 0, 10 10, 0 10, 0 0))", 3857);
    // a line across the polygon and a line away from it
    String[] lines = {"LINESTRING (5 -5, 5 15)", "LINESTRING (20 20, 30 30)"};
    for (Map.Entry<String, BinaryOperator<Geometry>> overlay : overlays.entrySet()) {
      for (String wkt : lines) {
        String clue = overlay.getKey() + " with " + wkt;
        for (int srid : new int[] {4326, 0}) {
          Geometry line = Constructors.geomFromWKT(wkt, srid);
          IllegalArgumentException e =
              assertThrows(
                  clue,
                  IllegalArgumentException.class,
                  () -> overlay.getValue().apply(polygon, line));
          assertEquals(
              clue, "Operation on mixed SRID geometries (3857 != " + srid + ")", e.getMessage());
          e =
              assertThrows(
                  clue,
                  IllegalArgumentException.class,
                  () -> overlay.getValue().apply(line, polygon));
          assertEquals(
              clue, "Operation on mixed SRID geometries (" + srid + " != 3857)", e.getMessage());
        }
        Geometry sameSrid = Constructors.geomFromWKT(wkt, 3857);
        assertEquals(clue, 3857, overlay.getValue().apply(polygon, sameSrid).getSRID());
        Geometry noSrid = Constructors.geomFromWKT(wkt, 0);
        Geometry polygonNoSrid = Functions.setSRID(polygon, 0);
        assertEquals(clue, 0, overlay.getValue().apply(polygonNoSrid, noSrid).getSRID());
      }
    }

    // the array form compares every element with the first
    Geometry third = Constructors.geomFromWKT("POINT (1 1)", 4326);
    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class,
            () -> Functions.union(new Geometry[] {polygon, polygon, third}));
    assertEquals("Operation on mixed SRID geometries (3857 != 4326)", e.getMessage());
  }

  @Test
  public void nearestPointsAndLinesRejectMixedSrids() throws ParseException {
    Map<String, BiFunction<Geometry, Geometry, Object>> functions = new LinkedHashMap<>();
    functions.put("ST_ClosestPoint", Functions::closestPoint);
    functions.put("ST_ShortestLine", Functions::shortestLine);
    functions.put("ST_LongestLine", Functions::longestLine);
    functions.put("ST_MaxDistance", Functions::maxDistance);
    functions.put("ST_LineLocatePoint", Functions::lineLocatePoint);

    Geometry line = Constructors.geomFromWKT("LINESTRING (0 0, 10 0)", 3857);
    for (Map.Entry<String, BiFunction<Geometry, Geometry, Object>> function :
        functions.entrySet()) {
      String clue = function.getKey();
      for (int srid : new int[] {4326, 0}) {
        Geometry point = Constructors.geomFromWKT("POINT (4 3)", srid);
        IllegalArgumentException e =
            assertThrows(
                clue, IllegalArgumentException.class, () -> function.getValue().apply(line, point));
        assertEquals(
            clue, "Operation on mixed SRID geometries (3857 != " + srid + ")", e.getMessage());
        e =
            assertThrows(
                clue, IllegalArgumentException.class, () -> function.getValue().apply(point, line));
        assertEquals(
            clue, "Operation on mixed SRID geometries (" + srid + " != 3857)", e.getMessage());

        // an empty geometry does not hide the error
        Geometry empty = Constructors.geomFromWKT("POINT EMPTY", srid);
        e =
            assertThrows(
                clue, IllegalArgumentException.class, () -> function.getValue().apply(line, empty));
        assertEquals(
            clue, "Operation on mixed SRID geometries (3857 != " + srid + ")", e.getMessage());
      }
    }

    // one SRID on both sides, or none on both: the results are as before and keep it
    for (int srid : new int[] {3857, 0}) {
      Geometry sameLine = Functions.setSRID(line, srid);
      Geometry point = Constructors.geomFromWKT("POINT (4 3)", srid);
      Geometry closest = Functions.closestPoint(sameLine, point);
      assertEquals("POINT (4 0)", closest.toText());
      assertEquals(srid, closest.getSRID());
      Geometry shortest = Functions.shortestLine(sameLine, point);
      assertEquals("LINESTRING (4 0, 4 3)", shortest.toText());
      assertEquals(srid, shortest.getSRID());
      Geometry longest = Functions.longestLine(sameLine, point);
      assertEquals("LINESTRING (10 0, 4 3)", longest.toText());
      assertEquals(srid, longest.getSRID());
      assertEquals(Math.sqrt(45), Functions.maxDistance(sameLine, point), 1e-12);
      assertEquals(0.4, Functions.lineLocatePoint(sameLine, point), 1e-12);
    }
  }

  @Test
  public void testUnion() throws ParseException {
    long[] cellIds =
        new long[] {
          1152991873351024640L, 1153132610839379968L, 1153273348327735296L, 1153414085816090624L
        };
    Geometry[] polygons = Functions.s2ToGeom(cellIds);
    String actual = Functions.asWKT(Functions.union(polygons));
    String expected =
        "POLYGON ((0.6014716838554667 -0.000000000000025444437451708134, 0.6014716838554158 -0.000000000000025444437451708134, -0.000000000000025444437451708134 -0.000000000000025444437451708134, -0.000000000000025444437451708134 0.6014385452363985, -0.000000000000025444437451708134 0.6014716838554667, -0.000000000000025444437451708134 1.2121321753162642, 0.6014716838554667 1.2121321753162642, 0.6014716838554667 1.2120654068310366, 1.2121321753162642 1.2120654068310366, 1.2121321753162642 0.6014385452364494, 1.2121321753162642 0.6013371003640015, 1.2121321753162642 -0.000000000000025444437451708134, 0.6014716838554667 -0.000000000000025444437451708134))";
    assertEquals(expected, actual);

    Geometry[] points =
        new Geometry[] {
          Constructors.point(0, 5), Constructors.point(5, 0), Constructors.point(5, 5)
        };
    actual = Functions.asWKT(Functions.union(points));
    expected = "MULTIPOINT ((0 5), (5 0), (5 5))";
    assertEquals(expected, actual);

    Geometry[] mPoly =
        new Geometry[] {
          Constructors.geomFromWKT(
              "MULTIPOLYGON (((-0.0000000000000254 -0.0000000000000254, 0.6014716838554667 -0.0000000000000254, 0.6014716838554667 0.6014716838554667, -0.0000000000000254 0.6014716838554667, -0.0000000000000254 -0.0000000000000254)))",
              0),
          Constructors.geomFromWKT(
              "MULTIPOLYGON (((0.6014716838554158 -0.0000000000000254, 1.2121321753162642 -0.0000000000000254, 1.2121321753162642 0.6014385452364494, 0.6014716838554158 0.6014385452364494, 0.6014716838554158 -0.0000000000000254)))",
              0),
          Constructors.geomFromWKT(
              "MULTIPOLYGON (((0.6014716838554158 0.6013371003640015, 1.2121321753162642 0.6013371003640015, 1.2121321753162642 1.2120654068310366, 0.6014716838554158 1.2120654068310366, 0.6014716838554158 0.6013371003640015)))",
              0),
          Constructors.geomFromWKT(
              "MULTIPOLYGON (((-0.0000000000000254 0.6014385452363985, 0.6014716838554667 0.6014385452363985, 0.6014716838554667 1.2121321753162642, -0.0000000000000254 1.2121321753162642, -0.0000000000000254 0.6014385452363985)))",
              0)
        };
    actual = Functions.asWKT(Functions.union(mPoly));
    expected =
        "POLYGON ((0.6014716838554667 -0.0000000000000254, 0.6014716838554158 -0.0000000000000254, -0.0000000000000254 -0.0000000000000254, -0.0000000000000254 0.6014385452363985, -0.0000000000000254 0.6014716838554667, -0.0000000000000254 1.2121321753162642, 0.6014716838554667 1.2121321753162642, 0.6014716838554667 1.2120654068310366, 1.2121321753162642 1.2120654068310366, 1.2121321753162642 0.6014385452364494, 1.2121321753162642 0.6013371003640015, 1.2121321753162642 -0.0000000000000254, 0.6014716838554667 -0.0000000000000254))";
    assertEquals(expected, actual);
  }

  @Test
  public void testUnaryUnion() throws ParseException {
    Geometry geometry =
        Constructors.geomFromEWKT(
            "MULTIPOLYGON(((0 10,0 30,20 30,20 10,0 10)),((10 0,10 20,30 20,30 0,10 0)))");
    String actual = Functions.unaryUnion(geometry).toString();
    String expected = "POLYGON ((10 0, 10 10, 0 10, 0 30, 20 30, 20 20, 30 20, 30 0, 10 0))";
    assertEquals(expected, actual);

    geometry =
        Constructors.geomFromEWKT(
            "MULTILINESTRING ((10 10, 20 20, 30 30),(25 25, 35 35, 45 45),(40 40, 50 50, 60 60),(55 55, 65 65, 75 75))");
    actual = Functions.unaryUnion(geometry).toString();
    expected =
        "MULTILINESTRING ((10 10, 20 20, 25 25), (25 25, 30 30), (30 30, 35 35, 40 40), (40 40, 45 45), (45 45, 50 50, 55 55), (55 55, 60 60), (60 60, 65 65, 75 75))";
    assertEquals(expected, actual);

    geometry =
        Constructors.geomFromEWKT(
            "GEOMETRYCOLLECTION (POINT (10 10),LINESTRING (20 20, 30 30),POLYGON ((25 25, 35 35, 35 35, 25 25)),MULTIPOINT (30 30, 40 40),MULTILINESTRING ((40 40, 50 50), (45 45, 55 55)),MULTIPOLYGON (((50 50, 60 60, 60 60, 50 50)), ((55 55, 65 65, 65 65, 55 55))))");
    actual = Functions.unaryUnion(geometry).toString();
    expected =
        "GEOMETRYCOLLECTION (POINT (10 10), LINESTRING (20 20, 30 30), LINESTRING (40 40, 45 45), LINESTRING (45 45, 50 50), LINESTRING (50 50, 55 55))";
    assertEquals(expected, actual);
  }

  @Test
  public void h3ToPoint() {
    Geometry center = Functions.h3ToPoint(0x8928308280fffffL);
    assertTrue(center instanceof Point);
    assertEquals(-122.41845932318309, center.getCoordinate().x, 1e-10);
    assertEquals(37.776702349435695, center.getCoordinate().y, 1e-10);
    assertEquals(0, center.getSRID());
  }

  @Test
  public void h3ToPointAcrossResolutions() {
    for (int resolution = 0; resolution <= 15; resolution++) {
      long cell = H3Utils.coordinateToCell(new Coordinate(10.75, 59.91), resolution);
      Geometry center = Functions.h3ToPoint(cell);
      assertEquals(cell, H3Utils.coordinateToCell(center.getCoordinate(), resolution));
      for (long pentagon : H3Utils.h3.getPentagons(resolution)) {
        Geometry pentagonCenter = Functions.h3ToPoint(pentagon);
        assertEquals(
            pentagon, H3Utils.coordinateToCell(pentagonCenter.getCoordinate(), resolution));
        assertEquals(0, pentagonCenter.getSRID());
      }
    }
  }

  @Test
  public void h3ToPointUsesH3Center() {
    long cell = H3Utils.coordinateToCell(new Coordinate(10.75, 59.91), 0);
    Geometry center = Functions.h3ToPoint(cell);
    Geometry polygon = Functions.h3ToGeom(new long[] {cell})[0];
    assertTrue(center.distance(polygon.getCentroid()) > 1e-6);
    assertEquals(polygon.getSRID(), center.getSRID());
    assertThrows(IllegalArgumentException.class, () -> Functions.h3ToPoint(0L));
    assertThrows(IllegalArgumentException.class, () -> Functions.h3ToPoint(-1L));
  }

  @Test
  public void testH3ToGeom() {
    Geometry target =
        GEOMETRY_FACTORY.createPolygon(
            coordArray(0.1, 0.1, 0.5, 0.1, 1.0, 0.3, 1.0, 1.0, 0.1, 1.0, 0.1, 0.1));
    Long[] cellIds = Functions.h3CellIDs(target, 4, true);
    Geometry[] polygons =
        Functions.h3ToGeom(Arrays.stream(cellIds).mapToLong(Long::longValue).toArray());
    assertTrue(polygons[0].intersects(target));
    assertTrue(polygons[11].intersects(target));
    assertTrue(polygons[20].intersects(target));
  }

  /** Test H3CellIds: pass in all the types of geometry, test if the function cover */
  @Test
  public void h3CellIDs() {
    Geometry[] combinedGeoms =
        new Geometry[] {
          GEOMETRY_FACTORY.createPoint(new Coordinate(0.1, 0.1)),
          GEOMETRY_FACTORY.createPoint(new Coordinate(0.2, 0.1)),
          GEOMETRY_FACTORY.createLineString(coordArray(0.1, 0.1, 0.2, 0.1, 0.3, 0.4, 0.5, 0.9)),
          GEOMETRY_FACTORY.createLineString(coordArray(0.5, 0.1, 0.1, 0.5, 0.3, 0.1)),
          GEOMETRY_FACTORY.createPolygon(coordArray(0.1, 0.1, 0.5, 0.1, 0.1, 0.6, 0.1, 0.1)),
          GEOMETRY_FACTORY.createPolygon(
              coordArray(0.2, 0.1, 0.6, 0.3, 0.7, 0.6, 0.2, 0.5, 0.2, 0.1))
        };
    // The test geometries, cover all 7 geometry types targeted
    Geometry[] targets =
        new Geometry[] {
          GEOMETRY_FACTORY.createPoint(new Coordinate(1, 2)),
          GEOMETRY_FACTORY.createPolygon(
              GEOMETRY_FACTORY.createLinearRing(
                  coordArray(0.1, 0.1, 0.5, 0.1, 1.0, 0.3, 1.0, 1.0, 0.1, 1.0, 0.1, 0.1)),
              new LinearRing[] {
                GEOMETRY_FACTORY.createLinearRing(
                    coordArray(0.2, 0.2, 0.5, 0.2, 0.6, 0.7, 0.2, 0.6, 0.2, 0.2))
              }),
          GEOMETRY_FACTORY.createLineString(coordArray(0.2, 0.2, 0.3, 0.4, 0.4, 0.6)),
          GEOMETRY_FACTORY.createGeometryCollection(
              new Geometry[] {
                GEOMETRY_FACTORY.createMultiPoint(
                    new Point[] {(Point) combinedGeoms[0], (Point) combinedGeoms[1]}),
                GEOMETRY_FACTORY.createMultiLineString(
                    new LineString[] {
                      (LineString) combinedGeoms[2], (LineString) combinedGeoms[3]
                    }),
                GEOMETRY_FACTORY.createMultiPolygon(
                    new Polygon[] {(Polygon) combinedGeoms[4], (Polygon) combinedGeoms[5]})
              })
        };
    int resolution = 7;
    // the expected results
    Set<Long> expects = new HashSet<>();
    expects.addAll(
        new HashSet<>(
            Collections.singletonList(
                H3Utils.coordinateToCell(targets[0].getCoordinate(), resolution))));
    expects.addAll(new HashSet<>(H3Utils.polygonToCells((Polygon) targets[1], resolution, true)));
    expects.addAll(
        new HashSet<>(H3Utils.lineStringToCells((LineString) targets[2], resolution, true)));
    // for GeometryCollection, generate separately for the underlying geoms
    expects.add(H3Utils.coordinateToCell(combinedGeoms[0].getCoordinate(), resolution));
    expects.add(H3Utils.coordinateToCell(combinedGeoms[1].getCoordinate(), resolution));
    expects.addAll(H3Utils.lineStringToCells((LineString) combinedGeoms[2], resolution, true));
    expects.addAll(H3Utils.lineStringToCells((LineString) combinedGeoms[3], resolution, true));
    expects.addAll(H3Utils.polygonToCells((Polygon) combinedGeoms[4], resolution, true));
    expects.addAll(H3Utils.polygonToCells((Polygon) combinedGeoms[5], resolution, true));
    // generate exact
    Set<Long> exacts =
        new HashSet<>(
            Arrays.asList(
                Functions.h3CellIDs(
                    GEOMETRY_FACTORY.createGeometryCollection(targets), resolution, true)));
    assert exacts.equals(expects);
  }

  @Test
  public void h3CellIDsLeavesOutEmptyGeometries() throws ParseException {
    String[] empty = {
      "POINT EMPTY", "POLYGON EMPTY", "GEOMETRYCOLLECTION (POINT EMPTY, POLYGON EMPTY)"
    };
    // {a geometry with an empty member, the same geometry without it}
    String[][] withEmptyMember = {
      {"MULTIPOINT (EMPTY, (1 2))", "POINT (1 2)"},
      {
        "GEOMETRYCOLLECTION (POINT EMPTY, LINESTRING (1 2, 1.01 2.01))",
        "LINESTRING (1 2, 1.01 2.01)"
      },
      {
        "MULTIPOLYGON (EMPTY, ((0 0, 0.02 0, 0.02 0.02, 0 0.02, 0 0)))",
        "POLYGON ((0 0, 0.02 0, 0.02 0.02, 0 0.02, 0 0))"
      }
    };
    for (boolean fullCover : new boolean[] {true, false}) {
      for (String wkt : empty) {
        assertEquals(wkt, 0, Functions.h3CellIDs(geomFromWKT(wkt, 4326), 8, fullCover).length);
      }
      for (String[] pair : withEmptyMember) {
        Set<Long> expected =
            new HashSet<>(
                Arrays.asList(Functions.h3CellIDs(geomFromWKT(pair[1], 4326), 8, fullCover)));
        Set<Long> actual =
            new HashSet<>(
                Arrays.asList(Functions.h3CellIDs(geomFromWKT(pair[0], 4326), 8, fullCover)));
        assertFalse(pair[1], expected.isEmpty());
        assertEquals(pair[0], expected, actual);
      }
    }
  }

  /** Test H3CellDistance */
  @Test
  public void h3CellDistance() {
    LineString pentagonLine =
        GEOMETRY_FACTORY.createLineString(
            coordArray(
                58.174758948493505, 10.427371502467615, 58.1388817207103, 10.469490838693966));
    // normal line
    LineString line =
        GEOMETRY_FACTORY.createLineString(
            coordArray(
                -4.414062499999996, 19.790494005157534, 5.781250000000004, 13.734595619093557));
    long pentagonDist =
        Functions.h3CellDistance(
            H3Utils.coordinateToCell(pentagonLine.getCoordinateN(0), 11),
            H3Utils.coordinateToCell(pentagonLine.getCoordinateN(1), 11));
    long lineDist =
        Functions.h3CellDistance(
            H3Utils.coordinateToCell(line.getCoordinateN(0), 10),
            H3Utils.coordinateToCell(line.getCoordinateN(1), 10));
    assertEquals(
        H3Utils.approxPathCells(
                    pentagonLine.getCoordinateN(0), pentagonLine.getCoordinateN(1), 11, true)
                .size()
            - 1,
        pentagonDist);

    assertEquals(
        H3Utils.h3.gridDistance(
            H3Utils.coordinateToCell(line.getCoordinateN(0), 10),
            H3Utils.coordinateToCell(line.getCoordinateN(1), 10)),
        lineDist);
  }

  /** Test h3kRing */
  @Test
  public void h3KRing() {
    Point[] points =
        new Point[] {
          // pentagon
          GEOMETRY_FACTORY.createPoint(new Coordinate(10.53619907546767, 64.70000012793487)),
          // 7th neighbor of pentagon
          GEOMETRY_FACTORY.createPoint(new Coordinate(10.536630883471666, 64.69944253201858)),
          // normal point
          GEOMETRY_FACTORY.createPoint(new Coordinate(-166.093005914, 61.61964122848931)),
        };
    for (Point point : points) {
      long cell = H3Utils.coordinateToCell(point.getCoordinate(), 12);
      Set<Long> allNeighbors = new HashSet<>(Arrays.asList(Functions.h3KRing(cell, 10, false)));
      Set<Long> kthNeighbors = new HashSet<>(Arrays.asList(Functions.h3KRing(cell, 10, true)));
      assert allNeighbors.containsAll(kthNeighbors);
      kthNeighbors.addAll(Arrays.asList(Functions.h3KRing(cell, 9, false)));
      assert allNeighbors.equals(kthNeighbors);
    }
  }

  @Test
  public void h3ToParent() {
    long child = H3Utils.coordinateToCell(new Coordinate(1, 2), 8);
    long parent = Functions.h3ToParent(child, 5);

    assertEquals(5, H3Utils.h3.getResolution(parent));
    assertTrue(H3Utils.h3.cellToChildren(parent, 8).contains(child));
    assertEquals(child, Functions.h3ToParent(child, 8));
  }

  @Test
  public void h3ToChildren() {
    long parent = H3Utils.coordinateToCell(new Coordinate(1, 2), 5);
    for (int resolution : new int[] {6, 7}) {
      Long[] children = Functions.h3ToChildren(parent, resolution);
      assertEquals(resolution == 6 ? 7 : 49, children.length);
      assertEquals(children.length, new HashSet<>(Arrays.asList(children)).size());
      for (long child : children) {
        assertEquals(resolution, H3Utils.h3.getResolution(child));
        assertEquals(parent, Functions.h3ToParent(child, 5));
      }
    }
    for (int resolution : new int[] {0, 5, 15}) {
      long cell = H3Utils.coordinateToCell(new Coordinate(1, 2), resolution);
      assertArrayEquals(new Long[] {cell}, Functions.h3ToChildren(cell, resolution));
    }
  }

  @Test
  public void h3ToChildrenPentagon() {
    long parent = H3Utils.h3.getPentagons(5).iterator().next();
    for (int resolution : new int[] {6, 7}) {
      Long[] children = Functions.h3ToChildren(parent, resolution);
      assertEquals(resolution == 6 ? 6 : 41, children.length);
      assertEquals(children.length, new HashSet<>(Arrays.asList(children)).size());
      for (long child : children) {
        assertEquals(resolution, H3Utils.h3.getResolution(child));
        assertEquals(parent, Functions.h3ToParent(child, 5));
      }
    }
  }

  @Test
  public void h3ToChildrenInvalidResolution() {
    long cell = H3Utils.coordinateToCell(new Coordinate(1, 2), 5);
    for (int resolution : new int[] {-1, 16}) {
      assertThrows(IllegalArgumentException.class, () -> Functions.h3ToChildren(cell, resolution));
    }
    assertThrows(H3Exception.class, () -> Functions.h3ToChildren(cell, 4));
  }

  @Test
  public void h3ToCenterChild() {
    long parent = 601041811137363967L;
    long immediate = Functions.h3ToCenterChild(parent, 6);
    assertEquals(605545409825210367L, immediate);
    assertTrue(H3Utils.h3.cellToChildren(parent, 6).contains(immediate));
    for (int resolution : new int[] {6, 8, 15}) {
      long child = Functions.h3ToCenterChild(parent, resolution);
      assertEquals(resolution, H3Utils.h3.getResolution(child));
      assertEquals(parent, Functions.h3ToParent(child, 5));
      assertEquals(child, Functions.h3ToCenterChild(immediate, resolution));
    }
    // H3's documented center-child example, including a skip of two resolutions.
    assertEquals(0x872834700ffffffL, Functions.h3ToCenterChild(0x85283473fffffffL, 7));
  }

  @Test
  public void h3ToCenterChildPentagon() {
    for (long pentagon : H3Utils.h3.getPentagons(5)) {
      for (int resolution : new int[] {6, 8, 15}) {
        long child = Functions.h3ToCenterChild(pentagon, resolution);
        assertEquals(resolution, H3Utils.h3.getResolution(child));
        assertTrue(H3Utils.h3.isPentagon(child));
        assertEquals(pentagon, Functions.h3ToParent(child, 5));
      }
    }
  }

  @Test
  public void h3ToCenterChildEqualResolutionAndBoundaries() {
    for (int resolution : new int[] {0, 5, 15}) {
      long cell = H3Utils.coordinateToCell(new Coordinate(1, 2), resolution);
      assertEquals(cell, Functions.h3ToCenterChild(cell, resolution));
    }
    for (int resolution : new int[] {0, 14}) {
      long cell = H3Utils.coordinateToCell(new Coordinate(1, 2), resolution);
      long child = Functions.h3ToCenterChild(cell, resolution + 1);
      assertEquals(resolution + 1, H3Utils.h3.getResolution(child));
      assertEquals(cell, Functions.h3ToParent(child, resolution));
    }
  }

  @Test
  public void h3ToCenterChildInvalidResolution() {
    long cell = H3Utils.coordinateToCell(new Coordinate(1, 2), 5);
    for (int resolution : new int[] {-1, 16}) {
      assertThrows(
          IllegalArgumentException.class, () -> Functions.h3ToCenterChild(cell, resolution));
    }
    assertThrows(H3Exception.class, () -> Functions.h3ToCenterChild(cell, 4));
  }

  @Test
  public void h3CompactRecursive() {
    long parent = H3Utils.coordinateToCell(new Coordinate(1, 2), 5);
    for (int resolution : new int[] {6, 7}) {
      long[] children =
          H3Utils.h3.cellToChildren(parent, resolution).stream()
              .mapToLong(Long::longValue)
              .toArray();
      assertArrayEquals(new Long[] {parent}, Functions.h3Compact(children));
    }
  }

  @Test
  public void h3CompactPartialSets() {
    long parent = H3Utils.coordinateToCell(new Coordinate(1, 2), 5);
    List<Long> children = H3Utils.h3.cellToChildren(parent, 6);
    long[] partial = children.subList(0, 6).stream().mapToLong(Long::longValue).toArray();
    Long[] unchanged = Functions.h3Compact(partial);
    assertEquals(6, unchanged.length);
    assertEquals(new HashSet<>(children.subList(0, 6)), new HashSet<>(Arrays.asList(unchanged)));

    long other = H3Utils.coordinateToCell(new Coordinate(10, 20), 6);
    List<Long> input = new ArrayList<>(children);
    input.add(other);
    Long[] compacted = Functions.h3Compact(input.stream().mapToLong(Long::longValue).toArray());
    assertEquals(2, compacted.length);
    assertEquals(
        new HashSet<>(Arrays.asList(parent, other)), new HashSet<>(Arrays.asList(compacted)));
  }

  @Test
  public void h3CompactPentagon() {
    long pentagon = H3Utils.h3.getPentagons(5).iterator().next();
    for (int resolution : new int[] {6, 7}) {
      long[] children =
          H3Utils.h3.cellToChildren(pentagon, resolution).stream()
              .mapToLong(Long::longValue)
              .toArray();
      assertEquals(resolution == 6 ? 6 : 41, children.length);
      assertArrayEquals(new Long[] {pentagon}, Functions.h3Compact(children));
    }
  }

  @Test
  public void h3CompactRoundTrip() {
    long cell = H3Utils.coordinateToCell(new Coordinate(1, 2), 6);
    List<Long> original = H3Utils.h3.gridDisk(cell, 2);
    Long[] compacted = Functions.h3Compact(original.stream().mapToLong(Long::longValue).toArray());
    assertTrue(compacted.length < original.size());
    Long[] restored =
        Functions.h3Uncompact(Arrays.stream(compacted).mapToLong(Long::longValue).toArray(), 6);
    assertEquals(original.size(), restored.length);
    assertEquals(new HashSet<>(original), new HashSet<>(Arrays.asList(restored)));
  }

  @Test
  public void h3CompactEmptyAndSingleton() {
    assertArrayEquals(new Long[0], Functions.h3Compact(new long[0]));
    for (int resolution : new int[] {0, 5, 15}) {
      long cell = H3Utils.coordinateToCell(new Coordinate(1, 2), resolution);
      assertArrayEquals(new Long[] {cell}, Functions.h3Compact(new long[] {cell}));
    }
  }

  @Test
  public void h3CompactDuplicateError() {
    long cell = H3Utils.coordinateToCell(new Coordinate(1, 2), 6);
    long[] duplicates = new long[8];
    Arrays.fill(duplicates, cell);
    assertThrows(H3Exception.class, () -> Functions.h3Compact(duplicates));
  }

  @Test
  public void h3UncompactMixedResolutions() {
    long parent = H3Utils.coordinateToCell(new Coordinate(1, 2), 5);
    long other = H3Utils.coordinateToCell(new Coordinate(10, 20), 6);
    for (int resolution : new int[] {6, 7}) {
      Long[] cells = Functions.h3Uncompact(new long[] {parent, other}, resolution);
      Set<Long> expected = new HashSet<>(H3Utils.h3.cellToChildren(parent, resolution));
      expected.addAll(H3Utils.h3.cellToChildren(other, resolution));
      assertEquals(resolution == 6 ? 8 : 56, cells.length);
      assertEquals(expected, new HashSet<>(Arrays.asList(cells)));
      for (long cell : cells) {
        assertEquals(resolution, H3Utils.h3.getResolution(cell));
      }
    }
  }

  @Test
  public void h3UncompactEqualResolutionAndEmpty() {
    for (int resolution : new int[] {0, 5, 15}) {
      long cell = H3Utils.coordinateToCell(new Coordinate(1, 2), resolution);
      assertArrayEquals(new Long[] {cell}, Functions.h3Uncompact(new long[] {cell}, resolution));
      assertArrayEquals(new Long[0], Functions.h3Uncompact(new long[0], resolution));
    }
  }

  @Test
  public void h3UncompactPentagon() {
    long pentagon = H3Utils.h3.getPentagons(5).iterator().next();
    for (int resolution : new int[] {6, 7}) {
      Long[] cells = Functions.h3Uncompact(new long[] {pentagon}, resolution);
      assertEquals(resolution == 6 ? 6 : 41, cells.length);
      assertEquals(cells.length, new HashSet<>(Arrays.asList(cells)).size());
      for (long cell : cells) {
        assertEquals(resolution, H3Utils.h3.getResolution(cell));
        assertEquals(pentagon, H3Utils.h3.cellToParent(cell, 5));
      }
    }
  }

  @Test
  public void h3UncompactRoundTrip() {
    long cell = H3Utils.coordinateToCell(new Coordinate(1, 2), 6);
    List<Long> original = H3Utils.h3.gridDisk(cell, 2);
    long[] compacted =
        H3Utils.h3.compactCells(original).stream().mapToLong(Long::longValue).toArray();
    assertTrue(compacted.length < original.size());
    Long[] uncompacted = Functions.h3Uncompact(compacted, 6);
    assertEquals(original.size(), uncompacted.length);
    assertEquals(new HashSet<>(original), new HashSet<>(Arrays.asList(uncompacted)));
  }

  @Test
  public void h3UncompactInvalidResolution() {
    long parent = H3Utils.coordinateToCell(new Coordinate(1, 2), 5);
    long child = H3Utils.h3.cellToCenterChild(parent, 6);
    for (int resolution : new int[] {-1, 16}) {
      assertThrows(
          IllegalArgumentException.class,
          () -> Functions.h3Uncompact(new long[] {parent}, resolution));
      assertThrows(
          IllegalArgumentException.class, () -> Functions.h3Uncompact(new long[0], resolution));
    }
    assertThrows(H3Exception.class, () -> Functions.h3Uncompact(new long[] {parent}, 4));
    assertThrows(H3Exception.class, () -> Functions.h3Uncompact(new long[] {parent, child}, 5));
  }

  @Test
  public void geometricMedian() throws Exception {
    MultiPoint multiPoint =
        GEOMETRY_FACTORY.createMultiPointFromCoords(coordArray(1480, 0, 620, 0));
    Geometry actual = Functions.geometricMedian(multiPoint);
    Geometry expected = wktReader.read("POINT (1050 0)");
    assertEquals(0, expected.compareTo(actual, COORDINATE_SEQUENCE_COMPARATOR));
  }

  @Test
  public void testPerimeter() throws ParseException {
    Geometry geom =
        Constructors.geomFromWKT(
            "MULTIPOLYGON(((763104.471273676 2949418.44119003,763104.477769673 2949418.42538203,763104.189609677 2949418.22343004,763104.471273676 2949418.44119003)),((763104.471273676 2949418.44119003,763095.804579742 2949436.33850239,763086.132105649 2949451.46730207,763078.452329651 2949462.11549407,763075.354136904 2949466.17407812,763064.362142565 2949477.64291974,763059.953961626 2949481.28983009,762994.637609571 2949532.04103014,762990.568508415 2949535.06640477,762986.710889563 2949539.61421415,763117.237897679 2949709.50493431,763235.236617789 2949617.95619822,763287.718121842 2949562.20592617,763111.553321674 2949423.91664605,763104.471273676 2949418.44119003)))",
            2249);
    double actual = Functions.perimeter(geom);
    double expected = 845.227713366824;
    assertEquals(expected, actual, FP_TOLERANCE);

    geom =
        Constructors.geomFromWKT(
            "GEOMETRYCOLLECTION (POLYGON ((0 0, 1 0, 1 1, 0.5 1.5, 0 1, 0 0)), MULTIPOLYGON (((2 2, 2 3, 3 3, 3 2, 2 2)), ((4 4, 4 5, 5 5, 5 4, 4 4), (4.2 4.2, 4.8 4.2, 4.8 4.8, 4.2 4.8, 4.2 4.2))))",
            0);
    actual = Functions.perimeter(geom);
    expected = 14.814213562373094;
    assertEquals(expected, actual, FP_TOLERANCE);

    geom = Constructors.geomFromWKT("LINESTRING (0 0, 100 100)", 0);
    actual = Functions.perimeter(geom);
    expected = 0;
    assertEquals(expected, actual, FP_TOLERANCE);

    geom =
        Constructors.geomFromWKT(
            "GEOMETRYCOLLECTION(LINESTRING (6 6, 7 7, 8 6), POINT (9 9), POINT (10 10))", 0);
    actual = Functions.perimeter(geom);
    expected = 0;
    assertEquals(expected, actual, FP_TOLERANCE);
  }

  @Test
  public void testPerimeterSpherical() throws ParseException {
    Geometry geom =
        Constructors.geomFromWKT(
            "MULTIPOLYGON (((-122.33 47.61, -122.32 47.62, -122.31 47.61, -122.30 47.62, -122.29 47.61, -122.30 47.60, -122.31 47.59, -122.32 47.60, -122.33 47.61), (-122.315 47.605, -122.305 47.615, -122.295 47.605, -122.305 47.595, -122.315 47.605)), ((-122.35 47.65, -122.34 47.66, -122.33 47.65, -122.32 47.66, -122.31 47.65, -122.32 47.64, -122.33 47.63, -122.34 47.64, -122.35 47.65)))",
            4326);
    double actual = Functions.perimeter(geom, true, false);
    double expected = 26841.6072;
    assertEquals(expected, actual, FP_TOLERANCE2);

    geom =
        Constructors.geomFromWKT(
            "POLYGON((-122.33 47.61, -122.32 47.62, -122.31 47.61, -122.30 47.62, -122.29 47.61, -122.30 47.60, -122.31 47.59, -122.32 47.60, -122.33 47.61), (-122.315 47.605, -122.305 47.615, -122.295 47.605, -122.305 47.595, -122.315 47.605))",
            4326);
    actual = Functions.perimeter(geom, true, false);
    expected = 16106.5064;
    assertEquals(expected, actual, FP_TOLERANCE2);

    geom =
        Constructors.geomFromWKT(
            "POLYGON((-122.33 47.61, -122.32 47.62, -122.31 47.61, -122.30 47.62, -122.29 47.61, -122.30 47.60, -122.31 47.59, -122.32 47.60, -122.33 47.61))",
            4326);
    actual = Functions.perimeter(geom, true, false);
    expected = 10737.6184;
    assertEquals(expected, actual, FP_TOLERANCE2);

    geom.setSRID(0);
    actual = Functions.perimeter(geom, true);
    expected = 10737.6184;
    assertEquals(expected, actual, FP_TOLERANCE2);

    // ignores the LineString and just calculates the perimeter of the Polygon in this Geometry
    // Collection
    geom =
        Constructors.geomFromWKT(
            "GEOMETRYCOLLECTION(LINESTRING(10 10, 20 20, 30 10),POLYGON((40 40, 50 40, 50 50, 40 50, 40 40)))",
            4326);
    actual = Functions.perimeter(geom, true, false);
    expected = 3792549.0135;
    assertEquals(expected, actual, FP_TOLERANCE2);
  }

  @Test
  public void testForcePolygonCW() throws ParseException {
    Geometry polyCCW =
        Constructors.geomFromWKT(
            "POLYGON ((20 35, 10 30, 10 10, 30 5, 45 20, 20 35),(30 20, 20 15, 20 25, 30 20))", 0);
    String actual = Functions.asWKT(Functions.forcePolygonCW(polyCCW));
    String expected =
        "POLYGON ((20 35, 45 20, 30 5, 10 10, 10 30, 20 35), (30 20, 20 25, 20 15, 30 20))";
    assertEquals(expected, actual);

    polyCCW = Constructors.geomFromWKT("POLYGON ((20 35, 10 30, 10 10, 30 5, 45 20, 20 35))", 0);
    actual = Functions.asWKT(Functions.forcePolygonCCW(polyCCW));
    expected = "POLYGON ((20 35, 10 30, 10 10, 30 5, 45 20, 20 35))";
    assertEquals(expected, actual);

    // both exterior ring and interior ring are counter-clockwise
    polyCCW =
        Constructors.geomFromWKT(
            "POLYGON ((20 35, 10 30, 10 10, 30 5, 45 20, 20 35),(30 20, 20 25, 20 15, 30 20))", 0);
    actual = Functions.asWKT(Functions.forcePolygonCW(polyCCW));
    expected = "POLYGON ((20 35, 45 20, 30 5, 10 10, 10 30, 20 35), (30 20, 20 25, 20 15, 30 20))";
    assertEquals(expected, actual);

    Geometry mPoly =
        Constructors.geomFromWKT(
            "MULTIPOLYGON (((20 35, 10 30, 10 10, 30 5, 45 20, 20 35),(30 20, 20 25, 20 15, 30 20)), ((40 40, 20 45, 45 30, 40 40)))",
            0);
    actual = Functions.asWKT(Functions.forcePolygonCW(mPoly));
    expected =
        "MULTIPOLYGON (((20 35, 45 20, 30 5, 10 10, 10 30, 20 35), (30 20, 20 25, 20 15, 30 20)), ((40 40, 45 30, 20 45, 40 40)))";
    assertEquals(expected, actual);

    mPoly =
        Constructors.geomFromWKT(
            "MULTIPOLYGON (((0 0, 10 0, 10 10, 0 10, 0 0), (2 2, 2 8, 8 8, 8 2, 2 2), (4 4, 4 6, 6 6, 6 4, 4 4), (6 6, 6 8, 8 8, 8 6, 6 6), (3 3, 3 4, 4 4, 4 3, 3 3), (5 5, 5 6, 6 6, 6 5, 5 5), (7 7, 7 8, 8 8, 8 7, 7 7)))",
            0);
    actual = Functions.asWKT(Functions.forcePolygonCW(mPoly));
    expected =
        "MULTIPOLYGON (((0 0, 0 10, 10 10, 10 0, 0 0), (2 2, 8 2, 8 8, 2 8, 2 2), (4 4, 6 4, 6 6, 4 6, 4 4), (6 6, 8 6, 8 8, 6 8, 6 6), (3 3, 4 3, 4 4, 3 4, 3 3), (5 5, 6 5, 6 6, 5 6, 5 5), (7 7, 8 7, 8 8, 7 8, 7 7)))";
    assertEquals(expected, actual);

    Geometry nonPoly = Constructors.geomFromWKT("POINT (45 20)", 0);
    actual = Functions.asWKT(Functions.forcePolygonCW(nonPoly));
    expected = Functions.asWKT(nonPoly);
    assertEquals(expected, actual);
  }

  @Test
  public void testForcePolygonCCW() throws ParseException {
    Geometry polyCW =
        Constructors.geomFromWKT(
            "POLYGON ((20 35, 45 20, 30 5, 10 10, 10 30, 20 35), (30 20, 20 25, 20 15, 30 20))", 0);
    String actual = Functions.asWKT(Functions.forcePolygonCCW(polyCW));
    String expected =
        "POLYGON ((20 35, 10 30, 10 10, 30 5, 45 20, 20 35), (30 20, 20 15, 20 25, 30 20))";
    assertEquals(expected, actual);

    polyCW = Constructors.geomFromWKT("POLYGON ((20 35, 45 20, 30 5, 10 10, 10 30, 20 35))", 0);
    actual = Functions.asWKT(Functions.forcePolygonCCW(polyCW));
    expected = "POLYGON ((20 35, 10 30, 10 10, 30 5, 45 20, 20 35))";
    assertEquals(expected, actual);

    // both exterior ring and interior ring are counter-clockwise
    polyCW =
        Constructors.geomFromWKT(
            "POLYGON ((20 35, 45 20, 30 5, 10 10, 10 30, 20 35), (30 20, 20 25, 20 15, 30 20))", 0);
    actual = Functions.asWKT(Functions.forcePolygonCCW(polyCW));
    expected = "POLYGON ((20 35, 10 30, 10 10, 30 5, 45 20, 20 35), (30 20, 20 15, 20 25, 30 20))";
    assertEquals(expected, actual);

    Geometry mPoly =
        Constructors.geomFromWKT(
            "MULTIPOLYGON (((20 35, 45 20, 30 5, 10 10, 10 30, 20 35), (30 20, 20 25, 20 15, 30 20)), ((40 40, 45 30, 20 45, 40 40)))",
            0);
    actual = Functions.asWKT(Functions.forcePolygonCCW(mPoly));
    expected =
        "MULTIPOLYGON (((20 35, 10 30, 10 10, 30 5, 45 20, 20 35), (30 20, 20 15, 20 25, 30 20)), ((40 40, 20 45, 45 30, 40 40)))";
    assertEquals(expected, actual);

    mPoly =
        Constructors.geomFromWKT(
            "MULTIPOLYGON (((0 0, 0 10, 10 10, 10 0, 0 0), (2 2, 8 2, 8 8, 2 8, 2 2), (4 4, 6 4, 6 6, 4 6, 4 4), (6 6, 8 6, 8 8, 6 8, 6 6), (3 3, 4 3, 4 4, 3 4, 3 3), (5 5, 6 5, 6 6, 5 6, 5 5), (7 7, 8 7, 8 8, 7 8, 7 7)))",
            0);
    actual = Functions.asWKT(Functions.forcePolygonCCW(mPoly));
    expected =
        "MULTIPOLYGON (((0 0, 10 0, 10 10, 0 10, 0 0), (2 2, 2 8, 8 8, 8 2, 2 2), (4 4, 4 6, 6 6, 6 4, 4 4), (6 6, 6 8, 8 8, 8 6, 6 6), (3 3, 3 4, 4 4, 4 3, 3 3), (5 5, 5 6, 6 6, 6 5, 5 5), (7 7, 7 8, 8 8, 8 7, 7 7)))";
    assertEquals(expected, actual);

    Geometry nonPoly = Constructors.geomFromWKT("POINT (45 20)", 0);
    actual = Functions.asWKT(Functions.forcePolygonCCW(nonPoly));
    expected = Functions.asWKT(nonPoly);
    assertEquals(expected, actual);
  }

  @Test
  public void testForcePolygonCWRecursesIntoNestedGeometryCollections() throws ParseException {
    Geometry source =
        Constructors.geomFromWKT(
            "GEOMETRYCOLLECTION ("
                + "POINT (9 9), "
                + "GEOMETRYCOLLECTION ("
                + "POLYGON ((0 0, 2 0, 2 2, 0 2, 0 0)), "
                + "LINESTRING (3 3, 4 4), "
                + "GEOMETRYCOLLECTION EMPTY, "
                + "MULTIPOLYGON (((10 0, 12 0, 12 2, 10 2, 10 0)))), "
                + "POLYGON ((20 0, 22 0, 22 2, 20 2, 20 0)))",
            4326);

    Geometry result = Functions.forcePolygonCW(source);

    assertNestedCollectionOrientation(source, result, true);
  }

  @Test
  public void testForcePolygonCCWRecursesIntoNestedGeometryCollections() throws ParseException {
    Geometry source =
        Constructors.geomFromWKT(
            "GEOMETRYCOLLECTION ("
                + "POINT (9 9), "
                + "GEOMETRYCOLLECTION ("
                + "POLYGON ((0 0, 0 2, 2 2, 2 0, 0 0)), "
                + "LINESTRING (3 3, 4 4), "
                + "GEOMETRYCOLLECTION EMPTY, "
                + "MULTIPOLYGON (((10 0, 10 2, 12 2, 12 0, 10 0)))), "
                + "POLYGON ((20 0, 20 2, 22 2, 22 0, 20 0)))",
            4326);

    Geometry result = Functions.forcePolygonCCW(source);

    assertNestedCollectionOrientation(source, result, false);
  }

  private void assertNestedCollectionOrientation(
      Geometry source, Geometry result, boolean clockwise) {
    assertTrue(result instanceof GeometryCollection);
    assertEquals(source.getSRID(), result.getSRID());
    assertEquals(source.getNumGeometries(), result.getNumGeometries());

    assertEquals(source.getGeometryN(0), result.getGeometryN(0));
    assertTrue(result.getGeometryN(1) instanceof GeometryCollection);
    assertTrue(result.getGeometryN(2) instanceof Polygon);

    GeometryCollection sourceNested = (GeometryCollection) source.getGeometryN(1);
    GeometryCollection resultNested = (GeometryCollection) result.getGeometryN(1);
    assertEquals(sourceNested.getSRID(), resultNested.getSRID());
    assertEquals(sourceNested.getNumGeometries(), resultNested.getNumGeometries());

    assertTrue(resultNested.getGeometryN(0) instanceof Polygon);
    assertEquals(sourceNested.getGeometryN(1), resultNested.getGeometryN(1));
    assertEquals(sourceNested.getGeometryN(2), resultNested.getGeometryN(2));
    assertTrue(resultNested.getGeometryN(2).isEmpty());
    assertTrue(resultNested.getGeometryN(3) instanceof MultiPolygon);

    Geometry nestedPolygon = resultNested.getGeometryN(0);
    Geometry nestedMultiPolygon = resultNested.getGeometryN(3);
    Geometry topLevelPolygon = result.getGeometryN(2);
    assertEquals(source.getSRID(), nestedPolygon.getSRID());
    assertEquals(source.getSRID(), nestedMultiPolygon.getSRID());
    assertEquals(source.getSRID(), topLevelPolygon.getSRID());

    if (clockwise) {
      assertTrue(Functions.isPolygonCW(nestedPolygon));
      assertTrue(Functions.isPolygonCW(nestedMultiPolygon));
      assertTrue(Functions.isPolygonCW(topLevelPolygon));
      assertTrue(Functions.isPolygonCCW(sourceNested.getGeometryN(0)));
      assertTrue(Functions.isPolygonCCW(sourceNested.getGeometryN(3)));
      assertTrue(Functions.isPolygonCCW(source.getGeometryN(2)));
    } else {
      assertTrue(Functions.isPolygonCCW(nestedPolygon));
      assertTrue(Functions.isPolygonCCW(nestedMultiPolygon));
      assertTrue(Functions.isPolygonCCW(topLevelPolygon));
      assertTrue(Functions.isPolygonCW(sourceNested.getGeometryN(0)));
      assertTrue(Functions.isPolygonCW(sourceNested.getGeometryN(3)));
      assertTrue(Functions.isPolygonCW(source.getGeometryN(2)));
    }
  }

  @Test
  public void testForcePolygonOrientationPreservesCollectionMetadata() throws ParseException {
    Geometry source =
        Constructors.geomFromWKT(
            "GEOMETRYCOLLECTION ("
                + "POLYGON ((0 0, 2 0, 2 2, 0 2, 0 0)), "
                + "POLYGON ((10 0, 10 2, 12 2, 12 0, 10 0)))",
            0);
    source.setSRID(4326);
    source.setUserData("metadata");

    Geometry clockwise = Functions.forcePolygonCW(source);
    Geometry counterClockwise = Functions.forcePolygonCCW(source);

    assertEquals(0, source.getFactory().getSRID());
    assertEquals(4326, clockwise.getSRID());
    assertEquals(4326, counterClockwise.getSRID());
    assertEquals("metadata", clockwise.getUserData());
    assertEquals("metadata", counterClockwise.getUserData());
  }

  @Test
  public void testForcePolygonOrientationPreservesNull() {
    assertNull(Functions.forcePolygonCW(null));
    assertNull(Functions.forcePolygonCCW(null));
  }

  @Test
  public void testIsLineStringCCW() throws ParseException {
    Geometry closedCCW = Constructors.geomFromWKT("LINESTRING (0 0, 1 0, 1 1, 0 1, 0 0)", 0);
    Geometry closedCW = Constructors.geomFromWKT("LINESTRING (0 0, 0 1, 1 1, 1 0, 0 0)", 0);
    Geometry openCCW = Constructors.geomFromWKT("LINESTRING (0 0, 1 0, 1 1, 0 1)", 0);
    Geometry asymmetricOpen = Constructors.geomFromWKT("LINESTRING (0 1, 0 -1, -1 -2, 3 -2)", 0);
    Geometry asymmetricClosed =
        Constructors.geomFromWKT("LINESTRING (0 1, 0 -1, -1 -2, 3 -2, 0 1)", 0);

    assertTrue(Functions.isLineStringCCW(closedCCW));
    assertFalse(Functions.isLineStringCCW(closedCW));
    assertTrue(Functions.isLineStringCCW(openCCW));
    assertFalse(Functions.isLineStringCCW(asymmetricOpen));
    assertTrue(Functions.isLineStringCCW(asymmetricClosed));
    assertFalse(
        Functions.isLineStringCCW(Constructors.geomFromWKT("LINESTRING (0 0, 1 0, 0 1)", 0)));
    assertFalse(
        Functions.isLineStringCCW(Constructors.geomFromWKT("LINESTRING (0 0, 1 0, 0 0)", 0)));
    assertFalse(Functions.isLineStringCCW(Constructors.geomFromWKT("LINESTRING EMPTY", 0)));
    assertFalse(Functions.isLineStringCCW(Constructors.geomFromWKT("POINT (0 0)", 0)));
    assertFalse(Functions.isLineStringCCW(null));
  }

  @Test
  public void testIsPolygonCW() throws ParseException {
    Geometry polyCCW =
        Constructors.geomFromWKT(
            "POLYGON ((20 35, 10 30, 10 10, 30 5, 45 20, 20 35),(30 20, 20 15, 20 25, 30 20))", 0);
    assertFalse(Functions.isPolygonCW(polyCCW));

    polyCCW = Constructors.geomFromWKT("POLYGON ((20 35, 10 30, 10 10, 30 5, 45 20, 20 35))", 0);
    assertFalse(Functions.isPolygonCW(polyCCW));

    Geometry polyCW =
        Constructors.geomFromWKT(
            "POLYGON ((20 35, 45 20, 30 5, 10 10, 10 30, 20 35), (30 20, 20 25, 20 15, 30 20))", 0);
    assertTrue(Functions.isPolygonCW(polyCW));

    Geometry mPoly =
        Constructors.geomFromWKT(
            "MULTIPOLYGON (((0 0, 0 10, 10 10, 10 0, 0 0), (2 2, 8 2, 8 8, 2 8, 2 2), (4 4, 6 4, 6 6, 4 6, 4 4), (6 6, 8 6, 8 8, 6 8, 6 6), (3 3, 4 3, 4 4, 3 4, 3 3), (5 5, 6 5, 6 6, 5 6, 5 5), (7 7, 8 7, 8 8, 7 8, 7 7)))",
            0);
    assertTrue(Functions.isPolygonCW(mPoly));

    // Non-polygonal geometries have no polygonal component to violate the orientation, so
    // PostGIS (and Sedona 2.0.0+) vacuously returns true for them.
    Geometry point = Constructors.geomFromWKT("POINT (45 20)", 0);
    assertTrue(Functions.isPolygonCW(point));

    Geometry lineClosed = Constructors.geomFromWKT("LINESTRING (30 20, 20 25, 20 15, 30 20)", 0);
    assertTrue(Functions.isPolygonCW(lineClosed));
  }

  @Test
  public void testIsPolygonCCW() throws ParseException {
    Geometry polyCCW =
        Constructors.geomFromWKT(
            "POLYGON ((20 35, 10 30, 10 10, 30 5, 45 20, 20 35),(30 20, 20 15, 20 25, 30 20))", 0);
    assertTrue(Functions.isPolygonCCW(polyCCW));

    polyCCW = Constructors.geomFromWKT("POLYGON ((20 35, 10 30, 10 10, 30 5, 45 20, 20 35))", 0);
    assertTrue(Functions.isPolygonCCW(polyCCW));

    Geometry polyCW =
        Constructors.geomFromWKT(
            "POLYGON ((20 35, 45 20, 30 5, 10 10, 10 30, 20 35), (30 20, 20 25, 20 15, 30 20))", 0);
    assertFalse(Functions.isPolygonCCW(polyCW));

    Geometry mPoly =
        Constructors.geomFromWKT(
            "MULTIPOLYGON (((0 0, 10 0, 10 10, 0 10, 0 0), (2 2, 2 8, 8 8, 8 2, 2 2), (4 4, 4 6, 6 6, 6 4, 4 4), (6 6, 6 8, 8 8, 8 6, 6 6), (3 3, 3 4, 4 4, 4 3, 3 3), (5 5, 5 6, 6 6, 6 5, 5 5), (7 7, 7 8, 8 8, 8 7, 7 7)))",
            0);
    assertTrue(Functions.isPolygonCCW(mPoly));

    // Non-polygonal geometries have no polygonal component to violate the orientation, so
    // PostGIS (and Sedona 2.0.0+) vacuously returns true for them.
    Geometry point = Constructors.geomFromWKT("POINT (45 20)", 0);
    assertTrue(Functions.isPolygonCCW(point));

    Geometry lineClosed = Constructors.geomFromWKT("LINESTRING (30 20, 20 25, 20 15, 30 20)", 0);
    assertTrue(Functions.isPolygonCCW(lineClosed));
  }

  @Test
  public void testIsPolygonOrientationHandlesEmptyPolygons() throws ParseException {
    Polygon emptyPolygon = GEOMETRY_FACTORY.createPolygon();
    MultiPolygon emptyMultiPolygon = GEOMETRY_FACTORY.createMultiPolygon(new Polygon[0]);

    assertTrue(Functions.isPolygonCW(emptyPolygon));
    assertTrue(Functions.isPolygonCCW(emptyPolygon));
    assertTrue(Functions.isPolygonCW(emptyMultiPolygon));
    assertTrue(Functions.isPolygonCCW(emptyMultiPolygon));

    Polygon clockwisePolygon =
        (Polygon) Constructors.geomFromWKT("POLYGON ((0 0, 0 1, 1 1, 1 0, 0 0))", 0);
    Polygon counterClockwisePolygon =
        (Polygon) Constructors.geomFromWKT("POLYGON ((0 0, 1 0, 1 1, 0 1, 0 0))", 0);

    MultiPolygon clockwiseWithEmpty =
        GEOMETRY_FACTORY.createMultiPolygon(new Polygon[] {emptyPolygon, clockwisePolygon});
    MultiPolygon counterClockwiseWithEmpty =
        GEOMETRY_FACTORY.createMultiPolygon(new Polygon[] {emptyPolygon, counterClockwisePolygon});

    assertTrue(Functions.isPolygonCW(clockwiseWithEmpty));
    assertTrue(Functions.isPolygonCCW(counterClockwiseWithEmpty));
  }

  @Test
  public void testIsPolygonOrientationRecursesIntoGeometryCollections() throws ParseException {
    // Empty geometry collections have no polygonal components: vacuously true for both.
    Geometry emptyCollection = Constructors.geomFromWKT("GEOMETRYCOLLECTION EMPTY", 0);
    assertTrue(Functions.isPolygonCW(emptyCollection));
    assertTrue(Functions.isPolygonCCW(emptyCollection));

    // A point paired with a nested collection containing a clockwise polygon: the point is
    // ignored, and the polygon is found by recursing into the nested collection.
    Geometry nestedCW =
        Constructors.geomFromWKT(
            "GEOMETRYCOLLECTION (POINT (2 2), GEOMETRYCOLLECTION (POLYGON ((0 0, 0 1, 1 1, 1 0, 0 0))))",
            0);
    assertTrue(Functions.isPolygonCW(nestedCW));
    assertFalse(Functions.isPolygonCCW(nestedCW));

    Geometry nestedCCW =
        Constructors.geomFromWKT(
            "GEOMETRYCOLLECTION (POINT (2 2), GEOMETRYCOLLECTION (POLYGON ((0 0, 1 0, 1 1, 0 1, 0 0))))",
            0);
    assertFalse(Functions.isPolygonCW(nestedCCW));
    assertTrue(Functions.isPolygonCCW(nestedCCW));

    // A collection mixing a clockwise and a counter-clockwise polygon matches neither predicate.
    Geometry mixedOrientation =
        Constructors.geomFromWKT(
            "GEOMETRYCOLLECTION (POLYGON ((0 0, 0 1, 1 1, 1 0, 0 0)), POLYGON ((10 10, 11 10, 11 11, 10 11, 10 10)))",
            0);
    assertFalse(Functions.isPolygonCW(mixedOrientation));
    assertFalse(Functions.isPolygonCCW(mixedOrientation));
  }

  @Test
  public void testIsPolygonOrientationHandlesNullGeometry() {
    assertFalse(Functions.isPolygonCW(null));
    assertFalse(Functions.isPolygonCCW(null));
  }

  @Test
  public void testTriangulatePolygon() throws ParseException {
    Geometry geom =
        Constructors.geomFromWKT(
            "POLYGON ((0 0, 10 0, 10 10, 0 10, 0 0), (5 5, 5 8, 8 8, 8 5, 5 5))", 0);
    String actual = Functions.asWKT(Functions.triangulatePolygon(geom));
    String expected =
        "GEOMETRYCOLLECTION (POLYGON ((0 0, 0 10, 5 5, 0 0)), POLYGON ((5 8, 5 5, 0 10, 5 8)), POLYGON ((10 0, 0 0, 5 5, 10 0)), POLYGON ((10 10, 5 8, 0 10, 10 10)), POLYGON ((10 0, 5 5, 8 5, 10 0)), POLYGON ((5 8, 10 10, 8 8, 5 8)), POLYGON ((10 10, 10 0, 8 5, 10 10)), POLYGON ((8 5, 8 8, 10 10, 8 5)))";
    assertEquals(expected, actual);

    geom =
        Constructors.geomFromWKT(
            "MULTIPOLYGON (((0 0, 10 0, 10 10, 0 10, 0 0), (2 2, 2 8, 8 8, 8 2, 2 2)), ((4 4, 4 6, 6 6, 6 4, 4 4)), ((6 6, 6 8, 8 8, 8 6, 6 6)), ((3 3, 3 4, 4 4, 4 3, 3 3)), ((5 5, 5 6, 6 6, 6 5, 5 5)), ((7 7, 7 8, 8 8, 8 7, 7 7)))",
            0);
    actual = Functions.asWKT(Functions.triangulatePolygon(geom));
    expected =
        "GEOMETRYCOLLECTION (POLYGON ((0 0, 0 10, 2 2, 0 0)), POLYGON ((2 8, 2 2, 0 10, 2 8)), POLYGON ((10 0, 0 0, 2 2, 10 0)), POLYGON ((8 8, 2 8, 0 10, 8 8)), POLYGON ((10 0, 2 2, 8 2, 10 0)), POLYGON ((8 8, 0 10, 10 10, 8 8)), POLYGON ((10 10, 10 0, 8 2, 10 10)), POLYGON ((8 2, 8 8, 10 10, 8 2)), POLYGON ((4 4, 4 6, 6 6, 4 4)), POLYGON ((6 6, 6 4, 4 4, 6 6)), POLYGON ((6 6, 6 8, 8 8, 6 6)), POLYGON ((8 8, 8 6, 6 6, 8 8)), POLYGON ((3 3, 3 4, 4 4, 3 3)), POLYGON ((4 4, 4 3, 3 3, 4 4)), POLYGON ((5 5, 5 6, 6 6, 5 5)), POLYGON ((6 6, 6 5, 5 5, 6 6)), POLYGON ((7 7, 7 8, 8 8, 7 7)), POLYGON ((8 8, 8 7, 7 7, 8 8)))";
    assertEquals(expected, actual);

    geom = Constructors.geomFromWKT("POINT(0 1)", 0);
    actual = Functions.asWKT(Functions.triangulatePolygon(geom));
    expected = "GEOMETRYCOLLECTION EMPTY";
    assertEquals(expected, actual);
  }

  @Test
  public void triangulatePolygonSkipsEmptyPolygons() throws ParseException {
    // JTS's triangulator fails on an empty polygon with a NegativeArraySizeException
    String[] onlyEmpty = {
      "POLYGON EMPTY",
      "MULTIPOLYGON (EMPTY, EMPTY)",
      "GEOMETRYCOLLECTION (POLYGON EMPTY, POINT (1 1))"
    };
    for (String wkt : onlyEmpty) {
      Geometry actual = Functions.triangulatePolygon(Constructors.geomFromWKT(wkt, 4326));
      assertEquals(wkt, "GEOMETRYCOLLECTION EMPTY", Functions.asWKT(actual));
      assertEquals(wkt, 4326, actual.getSRID());
    }

    // empty polygons and other types are left out, the rest gives the triangles it gives on its own
    Geometry square = Constructors.geomFromWKT("POLYGON ((0 0, 10 0, 10 10, 0 10, 0 0))", 4326);
    Geometry expected = Functions.triangulatePolygon(square);
    assertEquals(2, expected.getNumGeometries());
    String triangles = Functions.asWKT(expected);
    String[] withOtherMembers = {
      "MULTIPOLYGON (EMPTY, ((0 0, 10 0, 10 10, 0 10, 0 0)))",
      "GEOMETRYCOLLECTION (POLYGON EMPTY, POLYGON ((0 0, 10 0, 10 10, 0 10, 0 0)))",
      "GEOMETRYCOLLECTION (POINT (1 1), POLYGON ((0 0, 10 0, 10 10, 0 10, 0 0)), POINT (2 2))"
    };
    for (String wkt : withOtherMembers) {
      Geometry actual = Functions.triangulatePolygon(Constructors.geomFromWKT(wkt, 4326));
      assertEquals(wkt, triangles, Functions.asWKT(actual));
      assertEquals(wkt, 4326, actual.getSRID());
    }
  }

  @Test
  public void geometricMedianTolerance() throws Exception {
    MultiPoint multiPoint =
        GEOMETRY_FACTORY.createMultiPointFromCoords(coordArray(0, 0, 10, 1, 5, 1, 20, 20));
    Geometry actual = Functions.geometricMedian(multiPoint, 1e-15);
    Geometry expected = wktReader.read("POINT (5 1)");
    assertEquals(0, expected.compareTo(actual, COORDINATE_SEQUENCE_COMPARATOR));
  }

  @Test
  public void geometricMedianUnsupported() {
    LineString lineString = GEOMETRY_FACTORY.createLineString(coordArray(1480, 0, 620, 0));
    Exception e = assertThrows(Exception.class, () -> Functions.geometricMedian(lineString));
    assertEquals("Unsupported geometry type: LineString", e.getMessage());
  }

  @Test
  public void geometricMedianFailConverge() {
    MultiPoint multiPoint =
        GEOMETRY_FACTORY.createMultiPointFromCoords(
            coordArray(12, 5, 62, 7, 100, -1, 100, -5, 10, 20, 105, -5));
    Exception e =
        assertThrows(Exception.class, () -> Functions.geometricMedian(multiPoint, 1e-6, 5, true));
    assertEquals("Median failed to converge within 1.0E-06 after 5 iterations.", e.getMessage());
  }

  @Test
  public void longestLine() throws ParseException {
    Geometry geom1 = Constructors.geomFromWKT("POLYGON ((30 10, 40 40, 20 40, 10 20, 30 10))", 0);
    Geometry geom2 =
        Functions.buffer(Constructors.geomFromWKT("POINT (10.123456 -20.654321)", 0), 30);
    String actual = Functions.asWKT(Functions.longestLine(geom1, geom2));
    String expected = "LINESTRING (40 40, -1.3570469709526929 -48.37070697533861)";
    assertEquals(expected, actual);

    geom1 = Constructors.geomFromWKT("POLYGON ((190 150, 20 10, 160 70, 190 150))", 0);
    geom2 = Constructors.geomFromWKT("POINT(80 160)", 0);
    actual =
        Functions.asWKT(
            Functions.reducePrecision(
                Functions.longestLine(geom1, Functions.buffer(geom2, 30)), 8));
    expected = "LINESTRING (20 10, 91.48050297 187.71638598)";
    assertEquals(expected, actual);

    geom1 = Constructors.geomFromWKT("POINT (160 40)", 0);
    geom2 =
        Constructors.geomFromWKT("LINESTRING (10 30, 50 50, 30 110, 70 90, 180 140, 130 190)", 0);
    actual = Functions.asWKT(Functions.longestLine(geom1, geom2));
    expected = "LINESTRING (160 40, 130 190)";
    assertEquals(expected, actual);

    geom1 =
        Constructors.geomFromWKT(
            "POLYGON ((40 180, 110 160, 180 180, 180 120, 140 90, 160 40, 80 10, 70 40, 20 50, 40 180),(60 140, 99 77.5, 90 140, 60 140))",
            0);
    actual = Functions.asWKT(Functions.normalize(Functions.longestLine(geom1, geom1)));
    expected = "LINESTRING (20 50, 180 180)";
    assertEquals(expected, actual);

    geom1 = Constructors.geomFromWKT("POINT Z (10 20 5)", 0);
    geom2 = Constructors.geomFromWKT("POLYGON Z ((30 40 10, 40 50 15, 50 60 20, 30 40 10))", 0);
    actual = Functions.asWKT(Functions.longestLine(geom1, geom2));
    expected = "LINESTRING Z(10 20 5, 50 60 20)";
    assertEquals(expected, actual);

    geom1 = Constructors.geomFromWKT("POINT (0 0)", 0);
    actual = Functions.asWKT(Functions.longestLine(geom1, geom1));
    expected = "LINESTRING (0 0, 0 0)";
    assertEquals(expected, actual);
  }

  @Test
  public void longestLineAndMaxDistanceWithAnEmptyGeometryAreNull() throws ParseException {
    Geometry point = Constructors.geomFromWKT("POINT (0 0)", 0);
    Geometry empty = Constructors.geomFromWKT("POINT EMPTY", 0);
    assertNull(Functions.longestLine(empty, point));
    assertNull(Functions.longestLine(point, empty));
    assertNull(Functions.longestLine(empty, empty));
    assertNull(Functions.maxDistance(empty, point));
    assertNull(Functions.maxDistance(point, empty));
    assertNull(Functions.maxDistance(empty, empty));

    Geometry other = Constructors.geomFromWKT("POINT (3 4)", 0);
    assertEquals("LINESTRING (0 0, 3 4)", Functions.asWKT(Functions.longestLine(point, other)));
    assertEquals(5.0, Functions.maxDistance(point, other), 1e-12);
  }

  @Test
  public void makepolygonWithSRID() {
    Geometry lineString1 = GEOMETRY_FACTORY.createLineString(coordArray(0, 0, 1, 1, 1, 0, 0, 0));
    Geometry actual1 = Functions.makepolygonWithSRID(lineString1, 4326);
    Geometry expected1 = GEOMETRY_FACTORY.createPolygon(coordArray(0, 0, 1, 1, 1, 0, 0, 0));
    assertEquals(expected1.toText(), actual1.toText());
    assertEquals(4326, actual1.getSRID());

    Geometry lineString2 =
        GEOMETRY_FACTORY.createLineString(coordArray3d(75, 29, 1, 77, 29, 2, 77, 29, 3, 75, 29, 1));
    Geometry actual2 = Functions.makepolygonWithSRID(lineString2, 123);
    Geometry expected2 =
        GEOMETRY_FACTORY.createPolygon(coordArray3d(75, 29, 1, 77, 29, 2, 77, 29, 3, 75, 29, 1));
    assertEquals(expected2.toText(), actual2.toText());
    assertEquals(123, actual2.getSRID());
  }

  @Test
  public void makePolygonWithValidHoles() {
    Geometry shell =
        GEOMETRY_FACTORY.createLineString(coordArray(0, 0, 10, 0, 10, 10, 0, 10, 0, 0));
    Geometry hole1 = GEOMETRY_FACTORY.createLineString(coordArray(2, 2, 4, 2, 4, 4, 2, 4, 2, 2));
    Geometry hole2 = GEOMETRY_FACTORY.createLineString(coordArray(6, 6, 8, 6, 8, 8, 6, 8, 6, 6));
    Geometry result = Functions.makePolygon(shell, new Geometry[] {hole1, hole2});
    assertNotNull(result);
    assertEquals(
        "POLYGON ((0 0, 10 0, 10 10, 0 10, 0 0), (2 2, 4 2, 4 4, 2 4, 2 2), (6 6, 8 6, 8 8, 6 8, 6 6))",
        result.toText());
  }

  @Test
  public void makePolygonWithHolesOutsideShell() {
    Geometry shell =
        GEOMETRY_FACTORY.createLineString(coordArray(0, 0, 10, 0, 10, 10, 0, 10, 0, 0));
    Geometry hole =
        GEOMETRY_FACTORY.createLineString(coordArray(20, 20, 30, 20, 30, 30, 20, 30, 20, 20));
    Geometry result = Functions.makePolygon(shell, new Geometry[] {hole});
    // Matches PostGIS behavior: polygon is created but is invalid
    assertNotNull(result);
    assertFalse(result.isValid());
    assertEquals(
        "POLYGON ((0 0, 10 0, 10 10, 0 10, 0 0), (20 20, 30 20, 30 30, 20 30, 20 20))",
        result.toText());
  }

  @Test
  public void makePolygonWithHolesPartiallyOutsideShell() {
    Geometry shell =
        GEOMETRY_FACTORY.createLineString(coordArray(0, 0, 10, 0, 10, 10, 0, 10, 0, 0));
    Geometry hole =
        GEOMETRY_FACTORY.createLineString(coordArray(-1, -1, 5, -1, 5, 5, -1, 5, -1, -1));
    Geometry result = Functions.makePolygon(shell, new Geometry[] {hole});
    // Matches PostGIS behavior: polygon is created but is invalid
    assertNotNull(result);
    assertFalse(result.isValid());
  }

  @Test
  public void distance_empty_geometries() throws ParseException {
    Point point = GEOMETRY_FACTORY.createPoint(new Coordinate(90, 0));
    LineString lineString = GEOMETRY_FACTORY.createLineString(coordArray(0, 0, 0, 90));

    // Ensure operations involving empty geometries return null
    Geometry emptyGeom1 = GEOMETRY_FACTORY.createPoint();
    Geometry emptyGeom2 = GEOMETRY_FACTORY.createGeometryCollection();
    assertNull(Functions.distance(emptyGeom1, emptyGeom2));
    assertNull(Functions.distance(point, emptyGeom1));
    assertNull(Functions.distance(emptyGeom1, lineString));
  }

  @Test
  public void distance3d_empty_geometries() throws ParseException {
    // As ST_Distance, and ST_3DDistance in PostGIS: null when either geometry is empty, not 0.0
    Geometry point = Constructors.geomFromWKT("POINT Z (1 1 1)", 0);
    Geometry line = Constructors.geomFromWKT("LINESTRING Z (0 0 0, 1 1 1)", 0);
    Geometry emptyPoint = Constructors.geomFromWKT("POINT EMPTY", 0);
    Geometry emptyCollection = Constructors.geomFromWKT("GEOMETRYCOLLECTION EMPTY", 0);
    assertNull(Functions.distance3d(point, emptyPoint));
    assertNull(Functions.distance3d(emptyPoint, point));
    assertNull(Functions.distance3d(emptyPoint, emptyCollection));
    assertNull(Functions.distance3d(line, Constructors.geomFromWKT("POLYGON EMPTY", 0)));
    assertEquals(
        Math.sqrt(3),
        Functions.distance3d(Constructors.geomFromWKT("POINT Z (0 0 0)", 0), point),
        1e-12);
  }

  @Test
  public void haversineDistanceBetweenAntipodes() {
    Point a = GEOMETRY_FACTORY.createPoint(new Coordinate(-90, 8));
    Point b = GEOMETRY_FACTORY.createPoint(new Coordinate(90, -8));

    assertEquals(Math.PI * Haversine.AVG_EARTH_RADIUS, Haversine.distance(a, b), 0.5);
    assertEquals(Math.PI, Haversine.distance(a, b, 1.0), 1e-7);
  }

  @Test
  public void haversineDistance() {
    // Basic check
    Point p1 = GEOMETRY_FACTORY.createPoint(new Coordinate(90, 0));
    Point p2 = GEOMETRY_FACTORY.createPoint(new Coordinate(0, 0));
    assertEquals(0.0, Haversine.distance(p1, p1), 0.0);
    assertEquals(1.00075559643809E7, Haversine.distance(p1, p2), 0.1);

    p1 = GEOMETRY_FACTORY.createPoint(new Coordinate(-0.56, 51.3168));
    p2 = GEOMETRY_FACTORY.createPoint(new Coordinate(-3.1883, 55.9533));
    assertEquals(543796.9506134904, Haversine.distance(p1, p2), 0.1);

    p1 = GEOMETRY_FACTORY.createPoint(new Coordinate(11.786111, 48.353889));
    p2 = GEOMETRY_FACTORY.createPoint(new Coordinate(8.570556, 50.033333));
    assertEquals(299073.03416817175, Haversine.distance(p1, p2), 0.1);

    p1 = GEOMETRY_FACTORY.createPoint(new Coordinate(11.786111, 48.353889));
    p2 = GEOMETRY_FACTORY.createPoint(new Coordinate(13.287778, 52.559722));
    assertEquals(479569.4558072244, Haversine.distance(p1, p2), 0.1);

    LineString l1 = GEOMETRY_FACTORY.createLineString(coordArray(0, 0, 0, 90));
    LineString l2 = GEOMETRY_FACTORY.createLineString(coordArray(0, 1, 0, 0));
    assertEquals(4948180.449055, Haversine.distance(l1, l2), 0.1);

    l1 = GEOMETRY_FACTORY.createLineString(coordArray(0, 0, 90, 0));
    l2 = GEOMETRY_FACTORY.createLineString(coordArray(1, 0, 0, 0));
    assertEquals(4948180.449055, Haversine.distance(l1, l2), 0.1);

    // HK to Sydney
    p1 = GEOMETRY_FACTORY.createPoint(new Coordinate(113.914603, 22.308919));
    p2 = GEOMETRY_FACTORY.createPoint(new Coordinate(151.177222, -33.946111));
    assertEquals(7393893.072901942, Haversine.distance(p1, p2), 0.1);

    // HK to Toronto
    p1 = GEOMETRY_FACTORY.createPoint(new Coordinate(113.914603, 22.308919));
    p2 = GEOMETRY_FACTORY.createPoint(new Coordinate(-79.630556, 43.677223));
    assertEquals(1.2548548944238186E7, Haversine.distance(p1, p2), 0.1);

    // Crossing the anti-meridian
    p1 = GEOMETRY_FACTORY.createPoint(new Coordinate(179.999, 0));
    p2 = GEOMETRY_FACTORY.createPoint(new Coordinate(-179.999, 0));
    assertTrue(Haversine.distance(p1, p2) < 300);
    assertTrue(Haversine.distance(p2, p1) < 300);
    p1 = GEOMETRY_FACTORY.createPoint(new Coordinate(179.999, 60));
    p2 = GEOMETRY_FACTORY.createPoint(new Coordinate(-179.999, 60));
    assertTrue(Haversine.distance(p1, p2) < 300);
    assertTrue(Haversine.distance(p2, p1) < 300);
    p1 = GEOMETRY_FACTORY.createPoint(new Coordinate(179.999, -60));
    p2 = GEOMETRY_FACTORY.createPoint(new Coordinate(-179.999, -60));
    assertTrue(Haversine.distance(p1, p2) < 300);
    assertTrue(Haversine.distance(p2, p1) < 300);

    // Crossing the North Pole
    p1 = GEOMETRY_FACTORY.createPoint(new Coordinate(-60, 89.999));
    p2 = GEOMETRY_FACTORY.createPoint(new Coordinate(120, 89.999));
    assertTrue(Haversine.distance(p1, p2) < 300);
    assertTrue(Haversine.distance(p2, p1) < 300);

    // Crossing the South Pole
    p1 = GEOMETRY_FACTORY.createPoint(new Coordinate(-60, -89.999));
    p2 = GEOMETRY_FACTORY.createPoint(new Coordinate(120, -89.999));
    assertTrue(Haversine.distance(p1, p2) < 300);
    assertTrue(Haversine.distance(p2, p1) < 300);
  }

  @Test
  public void spheroidDistance() {
    // Basic check
    Point p1 = GEOMETRY_FACTORY.createPoint(new Coordinate(90, 0));
    Point p2 = GEOMETRY_FACTORY.createPoint(new Coordinate(0, 0));
    assertEquals(1.0018754171394622E7, Spheroid.distance(p1, p2), 0.1);

    p1 = GEOMETRY_FACTORY.createPoint(new Coordinate(-0.56, 51.3168));
    p2 = GEOMETRY_FACTORY.createPoint(new Coordinate(-3.1883, 55.9533));
    assertEquals(544430.9411996203, Spheroid.distance(p1, p2), 0.1);

    p1 = GEOMETRY_FACTORY.createPoint(new Coordinate(11.786111, 48.353889));
    p2 = GEOMETRY_FACTORY.createPoint(new Coordinate(8.570556, 50.033333));
    assertEquals(299648.07216251583, Spheroid.distance(p1, p2), 0.1);

    p1 = GEOMETRY_FACTORY.createPoint(new Coordinate(11.786111, 48.353889));
    p2 = GEOMETRY_FACTORY.createPoint(new Coordinate(13.287778, 52.559722));
    assertEquals(479817.9049528187, Spheroid.distance(p1, p2), 0.1);

    LineString l1 = GEOMETRY_FACTORY.createLineString(coordArray(0, 0, 90, 0));
    LineString l2 = GEOMETRY_FACTORY.createLineString(coordArray(1, 0, 0, 0));
    assertEquals(4953717.340300673, Spheroid.distance(l1, l2), 0.1);

    // HK to Sydney
    p1 = GEOMETRY_FACTORY.createPoint(new Coordinate(113.914603, 22.308919));
    p2 = GEOMETRY_FACTORY.createPoint(new Coordinate(151.177222, -33.946111));
    assertEquals(7371809.8295041, Spheroid.distance(p1, p2), 0.1);

    // HK to Toronto
    p1 = GEOMETRY_FACTORY.createPoint(new Coordinate(113.914603, 22.308919));
    p2 = GEOMETRY_FACTORY.createPoint(new Coordinate(-79.630556, 43.677223));
    assertEquals(1.2568775317073349E7, Spheroid.distance(p1, p2), 0.1);

    // Crossing the anti-meridian
    p1 = GEOMETRY_FACTORY.createPoint(new Coordinate(179.999, 0));
    p2 = GEOMETRY_FACTORY.createPoint(new Coordinate(-179.999, 0));
    assertTrue(Spheroid.distance(p1, p2) < 300);
    assertTrue(Spheroid.distance(p2, p1) < 300);
    p1 = GEOMETRY_FACTORY.createPoint(new Coordinate(179.999, 60));
    p2 = GEOMETRY_FACTORY.createPoint(new Coordinate(-179.999, 60));
    assertTrue(Spheroid.distance(p1, p2) < 300);
    assertTrue(Spheroid.distance(p2, p1) < 300);
    p1 = GEOMETRY_FACTORY.createPoint(new Coordinate(179.999, -60));
    p2 = GEOMETRY_FACTORY.createPoint(new Coordinate(-179.999, -60));
    assertTrue(Spheroid.distance(p1, p2) < 300);
    assertTrue(Spheroid.distance(p2, p1) < 300);

    // Crossing the North Pole
    p1 = GEOMETRY_FACTORY.createPoint(new Coordinate(-60, 89.999));
    p2 = GEOMETRY_FACTORY.createPoint(new Coordinate(120, 89.999));
    assertTrue(Spheroid.distance(p1, p2) < 300);
    assertTrue(Spheroid.distance(p2, p1) < 300);

    // Crossing the South Pole
    p1 = GEOMETRY_FACTORY.createPoint(new Coordinate(-60, -89.999));
    p2 = GEOMETRY_FACTORY.createPoint(new Coordinate(120, -89.999));
    assertTrue(Spheroid.distance(p1, p2) < 300);
    assertTrue(Spheroid.distance(p2, p1) < 300);
  }

  @Test
  public void sphereAndSpheroidDistanceEmptyGeometries() throws ParseException {
    Geometry point = GEOMETRY_FACTORY.createPoint(new Coordinate(0, 0));
    Geometry[] empties = {
      wktReader.read("POINT EMPTY"),
      wktReader.read("LINESTRING EMPTY"),
      wktReader.read("POLYGON EMPTY"),
      wktReader.read("MULTIPOLYGON EMPTY"),
      wktReader.read("GEOMETRYCOLLECTION EMPTY"),
      wktReader.read("GEOMETRYCOLLECTION (POINT EMPTY)")
    };

    // Like the planar Functions.distance, return null if either geometry is empty
    for (Geometry empty : empties) {
      assertNull(Haversine.distance(point, empty));
      assertNull(Haversine.distance(empty, point));
      assertNull(Haversine.distance(point, empty, 6378137.0));
      assertNull(Spheroid.distance(point, empty));
      assertNull(Spheroid.distance(empty, point));
      assertNull(Haversine.distance(empty, empty));
      assertNull(Spheroid.distance(empty, empty));
    }

    // A geometry with an empty component is not empty, so it is still measured
    Geometry partiallyEmpty = wktReader.read("GEOMETRYCOLLECTION (POLYGON EMPTY, POINT (1 0))");
    assertEquals(111319.49079327357, Spheroid.distance(point, partiallyEmpty), 0.1);
    assertEquals(111195.06627089888, Haversine.distance(point, partiallyEmpty), 0.1);
  }

  @Test
  public void spheroidArea() {
    Point point = GEOMETRY_FACTORY.createPoint(new Coordinate(90, 0));
    assertEquals(0, Spheroid.area(point), 0.1);

    LineString line = GEOMETRY_FACTORY.createLineString(coordArray(0, 0, 0, 90));
    assertEquals(0, Spheroid.area(line), 0.1);
    line = GEOMETRY_FACTORY.createLineString(coordArray(0, 0, 90, 0));
    assertEquals(0, Spheroid.area(line), 0.1);

    Polygon polygon1 = GEOMETRY_FACTORY.createPolygon(coordArray(0, 0, 0, 90, 0, 0));
    assertEquals(0, Spheroid.area(polygon1), 0.1);
    polygon1 = GEOMETRY_FACTORY.createPolygon(coordArray(0, 0, 90, 0, 0, 0));
    assertEquals(0, Spheroid.area(polygon1), 0.1);

    Polygon polygon2 = GEOMETRY_FACTORY.createPolygon(coordArray(34, 35, 28, 30, 25, 34, 34, 35));
    assertEquals(2.0182485081176245E11, Spheroid.area(polygon2), 0.1);

    Polygon polygon3 = GEOMETRY_FACTORY.createPolygon(coordArray(34, 35, 25, 34, 28, 30, 34, 35));
    assertEquals(2.0182485081176245E11, Spheroid.area(polygon3), 0.1);

    MultiPoint multiPoint = GEOMETRY_FACTORY.createMultiPoint(new Point[] {point, point});
    assertEquals(0, Spheroid.area(multiPoint), 0.1);

    MultiLineString multiLineString =
        GEOMETRY_FACTORY.createMultiLineString(new LineString[] {line, line});
    assertEquals(0, Spheroid.area(multiLineString), 0.1);

    MultiPolygon multiPolygon =
        GEOMETRY_FACTORY.createMultiPolygon(new Polygon[] {polygon2, polygon3});
    assertEquals(4.036497016235249E11, Spheroid.area(multiPolygon), 0.1);

    GeometryCollection geometryCollection =
        GEOMETRY_FACTORY.createGeometryCollection(new Geometry[] {point, polygon2, polygon3});
    assertEquals(4.036497016235249E11, Spheroid.area(geometryCollection), 0.1);

    // Polygon with hole: ensure interior rings subtract from total area
    Polygon shell = GEOMETRY_FACTORY.createPolygon(coordArray(0, 0, 0, 10, 10, 10, 10, 0, 0, 0));
    Polygon hole = GEOMETRY_FACTORY.createPolygon(coordArray(2, 2, 2, 8, 8, 8, 8, 2, 2, 2));
    Polygon polygonWithHole =
        GEOMETRY_FACTORY.createPolygon(
            (LinearRing) shell.getExteriorRing(),
            new LinearRing[] {(LinearRing) hole.getExteriorRing()});
    assertTrue(Spheroid.area(polygonWithHole) > 0);
    assertTrue(Spheroid.area(polygonWithHole) < Spheroid.area(shell));
  }

  // Temporary regression test for https://github.com/apache/sedona/issues/2603
  @Test
  public void spheroidAreaRegressionGH2603() throws ParseException {
    String wkt =
        "POLYGON((6.8782696039776 49.2766437532092,6.87823957674903 49.2766222406843,6.87815807078698 49.2765638879958,6.87804125519739 49.2764802462174,6.87799662173375 49.2764482636995,6.87797514117841 49.2764339340827,6.87813462196488 49.2763400751467,6.87818408824614 49.2763110269219,6.87825299096468 49.2762705688469,6.87853657017451 49.2761040516002,6.8786024223574 49.2761481365701,6.87859913601082 49.2761500643444,6.87873887570276 49.2762627881616,6.87878141030736 49.2763020366733,6.8788169319621 49.2763457893589,6.87875164140889 49.2763674403031,6.87876841511752 49.2763927755128,6.87870854199672 49.276408012758,6.87863940411241 49.2764337671641,6.87857096366803 49.2764656966649,6.87848222914642 49.2765181242911,6.8782696039776 49.2766437532092),(6.87850040159497 49.2764227396398,6.87859708638203 49.2763756847604,6.87871844977398 49.2763302705537,6.87867981298025 49.276294071318,6.87863493352534 49.2762569207702,6.87858951083054 49.2762253827861,6.87855281366443 49.276201022011,6.87833112115166 49.2763319631125,6.87842939578059 49.2764016619201,6.87845249629829 49.2763878544337,6.87850040159497 49.2764227396398),(6.87812388117695 49.2764487395748,6.87822630044844 49.276523102708,6.87836942156031 49.2764375161839,6.87826604803956 49.2763642421665,6.87812388117695 49.2764487395748))";
    double expectedPostgisArea = 1232.39;

    Geometry geom = wktReader.read(wkt);
    geom.setSRID(4326);

    double actual = Spheroid.area(geom);
    double delta = Math.max(1e-6, expectedPostgisArea * 1e-3);
    assertEquals(expectedPostgisArea, actual, delta);
  }

  @Test
  public void polygonize() throws ParseException {
    LineString line1 = GEOMETRY_FACTORY.createLineString(coordArray(180, 40, 30, 20, 20, 90));
    LineString line2 = GEOMETRY_FACTORY.createLineString(coordArray(180, 40, 160, 160));
    LineString line3 = GEOMETRY_FACTORY.createLineString(coordArray(80, 60, 120, 130, 150, 80));
    LineString line4 = GEOMETRY_FACTORY.createLineString(coordArray(80, 60, 150, 80));
    LineString line5 = GEOMETRY_FACTORY.createLineString(coordArray(20, 90, 70, 70, 80, 130));
    LineString line6 = GEOMETRY_FACTORY.createLineString(coordArray(80, 130, 160, 160));
    LineString line7 = GEOMETRY_FACTORY.createLineString(coordArray(20, 90, 20, 160, 70, 190));
    LineString line8 = GEOMETRY_FACTORY.createLineString(coordArray(70, 190, 80, 130));
    LineString line9 = GEOMETRY_FACTORY.createLineString(coordArray(70, 190, 160, 160));

    LineString line10 = GEOMETRY_FACTORY.createLineString(coordArray(0, 0, 0, 1, 0, 2));
    LineString line11 = GEOMETRY_FACTORY.createLineString(coordArray(4, 2, 4, 1, 4, 0));
    LineString line12 = GEOMETRY_FACTORY.createLineString(coordArray(4, 0, 3, 0, 2, 0, 1, 0, 0, 0));
    LineString line13 = GEOMETRY_FACTORY.createLineString(coordArray(2, 0, 2, 1, 2, 2));
    LineString line14 = GEOMETRY_FACTORY.createLineString(coordArray(2, 2, 2, 3, 2, 4));
    LineString line15 = GEOMETRY_FACTORY.createLineString(coordArray(0, 2, 1, 2, 2, 2));
    LineString line16 = GEOMETRY_FACTORY.createLineString(coordArray(2, 2, 3, 2, 4, 2));
    LineString line17 = GEOMETRY_FACTORY.createLineString(coordArray(0, 2, 1, 3, 2, 4));
    LineString line18 = GEOMETRY_FACTORY.createLineString(coordArray(2, 4, 3, 3, 4, 2));

    GeometryCollection geometryCollection1 =
        GEOMETRY_FACTORY.createGeometryCollection(
            new Geometry[] {line1, line2, line3, line4, line5, line6, line7, line8, line9});
    GeometryCollection geometryCollection2 =
        GEOMETRY_FACTORY.createGeometryCollection(
            new Geometry[] {
              line10, line11, line12, line13, line14, line15, line16, line17, line18
            });
    GeometryCollection geometryCollection3 =
        GEOMETRY_FACTORY.createGeometryCollection(
            new Geometry[] {line10, line11, line12, line13, line15, line16});
    GeometryCollection geometryCollection4 =
        GEOMETRY_FACTORY.createGeometryCollection(
            new Geometry[] {line13, line14, line15, line16, line17, line18});

    Geometry expected1 =
        geomFromEWKT(
            "GEOMETRYCOLLECTION (POLYGON ((20 90, 20 160, 70 190, 80 130, 70 70, 20 90)), POLYGON ((20 90, 70 70, 80 130, 160 160, 180 40, 30 20, 20 90), (80 60, 150 80, 120 130, 80 60)), POLYGON ((70 190, 160 160, 80 130, 70 190)), POLYGON ((80 60, 120 130, 150 80, 80 60)))");
    Geometry result1 = Functions.polygonize(geometryCollection1);
    result1.normalize();
    assertEquals(expected1, result1);

    Geometry expected2 =
        geomFromEWKT(
            "GEOMETRYCOLLECTION (POLYGON ((0 0, 0 1, 0 2, 1 2, 2 2, 3 2, 4 2, 4 1, 4 0, 3 0, 2 0, 1 0, 0 0)), POLYGON ((0 2, 1 3, 2 4, 2 3, 2 2, 1 2, 0 2)), POLYGON ((2 2, 2 3, 2 4, 3 3, 4 2, 3 2, 2 2)))");
    Geometry result2 = Functions.polygonize(geometryCollection2);
    result2.normalize();
    assertEquals(expected2, result2);

    Geometry expected3 =
        geomFromEWKT(
            "GEOMETRYCOLLECTION (POLYGON ((0 0, 0 1, 0 2, 1 2, 2 2, 3 2, 4 2, 4 1, 4 0, 3 0, 2 0, 1 0, 0 0)))");
    Geometry result3 = Functions.polygonize(geometryCollection3);
    result3.normalize();
    assertEquals(expected3, result3);

    Geometry expected4 =
        geomFromEWKT(
            "GEOMETRYCOLLECTION (POLYGON ((0 2, 1 3, 2 4, 2 3, 2 2, 1 2, 0 2)), POLYGON ((2 2, 2 3, 2 4, 3 3, 4 2, 3 2, 2 2)))");
    Geometry result4 = Functions.polygonize(geometryCollection4);
    result4.normalize();
    assertEquals(expected4, result4);
  }

  @Test
  public void delaunayTriangles() throws ParseException {
    Geometry poly = Constructors.geomFromEWKT("POLYGON((175 150, 20 40, 50 60, 125 100, 175 150))");
    Geometry point = Constructors.geomFromEWKT("POINT (110 170)");
    Geometry combined = Functions.union(poly, point);
    String actual = Functions.delaunayTriangle(combined).toText();
    String expected =
        "GEOMETRYCOLLECTION (POLYGON ((20 40, 125 100, 50 60, 20 40)), POLYGON ((20 40, 50 60, 110 170, 20 40)), POLYGON ((110 170, 50 60, 125 100, 110 170)), POLYGON ((110 170, 125 100, 175 150, 110 170)))";
    assertGeometryEquals(expected, actual);

    poly =
        Constructors.geomFromEWKT(
            "MULTIPOLYGON (((10 10, 10 20, 20 20, 20 10, 10 10)),((25 10, 25 20, 35 20, 35 10, 25 10)))");
    actual = Functions.delaunayTriangle(poly, 20).toText();
    expected = "GEOMETRYCOLLECTION (POLYGON ((10 20, 10 10, 35 10, 10 20)))";
    assertEquals(expected, actual);

    actual = Functions.delaunayTriangle(poly, 0, 1).toText();
    expected =
        "MULTILINESTRING ((25 20, 35 20), (20 20, 25 20), (10 20, 20 20), (10 10, 10 20), (10 10, 20 10), (20 10, 25 10), (25 10, 35 10), (35 10, 35 20), (25 20, 35 10), (25 10, 25 20), (20 20, 25 10), (20 10, 20 20), (10 20, 20 10))";
    assertGeometryEquals(expected, actual);
  }

  @Test
  public void length() {
    Point point = GEOMETRY_FACTORY.createPoint(new Coordinate(90, 0));
    assertEquals(0, Functions.length(point), FP_TOLERANCE2);

    LineString line = GEOMETRY_FACTORY.createLineString(coordArray(0, 0, 90, 0));
    assertEquals(90.0, Functions.length(line), FP_TOLERANCE2);

    Polygon polygon = GEOMETRY_FACTORY.createPolygon(coordArray(0, 0, 90, 0, 0, 0));
    assertEquals(0.0, Functions.length(polygon), FP_TOLERANCE2);

    MultiPoint multiPoint = GEOMETRY_FACTORY.createMultiPoint(new Point[] {point, point});
    assertEquals(0, Functions.length(multiPoint), FP_TOLERANCE2);

    MultiLineString multiLineString =
        GEOMETRY_FACTORY.createMultiLineString(new LineString[] {line, line});
    assertEquals(180.0, Functions.length(multiLineString), FP_TOLERANCE2);

    GeometryCollection geometryCollection =
        GEOMETRY_FACTORY.createGeometryCollection(
            new Geometry[] {point, line, multiLineString, polygon});
    assertEquals(270.0, Functions.length(geometryCollection), FP_TOLERANCE2);
  }

  @Test
  public void spheroidLength() throws ParseException {
    Point point = GEOMETRY_FACTORY.createPoint(new Coordinate(90, 0));
    assertEquals(0, Spheroid.length(point), FP_TOLERANCE2);

    LineString line = GEOMETRY_FACTORY.createLineString(coordArray(0, 0, 90, 0));
    assertEquals(1.0018754171394622E7, Spheroid.length(line), FP_TOLERANCE2);

    Polygon polygon = GEOMETRY_FACTORY.createPolygon(coordArray(0, 0, 90, 0, 0, 0));
    assertEquals(0.0, Spheroid.length(polygon), FP_TOLERANCE2);

    MultiPoint multiPoint = GEOMETRY_FACTORY.createMultiPoint(new Point[] {point, point});
    assertEquals(0, Spheroid.length(multiPoint), FP_TOLERANCE2);

    MultiLineString multiLineString =
        GEOMETRY_FACTORY.createMultiLineString(new LineString[] {line, line});
    assertEquals(2.0037508342789244E7, Spheroid.length(multiLineString), FP_TOLERANCE2);

    MultiPolygon multiPolygon =
        GEOMETRY_FACTORY.createMultiPolygon(new Polygon[] {polygon, polygon});
    assertEquals(0.0, Spheroid.length(multiPolygon), FP_TOLERANCE2);

    GeometryCollection geometryCollection =
        GEOMETRY_FACTORY.createGeometryCollection(new Geometry[] {point, line, multiLineString});
    assertEquals(3.0056262514183864E7, Spheroid.length(geometryCollection), FP_TOLERANCE2);
  }

  @Test
  public void spheroidBaseLength() throws ParseException {
    Point point = GEOMETRY_FACTORY.createPoint(new Coordinate(90, 0));
    assertEquals(0, Spheroid.baseLength(point), FP_TOLERANCE2);

    LineString line = GEOMETRY_FACTORY.createLineString(coordArray(0, 0, 90, 0));
    assertEquals(1.0018754171394622E7, Spheroid.baseLength(line), FP_TOLERANCE2);

    Polygon polygon = GEOMETRY_FACTORY.createPolygon(coordArray(0, 0, 90, 0, 0, 0));
    assertEquals(2.0037508342789244E7, Spheroid.baseLength(polygon), FP_TOLERANCE2);

    MultiPoint multiPoint = GEOMETRY_FACTORY.createMultiPoint(new Point[] {point, point});
    assertEquals(0, Spheroid.baseLength(multiPoint), FP_TOLERANCE2);

    MultiLineString multiLineString =
        GEOMETRY_FACTORY.createMultiLineString(new LineString[] {line, line});
    assertEquals(2.0037508342789244E7, Spheroid.baseLength(multiLineString), FP_TOLERANCE2);

    MultiPolygon multiPolygon =
        GEOMETRY_FACTORY.createMultiPolygon(new Polygon[] {polygon, polygon});
    assertEquals(4.007501668557849E7, Spheroid.baseLength(multiPolygon), FP_TOLERANCE2);

    GeometryCollection geometryCollection =
        GEOMETRY_FACTORY.createGeometryCollection(new Geometry[] {point, line, multiLineString});
    assertEquals(3.0056262514183864E7, Spheroid.baseLength(geometryCollection), FP_TOLERANCE2);

    Geometry polygonWithHole =
        Constructors.geomFromWKT(
            "POLYGON((-122.33 47.61, -122.32 47.62, -122.31 47.61, -122.30 47.62, -122.29 47.61, -122.30 47.60, -122.31 47.59, -122.32 47.60, -122.33 47.61), (-122.315 47.605, -122.305 47.615, -122.295 47.605, -122.305 47.595, -122.315 47.605))",
            4326);
    assertEquals(16106.506409488933, Spheroid.baseLength(polygonWithHole), FP_TOLERANCE2);
  }

  @Test
  public void numPoints() throws Exception {
    LineString line = GEOMETRY_FACTORY.createLineString(coordArray(0, 1, 1, 0, 2, 0));
    int expected = 3;
    int actual = Functions.numPoints(line);
    assertEquals(expected, actual);
  }

  @Test
  public void numPointsUnsupported() throws Exception {
    Polygon polygon = GEOMETRY_FACTORY.createPolygon(coordArray(0, 0, 0, 90, 0, 0));
    String expected =
        "Unsupported geometry type: " + "Polygon" + ", only LineString geometry is supported.";
    Exception e = assertThrows(IllegalArgumentException.class, () -> Functions.numPoints(polygon));
    assertEquals(expected, e.getMessage());
  }

  @Test
  public void removeRepeatedPointsMultiPoint() throws ParseException {
    Geometry geom = Constructors.geomFromWKT("POINT (10 23)", 4321);
    Geometry actualGeom = Functions.removeRepeatedPoints(geom);
    String actual = Functions.asWKT(actualGeom);
    String expected = "POINT (10 23)";
    assertEquals(expected, actual);
    int actualSRID = Functions.getSRID(actualGeom);
    assertEquals(4321, actualSRID);

    geom = Constructors.geomFromWKT("MULTIPOINT ((1 1), (4 4), (2 2), (3 3))", 1000);
    actualGeom = Functions.removeRepeatedPoints(geom);
    actual = Functions.asWKT(actualGeom);
    expected = "MULTIPOINT ((1 1), (4 4), (2 2), (3 3))";
    assertEquals(expected, actual);
    actualSRID = Functions.getSRID(actualGeom);
    assertEquals(1000, actualSRID);

    geom =
        Constructors.geomFromWKT("MULTIPOINT (20 20, 10 10, 30 30, 40 40, 20 20, 30 30, 40 40)", 0);
    actual = Functions.asWKT(Functions.removeRepeatedPoints(geom, 20));
    expected = "MULTIPOINT ((10 10), (30 30))";
    assertEquals(expected, actual);

    actual = Functions.asWKT(Functions.removeRepeatedPoints(geom));
    expected = "MULTIPOINT ((20 20), (10 10), (30 30), (40 40))";
    assertEquals(expected, actual);

    geom = Constructors.geomFromWKT("MULTIPOINT ((1 1), (4 4), (2 2), (3 3), (3 3))", 0);
    actual = Functions.asWKT(Functions.removeRepeatedPoints(geom, 2000));
    expected = "MULTIPOINT ((1 1))";
    assertEquals(expected, actual);

    // The minimum number of coordinates in valid geometry shouldn't result in an empty geometry
    geom = Constructors.geomFromWKT("POLYGON ((40 40, 70 70, 70 70, 40 40))", 0);
    actual = Functions.asWKT(Functions.removeRepeatedPoints(geom));
    expected = "POLYGON ((40 40, 70 70, 70 70, 40 40))";
    assertEquals(expected, actual);

    geom =
        Constructors.geomFromWKT(
            "POLYGON ((40 40, 70 70, 70 70, 40 40), (40 40, 70 70, 50 50, 70 70, 40 40))", 0);
    actual = Functions.asWKT(Functions.removeRepeatedPoints(geom));
    expected = "POLYGON ((40 40, 70 70, 70 70, 40 40), (40 40, 70 70, 50 50, 70 70, 40 40))";
    assertEquals(expected, actual);

    geom = Constructors.geomFromWKT("LINESTRING(0 0, 1 1)", 0);
    actual = Functions.asWKT(Functions.removeRepeatedPoints(geom));
    expected = "LINESTRING (0 0, 1 1)";
    assertEquals(expected, actual);
  }

  @Test
  public void removeRepeatedPointsMultiPointWithInterveningPoints() throws ParseException {
    for (String wkt :
        new String[] {
          "MULTIPOINT ((0 0), (0.125 0), (0 10))",
          "MULTIPOINT ((0 10), (0.125 0), (0 0))",
          "MULTIPOINT ((0 0), (0 10), (0.125 0), (0.25 10))"
        }) {
      Geometry geom = Constructors.geomFromWKT(wkt, 0);
      assertEquals(
          "MULTIPOINT ((0 0), (0 10))", Functions.asWKT(Functions.removeRepeatedPoints(geom, 1)));
    }
  }

  @Test
  public void removeRepeatedPointsLineString() throws ParseException {
    Geometry geom = Constructors.geomFromWKT("LINESTRING (0 0, 0 0, 1 1, 0 0, 1 1, 2 2)", 2000);
    Geometry actualGeom = Functions.removeRepeatedPoints(geom);
    String actual = Functions.asWKT(actualGeom);
    String expected = "LINESTRING (0 0, 1 1, 0 0, 1 1, 2 2)";
    assertEquals(expected, actual);
    int actualSRID = Functions.getSRID(actualGeom);
    assertEquals(2000, actualSRID);

    geom = Constructors.geomFromWKT("LINESTRING (0 0, 0 0, 1 1, 5 5, 1 1, 2 2)", 0);
    actual = Functions.asWKT(Functions.removeRepeatedPoints(geom, 2));
    expected = "LINESTRING (0 0, 5 5, 2 2)";
    assertEquals(expected, actual);

    actual = Functions.asWKT(Functions.removeRepeatedPoints(geom, 6));
    expected = "LINESTRING (0 0, 2 2)";
    assertEquals(expected, actual);

    geom =
        Constructors.geomFromWKT("LINESTRING (20 20, 10 10, 30 30, 40 40, 20 20, 30 30, 40 40)", 0);
    actual = Functions.asWKT(Functions.removeRepeatedPoints(geom, 20));
    expected = "LINESTRING (20 20, 40 40, 20 20, 40 40)";
    assertEquals(expected, actual);

    geom =
        Constructors.geomFromWKT("LINESTRING (10 10, 20 20, 20 20, 30 30, 30 30, 40 40, 40 40)", 0);
    actual = Functions.asWKT(Functions.removeRepeatedPoints(geom, 10000));
    expected = "LINESTRING (10 10, 40 40)";
    assertEquals(expected, actual);

    geom =
        Constructors.geomFromWKT(
            "MULTILINESTRING ((10 10, 20 20, 20 20, 30 30), (40 40, 50 50, 50 50, 60 60))", 3000);
    actualGeom = Functions.removeRepeatedPoints(geom);
    actual = Functions.asWKT(actualGeom);
    expected = "MULTILINESTRING ((10 10, 20 20, 30 30), (40 40, 50 50, 60 60))";
    assertEquals(expected, actual);
    actualSRID = Functions.getSRID(actualGeom);
    assertEquals(3000, actualSRID);
  }

  @Test
  public void removeRepeatedPointsPolygon() throws ParseException {
    Geometry geom =
        Constructors.geomFromWKT(
            "POLYGON ((10 10, 20 20, 20 20, 30 30, 30 30, 40 40, 40 40, 10 10))", 4000);
    Geometry actualGeom = Functions.removeRepeatedPoints(geom);
    String actual = Functions.asWKT(actualGeom);
    String expected = "POLYGON ((10 10, 20 20, 30 30, 40 40, 10 10))";
    assertEquals(expected, actual);
    int actualSRID = Functions.getSRID(actualGeom);
    assertEquals(4000, actualSRID);

    geom =
        Constructors.geomFromWKT(
            "POLYGON ((10 10, 20 20, 20 20, 30 30, 30 30, 40 40, 40 40, 10 10),(15 15, 25 25, 25 25, 35 35, 35 35, 15 15),(25 25, 35 35, 35 35, 45 45, 45 45, 25 25))",
            0);
    actual = Functions.asWKT(Functions.removeRepeatedPoints(geom, 1000));
    expected =
        "POLYGON ((10 10, 40 40, 40 40, 10 10), (15 15, 35 35, 35 35, 15 15), (25 25, 45 45, 45 45, 25 25))";
    assertEquals(expected, actual);

    geom =
        Constructors.geomFromWKT(
            "MULTIPOLYGON (((10 10, 20 20, 20 20, 30 30, 30 30, 40 40, 40 40, 10 10)),((50 50, 60 60, 60 60, 70 70, 70 70, 80 80, 80 80, 50 50)))",
            5000);
    actualGeom = Functions.removeRepeatedPoints(geom, 1000);
    actual = Functions.asWKT(actualGeom);
    expected = "MULTIPOLYGON (((10 10, 40 40, 40 40, 10 10)), ((50 50, 80 80, 80 80, 50 50)))";
    assertEquals(expected, actual);
    actualSRID = Functions.getSRID(actualGeom);
    assertEquals(5000, actualSRID);

    geom =
        Constructors.geomFromWKT(
            "MULTIPOLYGON (((10 10, 20 20, 20 20, 30 30, 30 30, 40 40, 40 40, 10 10),(15 15, 25 25, 25 25, 35 35, 35 35, 15 15),(25 25, 35 35, 35 35, 45 45, 45 45, 25 25)),((50 50, 60 60, 60 60, 70 70, 70 70, 80 80, 80 80, 50 50),(55 55, 65 65, 65 65, 75 75, 75 75, 55 55),(65 65, 75 75, 75 75, 85 85, 85 85, 65 65)))",
            0);
    actual = Functions.asWKT(Functions.removeRepeatedPoints(geom, 1000));
    expected =
        "MULTIPOLYGON (((10 10, 40 40, 40 40, 10 10), (15 15, 35 35, 35 35, 15 15), (25 25, 45 45, 45 45, 25 25)), ((50 50, 80 80, 80 80, 50 50), (55 55, 75 75, 75 75, 55 55), (65 65, 85 85, 85 85, 65 65)))";
    assertEquals(expected, actual);
  }

  @Test
  public void removeRepeatedPointsGeometryCollection() throws ParseException {
    Geometry geom =
        Constructors.geomFromWKT(
            "GEOMETRYCOLLECTION (POINT (10 10),LINESTRING (20 20, 20 20, 30 30, 30 30),POLYGON ((40 40, 50 50, 50 50, 60 60, 60 60, 70 70, 70 70, 40 40)), MULTIPOINT ((80 80), (90 90), (90 90), (100 100)))",
            6000);
    Geometry actualGeom = Functions.removeRepeatedPoints(geom);
    String actual = Functions.asWKT(actualGeom);
    String expected =
        "GEOMETRYCOLLECTION (POINT (10 10), LINESTRING (20 20, 30 30), POLYGON ((40 40, 50 50, 60 60, 70 70, 40 40)), MULTIPOINT ((80 80), (90 90), (100 100)))";
    assertEquals(expected, actual);
    int actualSRID = Functions.getSRID(actualGeom);
    assertEquals(6000, actualSRID);
  }

  @Test
  public void removeRepeatedPointsIsThreadSafe() throws Exception {
    // Concurrent calls with different tolerances and SRIDs must not affect each other.
    String wkt = "LINESTRING (0 0, 0 0, 1 1, 1 1, 2 0, 2 0, 3 1, 3 1, 4 0, 4 0, 5 1, 5 1)";
    Geometry line4326 = Constructors.geomFromWKT(wkt, 4326);
    Geometry line3857 = Constructors.geomFromWKT(wkt, 3857);
    // removeRepeatedPoints edits the coordinates of a line in place, so every call gets a copy.
    Geometry expected4326 = Functions.removeRepeatedPoints(line4326.copy(), 0);
    Geometry expected3857 = Functions.removeRepeatedPoints(line3857.copy(), 5);
    int threads = 8;
    int iterations = 5000;
    java.util.concurrent.ExecutorService pool =
        java.util.concurrent.Executors.newFixedThreadPool(threads);
    try {
      List<java.util.concurrent.Future<Integer>> futures = new ArrayList<>();
      for (int t = 0; t < threads; t++) {
        boolean noTolerance = t % 2 == 0;
        Geometry input = noTolerance ? line4326 : line3857;
        Geometry expected = noTolerance ? expected4326 : expected3857;
        String expectedWkt = Functions.asWKT(expected);
        int expectedSrid = expected.getSRID();
        double tolerance = noTolerance ? 0 : 5;
        futures.add(
            pool.submit(
                () -> {
                  int mismatches = 0;
                  for (int i = 0; i < iterations; i++) {
                    Geometry actual = Functions.removeRepeatedPoints(input.copy(), tolerance);
                    if (!Functions.asWKT(actual).equals(expectedWkt)
                        || actual.getSRID() != expectedSrid) {
                      mismatches++;
                    }
                  }
                  return mismatches;
                }));
      }
      int mismatches = 0;
      for (java.util.concurrent.Future<Integer> future : futures) {
        mismatches += future.get();
      }
      assertEquals(0, mismatches);
    } finally {
      pool.shutdownNow();
    }
  }

  @Test
  public void simplify() throws ParseException {
    Geometry geom = Constructors.geomFromWKT("POINT (1 2)", 1111);
    geom = Functions.buffer(geom, 10, false, "quad_segs=12");
    int actualPoints = Functions.nPoints(Functions.simplify(geom, 0.1));
    int expectedPoints = 33;
    assertEquals(expectedPoints, actualPoints);

    actualPoints = Functions.nPoints(Functions.simplify(geom, 0.5));
    expectedPoints = 17;
    assertEquals(expectedPoints, actualPoints);

    Geometry actual = Functions.simplify(geom, 1);
    actualPoints = Functions.nPoints(actual);
    expectedPoints = 9;
    assertEquals(expectedPoints, actualPoints);

    assertEquals(1111, actual.getSRID());
  }

  @Test
  public void simplifyVW() throws ParseException {
    Geometry geom = Constructors.geomFromEWKT("LINESTRING(5 2, 3 8, 6 20, 7 25, 10 10)");
    String actual = Functions.simplifyVW(geom, 30).toString();
    String expected = "LINESTRING (5 2, 7 25, 10 10)";
    assertEquals(expected, actual);

    actual = Functions.simplifyVW(geom, 10).toString();
    expected = "LINESTRING (5 2, 3 8, 7 25, 10 10)";
    assertEquals(expected, actual);

    geom =
        Constructors.geomFromEWKT(
            "POLYGON((8 25, 28 22, 28 20, 15 11, 33 3, 56 30, 46 33,46 34, 47 44, 35 36, 45 33, 43 19, 29 21, 29 22,35 26, 24 39, 8 25))");
    actual = Functions.simplifyVW(geom, 10).toString();
    expected =
        "POLYGON ((8 25, 28 22, 28 20, 15 11, 33 3, 56 30, 46 33, 47 44, 35 36, 45 33, 43 19, 29 21, 35 26, 24 39, 8 25))";
    assertEquals(expected, actual);

    actual = Functions.simplifyVW(geom, 80).toString();
    expected = "POLYGON ((8 25, 28 22, 15 11, 33 3, 56 30, 47 44, 43 19, 24 39, 8 25))";
    assertEquals(expected, actual);
  }

  @Test
  public void simplifyPolygonHull() throws ParseException {
    Geometry geom =
        Constructors.geomFromEWKT(
            "POLYGON ((131 158, 136 163, 161 165, 173 156, 179 148, 169 140, 186 144, 190 137, 185 131, 174 128, 174 124, 166 119, 158 121, 158 115, 165 107, 161 97, 166 88, 166 79, 158 57, 145 57, 112 53, 111 47, 93 43, 90 48, 88 40, 80 39, 68 32, 51 33, 40 31, 39 34, 49 38, 34 38, 25 34, 28 39, 36 40, 44 46, 24 41, 17 41, 14 46, 19 50, 33 54, 21 55, 13 52, 11 57, 22 60, 34 59, 41 68, 75 72, 62 77, 56 70, 46 72, 31 69, 46 76, 52 82, 47 84, 56 90, 66 90, 64 94, 56 91, 33 97, 36 100, 23 100, 22 107, 29 106, 31 112, 46 116, 36 118, 28 131, 53 132, 59 127, 62 131, 76 130, 80 135, 89 137, 87 143, 73 145, 80 150, 88 150, 85 157, 99 162, 116 158, 115 165, 123 165, 122 170, 134 164, 131 158))");
    String actual = Functions.asWKT(Functions.simplifyPolygonHull(geom, 0.3, true));
    String expected =
        "POLYGON ((161 165, 173 156, 186 144, 190 137, 185 131, 174 124, 166 119, 166 79, 158 57, 68 32, 40 31, 25 34, 17 41, 14 46, 11 57, 56 91, 33 97, 23 100, 22 107, 28 131, 80 135, 73 145, 85 157, 99 162, 122 170, 161 165))";
    assertEquals(expected, actual);

    actual = Functions.asWKT(Functions.simplifyPolygonHull(geom, 0.3));
    assertEquals(expected, actual);

    actual = Functions.asWKT(Functions.simplifyPolygonHull(geom, 0.3, false));
    expected =
        "POLYGON ((131 158, 116 158, 99 162, 89 137, 76 130, 59 127, 28 131, 46 116, 36 100, 64 94, 75 72, 41 68, 33 54, 68 32, 90 48, 112 53, 145 57, 158 57, 161 97, 158 115, 158 121, 190 137, 169 140, 179 148, 161 165, 131 158))";
    assertEquals(expected, actual);

    actual = Functions.asWKT(Functions.simplifyPolygonHull(geom, 0.1, false));
    expected = "POLYGON ((89 137, 36 100, 64 94, 75 72, 33 54, 112 53, 145 57, 161 165, 89 137))";
    assertEquals(expected, actual);

    actual = Functions.asWKT(Functions.simplifyPolygonHull(geom, 0.1));
    expected =
        "POLYGON ((161 165, 173 156, 186 144, 190 137, 158 57, 68 32, 40 31, 25 34, 17 41, 14 46, 11 57, 22 107, 28 131, 85 157, 99 162, 122 170, 161 165))";
    assertEquals(expected, actual);

    geom =
        Constructors.geomFromEWKT(
            "MULTIPOLYGON (((131 158, 136 163, 161 165, 173 156, 179 148, 169 140, 186 144, 190 137, 185 131, 174 128, 174 124, 166 119, 158 121, 158 115, 165 107, 161 97, 166 88, 166 79, 158 57, 145 57, 112 53, 111 47, 93 43, 90 48, 88 40, 80 39, 68 32, 51 33, 40 31, 39 34, 49 38, 34 38, 25 34, 28 39, 36 40, 44 46, 24 41, 17 41, 14 46, 19 50, 33 54, 21 55, 13 52, 11 57, 22 60, 34 59, 41 68, 75 72, 62 77, 56 70, 46 72, 31 69, 46 76, 52 82, 47 84, 56 90, 66 90, 64 94, 56 91, 33 97, 36 100, 23 100, 22 107, 29 106, 31 112, 46 116, 36 118, 28 131, 53 132, 59 127, 62 131, 76 130, 80 135, 89 137, 87 143, 73 145, 80 150, 88 150, 85 157, 99 162, 116 158, 115 165, 123 165, 122 170, 134 164, 131 158)))");
    actual = Functions.asWKT(Functions.simplifyPolygonHull(geom, 0.3, true));
    expected =
        "MULTIPOLYGON (((161 165, 173 156, 186 144, 190 137, 185 131, 174 124, 166 119, 166 79, 158 57, 68 32, 40 31, 25 34, 17 41, 14 46, 11 57, 56 91, 33 97, 23 100, 22 107, 28 131, 80 135, 73 145, 85 157, 99 162, 122 170, 161 165)))";
    assertEquals(expected, actual);

    geom = Constructors.geomFromEWKT("LINESTRING (10 10, 20 20, 30 30)");
    Geometry finalGeom = geom;
    assertThrows(
        "Input geometry must be  polygonal",
        IllegalArgumentException.class,
        () -> {
          Functions.simplifyPolygonHull(finalGeom, 0.1);
        });
  }

  @Test
  public void nDims() throws ParseException {
    assertEquals(2, Functions.nDims(Constructors.geomFromWKT("POINT (1 2)", 0)));
    assertEquals(3, Functions.nDims(Constructors.geomFromWKT("LINESTRING (1 2 3, 4 5 6)", 0)));
    assertEquals(
        3,
        Functions.nDims(Constructors.geomFromWKT("POLYGON M ((1 2 3, 3 4 3, 5 6 3, 1 2 3))", 0)));
    assertEquals(4, Functions.nDims(Constructors.geomFromWKT("POINT ZM (1 2 3 4)", 0)));
  }

  @Test
  public void nDimsEmptyGeometries() throws ParseException {
    String[] emptyWkts = {
      "POINT EMPTY",
      "LINESTRING EMPTY",
      "POLYGON EMPTY",
      "MULTIPOINT EMPTY",
      "MULTILINESTRING EMPTY",
      "MULTIPOLYGON EMPTY",
      "GEOMETRYCOLLECTION EMPTY"
    };
    for (String wkt : emptyWkts) {
      assertEquals(wkt, 2, Functions.nDims(Constructors.geomFromWKT(wkt, 0)));
    }
    assertEquals(2, Functions.nDims(GEOMETRY_FACTORY.createPoint()));
    assertEquals(2, Functions.nDims(GEOMETRY_FACTORY.createGeometryCollection()));
  }

  @Test
  public void force3DObject2D() {
    int expectedDims = 3;
    LineString line = GEOMETRY_FACTORY.createLineString(coordArray(0, 1, 1, 0, 2, 0));
    LineString expectedLine =
        GEOMETRY_FACTORY.createLineString(coordArray3d(0, 1, 1.1, 1, 0, 1.1, 2, 0, 1.1));
    Geometry forcedLine = Functions.force3D(line, 1.1);
    WKTWriter wktWriter = new WKTWriter(GeomUtils.getDimension(expectedLine));
    assertEquals(wktWriter.write(expectedLine), wktWriter.write(forcedLine));
    assertEquals(expectedDims, Functions.nDims(forcedLine));
  }

  @Test
  public void force3DObject2DDefaultValue() {
    int expectedDims = 3;
    Polygon polygon = GEOMETRY_FACTORY.createPolygon(coordArray(0, 0, 0, 90, 90, 90, 0, 0));
    Polygon expectedPolygon =
        GEOMETRY_FACTORY.createPolygon(coordArray3d(0, 0, 0, 0, 90, 0, 90, 90, 0, 0, 0, 0));
    Geometry forcedPolygon = Functions.force3D(polygon);
    WKTWriter wktWriter = new WKTWriter(GeomUtils.getDimension(expectedPolygon));
    assertEquals(wktWriter.write(expectedPolygon), wktWriter.write(forcedPolygon));
    assertEquals(expectedDims, Functions.nDims(forcedPolygon));
  }

  @Test
  public void force3DObject3D() {
    int expectedDims = 3;
    LineString line3D = GEOMETRY_FACTORY.createLineString(coordArray3d(0, 1, 1, 1, 2, 1, 1, 2, 2));
    Geometry forcedLine3D = Functions.force3D(line3D, 2.0);
    WKTWriter wktWriter = new WKTWriter(GeomUtils.getDimension(line3D));
    assertEquals(wktWriter.write(line3D), wktWriter.write(forcedLine3D));
    assertEquals(expectedDims, Functions.nDims(forcedLine3D));
  }

  @Test
  public void isClosedEmptyAndCollections() throws ParseException {
    // An empty geometry is not closed. A multi-geometry or collection is closed when every member
    // is, so an empty member makes it not closed. The expected values match PostGIS.
    String[] closed = {
      "POINT (1 2)",
      "LINESTRING (0 0, 1 0, 1 1, 0 0)",
      "POLYGON ((0 0, 1 0, 1 1, 0 0))",
      "MULTIPOINT ((1 2), (3 4))",
      "GEOMETRYCOLLECTION (POINT (1 2), POLYGON ((0 0, 1 0, 1 1, 0 0)))",
      "GEOMETRYCOLLECTION (GEOMETRYCOLLECTION (POINT (1 2)), LINESTRING (0 0, 1 0, 1 1, 0 0))"
    };
    String[] notClosed = {
      "POINT EMPTY",
      "POINT Z EMPTY",
      "LINESTRING EMPTY",
      "POLYGON EMPTY",
      "MULTIPOINT EMPTY",
      "MULTILINESTRING EMPTY",
      "MULTIPOLYGON EMPTY",
      "GEOMETRYCOLLECTION EMPTY",
      "MULTIPOINT (EMPTY, (1 2))",
      "MULTILINESTRING ((0 0, 1 0, 1 1, 0 0), EMPTY)",
      "MULTIPOLYGON (((0 0, 1 0, 1 1, 0 0)), EMPTY)",
      "GEOMETRYCOLLECTION (POINT EMPTY)",
      "GEOMETRYCOLLECTION (POINT (1 2), LINESTRING (0 0, 1 1))",
      "GEOMETRYCOLLECTION (POINT (1 2), GEOMETRYCOLLECTION EMPTY)"
    };
    for (String wkt : closed) {
      assertTrue(wkt, Functions.isClosed(Constructors.geomFromWKT(wkt, 0)));
    }
    for (String wkt : notClosed) {
      assertFalse(wkt, Functions.isClosed(Constructors.geomFromWKT(wkt, 0)));
    }
  }

  @Test
  public void isClosedComparesZ() throws ParseException {
    // As in PostGIS, line ends and polygon rings must also match in Z when the geometry has Z.
    // M is not compared. The expected values match PostGIS.
    String[] closed = {
      "POINT Z (1 2 3)",
      "LINESTRING Z (0 0 0, 1 1 0, 0 0 0)",
      "LINESTRING M (0 0 0, 1 1 0, 0 0 5)",
      "LINESTRING ZM (0 0 0 0, 1 1 0 0, 0 0 0 5)",
      "POLYGON Z ((0 0 0, 4 0 0, 4 4 0, 0 0 0), (1 1 0, 2 1 0, 2 2 0, 1 1 0))",
      "GEOMETRYCOLLECTION Z (LINESTRING Z (0 0 0, 1 1 0, 0 0 0))"
    };
    String[] notClosed = {
      "LINESTRING Z (0 0 0, 1 1 0, 0 0 1)",
      "MULTILINESTRING Z ((0 0 0, 1 1 0, 0 0 1))",
      "GEOMETRYCOLLECTION Z (LINESTRING Z (0 0 0, 1 1 0, 0 0 1))",
      "POLYGON Z ((0 0 0, 1 0 0, 1 1 0, 0 0 1))",
      "POLYGON Z ((0 0 0, 4 0 0, 4 4 0, 0 0 0), (1 1 0, 2 1 0, 2 2 0, 1 1 1))",
      "MULTIPOLYGON Z (((0 0 0, 1 0 0, 1 1 0, 0 0 1)))",
      "GEOMETRYCOLLECTION Z (POLYGON Z ((0 0 0, 1 0 0, 1 1 0, 0 0 1)))"
    };
    for (String wkt : closed) {
      assertTrue(wkt, Functions.isClosed(Constructors.geomFromWKT(wkt, 0)));
    }
    for (String wkt : notClosed) {
      assertFalse(wkt, Functions.isClosed(Constructors.geomFromWKT(wkt, 0)));
    }
  }

  @Test
  public void isClosedNullAndEmptyHole() {
    // Flink passes a null geometry straight in; master returned false for it.
    assertFalse(Functions.isClosed(null));
    // An empty hole is not closed, like an empty member, and must not throw.
    LinearRing shell =
        GEOMETRY_FACTORY.createLinearRing(
            new Coordinate[] {
              new Coordinate(0, 0), new Coordinate(4, 0), new Coordinate(4, 4), new Coordinate(0, 0)
            });
    Polygon polygon =
        GEOMETRY_FACTORY.createPolygon(
            shell, new LinearRing[] {GEOMETRY_FACTORY.createLinearRing()});
    assertFalse(Functions.isClosed(polygon));
  }

  @Test
  public void forceCollection() throws ParseException {
    Geometry geom =
        Constructors.geomFromWKT("MULTIPOINT (30 10, 40 40, 20 20, 10 30, 10 10, 20 50)", 0);
    int actual = Functions.numGeometries(Functions.forceCollection(geom));
    int expected = 6;
    assertEquals(expected, actual);

    geom =
        Constructors.geomFromWKT(
            "MULTIPOLYGON(((0 0 0,0 1 0,1 1 0,1 0 0,0 0 0)),((0 0 0,1 0 0,1 0 1,0 0 1,0 0 0)),((1 1 0,1 1 1,1 0 1,1 0 0,1 1 0)),((0 1 0,0 1 1,1 1 1,1 1 0,0 1 0)),((0 0 1,1 0 1,1 1 1,0 1 1,0 0 1)))",
            0);
    actual = Functions.numGeometries(Functions.forceCollection(geom));
    expected = 5;
    assertEquals(expected, actual);

    geom =
        Constructors.geomFromWKT(
            "MULTILINESTRING ((10 10, 20 20, 30 30), (15 15, 25 25, 35 35))", 0);
    actual = Functions.numGeometries(Functions.forceCollection(geom));
    expected = 2;
    assertEquals(expected, actual);

    geom = Constructors.geomFromWKT("POLYGON ((30 10, 40 40, 20 40, 10 20, 30 10))", 0);
    actual = Functions.numGeometries(Functions.forceCollection(geom));
    expected = 1;
    assertEquals(expected, actual);

    geom =
        Constructors.geomFromWKT(
            "GEOMETRYCOLLECTION(POLYGON((0 0 1,0 5 1,5 0 1,0 0 1),(1 1 1,3 1 1,1 3 1,1 1 1)))", 0);
    String actualWKT = Functions.asWKT(Functions.forceCollection(geom));
    String expectedWKT =
        "GEOMETRYCOLLECTION Z(POLYGON Z((0 0 1, 0 5 1, 5 0 1, 0 0 1), (1 1 1, 3 1 1, 1 3 1, 1 1 1)))";
    assertEquals(expectedWKT, actualWKT);
  }

  @Test
  public void force2D() throws ParseException {
    Geometry geom =
        Constructors.geomFromWKT(
            "POLYGON ((0 0, 10 0, 10 10, 0 10, 0 0), (3 5, 5 7, 5 3, 3 5), (5 7, 11 5, 5 3, 5 7))",
            0);
    byte[] polyBinary = Functions.asEWKB(geom);
    Geometry polyFromBinary = Constructors.geomFromWKB(polyBinary);
    Geometry forcedPoly = Functions.force2D(Functions.makeValid(polyFromBinary, false));
    String actual = Functions.asWKT(forcedPoly);
    String expected =
        "POLYGON ((0 10, 10 10, 10 5.333333333333333, 5 7, 3 5, 5 3, 10 4.666666666666667, 10 0, 0 0, 0 10))";
    assertEquals(expected, actual);

    geom = Constructors.geomFromWKT("POINT ZM(1 2 2 5)", 0);
    actual = Functions.asWKT(Functions.force2D(geom));
    expected = "POINT (1 2)";
    assertEquals(expected, actual);

    geom = Constructors.geomFromWKT("MULTIPOINT ZM((1 2 2 5), (2 3 2 5))", 0);
    actual = Functions.asWKT(Functions.force2D(geom));
    expected = "MULTIPOINT ((1 2), (2 3))";
    assertEquals(expected, actual);

    geom = Constructors.geomFromWKT("LINESTRING (1 2 5, 2 3 5, 3 4 5)", 0);
    actual = Functions.asWKT(Functions.force2D(geom));
    expected = "LINESTRING (1 2, 2 3, 3 4)";
    assertEquals(expected, actual);

    // return 2D as is
    geom =
        Constructors.geomFromWKT(
            "MULTILINESTRING ((10 10, 20 20, 30 30), (15 15, 25 25, 35 35))", 0);
    Geometry actualGeom = Functions.force2D(geom);
    assertTrue(Predicates.equals(actualGeom, geom));

    geom = Constructors.geomFromWKT("LINEARRING M(30 10 5, 40 40 5, 20 40 5, 10 20 5, 30 10 5)", 0);
    actual = Functions.asWKT(Functions.force2D(geom));
    expected = "LINEARRING (30 10, 40 40, 20 40, 10 20, 30 10)";
    assertEquals(expected, actual);

    geom =
        Constructors.geomFromWKT(
            "POLYGON ZM((0 0 0 0, 10 0 0 0, 10 10 0 0, 0 10 0 0, 0 0 0 0), (4 4 0 0, 4 6 0 0, 6 6 0 0, 6 4 0 0, 4 4 0 0))",
            0);
    actual = Functions.asWKT(Functions.force2D(geom));
    expected = "POLYGON ((0 0, 10 0, 10 10, 0 10, 0 0), (4 4, 4 6, 6 6, 6 4, 4 4))";
    assertEquals(expected, actual);

    geom =
        Constructors.geomFromWKT(
            "POLYGON ZM((0 0 0 0, 10 0 0 0, 10 10 0 0, 0 0 0 0), (4 4 0 0, 4 6 0 0, 6 6 0 0, 4 4 0 0))",
            0);
    actual = Functions.asWKT(Functions.force2D(geom));
    expected = "POLYGON ((0 0, 10 0, 10 10, 0 0), (4 4, 4 6, 6 6, 4 4))";
    assertEquals(expected, actual);

    geom =
        Constructors.geomFromWKT(
            "MULTIPOLYGON M(((30 10 5, 40 40 5, 20 40 5, 10 20 5, 30 10 5)), ((15 5 5, 10 20 5, 20 30 5, 15 5 5)))",
            0);
    actual = Functions.asWKT(Functions.force2D(geom));
    expected = "MULTIPOLYGON (((30 10, 40 40, 20 40, 10 20, 30 10)), ((15 5, 10 20, 20 30, 15 5)))";
    assertEquals(expected, actual);

    geom =
        Constructors.geomFromWKT(
            "GEOMETRYCOLLECTION ZM(POINT ZM(10 10 2 5), LINESTRING ZM(15 15 2 5, 25 25 2 5, 35 35 2 5), POLYGON ZM((30 10 2 5, 40 40 2 5, 20 40 2 5, 10 20 2 5, 30 10 2 5)))",
            0);
    actual = Functions.asWKT(Functions.force2D(geom));
    expected =
        "GEOMETRYCOLLECTION (POINT (10 10), LINESTRING (15 15, 25 25, 35 35), POLYGON ((30 10, 40 40, 20 40, 10 20, 30 10)))";
    assertEquals(expected, actual);
  }

  @Test
  public void testForce3DM() throws ParseException {
    Geometry geom = Constructors.geomFromWKT("POINT (1 2)", 0);
    String actual = Functions.asWKT(Functions.force3DM(geom, 5));
    String expected = "POINT M(1 2 5)";
    assertEquals(expected, actual);

    geom = Constructors.geomFromWKT("MULTIPOINT ((1 2), (2 3))", 0);
    actual = Functions.asWKT(Functions.force3DM(geom, 5));
    expected = "MULTIPOINT M((1 2 5), (2 3 5))";
    assertEquals(expected, actual);

    geom = Constructors.geomFromWKT("LINESTRING (1 2, 2 3, 3 4)", 0);
    actual = Functions.asWKT(Functions.force3DM(geom, 5));
    expected = "LINESTRING M(1 2 5, 2 3 5, 3 4 5)";
    assertEquals(expected, actual);

    geom =
        Constructors.geomFromWKT(
            "MULTILINESTRING ((10 10, 20 20, 30 30), (15 15, 25 25, 35 35))", 0);
    actual = Functions.asWKT(Functions.force3DM(geom, 5));
    expected = "MULTILINESTRING M((10 10 5, 20 20 5, 30 30 5), (15 15 5, 25 25 5, 35 35 5))";
    assertEquals(expected, actual);

    geom = Constructors.geomFromWKT("LINEARRING (30 10, 40 40, 20 40, 10 20, 30 10)", 0);
    actual = Functions.asWKT(Functions.force3DM(geom, 5));
    expected = "LINEARRING M(30 10 5, 40 40 5, 20 40 5, 10 20 5, 30 10 5)";
    assertEquals(expected, actual);

    geom =
        Constructors.geomFromWKT(
            "POLYGON ((0 0, 10 0, 10 10, 0 10, 0 0), (4 4, 4 6, 6 6, 6 4, 4 4))", 0);
    actual = Functions.asWKT(Functions.force3DM(geom, 5));
    expected =
        "POLYGON M((0 0 5, 10 0 5, 10 10 5, 0 10 5, 0 0 5), (4 4 5, 4 6 5, 6 6 5, 6 4 5, 4 4 5))";
    assertEquals(expected, actual);

    geom =
        Constructors.geomFromWKT(
            "MULTIPOLYGON (((30 10, 40 40, 20 40, 10 20, 30 10)), ((15 5, 10 20, 20 30, 15 5)))",
            0);
    actual = Functions.asWKT(Functions.force3DM(geom, 5));
    expected =
        "MULTIPOLYGON M(((30 10 5, 40 40 5, 20 40 5, 10 20 5, 30 10 5)), ((15 5 5, 10 20 5, 20 30 5, 15 5 5)))";
    assertEquals(expected, actual);

    geom =
        Constructors.geomFromWKT(
            "GEOMETRYCOLLECTION (POINT (10 10), LINESTRING (15 15, 25 25, 35 35), POLYGON ((30 10, 40 40, 20 40, 10 20, 30 10)))",
            0);
    actual = Functions.asWKT(Functions.force3DM(geom, 5));
    expected =
        "GEOMETRYCOLLECTION M(POINT M(10 10 5), LINESTRING M(15 15 5, 25 25 5, 35 35 5), POLYGON M((30 10 5, 40 40 5, 20 40 5, 10 20 5, 30 10 5)))";
    assertEquals(expected, actual);

    geom =
        Constructors.geomFromWKT(
            "POLYGON M((0 0 3, 0 5 3, 5 0 3, 0 0 3), (1 1 3, 3 1 3, 1 3 3, 1 1 3))", 0);
    Geometry actualGeom = Functions.force3DM(geom, 10);
    assertTrue(Predicates.equals(geom, actualGeom));
    assertEquals(Functions.asWKT(geom), Functions.asWKT(actualGeom));

    // 4D XYZM geometry should retain M and drop Z
    geom = Constructors.geomFromWKT("POINT ZM(1 2 3 4)", 0);
    actualGeom = Functions.force3DM(geom, 10);
    assertFalse(Functions.hasZ(actualGeom));
    assertTrue(Functions.hasM(actualGeom));
    assertEquals("POINT M(1 2 4)", Functions.asWKT(actualGeom));

    geom = Constructors.geomFromWKT("POLYGON ZM((0 0 1 3, 0 5 1 3, 5 0 1 3, 0 0 1 3))", 0);
    actualGeom = Functions.force3DM(geom, 10);
    assertFalse(Functions.hasZ(actualGeom));
    assertTrue(Functions.hasM(actualGeom));
    assertEquals("POLYGON M((0 0 3, 0 5 3, 5 0 3, 0 0 3))", Functions.asWKT(actualGeom));

    // 3D XYZ geometry should drop Z and add mValue
    geom = Constructors.geomFromWKT("POINT Z(1 2 3)", 0);
    actualGeom = Functions.force3DM(geom, 5);
    assertFalse(Functions.hasZ(actualGeom));
    assertTrue(Functions.hasM(actualGeom));
    assertEquals("POINT M(1 2 5)", Functions.asWKT(actualGeom));

    // Mixed-dimension GeometryCollection should keep existing M and fill missing M with mValue
    geom =
        Constructors.geomFromWKT(
            "GEOMETRYCOLLECTION (POINT M(1 2 3), POINT ZM(4 5 6 7), POINT (8 9))", 0);
    actualGeom = Functions.force3DM(geom, 10);
    assertFalse(Functions.hasZ(actualGeom));
    assertTrue(Functions.hasM(actualGeom));
    assertEquals(
        "GEOMETRYCOLLECTION M(POINT M(1 2 3), POINT M(4 5 7), POINT M(8 9 10))",
        Functions.asWKT(actualGeom));
  }

  @Test
  public void force4D() throws ParseException {
    // testing all geom types
    Geometry geom = Constructors.geomFromWKT("POINT (1 2)", 0);
    String actual = Functions.asWKT(Functions.force4D(geom, 2, 5));
    String expected = "POINT ZM(1 2 2 5)";
    assertEquals(expected, actual);

    geom = Constructors.geomFromWKT("MULTIPOINT ((1 2), (2 3))", 0);
    actual = Functions.asWKT(Functions.force4D(geom, 2, 5));
    expected = "MULTIPOINT ZM((1 2 2 5), (2 3 2 5))";
    assertEquals(expected, actual);

    geom = Constructors.geomFromWKT("LINESTRING (1 2, 2 3, 3 4)", 0);
    actual = Functions.asWKT(Functions.force4D(geom));
    expected = "LINESTRING ZM(1 2 0 0, 2 3 0 0, 3 4 0 0)";
    assertEquals(expected, actual);

    geom =
        Constructors.geomFromWKT(
            "MULTILINESTRING ((10 10, 20 20, 30 30), (15 15, 25 25, 35 35))", 0);
    actual = Functions.asWKT(Functions.force4D(geom, 3, 5));
    expected =
        "MULTILINESTRING ZM((10 10 3 5, 20 20 3 5, 30 30 3 5), (15 15 3 5, 25 25 3 5, 35 35 3 5))";
    assertEquals(expected, actual);

    geom = Constructors.geomFromWKT("LINEARRING (30 10, 40 40, 20 40, 10 20, 30 10)", 0);
    actual = Functions.asWKT(Functions.force4D(geom, 5, 5));
    expected = "LINEARRING ZM(30 10 5 5, 40 40 5 5, 20 40 5 5, 10 20 5 5, 30 10 5 5)";
    assertEquals(expected, actual);

    geom =
        Constructors.geomFromWKT(
            "POLYGON ((0 0, 10 0, 10 10, 0 10, 0 0), (4 4, 4 6, 6 6, 6 4, 4 4))", 0);
    actual = Functions.asWKT(Functions.force4D(geom));
    expected =
        "POLYGON ZM((0 0 0 0, 10 0 0 0, 10 10 0 0, 0 10 0 0, 0 0 0 0), (4 4 0 0, 4 6 0 0, 6 6 0 0, 6 4 0 0, 4 4 0 0))";
    assertEquals(expected, actual);

    geom =
        Constructors.geomFromWKT(
            "MULTIPOLYGON (((30 10, 40 40, 20 40, 10 20, 30 10)), ((15 5, 10 20, 20 30, 15 5)))",
            0);
    actual = Functions.asWKT(Functions.force4D(geom, 2, 5));
    expected =
        "MULTIPOLYGON ZM(((30 10 2 5, 40 40 2 5, 20 40 2 5, 10 20 2 5, 30 10 2 5)), ((15 5 2 5, 10 20 2 5, 20 30 2 5, 15 5 2 5)))";
    assertEquals(expected, actual);

    geom =
        Constructors.geomFromWKT(
            "GEOMETRYCOLLECTION (POINT (10 10), LINESTRING (15 15, 25 25, 35 35), POLYGON ((30 10, 40 40, 20 40, 10 20, 30 10)))",
            0);
    actual = Functions.asWKT(Functions.force4D(geom, 2, 5));
    expected =
        "GEOMETRYCOLLECTION ZM(POINT ZM(10 10 2 5), LINESTRING ZM(15 15 2 5, 25 25 2 5, 35 35 2 5), POLYGON ZM((30 10 2 5, 40 40 2 5, 20 40 2 5, 10 20 2 5, 30 10 2 5)))";
    assertEquals(expected, actual);

    // return 4D input geom as is
    geom =
        Constructors.geomFromWKT(
            "POLYGON ZM ((30 10 5 1, 40 40 10 2, 20 40 15 3, 10 20 20 4, 30 10 5 1))", 0);
    Geometry actualGeom = Functions.force4D(geom, 10, 10);
    assertTrue(Predicates.equals(geom, actualGeom));

    // if input geom has z value, keep it and add m
    geom = Constructors.geomFromWKT("LINESTRING Z(0 1 3, 1 0 3, 2 0 3)", 0);
    actual = Functions.asWKT(Functions.force4D(geom, 10, 10));
    expected = "LINESTRING ZM(0 1 3 10, 1 0 3 10, 2 0 3 10)";
    assertEquals(expected, actual);

    // if input geom has m value, keep it and add z
    geom = Constructors.geomFromWKT("LINESTRING M(0 1 3, 1 0 3, 2 0 3)", 0);
    actual = Functions.asWKT(Functions.force4D(geom, 10, 10));
    expected = "LINESTRING ZM(0 1 10 3, 1 0 10 3, 2 0 10 3)";
    assertEquals(expected, actual);

    // Mixed-dimension GeometryCollection should keep existing Z/M and fill only what is missing
    geom =
        Constructors.geomFromWKT(
            "GEOMETRYCOLLECTION (POINT Z(1 2 3), POINT M(4 5 6), POINT ZM(7 8 9 10), POINT (11 12))",
            0);
    actual = Functions.asWKT(Functions.force4D(geom, 20, 30));
    expected =
        "GEOMETRYCOLLECTION ZM(POINT ZM(1 2 3 30), POINT ZM(4 5 20 6), POINT ZM(7 8 9 10), POINT ZM(11 12 20 30))";
    assertEquals(expected, actual);
  }

  @Test
  public void force3DMKeepsMultiTypes() throws ParseException {
    // A MULTI* with a single member keeps its type, at the top level and nested.
    assertForce3DM("MULTIPOINT ZM((1 2 3 4))", 9, "MULTIPOINT M((1 2 4))");
    assertForce3DM("MULTIPOINT ZM((1 2 3 NaN))", 9, "MULTIPOINT M((1 2 9))");
    assertForce3DM("MULTILINESTRING Z((0 0 1, 1 1 2))", 9, "MULTILINESTRING M((0 0 9, 1 1 9))");
    assertForce3DM(
        "MULTIPOLYGON (((0 0, 0 4, 4 4, 4 0, 0 0), (1 1, 2 1, 2 2, 1 1)))",
        9,
        "MULTIPOLYGON M(((0 0 9, 0 4 9, 4 4 9, 4 0 9, 0 0 9), (1 1 9, 2 1 9, 2 2 9, 1 1 9)))");
    assertForce3DM(
        "GEOMETRYCOLLECTION (MULTIPOINT ZM((1 2 3 4)), MULTILINESTRING ((0 0, 1 1)))",
        9,
        "GEOMETRYCOLLECTION M(MULTIPOINT M((1 2 4)), MULTILINESTRING M((0 0 9, 1 1 9)))");
    assertForce3DM(
        "GEOMETRYCOLLECTION (GEOMETRYCOLLECTION (MULTIPOLYGON (((0 0, 0 1, 1 1, 0 0)))))",
        9,
        "GEOMETRYCOLLECTION M(GEOMETRYCOLLECTION M(MULTIPOLYGON M(((0 0 9, 0 1 9, 1 1 9, 0 0 9)))))");

    // Already in the target layout: returned as it is.
    Geometry geom = geomFromWKT("MULTIPOINT M((1 2 3))", 0);
    assertSame(geom, Functions.force3DM(geom, 9));
  }

  @Test
  public void force3DMKeepsEmptyMembers() throws ParseException {
    // Empty members and holes are kept, in the target layout, at the top level and nested, also
    // when every other part is already in the target layout.
    assertForce3DM(
        "GEOMETRYCOLLECTION (POINT M(1 2 3), LINESTRING EMPTY)",
        9,
        "GEOMETRYCOLLECTION M(POINT M(1 2 3), LINESTRING M EMPTY)");
    assertForce3DM(
        "GEOMETRYCOLLECTION (POINT (1 2), LINESTRING EMPTY)",
        9,
        "GEOMETRYCOLLECTION M(POINT M(1 2 9), LINESTRING M EMPTY)");
    assertForce3DM("MULTIPOINT ((1 2), EMPTY)", 9, "MULTIPOINT M((1 2 9), EMPTY)");
    assertForce3DM(
        "MULTILINESTRING ((0 0, 1 1), EMPTY)", 9, "MULTILINESTRING M((0 0 9, 1 1 9), EMPTY)");
    assertForce3DM(
        "POLYGON ((0 0, 0 4, 4 4, 4 0, 0 0), EMPTY)",
        9,
        "POLYGON M((0 0 9, 0 4 9, 4 4 9, 4 0 9, 0 0 9), EMPTY)");
    assertForce3DM("MULTIPOINT (EMPTY, (1 2))", 9, "MULTIPOINT M(EMPTY, (1 2 9))");
    assertForce3DM(
        "MULTIPOLYGON (((0 0, 0 1, 1 1, 0 0)), EMPTY)",
        9,
        "MULTIPOLYGON M(((0 0 9, 0 1 9, 1 1 9, 0 0 9)), EMPTY)");
    assertForce3DM(
        "GEOMETRYCOLLECTION (MULTILINESTRING ((0 0, 1 1), EMPTY), POLYGON EMPTY)",
        9,
        "GEOMETRYCOLLECTION M(MULTILINESTRING M((0 0 9, 1 1 9), EMPTY), POLYGON M EMPTY)");

    // Parts as Spark can produce them (for example with ST_Collect): an XYM point and an XY empty.
    Geometry multi =
        new GeometryFactory()
            .createMultiPoint(
                new Point[] {
                  (Point) viaSerializer(geomFromWKT("POINT M(1 2 3)", 0)),
                  (Point) viaSerializer(geomFromWKT("POINT EMPTY", 0))
                });
    Geometry result = Functions.force3DM(multi, 9);
    assertLayout(result, 3, 1);
    assertEquals("MULTIPOINT M((1 2 3), EMPTY)", Functions.asWKT(viaSerializer(result)));
  }

  @Test
  public void force4DKeepsMultiTypes() throws ParseException {
    // A MULTI* with a single member keeps its type, at the top level and nested.
    assertForce4D("MULTIPOINT M((1 2 4))", 5, 7, "MULTIPOINT ZM((1 2 5 4))");
    assertForce4D(
        "MULTILINESTRING Z((0 0 1, 1 1 2))", 5, 7, "MULTILINESTRING ZM((0 0 1 7, 1 1 2 7))");
    assertForce4D(
        "MULTILINESTRING ZM((0 0 1 2, 1 1 NaN 2))", 5, 7, "MULTILINESTRING ZM((0 0 1 2, 1 1 5 2))");
    assertForce4D("MULTIPOINT M((1 2 NaN))", 5, 7, "MULTIPOINT ZM((1 2 5 7))");
    assertForce4D(
        "MULTIPOLYGON (((0 0, 0 4, 4 4, 4 0, 0 0), (1 1, 2 1, 2 2, 1 1)))",
        5,
        7,
        "MULTIPOLYGON ZM(((0 0 5 7, 0 4 5 7, 4 4 5 7, 4 0 5 7, 0 0 5 7), (1 1 5 7, 2 1 5 7, 2 2 5 7, 1 1 5 7)))");
    assertForce4D(
        "GEOMETRYCOLLECTION (MULTIPOINT Z((1 2 3)), MULTILINESTRING ((0 0, 1 1)))",
        5,
        7,
        "GEOMETRYCOLLECTION ZM(MULTIPOINT ZM((1 2 3 7)), MULTILINESTRING ZM((0 0 5 7, 1 1 5 7)))");
    assertForce4D(
        "GEOMETRYCOLLECTION (GEOMETRYCOLLECTION (MULTIPOLYGON (((0 0, 0 1, 1 1, 0 0)))))",
        5,
        7,
        "GEOMETRYCOLLECTION ZM(GEOMETRYCOLLECTION ZM(MULTIPOLYGON ZM(((0 0 5 7, 0 1 5 7, 1 1 5 7, 0 0 5 7)))))");

    // Already in the target layout: returned as it is.
    Geometry geom = geomFromWKT("MULTIPOINT ZM((1 2 3 4))", 0);
    assertSame(geom, Functions.force4D(geom, 5, 7));
  }

  @Test
  public void force4DKeepsEmptyMembers() throws ParseException {
    // Empty members and holes are kept, in the target layout, at the top level and nested, also
    // when every other part is already in the target layout.
    assertForce4D(
        "GEOMETRYCOLLECTION (POINT ZM(1 2 3 4), LINESTRING EMPTY)",
        5,
        7,
        "GEOMETRYCOLLECTION ZM(POINT ZM(1 2 3 4), LINESTRING ZM EMPTY)");
    assertForce4D(
        "GEOMETRYCOLLECTION (POINT (1 2), LINESTRING EMPTY)",
        5,
        7,
        "GEOMETRYCOLLECTION ZM(POINT ZM(1 2 5 7), LINESTRING ZM EMPTY)");
    assertForce4D("MULTIPOINT ((1 2), EMPTY)", 5, 7, "MULTIPOINT ZM((1 2 5 7), EMPTY)");
    assertForce4D("MULTIPOINT M((1 2 3), EMPTY)", 5, 7, "MULTIPOINT ZM((1 2 5 3), EMPTY)");
    assertForce4D(
        "MULTILINESTRING ((0 0, 1 1), EMPTY)",
        5,
        7,
        "MULTILINESTRING ZM((0 0 5 7, 1 1 5 7), EMPTY)");
    assertForce4D(
        "POLYGON ((0 0, 0 4, 4 4, 4 0, 0 0), EMPTY)",
        5,
        7,
        "POLYGON ZM((0 0 5 7, 0 4 5 7, 4 4 5 7, 4 0 5 7, 0 0 5 7), EMPTY)");
    assertForce4D(
        "MULTIPOLYGON (((0 0, 0 1, 1 1, 0 0)), EMPTY)",
        5,
        7,
        "MULTIPOLYGON ZM(((0 0 5 7, 0 1 5 7, 1 1 5 7, 0 0 5 7)), EMPTY)");
    assertForce4D(
        "GEOMETRYCOLLECTION (MULTILINESTRING ((0 0, 1 1), EMPTY), POLYGON EMPTY)",
        5,
        7,
        "GEOMETRYCOLLECTION ZM(MULTILINESTRING ZM((0 0 5 7, 1 1 5 7), EMPTY), POLYGON ZM EMPTY)");

    // Parts as Spark can produce them (for example with ST_Collect): an XYZM point and an XY empty.
    Geometry multi =
        new GeometryFactory()
            .createMultiPoint(
                new Point[] {
                  (Point) viaSerializer(geomFromWKT("POINT ZM(1 2 3 4)", 0)),
                  (Point) viaSerializer(geomFromWKT("POINT EMPTY", 0))
                });
    Geometry result = Functions.force4D(multi, 5, 7);
    assertLayout(result, 4, 1);
    assertEquals("MULTIPOINT ZM((1 2 3 4), EMPTY)", Functions.asWKT(viaSerializer(result)));
  }

  @Test
  public void forceDimensionKeepsInputSrid() throws ParseException {
    // Members built with another factory, as ST_Collect can do, must not change the SRID.
    Geometry multi =
        Functions.createMultiGeometry(
            new Geometry[] {geomFromWKT("POINT (1 2)", 4326), geomFromWKT("POINT (3 4)", 0)});
    assertEquals(4326, multi.getSRID());
    assertEquals(4326, Functions.force3DM(multi, 9).getSRID());
    assertEquals(4326, Functions.force4D(multi, 5, 7).getSRID());

    Geometry collection =
        multi
            .getFactory()
            .createGeometryCollection(
                new Geometry[] {multi.getGeometryN(0), multi.getGeometryN(1)});
    assertEquals(4326, Functions.force3DM(collection, 9).getSRID());
    assertEquals(4326, Functions.force4D(collection, 5, 7).getSRID());
  }

  @Test
  public void forceDimensionRejectsUnknownSubtypes() throws ParseException {
    Circle circle = new Circle(geomFromWKT("POINT (1 2)", 0), 1.0);
    assertThrows(IllegalArgumentException.class, () -> Functions.force3DM(circle, 9));
    assertThrows(IllegalArgumentException.class, () -> Functions.force4D(circle, 5, 7));
  }

  @Test
  public void forceDimensionKeepsThreePointRings() throws ParseException {
    // GeometryTransformer turns a closed ring of three points into a LineString.
    assertForce3DM("POLYGON ((0 0, 0 4, 0 0))", 9, "POLYGON M((0 0 9, 0 4 9, 0 0 9))");
    assertForce4D("POLYGON ((0 0, 0 4, 0 0))", 5, 7, "POLYGON ZM((0 0 5 7, 0 4 5 7, 0 0 5 7))");
    assertForce3DM(
        "POLYGON ZM((0 0 1 2, 0 4 1 2, 4 4 1 2, 4 0 1 2, 0 0 1 2), (1 1 1 2, 2 1 1 2, 1 1 1 2))",
        9,
        "POLYGON M((0 0 2, 0 4 2, 4 4 2, 4 0 2, 0 0 2), (1 1 2, 2 1 2, 1 1 2))");
    assertForce4D(
        "MULTIPOLYGON Z(((0 0 1, 0 4 1, 0 0 1)))",
        5,
        7,
        "MULTIPOLYGON ZM(((0 0 1 7, 0 4 1 7, 0 0 1 7)))");
    assertForce4D(
        "GEOMETRYCOLLECTION (POLYGON ((0 0, 0 4, 0 0)))",
        5,
        7,
        "GEOMETRYCOLLECTION ZM(POLYGON ZM((0 0 5 7, 0 4 5 7, 0 0 5 7)))");
  }

  /**
   * Runs ST_Force3DM the way Spark does, with input and result going through the geometry
   * serializer, and checks that every part of the result, empty ones included, is XYM.
   */
  private static void assertForce3DM(String input, double m, String expected)
      throws ParseException {
    Geometry result = Functions.force3DM(viaSerializer(geomFromWKT(input, 0)), m);
    assertLayout(result, 3, 1);
    assertEquals(expected, Functions.asWKT(viaSerializer(result)));
  }

  /** Like {@link #assertForce3DM}, for ST_Force4D and the XYZM layout. */
  private static void assertForce4D(String input, double z, double m, String expected)
      throws ParseException {
    Geometry result = Functions.force4D(viaSerializer(geomFromWKT(input, 0)), z, m);
    assertLayout(result, 4, 1);
    assertEquals(expected, Functions.asWKT(viaSerializer(result)));
  }

  private static Geometry viaSerializer(Geometry geometry) {
    return GeometrySerializer.deserialize(GeometrySerializer.serialize(geometry));
  }

  private static void assertLayout(Geometry geometry, int dimension, int measures) {
    if (geometry instanceof Point) {
      assertLayout(((Point) geometry).getCoordinateSequence(), dimension, measures);
    } else if (geometry instanceof LineString) {
      assertLayout(((LineString) geometry).getCoordinateSequence(), dimension, measures);
    } else if (geometry instanceof Polygon) {
      Polygon polygon = (Polygon) geometry;
      assertLayout(polygon.getExteriorRing(), dimension, measures);
      for (int i = 0; i < polygon.getNumInteriorRing(); i++) {
        assertLayout(polygon.getInteriorRingN(i), dimension, measures);
      }
    } else {
      for (int i = 0; i < geometry.getNumGeometries(); i++) {
        assertLayout(geometry.getGeometryN(i), dimension, measures);
      }
    }
  }

  private static void assertLayout(CoordinateSequence coords, int dimension, int measures) {
    assertEquals(dimension, coords.getDimension());
    assertEquals(measures, coords.getMeasures());
  }

  @Test
  public void force4DIsThreadSafe() throws Exception {
    // Concurrent calls on inputs with different dimensions must not affect each other.
    Geometry xyzLine = Constructors.geomFromWKT("LINESTRING Z(0 1 3, 1 0 3, 2 0 3)", 0);
    Geometry xymLine = Constructors.geomFromWKT("LINESTRING M(0 1 4, 1 0 4, 2 0 4)", 0);
    String expectedZ = "LINESTRING ZM(0 1 3 7, 1 0 3 7, 2 0 3 7)";
    String expectedM = "LINESTRING ZM(0 1 5 4, 1 0 5 4, 2 0 5 4)";
    int threads = 8;
    int iterations = 20000;
    java.util.concurrent.ExecutorService pool =
        java.util.concurrent.Executors.newFixedThreadPool(threads);
    try {
      List<java.util.concurrent.Future<Integer>> futures = new ArrayList<>();
      for (int t = 0; t < threads; t++) {
        boolean useZ = t % 2 == 0;
        futures.add(
            pool.submit(
                () -> {
                  int mismatches = 0;
                  for (int i = 0; i < iterations; i++) {
                    Geometry forced = Functions.force4D(useZ ? xyzLine : xymLine, 5, 7);
                    if (!Functions.asWKT(forced).equals(useZ ? expectedZ : expectedM)) {
                      mismatches++;
                    }
                  }
                  return mismatches;
                }));
      }
      int mismatches = 0;
      for (java.util.concurrent.Future<Integer> future : futures) {
        mismatches += future.get();
      }
      assertEquals(0, mismatches);
    } finally {
      pool.shutdownNow();
    }
  }

  @Test
  public void force3DObject3DDefaultValue() {
    int expectedDims = 3;
    Polygon polygon =
        GEOMETRY_FACTORY.createPolygon(coordArray3d(0, 0, 0, 90, 0, 0, 90, 90, 0, 0, 0, 0));
    Geometry forcedPolygon = Functions.force3D(polygon);
    WKTWriter wktWriter = new WKTWriter(GeomUtils.getDimension(polygon));
    assertEquals(wktWriter.write(polygon), wktWriter.write(forcedPolygon));
    assertEquals(expectedDims, Functions.nDims(forcedPolygon));
  }

  @Test
  public void force3DEmptyObject() {
    LineString emptyLine = GEOMETRY_FACTORY.createLineString();
    Geometry forcedEmptyLine = Functions.force3D(emptyLine, 1.2);
    assertEquals(emptyLine.isEmpty(), forcedEmptyLine.isEmpty());
  }

  @Test
  public void force3DEmptyObjectDefaultValue() {
    LineString emptyLine = GEOMETRY_FACTORY.createLineString();
    Geometry forcedEmptyLine = Functions.force3D(emptyLine);
    assertEquals(emptyLine.isEmpty(), forcedEmptyLine.isEmpty());
  }

  @Test
  public void force3DHybridGeomCollection() {
    Polygon polygon = GEOMETRY_FACTORY.createPolygon(coordArray(1, 0, 1, 1, 2, 1, 2, 0, 1, 0));
    Polygon polygon3D =
        GEOMETRY_FACTORY.createPolygon(coordArray3d(1, 1, 1, 2, 2, 2, 3, 3, 3, 1, 1, 1));
    MultiPolygon multiPolygon =
        GEOMETRY_FACTORY.createMultiPolygon(new Polygon[] {polygon3D, polygon});
    Point point3D = GEOMETRY_FACTORY.createPoint(new Coordinate(1, 1, 1));
    LineString lineString = GEOMETRY_FACTORY.createLineString(coordArray(1, 0, 1, 1, 1, 2));
    Geometry geomCollection =
        GEOMETRY_FACTORY.createGeometryCollection(
            new Geometry[] {
              GEOMETRY_FACTORY.createGeometryCollection(
                  new Geometry[] {multiPolygon, point3D, lineString})
            });
    Polygon expectedPolygon3D =
        GEOMETRY_FACTORY.createPolygon(coordArray3d(1, 0, 2, 1, 1, 2, 2, 1, 2, 2, 0, 2, 1, 0, 2));
    LineString expectedLineString3D =
        GEOMETRY_FACTORY.createLineString(coordArray3d(1, 0, 2, 1, 1, 2, 1, 2, 2));
    Geometry actualGeometryCollection = Functions.force3D(geomCollection, 2);
    WKTWriter wktWriter3D = new WKTWriter(3);
    assertEquals(
        wktWriter3D.write(polygon3D),
        wktWriter3D.write(
            actualGeometryCollection.getGeometryN(0).getGeometryN(0).getGeometryN(0)));
    assertEquals(
        wktWriter3D.write(expectedPolygon3D),
        wktWriter3D.write(
            actualGeometryCollection.getGeometryN(0).getGeometryN(0).getGeometryN(1)));
    assertEquals(
        wktWriter3D.write(point3D),
        wktWriter3D.write(actualGeometryCollection.getGeometryN(0).getGeometryN(1)));
    assertEquals(
        wktWriter3D.write(expectedLineString3D),
        wktWriter3D.write(actualGeometryCollection.getGeometryN(0).getGeometryN(2)));
  }

  @Test
  public void force3DHybridGeomCollectionDefaultValue() {
    Polygon polygon = GEOMETRY_FACTORY.createPolygon(coordArray(1, 0, 1, 1, 2, 1, 2, 0, 1, 0));
    Polygon polygon3D =
        GEOMETRY_FACTORY.createPolygon(coordArray3d(1, 1, 1, 2, 2, 2, 3, 3, 3, 1, 1, 1));
    MultiPolygon multiPolygon =
        GEOMETRY_FACTORY.createMultiPolygon(new Polygon[] {polygon3D, polygon});
    Point point3D = GEOMETRY_FACTORY.createPoint(new Coordinate(1, 1, 1));
    LineString lineString = GEOMETRY_FACTORY.createLineString(coordArray(1, 0, 1, 1, 1, 2));
    Geometry geomCollection =
        GEOMETRY_FACTORY.createGeometryCollection(
            new Geometry[] {
              GEOMETRY_FACTORY.createGeometryCollection(
                  new Geometry[] {multiPolygon, point3D, lineString})
            });
    Polygon expectedPolygon3D =
        GEOMETRY_FACTORY.createPolygon(coordArray3d(1, 0, 0, 1, 1, 0, 2, 1, 0, 2, 0, 0, 1, 0, 0));
    LineString expectedLineString3D =
        GEOMETRY_FACTORY.createLineString(coordArray3d(1, 0, 0, 1, 1, 0, 1, 2, 0));
    Geometry actualGeometryCollection = Functions.force3D(geomCollection);
    WKTWriter wktWriter3D = new WKTWriter(3);
    assertEquals(
        wktWriter3D.write(polygon3D),
        wktWriter3D.write(
            actualGeometryCollection.getGeometryN(0).getGeometryN(0).getGeometryN(0)));
    assertEquals(
        wktWriter3D.write(expectedPolygon3D),
        wktWriter3D.write(
            actualGeometryCollection.getGeometryN(0).getGeometryN(0).getGeometryN(1)));
    assertEquals(
        wktWriter3D.write(point3D),
        wktWriter3D.write(actualGeometryCollection.getGeometryN(0).getGeometryN(1)));
    assertEquals(
        wktWriter3D.write(expectedLineString3D),
        wktWriter3D.write(actualGeometryCollection.getGeometryN(0).getGeometryN(2)));
  }

  @Test
  public void force3DMultiPolygonWithSinglePolygon() {
    // Test that a MultiPolygon with a single polygon remains a MultiPolygon after force3D
    Polygon polygon = GEOMETRY_FACTORY.createPolygon(coordArray(0, 0, 10, 0, 10, 10, 0, 10, 0, 0));
    MultiPolygon multiPolygon = GEOMETRY_FACTORY.createMultiPolygon(new Polygon[] {polygon});

    Geometry forced = Functions.force3D(multiPolygon, 5.0);

    assertTrue(forced instanceof MultiPolygon);
    assertEquals(1, ((MultiPolygon) forced).getNumGeometries());

    Polygon forcedPolygon = (Polygon) ((MultiPolygon) forced).getGeometryN(0);
    Coordinate[] coords = forcedPolygon.getCoordinates();
    for (Coordinate coord : coords) {
      assertEquals(5.0, coord.getZ(), 0.0001);
    }
  }

  @Test
  public void makeLine() {
    Point point1 = GEOMETRY_FACTORY.createPoint(new Coordinate(0, 0));
    Point point2 = GEOMETRY_FACTORY.createPoint(new Coordinate(1, 1));
    String actual = Functions.makeLine(point1, point2).toText();
    assertEquals("LINESTRING (0 0, 1 1)", actual);

    MultiPoint multiPoint1 =
        GEOMETRY_FACTORY.createMultiPointFromCoords(coordArray(0.5, 0.5, 1.0, 1.0));
    MultiPoint multiPoint2 =
        GEOMETRY_FACTORY.createMultiPointFromCoords(coordArray(0.5, 0.5, 2, 2));
    String actual2 = Functions.makeLine(multiPoint1, multiPoint2).toText();
    assertEquals("LINESTRING (0.5 0.5, 1 1, 0.5 0.5, 2 2)", actual2);

    LineString line1 = GEOMETRY_FACTORY.createLineString(coordArray(0, 0, 1, 1));
    LineString line2 = GEOMETRY_FACTORY.createLineString(coordArray(2, 2, 3, 3));
    Geometry[] geoms = new Geometry[] {line1, line2};
    String actual3 = Functions.makeLine(geoms).toText();
    assertEquals("LINESTRING (0 0, 1 1, 2 2, 3 3)", actual3);
  }

  @Test
  public void makeLine3d() {
    WKTWriter wktWriter3D = new WKTWriter(3);
    Point point1 = GEOMETRY_FACTORY.createPoint(new Coordinate(1, 1, 1));
    Point point2 = GEOMETRY_FACTORY.createPoint(new Coordinate(2, 2, 2));
    LineString actualLinestring = (LineString) Functions.makeLine(point1, point2);
    LineString expectedLineString =
        GEOMETRY_FACTORY.createLineString(coordArray3d(1, 1, 1, 2, 2, 2));
    assertEquals(wktWriter3D.write(actualLinestring), wktWriter3D.write(expectedLineString));

    MultiPoint multiPoint1 =
        GEOMETRY_FACTORY.createMultiPointFromCoords(coordArray3d(0.5, 0.5, 1, 1, 1, 1));
    MultiPoint multiPoint2 =
        GEOMETRY_FACTORY.createMultiPointFromCoords(coordArray3d(0.5, 0.5, 2, 2, 2, 2));
    actualLinestring = (LineString) Functions.makeLine(multiPoint1, multiPoint2);
    expectedLineString =
        GEOMETRY_FACTORY.createLineString(coordArray3d(0.5, 0.5, 1, 1, 1, 1, 0.5, 0.5, 2, 2, 2, 2));
    assertEquals(wktWriter3D.write(actualLinestring), wktWriter3D.write(expectedLineString));

    LineString line1 = GEOMETRY_FACTORY.createLineString(coordArray3d(0, 0, 1, 1, 1, 1));
    LineString line2 = GEOMETRY_FACTORY.createLineString(coordArray3d(2, 2, 2, 2, 3, 3));
    Geometry[] geoms = new Geometry[] {line1, line2};
    actualLinestring = (LineString) Functions.makeLine(geoms);
    expectedLineString =
        GEOMETRY_FACTORY.createLineString(coordArray3d(0, 0, 1, 1, 1, 1, 2, 2, 2, 2, 3, 3));
    assertEquals(wktWriter3D.write(actualLinestring), wktWriter3D.write(expectedLineString));
  }

  @Test
  public void makeLineWithWrongType() {
    Polygon polygon1 = GEOMETRY_FACTORY.createPolygon(coordArray(0, 0, 0, 90, 0, 0));
    Polygon polygon2 = GEOMETRY_FACTORY.createPolygon(coordArray(0, 0, 0, 10, 10, 10, 10, 0, 0, 0));

    Exception e =
        assertThrows(IllegalArgumentException.class, () -> Functions.makeLine(polygon1, polygon2));
    assertEquals(
        "ST_MakeLine only supports Point, MultiPoint and LineString geometries", e.getMessage());
  }

  @Test
  public void lineSegments() throws ParseException {
    Geometry geom = Constructors.geomFromWKT("LINESTRING (0 0, 1 1, 2 2, 3 3, 3 4)", 0);
    Geometry[] actual = Functions.lineSegments(geom, false);
    int actualSize = actual.length;
    int expectedSize = 4;
    assertEquals(expectedSize, actualSize);

    geom = Constructors.geomFromWKT("LINESTRING (0 0, 1 1)", 0);
    actual = Functions.lineSegments(geom);
    actualSize = actual.length;
    expectedSize = 1;
    assertEquals(expectedSize, actualSize);

    geom = Constructors.geomFromWKT("LINESTRING (0 0, 1 1, 2 2, 3 3, 3 4, 4 4)", 4326);
    actual = Functions.lineSegments(geom);
    actualSize = actual.length;
    expectedSize = 5;
    assertEquals(expectedSize, actualSize);

    // Check SRID
    Geometry resultCheck = actual[0];
    assertEquals(4326, resultCheck.getSRID());

    geom = GEOMETRY_FACTORY.createLineString();
    actual = Functions.lineSegments(geom);
    String actualString = Arrays.toString(actual);
    String expectedString = "[LINESTRING EMPTY]";
    assertEquals(expectedString, actualString);

    geom =
        Constructors.geomFromWKT(
            "POLYGON ((65.10498 18.625425, 62.182617 16.36231, 64.863281 16.40447, 62.006836 14.157882, 65.522461 14.008696, 65.10498 18.625425))",
            0);
    actual = Functions.lineSegments(geom, true);
    actualSize = actual.length;
    assertEquals(0, actualSize);
  }

  @Test
  public void minimumBoundingRadius() {
    Point point = GEOMETRY_FACTORY.createPoint(new Coordinate(0, 0));
    assertEquals("POINT (0 0)", Functions.minimumBoundingRadius(point).getLeft().toString());
    assertEquals(0, Functions.minimumBoundingRadius(point).getRight(), 1e-6);

    LineString line = GEOMETRY_FACTORY.createLineString(coordArray(0, 0, 0, 10));
    assertEquals("POINT (0 5)", Functions.minimumBoundingRadius(line).getLeft().toString());
    assertEquals(5, Functions.minimumBoundingRadius(line).getRight(), 1e-6);

    Polygon polygon = GEOMETRY_FACTORY.createPolygon(coordArray(0, 0, 0, 10, 10, 10, 10, 0, 0, 0));
    assertEquals("POINT (5 5)", Functions.minimumBoundingRadius(polygon).getLeft().toString());
    assertEquals(7.071067, Functions.minimumBoundingRadius(polygon).getRight(), 1e-6);
  }

  @Test
  public void minimumClearance() throws ParseException {
    Geometry geometry = Constructors.geomFromEWKT("POLYGON ((0 0, 1 0, 1 1, 0.5 3.2e-4, 0 0))");
    double actual = Functions.minimumClearance(geometry);
    double expected = 0.00032;
    assertEquals(expected, actual, FP_TOLERANCE);

    geometry =
        Constructors.geomFromEWKT(
            "POLYGON ((10 10, 20 20, 20.1 20.1, 30 25, 40 30, 50 40, 40 50, 30 45, 20 40, 10 30, 10 10))");
    actual = Functions.minimumClearance(geometry);
    expected = 0.14142135623731153;
    assertEquals(expected, actual, FP_TOLERANCE);

    geometry = Constructors.geomFromEWKT("POLYGON ((65 18, 62 16, 64.5 16, 62 14, 65 14, 65 18))");
    actual = Functions.minimumClearance(geometry);
    expected = 0.5;
    assertEquals(expected, actual, FP_TOLERANCE2);

    geometry =
        Constructors.geomFromEWKT(
            "POLYGON ((65.10498 18.625425, 62.182617 16.36231, 64.863281 16.40447, 62.006836 14.157882, 65.522461 14.008696, 65.10498 18.625425))");
    actual = Functions.minimumClearance(geometry);
    expected = 0.4407369162202361;
    assertEquals(expected, actual, FP_TOLERANCE);

    geometry = Constructors.geomFromEWKT("MULTIPOINT(10 10, 20 20)");
    actual = Functions.minimumClearance(geometry);
    expected = 14.142135623730951;
    assertEquals(expected, actual, FP_TOLERANCE);

    geometry = Constructors.geomFromEWKT("POINT(10 10)");
    actual = Functions.minimumClearance(geometry);
    expected = Double.MAX_VALUE;
    assertEquals(expected, actual, FP_TOLERANCE2);
  }

  @Test
  public void minimumClearanceLine() throws ParseException {
    Geometry geometry = Constructors.geomFromEWKT("POLYGON ((0 0, 1 0, 1 1, 0.5 3.2e-4, 0 0))");
    String actual = Functions.minimumClearanceLine(geometry).toText();
    String expected = "LINESTRING (0.5 0.00032, 0.5 0)";
    assertEquals(expected, actual);

    geometry =
        Constructors.geomFromEWKT(
            "POLYGON ((10 10, 20 20, 20.1 20.1, 30 25, 40 30, 50 40, 40 50, 30 45, 20 40, 10 30, 10 10))");
    actual = Functions.minimumClearanceLine(geometry).toText();
    expected = "LINESTRING (20 20, 20.1 20.1)";
    assertEquals(expected, actual);

    geometry = Constructors.geomFromEWKT("POLYGON ((65 18, 62 16, 64.5 16, 62 14, 65 14, 65 18))");
    actual = Functions.minimumClearanceLine(geometry).toText();
    expected = "LINESTRING (64.5 16, 65 16)";
    assertEquals(expected, actual);

    geometry =
        Constructors.geomFromEWKT(
            "POLYGON ((65.10498 18.625425, 62.182617 16.36231, 64.863281 16.40447, 62.006836 14.157882, 65.522461 14.008696, 65.10498 18.625425))");
    actual = Functions.minimumClearanceLine(geometry).toText();
    expected = "LINESTRING (64.863281 16.40447, 65.30222689577225 16.44416294526772)";
    assertEquals(expected, actual);

    geometry = Constructors.geomFromEWKT("MULTIPOINT(10 10, 20 20)");
    actual = Functions.minimumClearanceLine(geometry).toText();
    expected = "LINESTRING (20 20, 10 10)";
    assertEquals(expected, actual);

    geometry = Constructors.geomFromEWKT("POINT(10 10)");
    actual = Functions.minimumClearanceLine(geometry).toText();
    expected = "LINESTRING EMPTY";
    assertEquals(expected, actual);
  }

  @Test
  public void generatePoints() throws ParseException {
    Geometry geom = Constructors.geomFromWKT("LINESTRING(50 50,10 10,10 50)", 4326);

    Geometry actual =
        Functions.generatePoints(Functions.buffer(geom, 10, false, "endcap=round join=round"), 12);
    assertEquals(actual.getNumGeometries(), 12);

    actual =
        Functions.reducePrecision(
            Functions.generatePoints(
                Functions.buffer(geom, 10, false, "endcap=round join=round"), 5, 100),
            5);
    String expected =
        "MULTIPOINT ((40.02957 46.70645), (37.11646 37.38582), (14.2051 29.23363), (40.82533 31.47273), (28.16839 34.16338))";
    assertEquals(expected, actual.toString());
    assertEquals(4326, actual.getSRID());

    geom =
        Constructors.geomFromEWKT(
            "MULTIPOLYGON (((10 0, 10 10, 20 10, 20 0, 10 0)), ((50 0, 50 10, 70 10, 70 0, 50 0)))");
    actual = Functions.generatePoints(geom, 30);
    assertEquals(actual.getNumGeometries(), 30);

    // Deterministic when using the same seed
    Geometry first = Functions.generatePoints(geom, 10, 100);
    Geometry second = Functions.generatePoints(geom, 10, 100);
    assertEquals(first, second);

    // Deterministic when using the same random number generator
    geom = geom.buffer(10, 48);
    Random rand = new Random(100);
    Random rand2 = new Random(100);
    first = Functions.generatePoints(geom, 100, rand);
    second = Functions.generatePoints(geom, 100, rand);
    Geometry first2 = Functions.generatePoints(geom, 100, rand2);
    Geometry second2 = Functions.generatePoints(geom, 100, rand2);
    assertNotEquals(first, second);
    assertEquals(first, first2);
    assertEquals(second, second2);
  }

  @Test(timeout = 60000)
  public void generatePointsEmptyOrZeroArea() throws ParseException {
    // An empty polygon has nothing to put a point in: null, as in PostGIS
    for (String wkt : new String[] {"POLYGON EMPTY", "MULTIPOLYGON EMPTY"}) {
      Geometry empty = Constructors.geomFromWKT(wkt, 0);
      assertNull(Functions.generatePoints(empty, 3));
      assertNull(Functions.generatePoints(empty, 3, 1));
      assertNull(Functions.generatePoints(empty, 3, new Random(1)));
    }

    // A polygon with zero area has no interior either: an error, as in PostGIS, instead of a call
    // that never returns
    for (String wkt :
        new String[] {
          "POLYGON ((0 0, 1 1, 2 2, 0 0))",
          "MULTIPOLYGON (((0 0, 1 1, 2 2, 0 0)), ((5 5, 6 6, 7 7, 5 5)))"
        }) {
      Geometry flat = Constructors.geomFromWKT(wkt, 0);
      IllegalArgumentException e =
          assertThrows(IllegalArgumentException.class, () -> Functions.generatePoints(flat, 3));
      assertTrue(e.getMessage(), e.getMessage().contains("zero area"));
      assertThrows(IllegalArgumentException.class, () -> Functions.generatePoints(flat, 3, 1));
      assertThrows(
          IllegalArgumentException.class, () -> Functions.generatePoints(flat, 3, new Random(1)));
      // Asking for no points still gives an empty result
      assertEquals("MULTIPOINT EMPTY", Functions.generatePoints(flat, 0).toString());
    }

    // An empty part beside a polygon with an area is still fine
    Geometry mixed =
        Constructors.geomFromWKT("MULTIPOLYGON (EMPTY, ((0 0, 1 0, 1 1, 0 1, 0 0)))", 0);
    assertEquals(3, Functions.generatePoints(mixed, 3, 1).getNumGeometries());
  }

  @Test
  public void geometryNIsOneBased() throws ParseException {
    // PostGIS semantics: n = 1 is the first element; 0, negatives and n > N are null.
    Geometry multiPoint = geomFromWKT("MULTIPOINT ((1 1), (2 2), (3 3))", 4326);
    assertEquals("POINT (1 1)", Functions.asWKT(Functions.geometryN(multiPoint, 1)));
    assertEquals("POINT (3 3)", Functions.asWKT(Functions.geometryN(multiPoint, 3)));
    assertEquals(4326, Functions.geometryN(multiPoint, 1).getSRID());
    assertNull(Functions.geometryN(multiPoint, 0));
    assertNull(Functions.geometryN(multiPoint, -1));
    assertNull(Functions.geometryN(multiPoint, 4));

    // A non-collection is its own first geometry.
    Geometry point = geomFromWKT("POINT (1 1)", 0);
    assertEquals("POINT (1 1)", Functions.asWKT(Functions.geometryN(point, 1)));
    assertNull(Functions.geometryN(point, 0));
    assertNull(Functions.geometryN(point, 2));
  }

  @Test
  public void interiorRingNIsOneBased() throws ParseException {
    // PostGIS semantics: n = 1 is the first hole; 0, negatives and n > N are null.
    Geometry polygon =
        geomFromWKT(
            "POLYGON ((0 0, 6 0, 6 6, 0 6, 0 0), (1 1, 1 2, 2 2, 2 1, 1 1), (4 4, 4 5, 5 5, 5 4, 4 4))",
            0);
    assertEquals(
        "LINESTRING (1 1, 1 2, 2 2, 2 1, 1 1)",
        Functions.asWKT(Functions.interiorRingN(polygon, 1)));
    assertEquals(
        "LINESTRING (4 4, 4 5, 5 5, 5 4, 4 4)",
        Functions.asWKT(Functions.interiorRingN(polygon, 2)));
    assertNull(Functions.interiorRingN(polygon, 0));
    assertNull(Functions.interiorRingN(polygon, -1));
    assertNull(Functions.interiorRingN(polygon, 3));
    assertNull(Functions.interiorRingN(geomFromWKT("POINT (0 0)", 0), 1));
  }

  @Test
  public void nRingsPolygonOnlyExternal() throws Exception {
    Polygon polygon = GEOMETRY_FACTORY.createPolygon(coordArray(1, 0, 1, 1, 2, 1, 2, 0, 1, 0));
    Integer expected = 1;
    Integer actual = Functions.nRings(polygon);
    assertEquals(expected, actual);
  }

  @Test
  public void nRingsPolygonWithHoles() throws Exception {
    LinearRing shell = GEOMETRY_FACTORY.createLinearRing(coordArray(1, 0, 1, 6, 6, 6, 6, 0, 1, 0));
    LinearRing[] holes =
        new LinearRing[] {
          GEOMETRY_FACTORY.createLinearRing(coordArray(2, 1, 2, 2, 3, 2, 3, 1, 2, 1)),
          GEOMETRY_FACTORY.createLinearRing(coordArray(4, 1, 4, 2, 5, 2, 5, 1, 4, 1))
        };
    Polygon polygonWithHoles = GEOMETRY_FACTORY.createPolygon(shell, holes);
    Integer expected = 3;
    Integer actual = Functions.nRings(polygonWithHoles);
    assertEquals(expected, actual);
  }

  @Test
  public void nRingsPolygonEmpty() throws Exception {
    Polygon emptyPolygon = GEOMETRY_FACTORY.createPolygon();
    Integer expected = 0;
    Integer actual = Functions.nRings(emptyPolygon);
    assertEquals(expected, actual);
  }

  @Test
  public void nRingsMultiPolygonOnlyExternal() throws Exception {
    MultiPolygon multiPolygon =
        GEOMETRY_FACTORY.createMultiPolygon(
            new Polygon[] {
              GEOMETRY_FACTORY.createPolygon(coordArray(1, 0, 1, 1, 2, 1, 2, 0, 1, 0)),
              GEOMETRY_FACTORY.createPolygon(coordArray(5, 0, 5, 1, 7, 1, 7, 0, 5, 0))
            });
    Integer expected = 2;
    Integer actual = Functions.nRings(multiPolygon);
    assertEquals(expected, actual);
  }

  @Test
  public void nRingsMultiPolygonOnlyWithHoles() throws Exception {
    LinearRing shell1 = GEOMETRY_FACTORY.createLinearRing(coordArray(1, 0, 1, 6, 6, 6, 6, 0, 1, 0));
    LinearRing[] holes1 =
        new LinearRing[] {
          GEOMETRY_FACTORY.createLinearRing(coordArray(2, 1, 2, 2, 3, 2, 3, 1, 2, 1)),
          GEOMETRY_FACTORY.createLinearRing(coordArray(4, 1, 4, 2, 5, 2, 5, 1, 4, 1))
        };
    Polygon polygonWithHoles1 = GEOMETRY_FACTORY.createPolygon(shell1, holes1);
    LinearRing shell2 =
        GEOMETRY_FACTORY.createLinearRing(coordArray(10, 0, 10, 6, 16, 6, 16, 0, 10, 0));
    LinearRing[] holes2 =
        new LinearRing[] {
          GEOMETRY_FACTORY.createLinearRing(coordArray(12, 1, 12, 2, 13, 2, 13, 1, 12, 1)),
          GEOMETRY_FACTORY.createLinearRing(coordArray(14, 1, 14, 2, 15, 2, 15, 1, 14, 1))
        };
    Polygon polygonWithHoles2 = GEOMETRY_FACTORY.createPolygon(shell2, holes2);
    MultiPolygon multiPolygon =
        GEOMETRY_FACTORY.createMultiPolygon(new Polygon[] {polygonWithHoles1, polygonWithHoles2});
    Integer expected = 6;
    Integer actual = Functions.nRings(multiPolygon);
    assertEquals(expected, actual);
  }

  @Test
  public void nRingsMultiPolygonEmpty() throws Exception {
    MultiPolygon multiPolygon =
        GEOMETRY_FACTORY.createMultiPolygon(
            new Polygon[] {GEOMETRY_FACTORY.createPolygon(), GEOMETRY_FACTORY.createPolygon()});
    Integer expected = 0;
    Integer actual = Functions.nRings(multiPolygon);
    assertEquals(expected, actual);
  }

  @Test
  public void nRingsMultiPolygonMixed() throws Exception {
    Polygon polygon = GEOMETRY_FACTORY.createPolygon(coordArray(1, 0, 1, 1, 2, 1, 2, 0, 1, 0));
    LinearRing shell = GEOMETRY_FACTORY.createLinearRing(coordArray(1, 0, 1, 6, 6, 6, 6, 0, 1, 0));
    LinearRing[] holes =
        new LinearRing[] {
          GEOMETRY_FACTORY.createLinearRing(coordArray(2, 1, 2, 2, 3, 2, 3, 1, 2, 1)),
          GEOMETRY_FACTORY.createLinearRing(coordArray(4, 1, 4, 2, 5, 2, 5, 1, 4, 1))
        };
    Polygon polygonWithHoles = GEOMETRY_FACTORY.createPolygon(shell, holes);
    Polygon emptyPolygon = GEOMETRY_FACTORY.createPolygon();
    MultiPolygon multiPolygon =
        GEOMETRY_FACTORY.createMultiPolygon(
            new Polygon[] {polygon, polygonWithHoles, emptyPolygon});
    Integer expected = 4;
    Integer actual = Functions.nRings(multiPolygon);
    assertEquals(expected, actual);
  }

  @Test
  public void testExpand() throws ParseException {
    Geometry geometry =
        GEOMETRY_FACTORY.createPolygon(coordArray(50, 50, 50, 80, 80, 80, 80, 50, 50, 50));
    String actual = Functions.asWKT(Functions.expand(geometry, 10, 0));
    String expected = "POLYGON ((40 50, 40 80, 90 80, 90 50, 40 50))";
    assertEquals(expected, actual);

    geometry = Constructors.geomFromWKT("POINT (10 20 1)", 4326);
    Geometry result = Functions.expand(geometry, 10);
    actual = Functions.asWKT(result);
    expected = "POLYGON Z((0 10 -9, 0 30 -9, 20 30 11, 20 10 11, 0 10 -9))";
    assertEquals(expected, actual);
    assertEquals(4326, result.getSRID());

    geometry = Constructors.geomFromWKT("LINESTRING (0 0, 1 1, 2 2)", 0);
    actual = Functions.asWKT(Functions.expand(geometry, 10, 10));
    expected = "POLYGON ((-10 -10, -10 12, 12 12, 12 -10, -10 -10))";
    assertEquals(expected, actual);

    geometry =
        Constructors.geomFromWKT(
            "MULTIPOLYGON (((52 68 1, 42 64 1, 66 62 2, 88 64 2, 85 68 2, 72 70 1, 52 68 1)), ((50 50 2, 50 80 2, 80 80 3, 80 50 2, 50 50 2)))",
            4326);
    actual = Functions.asWKT(Functions.expand(geometry, 10.5, 2, 5));
    expected = "POLYGON Z((31.5 48 -4, 31.5 82 -4, 98.5 82 8, 98.5 48 8, 31.5 48 -4))";
    assertEquals(expected, actual);

    geometry = Constructors.geomFromWKT("MULTIPOINT((10 20 1), (20 30 2))", 0);
    actual = Functions.asWKT(Functions.expand(geometry, 9.5, 3.5));
    expected = "POLYGON Z((0.5 16.5 1, 0.5 33.5 1, 29.5 33.5 2, 29.5 16.5 2, 0.5 16.5 1))";
    assertEquals(expected, actual);

    geometry =
        Constructors.geomFromWKT(
            "MULTILINESTRING ((1 0 4, 2 0 4, 4 0 4),(1 0 4, 2 0 4, 4 0 4))", 0);
    actual = Functions.asWKT(Functions.expand(geometry, 0));
    expected = "POLYGON Z((1 0 4, 1 0 4, 4 0 4, 4 0 4, 1 0 4))";
    assertEquals(expected, actual);

    geometry =
        Constructors.geomFromWKT(
            "GEOMETRYCOLLECTION (POINT (10 10),LINESTRING (20 20, 30 30),POLYGON ((25 25, 35 35, 35 35, 25 25)),MULTIPOINT (30 30, 40 40),MULTILINESTRING ((40 40, 50 50), (45 45, 55 55)),MULTIPOLYGON (((50 50, 60 60, 60 60, 50 50)), ((55 55, 65 65, 65 65, 55 55))))",
            1234);
    result = Functions.expand(geometry, 10);
    actual = Functions.asWKT(result);
    expected = "POLYGON ((0 0, 0 75, 75 75, 75 0, 0 0))";
    assertEquals(expected, actual);
    assertEquals(1234, result.getSRID());

    // The function drops the M dimension
    geometry =
        Constructors.geomFromWKT("POLYGON M((50 50 1, 50 80 2, 80 80 3, 80 50 2, 50 50 1))", 0);
    actual = Functions.asWKT(Functions.expand(geometry, 0));
    expected = "POLYGON ((50 50, 50 80, 80 80, 80 50, 50 50))";
    assertEquals(expected, actual);
  }

  @Test
  public void expandZCoordinatesAreEditedOnce() {
    Geometry point = GEOMETRY_FACTORY.createPoint(new Coordinate(0, 0, 0));
    Geometry geom = Functions.translate(Functions.expand(point, 1), 10, 20, 30);
    assertEquals(
        "POLYGON Z((9 19 29, 9 21 29, 11 21 31, 11 19 31, 9 19 29))", Functions.asWKT(geom));
    assertEquals(4.0, Functions.area(geom), 0.0);
  }

  @Test
  public void testBuffer() {
    Polygon polygon =
        GEOMETRY_FACTORY.createPolygon(coordArray(50, 50, 50, 150, 150, 150, 150, 50, 50, 50));
    String actual = Functions.asWKT(Functions.reducePrecision(Functions.buffer(polygon, 15), 4));
    String expected =
        "POLYGON ((47.0736 35.2882, 44.2597 36.1418, 41.6664 37.528, 39.3934 39.3934, 37.528 41.6664, 36.1418 44.2597, 35.2882 47.0736, 35 50, 35 150, 35.2882 152.9264, 36.1418 155.7403, 37.528 158.3336, 39.3934 160.6066, 41.6664 162.472, 44.2597 163.8582, 47.0736 164.7118, 50 165, 150 165, 152.9264 164.7118, 155.7403 163.8582, 158.3336 162.472, 160.6066 160.6066, 162.472 158.3336, 163.8582 155.7403, 164.7118 152.9264, 165 150, 165 50, 164.7118 47.0736, 163.8582 44.2597, 162.472 41.6664, 160.6066 39.3934, 158.3336 37.528, 155.7403 36.1418, 152.9264 35.2882, 150 35, 50 35, 47.0736 35.2882))";
    assertEquals(expected, actual);

    LineString lineString = GEOMETRY_FACTORY.createLineString(coordArray(0, 0, 50, 70, 100, 100));
    actual =
        Functions.asWKT(
            Functions.reducePrecision(Functions.buffer(lineString, 10, false, "side=left"), 4));
    expected =
        "POLYGON ((50 70, 0 0, -8.1373 5.8124, 41.8627 75.8124, 43.2167 77.3476, 44.855 78.5749, 94.855 108.5749, 100 100, 50 70))";
    assertEquals(expected, actual);

    lineString = GEOMETRY_FACTORY.createLineString(coordArray(0, 0, 50, 70, 70, -3));
    actual =
        Functions.asWKT(
            Functions.reducePrecision(Functions.buffer(lineString, 10, false, "endcap=square"), 4));
    expected =
        "POLYGON ((43.2156 77.3465, 44.8523 78.5733, 46.7044 79.4413, 48.6944 79.9144, 50.739 79.9727, 52.7527 79.6137, 54.6512 78.8525, 56.3552 77.7209, 57.7932 76.2663, 58.9052 74.5495, 59.6446 72.6424, 79.6446 -0.3576, 82.2869 -10.0022, 62.9978 -15.2869, 45.9128 47.0733, 8.1373 -5.8124, 2.325 -13.9497, -13.9497 -2.325, 41.8627 75.8124, 43.2156 77.3465))";
    assertEquals(expected, actual);

    Point point = GEOMETRY_FACTORY.createPoint(new Coordinate(100, 90));
    actual =
        Functions.asWKT(
            Functions.reducePrecision(Functions.buffer(point, 10, false, "quad_segs=2"), 4));
    expected =
        "POLYGON ((107.0711 82.9289, 100 80, 92.9289 82.9289, 90 90, 92.9289 97.0711, 100 100, 107.0711 97.0711, 110 90, 107.0711 82.9289))";
    assertEquals(expected, actual);

    // Using reducePrecision in the following tests modified the geometries coordinates the
    // coordinates causing the comparison to fail,
    // so we just compare for exact match with postgis output
    actual = Functions.asWKT(Functions.buffer(lineString, 10, false, "side=right endcap=flat"));
    expected =
        "POLYGON ((0 0, 50 70, 70 -3, 60.35541713163109 -5.642351470786002, 45.912786454208465 47.0732505018066, 8.137334712067348 -5.812381937190963, 0 0))";
    assertEquals(expected, actual);

    actual = Functions.asWKT(Functions.buffer(lineString, 5, false, "side=both endcap=square"));
    expected =
        "POLYGON ((45.93133264396633 72.90619096859548, 46.607775042289525 73.6732560265092, 47.42614312881237 74.2866374708669, 48.35219759000809 74.72067232686456, 49.34719367328685 74.9572012163925, 50.36950221028991 74.9863281196278, 51.37635131988457 74.80683440990555, 52.32561592057597 74.4262298392609, 53.17758018177616 73.86043834148188, 53.896599175569165 73.13313179820986, 54.452590207913495 72.27473964233116, 54.82229143418446 71.321175735393, 74.82229143418445 -1.6788242646069989, 76.14346716957745 -6.501115698791454, 66.49888430120855 -9.143467169577455, 47.95639322710423 58.5366252509033, 4.068667356033674 -2.9061909685954816, 1.162476387438193 -6.974858324629158, -6.974858324629155 -1.1624763874381943, 45.93133264396633 72.90619096859548))";
    assertGeometryEquals(expected, actual);
  }

  @Test
  public void testBufferSRID() throws ParseException {
    Geometry geom = geomFromWKT("POINT (10 20)", 3857);
    Geometry buffered = Functions.buffer(geom, 1);
    assertEquals(3857, buffered.getSRID());
    assertEquals(3857, buffered.getFactory().getSRID());

    geom = geomFromWKT("POINT (10 20)", 4326);
    buffered = Functions.buffer(geom, 1, true);
    assertEquals(4326, buffered.getSRID());
    assertEquals(4326, buffered.getFactory().getSRID());
  }

  @Test
  public void testSnap() throws ParseException {
    Geometry poly =
        geomFromWKT("POLYGON ((2.6 12.5, 2.6 20.0, 12.6 20.0, 12.6 12.5, 2.6 12.5 ))", 0);
    Geometry line = geomFromWKT("LINESTRING (0.5 10.7, 5.4 8.4, 10.1 10.0)", 0);
    double distance = Functions.distance(poly, line);
    String actual = Functions.asWKT(Functions.snap(poly, line, distance * 1.01));
    String expected = "POLYGON ((2.6 12.5, 2.6 20, 12.6 20, 12.6 12.5, 10.1 10, 2.6 12.5))";
    assertEquals(expected, actual);

    actual = Functions.asWKT(Functions.snap(poly, line, distance * 1.25));
    expected = "POLYGON ((0.5 10.7, 2.6 20, 12.6 20, 12.6 12.5, 10.1 10, 5.4 8.4, 0.5 10.7))";
    assertEquals(expected, actual);

    // if the tolerance is less than distance between Geometries then input Geometry will be
    // returned as is.
    actual = Functions.asWKT(Functions.snap(poly, line, distance * 0.9));
    expected = Functions.asWKT(poly);
    assertEquals(expected, actual);
  }

  @Test
  public void testSpheroidalBufferUsesLocalUtmWithUnavailableCrsProvider() throws Exception {
    // A previous transform must not let a configured provider override the internal UTM zones.
    Proj4.clearCache();
    Defs.remove("EPSG:32631");
    Defs.remove("EPSG:32756");
    AtomicInteger requests = new AtomicInteger();
    HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
    server.createContext(
        "/",
        exchange -> {
          requests.incrementAndGet();
          exchange.sendResponseHeaders(503, -1);
          exchange.close();
        });
    server.start();
    try {
      FunctionsProj4.registerUrlCrsProvider(
          "http://127.0.0.1:" + server.getAddress().getPort(), "/epsg/{code}.json", "projjson");
      Geometry paris = geomFromWKT("POINT (2.3522 48.8566)", 4326);
      Geometry sydney = geomFromWKT("POINT (151.2093 -33.8688)", 4326);
      assertEquals(3857, FunctionsProj4.transform(paris, "EPSG:3857").getSRID());
      for (Geometry point : Arrays.asList(paris, sydney)) {
        Geometry buffer = Functions.buffer(point, 1000, true);
        assertEquals(4326, buffer.getSRID());
        assertTrue(buffer.contains(point));
      }
      assertEquals(0, requests.get());
    } finally {
      FunctionsProj4.resetUrlCrsProviderForTest();
      server.stop(0);
    }
  }

  @Test
  public void testUtmBufferMatchesExtendedProjection() throws ParseException {
    // Check both local and large buffers near the edge of zone 31.
    String utm = "+proj=utm +zone=31 +datum=WGS84 +units=m";
    Geometry point = geomFromWKT("POINT (5.99 69)", 4326);
    // Compare each vertex with the non-mutating converter at both radii.
    Converter reference = Proj4.cachedConverter("EPSG:4326", utm);
    double[] xy =
        reference.forward(new double[] {point.getCoordinate().x, point.getCoordinate().y});
    Point projected = GEOMETRY_FACTORY.createPoint(new Coordinate(xy[0], xy[1]));
    for (double radius : new double[] {10000, 1000000}) {
      Coordinate[] expected = projected.buffer(radius).getCoordinates();
      Geometry actual = Functions.buffer(point, radius, true);
      Coordinate[] vertices = actual.getCoordinates();
      assertEquals(expected.length, vertices.length);
      for (int i = 0; i < vertices.length; i++) {
        double[] lonLat = reference.inverse(new double[] {expected[i].x, expected[i].y});
        assertEquals(lonLat[0], vertices[i].x, 0);
        assertEquals(lonLat[1], vertices[i].y, 0);
      }
      assertEquals(4326, actual.getFactory().getSRID());
    }
  }

  @Test
  public void testBufferSpheroidalPolar() throws ParseException {
    // PROJ reference latitudes 1 km poleward along the central meridians of EPSG:3574 and 3409.
    Geometry north = Functions.buffer(geomFromWKT("POINT (-40 80)", 4326), 1000, true);
    Geometry south = Functions.buffer(geomFromWKT("POINT (0 -80)", 4326), 1000, true);
    assertEquals(80.0089899373, north.getEnvelopeInternal().getMaxY(), 1e-8);
    assertEquals(-80.0090272145, south.getEnvelopeInternal().getMinY(), 1e-8);
  }

  @Test
  public void testBufferSpheroidal() throws ParseException {
    Geometry polygon1 =
        GEOMETRY_FACTORY.createPolygon(
            coordArray(
                16.2500, 48.2500, 16.3500, 48.2500, 16.3500, 48.2000, 16.2500, 48.2000, 16.2500,
                48.2500));
    Geometry polygon2 = geomFromWKT("POLYGON((-120 30, -80 30, -80 50, -120 50, -120 30))", 4269);
    Geometry point1 = geomFromWKT("POINT(-180 60)", 4269);
    Geometry linestring1 =
        geomFromEWKT("LINESTRING(-91.185 30.4505, -91.187 30.452, -91.189 30.4535)");
    Geometry polygon3 = geomFromWKT("POLYGON((-120 30, -80 30, -80 50, -120 50, -120 30))", 4269);
    Geometry linestring2 = geomFromEWKT("LINESTRING(0.05 15, -0.05 15)");

    // Geometries crossing dateline
    Geometry linestring3 = geomFromEWKT("LINESTRING(179.95 15, -179.95 15)");
    Geometry polygon4 = geomFromEWKT("POLYGON((179 -15, 179 15, -179 15, -179 -15, 179 -15))");
    Geometry polygon5 = geomFromEWKT("POLYGON((178 -10, 178 10, -178 10, -178 -10, 178 -10))");

    Geometry result1 = Functions.buffer(polygon1, 100, true);
    Geometry result2 = Functions.buffer(polygon2, 1000, true);
    Geometry result3 = Functions.buffer(point1, 100, true);
    Geometry result4 = Functions.buffer(linestring1, 10, true);
    Geometry result5 = Functions.buffer(polygon3, 10000, true);
    Geometry result6 = Functions.buffer(linestring2, 10000, true);

    // Geometries crossing dateline
    Geometry result7 = Functions.buffer(linestring3, 1000000, true);
    Geometry result8 = Functions.buffer(polygon4, 100, true);
    Geometry result9 = Functions.buffer(polygon5, 1000000, true);

    Geometry expected1 =
        geomFromEWKT(
            "POLYGON ((16.248653057837092 48.24999999781262, 16.24867891451385 48.25017542568975, 16.24875549793627 48.25034411793438, 16.24887986793391 48.25049959710696, 16.249047249310912 48.25063589306856, 16.249251215157546 48.250747772240985, 16.249483933612066 48.25083093858835, 16.249736468600165 48.250882198599385, 16.249999123001867 48.25089958393145, 16.35000087730807 48.25089956809054, 16.35026352923699 48.250882182692266, 16.350516061632444 48.250830922668115, 16.35074877731957 48.25074775640202, 16.350952740192536 48.250635877460866, 16.351120118386593 48.25049958194538, 16.351244485020548 48.25034410350243, 16.35132106495956 48.25017541233756, 16.351346918125614 48.24999998594946, 16.351345606585333 48.199999998284284, 16.351319726848168 48.19982442741669, 16.351243088946557 48.19965560959, 16.351118640921797 48.19950003769327, 16.350951169518318 48.19936369511042, 16.350747116034892 48.19925182561274, 16.350514328568078 48.19916873170147, 16.350261760179283 48.199117609152964, 16.34999912459177 48.19910042412578, 16.25000087573864 48.19910040825405, 16.24973823767017 48.199117593214716, 16.249485666681007 48.199168715750886, 16.249252876439694 48.19925180974529, 16.24904881997628 48.199363679477166, 16.248881345384483 48.199500022510115, 16.248756893991796 48.199655595141486, 16.24868025260387 48.199824414053964, 16.2486543693546 48.19999998641755, 16.248653057837092 48.24999999781262))");
    Geometry expected2 =
        geomFromEWKT(
            "POLYGON ((-120.00898315284118 29.999999999999467, -120.00898315284118 49.999999999988724, -120.00881054407824 50.001129625613444, -120.0082993510474 50.002215815187945, -120.00746921861013 50.003216831381316, -120.00635204829044 50.00409421217581, -120.0049907723172 50.004814247955025, -120.00343770376273 50.00534927578318, -120.00175252618048 50.00567874131385, -119.99999999999999 50.005789987696524, -80 50.005789987696524, -79.9982474738195 50.00567874131385, -79.99656229623727 50.00534927578318, -79.99500922768277 50.004814247955025, -79.99364795170956 50.00409421217581, -79.99253078138989 50.003216831381316, -79.99170064895262 50.002215815187945, -79.99118945592176 50.001129625613444, -79.99101684715882 49.999999999988724, -79.99101684715882 29.999999999999467, -79.99118945592176 29.998474584401656, -79.99170064895262 29.997007767335376, -79.99253078138989 29.995655921596196, -79.99364795170956 29.994471003601635, -79.99500922768277 29.99349855586065, -79.99656229623727 29.99277595576926, -79.9982474738195 29.99233097818683, -80 29.992180727189663, -119.99999999999999 29.992180727189663, -120.00175252618048 29.99233097818683, -120.00343770376273 29.99277595576926, -120.0049907723172 29.99349855586065, -120.00635204829044 29.994471003601635, -120.00746921861013 29.995655921596196, -120.0082993510474 29.997007767335376, -120.00881054407824 29.998474584401656, -120.00898315284118 29.999999999999467))");
    Geometry expected3 =
        geomFromEWKT(
            "POLYGON ((-179.9982096288439 59.99995928994206, -179.9982598922349 59.99978513613418, -179.99837702566958 59.99961923978765, -179.99855652694714 59.99946797603053, -179.998791497433 59.99933715760413, -179.99907290724568 59.999231811518854, -179.9993899422849 59.99915598591007, -179.99973041976276 59.99911259450936, 179.9999187437241 59.999103304702594, 179.99957102955173 59.99912847347155, 179.99923979915093 59.999187133678575, 179.99893778069153 59.999277031220146, 179.99867658007233 59.99939471162435, 179.99846623498902 59.99953565276752, 179.9983148292063 59.99969443861621, 179.99822818185396 59.999864967323326, 179.9982096236965 60.00004068568767, 179.99825986898801 60.00021484097138, 179.99837698785996 60.00038074040053, 179.99855648032874 60.00053200837772, 179.99879144910062 60.00066283151926, 179.99907286455522 60.00076818209686, 179.9993899117333 60.00084401129125, 179.9997304059989 60.000887404824965, -179.99991873860708 60.00089669498742, -179.99957100633523 60.000871524742664, -179.9992397613717 60.000812861453035, -179.9989377341035 60.000722959691345, -179.99867653177037 60.00060527457202, -179.99846619232903 60.00046432893652, -179.99831479868513 60.000305539502236, -179.99822816812048 60.00013500866213, -179.9982096288439 59.99995928994206))");
    Geometry expected4 =
        geomFromEWKT(
            "POLYGON ((-91.18706814560424 30.451931798138848, -91.18906814731041 30.453431798551634, -91.18908219577726 30.453444627150773, -91.1890930855116 30.4534595836974, -91.18910039802604 30.453476093420573, -91.18910385230312 30.453493521861454, -91.18910331559482 30.453511199255043, -91.1890988085245 30.4535284462689, -91.18909050429437 30.453544600109474, -91.18907872203003 30.453559039992996, -91.18906391451668 30.453571211001968, -91.18904665079899 30.453580645410415, -91.18902759431288 30.453586980658557, -91.18900747739012 30.453589973285787, -91.18898707311482 30.453589508286903, -91.18896716561396 30.453585603531685, -91.18894851992349 30.453578409078172, -91.18893185258821 30.453568201405897, -91.18693185327697 30.45206820105564, -91.18493185405761 30.450568200774196, -91.18491780618592 30.450555372061554, -91.18490691698157 30.450540415431583, -91.18489960490953 30.450523905659963, -91.18489615096698 30.450506477208492, -91.18489668788492 30.450488799843015, -91.18490119502782 30.450471552894637, -91.18490949918679 30.450455399153434, -91.18492128123634 30.450440959397913, -91.18493608839827 30.450428788538883, -91.18495335164187 30.45041935429472, -91.1849724075514 30.45041301921735, -91.18499252382057 30.450410026759716, -91.18501292739447 30.450410491920046, -91.18503283417732 30.45041439682263, -91.18505147916453 30.450421591404723, -91.18506814584102 30.450431799183303, -91.18706814560424 30.451931798138848))");
    Geometry expected5 =
        geomFromEWKT(
            "POLYGON ((-120.08983152841193 29.999999999999467, -120.08983152841193 49.999999999988724, -120.08810544078257 50.011295055219406, -120.082993510474 50.02215353087995, -120.07469218610126 50.03215857448533, -120.06352048290445 50.040926345154375, -120.04990772317231 50.048120665845154, -120.03437703762728 50.05346582623596, -120.01752526180509 50.05675706193107, -119.99999999999999 50.057868324959486, -80 50.057868324959486, -79.98247473819491 50.05675706193107, -79.96562296237272 50.05346582623596, -79.95009227682765 50.048120665845154, -79.93647951709555 50.040926345154375, -79.92530781389875 50.03215857448533, -79.91700648952599 50.02215353087995, -79.91189455921744 50.011295055219406, -79.91016847158805 49.999999999988724, -79.91016847158805 29.999999999999467, -79.91189455921744 29.984744778413628, -79.91700648952599 29.970073573592575, -79.92530781389875 29.956550575939833, -79.93647951709555 29.944696041120597, -79.95009227682765 29.934966209460505, -79.96562296237272 29.927735669848445, -79.98247473819491 29.92328286155486, -80 29.92177928675603, -119.99999999999999 29.92177928675603, -120.01752526180509 29.92328286155486, -120.03437703762728 29.927735669848445, -120.04990772317231 29.934966209460505, -120.06352048290445 29.944696041120597, -120.07469218610126 29.956550575939833, -120.082993510474 29.970073573592575, -120.08810544078257 29.984744778413628, -120.08983152841193 29.999999999999467))");
    Geometry expected6 =
        geomFromEWKT(
            "POLYGON ((-0.0499827380800979 14.90970764615526, -0.0680979441919658 14.911439289332314, -0.0855181036092048 14.916572765433372, -0.1015745790932317 14.924910889089798, -0.1156509498611482 14.936133480337729, -0.1272066059871122 14.949809631917493, -0.1357974717923214 14.965414213210906, -0.1410930699533803 14.982347984759812, -0.1428892711961725 14.9999605602647, -0.1411162325232574 15.017575343788987, -0.1358412050267848 15.034515492689351, -0.1272660846886664 15.050129914661689, -0.1157197795798512 15.063818302233363, -0.101645667253286 15.07505424080832, -0.0855846090787039 15.083405496399754, -0.068154165764569 15.088550694439519, -0.0500248124892859 15.090291738028835, 0.0500174017959422 15.0902994910598, 0.0681488768495457 15.08856105434859, 0.0855824246963393 15.08341775106032, 0.1016472676386697 15.075067339333813, 0.1157254254859488 15.06383098366898, 0.1272755583302725 15.050140871793444, 0.1358538186573691 15.034523547105394, 0.1411309042551145 15.017579606456339, 0.1429046575925539 14.999960553897546, 0.1411077364057122 14.982343709853023, 0.1358100760363371 14.965406147948107, 0.1272160681615492 14.949798665976873, 0.1156565845591405 14.936120792425546, 0.1015761705812689 14.9248977863495, 0.0855159139181673 14.916560508451733, 0.0680926538252635 14.911428928455091, 0.0499753291173759 14.909699892939221, -0.0499827380800979 14.90970764615526))");
    Geometry expected7 =
        geomFromEWKT(
            "POLYGON ((-179.908607846266 24.025403116254306, -177.99876698499668 23.825660822056278, -176.1851748144233 23.267372220454533, -174.54862792786022 22.380090414241554, -173.15522797402008 21.20765453023379, -172.05367901642606 19.803908497939666, -171.27542809803106 18.22850022788734, -170.83670228698406 16.543486102335997, -170.7412636921777 14.811036901560918, -170.9829095910743 13.092142713348924, -171.5471495735382 11.445952123266512, -172.41190582467604 9.929276420592164, -173.54741832839647 8.595821727211286, -174.91577148479777 7.494852554680671, -176.47058207976102 6.669211334615649, -178.157376393358 6.152879352694568, -179.9150124655878 5.968498588196282, 179.9878642700213 5.967715967762297, 178.22454996382154 6.1243064565567416, 176.52190735292885 6.617190677478861, 174.94354089208682 7.427303247307942, 173.5475157235323 8.522934832546376, 172.38432738193248 9.861905503007021, 171.4959038990676 11.393986435009106, 170.9153886431351 13.063103234007537, 170.66721922346738 14.80905645479948, 170.76695775874103 16.568760623485606, 171.22043647400534 18.277247812024235, 172.02203612722943 19.86884329704546, 173.1522881340142 21.278955415388584, 174.5754355707626 22.446796923405344, 176.2379815998183 23.319060447498003, 178.06938085914476 23.854152382752126, 179.98566424517946 24.026184454399257, -179.908607846266 24.025403116254306))");
    Geometry expected8 =
        geomFromEWKT(
            "POLYGON ((178.9999957907089 -15.000903596473622, 178.99981605472888 -15.000885740363822, 178.9996432665321 -15.000834429161598, 178.99948395250945 -15.000751600936063, 178.99934413010374 -15.000640384187193, 178.999229080519 -15.000504979676391, 178.99914314924223 -15.00035050175554, 178.99908958191227 -15.000182785188626, 178.99907040173593 -15.000008164763253, 178.99907040173593 15.000008164763253, 178.99908958191227 15.000182785188626, 178.99914314924223 15.00035050175554, 178.999229080519 15.000504979676391, 178.99934413010374 15.000640384187193, 178.99948395250945 15.000751600936063, 178.9996432665321 15.000834429161598, 178.99981605472888 15.000885740363822, 178.9999957907089 15.000903596473622, -178.99999579488448 15.000902045906788, -178.99981328322758 15.000883609256881, -178.9996380712079 15.000830628745314, -178.9994770086097 15.000745175629842, -178.99933639202962 15.000630590654932, -178.99922171871367 15.000491353441594, -178.99913747164914 15.000332907354343, -178.9990869443138 15.000161446693122, -178.9990721119315 14.999983674530355, -178.9990721119315 -14.999983674530355, -178.9990869443138 -15.000161446693122, -178.99913747164914 -15.000332907354343, -178.99922171871367 -15.000491353441594, -178.99933639202962 -15.000630590654932, -178.9994770086097 -15.000745175629842, -178.9996380712079 -15.000830628745314, -178.99981328322758 -15.000883609256881, -178.99999579488448 -15.000902045906788, 178.9999957907089 -15.000903596473622))");
    Geometry expected9 =
        geomFromEWKT(
            "POLYGON ((177.9549995416554 -19.040094935317835, 176.11434781653608 -18.85284309323023, 174.35693335915332 -18.312833546632955, 172.75892069701706 -17.445729285603573, 171.38477758716215 -16.29151182562638, 170.28436137749944 -14.900872725390832, 169.49233786416985 -13.331457888391856, 169.02929359537578 -11.64464082255408, 168.9036172802648 -9.903154239380708, 168.9036172802648 9.903154239380708, 169.02929359537578 11.644640822554088, 169.49233786416985 13.331457888391858, 170.28436137749944 14.900872725390835, 171.38477758716215 16.291511825626383, 172.75892069701706 17.445729285603576, 174.35693335915332 18.31283354663296, 176.11434781653608 18.85284309323023, 177.9549995416554 19.040094935317835, -177.87900985512576 19.007598545952018, -176.03054595864288 18.788450939408023, -174.2789941686595 18.21455302093928, -172.69957660725598 17.31634002547884, -171.35403397135434 16.137635031716854, -170.28849568727753 14.731558908748932, -169.53373124250396 13.156632392026058, -169.1069396813116 11.47370649042299, -169.01406048680477 9.743956042208017, -169.01406048680477 -9.743956042208017, -169.1069396813116 -11.47370649042299, -169.53373124250396 -13.156632392026058, -170.28849568727753 -14.731558908748932, -171.35403397135434 -16.137635031716854, -172.69957660725598 -17.31634002547884, -174.2789941686595 -18.21455302093928, -176.03054595864288 -18.788450939408023, -177.87900985512576 -19.007598545952018, 177.9549995416554 -19.040094935317835))");

    Geometry postgis_result1 =
        geomFromEWKT(
            "POLYGON((16.24865305783681 48.249999997812985,16.248678914513565 48.250175425690124,16.248755497935985 48.250344117934766,16.248879867933624 48.25049959710733,16.249047249310628 48.25063589306893,16.249251215157262 48.25074777224136,16.24948393361178 48.25083093858872,16.24973646859988 48.25088219859975,16.249999123001583 48.25089958393185,16.35000087730765 48.25089956809112,16.35026352923657 48.25088218269285,16.350516061632025 48.2508309226687,16.35074877731915 48.2507477564026,16.35095274019212 48.25063587746145,16.351120118386177 48.250499581945974,16.35124448502013 48.250344103503025,16.351321064959144 48.25017541233815,16.3513469181252 48.24999998595004,16.351345606584914 48.19999999828486,16.35131972684775 48.19982442741726,16.351243088946138 48.19965560959058,16.351118640921378 48.19950003769385,16.3509511695179 48.199363695110996,16.350747116034473 48.19925182561332,16.350514328567655 48.19916873170203,16.35026176017886 48.19911760915353,16.34999912459135 48.19910042412636,16.250000875738355 48.19910040825441,16.249738237669884 48.19911759321507,16.249485666680723 48.19916871575125,16.24925287643941 48.199251809745654,16.249048819975993 48.19936367947753,16.2488813453842 48.199500022510485,16.248756893991516 48.19965559514185,16.248680252603585 48.199824414054326,16.248654369354316 48.199999986417914,16.24865305783681 48.249999997812985))");
    Geometry postgis_result2 =
        geomFromEWKT(
            "POLYGON((-120.00898315284118 29.999999999999993,-120.00898315284118 49.99999999999999,-120.00881054407824 50.00112962562472,-120.0082993510474 50.00221581519921,-120.00746921861011 50.003216831392564,-120.00635204829044 50.004094212187034,-120.00499077231723 50.00481424796622,-120.00343770376273 50.00534927579437,-120.00175252618051 50.00567874132504,-119.99999999999999 50.00578998770771,-80 50.00578998770771,-79.99824747381949 50.00567874132504,-79.99656229623727 50.00534927579437,-79.99500922768276 50.00481424796622,-79.99364795170956 50.004094212187034,-79.99253078138987 50.003216831392564,-79.9917006489526 50.00221581519921,-79.99118945592174 50.00112962562472,-79.9910168471588 49.99999999999999,-79.9910168471588 29.999999999999993,-79.99118945592174 29.99847458440221,-79.9917006489526 29.997007767335962,-79.99253078138987 29.99565592159683,-79.99364795170956 29.99447100360229,-79.99500922768276 29.993498555861333,-79.99656229623727 29.992775955769954,-79.99824747381949 29.992330978187542,-80 29.992180727190387,-119.99999999999999 29.992180727190387,-120.00175252618051 29.992330978187542,-120.00343770376273 29.992775955769954,-120.00499077231723 29.993498555861333,-120.00635204829044 29.99447100360229,-120.00746921861011 29.99565592159683,-120.0082993510474 29.997007767335962,-120.00881054407824 29.99847458440221,-120.00898315284118 29.999999999999993))");
    Geometry postgis_result3 =
        geomFromEWKT(
            "POLYGON((-179.99820962883618 59.99995929000264,-179.99825989222717 59.999785136194745,-179.9983770256619 59.99961923984817,-179.99855652693947 59.99946797609105,-179.99879149742534 59.99933715766465,-179.999072907238 59.99923181157932,-179.99938994227725 59.9991559859705,-179.99973041975517 59.99911259456973,179.9999187437317 59.999103304762926,179.99957102955932 59.999128473531854,179.9992397991585 59.99918713373882,179.99893778069907 59.999277031280386,179.99867658007986 59.99939471168456,179.99846623499656 59.99953565282769,179.99831482921377 59.99969443867636,179.99822818186144 59.99986496738346,179.998209623704 60.00004068574784,179.9982598689955 60.00021484103153,179.9983769878675 60.000380740460706,179.99855648033625 60.00053200843791,179.99879144910815 60.000662831579476,179.99907286456278 60.00076818215714,179.99938991174088 60.00084401135155,179.99973040600648 60.00088740488531,-179.9999187385995 60.000896695047814,-179.99957100632759 60.00087152480308,-179.9992397613641 60.0008128615135,-179.99893773409582 60.00072295975184,-179.99867653176275 60.00060527463255,-179.99846619232136 60.00046432899707,-179.99831479867737 60.00030553956281,-179.99822816811277 60.000135008722694,-179.99820962883618 59.99995929000264))");

    Geometry postgis_result4 =
        geomFromEWKT(
            "POLYGON((-91.18706814560713 30.45193179814003,-91.1890681473133 30.453431798552806,-91.18908219578012 30.453444627151963,-91.18909308551447 30.453459583698564,-91.18910039802891 30.453476093421752,-91.18910385230598 30.453493521862622,-91.1891033155977 30.453511199256216,-91.18909880852735 30.453528446270074,-91.18909050429724 30.453544600110646,-91.18907872203292 30.453559039994175,-91.18906391451956 30.453571211003144,-91.18904665080186 30.453580645411602,-91.18902759431575 30.453586980659722,-91.189007477393 30.45358997328696,-91.1889870731177 30.453589508288072,-91.18896716561683 30.45358560353286,-91.18894851992636 30.453578409079352,-91.18893185259108 30.453568201407066,-91.18693185325601 30.45206820103894,-91.1849318540605 30.450568200775386,-91.18491780618884 30.450555372062745,-91.18490691698447 30.450540415432766,-91.18489960491243 30.45052390566114,-91.18489615096986 30.450506477209665,-91.18489668788781 30.450488799844198,-91.1849011950307 30.45047155289582,-91.18490949918969 30.45045539915463,-91.18492128123923 30.450440959399103,-91.18493608840117 30.45042878854006,-91.18495335164478 30.45041935429591,-91.18497240755428 30.450413019218534,-91.18499252382345 30.450410026760903,-91.18501292739734 30.450410491921236,-91.1850328341802 30.450414396823803,-91.18505147916741 30.450421591405906,-91.1850681458439 30.450431799184482,-91.18706814560713 30.45193179814003))");
    Geometry postgis_result5 =
        geomFromEWKT(
            "POLYGON((-120.08983152841193 29.999999999999993,-120.08983152841193 49.99999999999999,-120.08810544078257 50.011295055230505,-120.082993510474 50.02215353089088,-120.07469218610122 50.032158574496115,-120.06352048290445 50.040926345165026,-120.04990772317234 50.04812066585569,-120.03437703762728 50.0534658262464,-120.01752526180509 50.05675706194147,-119.99999999999999 50.05786832496988,-80 50.05786832496988,-79.98247473819491 50.05675706194147,-79.9656229623727 50.0534658262464,-79.95009227682766 50.04812066585569,-79.93647951709556 50.040926345165026,-79.92530781389875 50.032158574496115,-79.91700648952599 50.02215353089088,-79.91189455921743 50.011295055230505,-79.91016847158805 49.99999999999999,-79.91016847158805 29.999999999999993,-79.91189455921743 29.984744778414523,-79.91700648952599 29.970073573593833,-79.92530781389875 29.956550575941442,-79.93647951709556 29.944696041122494,-79.95009227682766 29.934966209462644,-79.9656229623727 29.927735669850765,-79.98247473819491 29.923282861557286,-80 29.921779286758486,-119.99999999999999 29.921779286758486,-120.01752526180509 29.923282861557286,-120.03437703762728 29.927735669850765,-120.04990772317234 29.934966209462644,-120.06352048290445 29.944696041122494,-120.07469218610122 29.956550575941442,-120.082993510474 29.970073573593833,-120.08810544078257 29.984744778414523,-120.08983152841193 29.999999999999993))");

    assertEquals(4326, Functions.getSRID(result1));
    assertEquals(1.0, intersectionOverUnion(expected1, result1), IOU_TOLERANCE);
    assertEquals(1.0, intersectionOverUnion(postgis_result1, result1), IOU_TOLERANCE);

    assertEquals(4269, Functions.getSRID(result2));
    assertEquals(1.0, intersectionOverUnion(expected2, result2), IOU_TOLERANCE);
    assertEquals(1.0, intersectionOverUnion(postgis_result2, result2), IOU_TOLERANCE);

    // Note tolerance for error higher for points due to algorithmic differences
    assertEquals(4269, Functions.getSRID(result3));
    assertEquals(1.0, intersectionOverUnion(expected3, result3), 1e-4);
    assertEquals(1.0, intersectionOverUnion(postgis_result3, result3), 1e-4);

    assertEquals(4326, Functions.getSRID(result4));
    assertEquals(1.0, intersectionOverUnion(expected4, result4), IOU_TOLERANCE);
    assertEquals(1.0, intersectionOverUnion(postgis_result4, result4), IOU_TOLERANCE);

    assertEquals(4269, Functions.getSRID(result5));
    assertEquals(1.0, intersectionOverUnion(expected5, result5), IOU_TOLERANCE);
    assertEquals(1.0, intersectionOverUnion(postgis_result5, result5), IOU_TOLERANCE);

    assertEquals(4326, Functions.getSRID(result6));
    assertEquals(1.0, intersectionOverUnion(expected6, result6), IOU_TOLERANCE);

    assertEquals(4326, Functions.getSRID(result6));
    assertEquals(1.0, intersectionOverUnion(expected7, result7), IOU_TOLERANCE);

    assertEquals(4326, Functions.getSRID(result6));
    assertEquals(1.0, intersectionOverUnion(expected8, result8), IOU_TOLERANCE);

    assertEquals(4326, Functions.getSRID(result6));
    assertEquals(1.0, intersectionOverUnion(expected9, result9), IOU_TOLERANCE);
  }

  @Test
  public void testShiftLongitude() throws ParseException {
    Geometry point = geomFromWKT("POINT(-175 10)", 4230);
    Geometry linestring1 = geomFromEWKT("LINESTRING(179 10, -179 10)");
    Geometry linestring2 = geomFromEWKT("LINESTRING(179 10, 181 10)");
    Geometry polygon = geomFromEWKT("POLYGON((179 10, -179 10, -179 20, 179 20, 179 10))");
    Geometry multiPoint = geomFromEWKT("MULTIPOINT((179 10), (-179 10))");
    Geometry multiLineString = geomFromEWKT("MULTILINESTRING((179 10, -179 10), (179 20, 181 20))");
    Geometry multiPolygon =
        geomFromEWKT(
            "MULTIPOLYGON(((179 10, -179 10, -179 20, 179 20, 179 10)), ((-185 10, -185 20, -175 20, -175 10, -185 10)))");
    Geometry geomCollection =
        geomFromEWKT("GEOMETRYCOLLECTION(POINT(190 10), LINESTRING(179 10, -179 10))");

    Geometry expected1 = geomFromWKT("POINT (185 10)", 4230);
    Geometry expected2 = geomFromEWKT("LINESTRING (179 10, 181 10)");
    Geometry expected3 = geomFromEWKT("LINESTRING (179 10, -179 10)");
    Geometry expected4 = geomFromEWKT("POLYGON ((179 10, 181 10, 181 20, 179 20, 179 10))");
    Geometry expected5 = geomFromEWKT("MULTIPOINT ((179 10), (181 10))");
    Geometry expected6 = geomFromEWKT("MULTILINESTRING ((179 10, 181 10), (179 20, -179 20))");
    Geometry expected7 =
        geomFromEWKT(
            "MULTIPOLYGON (((179 10, 181 10, 181 20, 179 20, 179 10)), ((175 10, 175 20, 185 20, 185 10, 175 10)))");
    Geometry expected8 =
        geomFromEWKT("GEOMETRYCOLLECTION (POINT (-170 10), LINESTRING (179 10, 181 10))");

    assertEquals(expected1, Functions.shiftLongitude(point));
    assertEquals(expected2, Functions.shiftLongitude(linestring1));
    assertEquals(expected3, Functions.shiftLongitude(linestring2));
    assertEquals(expected4, Functions.shiftLongitude(polygon));
    assertEquals(expected5, Functions.shiftLongitude(multiPoint));
    assertEquals(expected6, Functions.shiftLongitude(multiLineString));
    assertEquals(expected7, Functions.shiftLongitude(multiPolygon));
    assertEquals(expected8, Functions.shiftLongitude(geomCollection));
  }

  @Test
  public void testBestSRID() throws ParseException {
    int[][] testCases_special = {
      {0, -70, 3409}, // EPSG:3409 (Antarctic Polar Stereographic)
      {0, 70, 3574}, // EPSG:3575 (North Pole LAEA Alaska)
      // Special cases
      {-180, 60, 32660},
      {180, 60, 32660},
      {-180, -60, 32760},
      {180, -60, 32760},
    };

    // Number of UTM zones
    int numZones = (177 - (-177)) / 6 + 1;
    int numZonesSouth = (177 - (-177)) / 6 + 1;

    int[][] testCases_UTMNorth = new int[numZones][3];
    int[][] testCases_UTMSouth = new int[numZonesSouth][3];

    int indexNorth = 0;
    int northernLat = 60; // Latitude for Northern Hemisphere UTM zones
    for (int lon = -177, epsg = 32601; lon <= 177; lon += 6, epsg++) {
      testCases_UTMNorth[indexNorth][0] = lon; // Longitude
      testCases_UTMNorth[indexNorth][1] = northernLat; // Latitude
      testCases_UTMNorth[indexNorth][2] = epsg; // EPSG code
      indexNorth++;
    }

    int indexSouth = 0;
    int southernLat = -60; // Latitude for Southern Hemisphere UTM zones
    for (int lon = -177, epsg = 32701; lon <= 177; lon += 6, epsg++) {
      testCases_UTMSouth[indexSouth][0] = lon; // Longitude
      testCases_UTMSouth[indexSouth][1] = southernLat; // Latitude
      testCases_UTMSouth[indexSouth][2] = epsg; // EPSG code
      indexSouth++;
    }

    for (int[] testCase : testCases_special) {
      Geometry geom = GEOMETRY_FACTORY.createPoint(new Coordinate(testCase[0], testCase[1]));
      int actualEPSG = Functions.bestSRID(geom);
      int expectedEPSG = testCase[2];
      assertEquals(
          "Failed at coordinates (" + testCase[0] + ", " + testCase[1] + ")",
          expectedEPSG,
          actualEPSG);
    }

    for (int[] testCase : testCases_UTMNorth) {
      Geometry geom = GEOMETRY_FACTORY.createPoint(new Coordinate(testCase[0], testCase[1]));
      int actualEPSG = Functions.bestSRID(geom);
      int expectedEPSG = testCase[2];
      assertEquals(
          "Failed at coordinates (" + testCase[0] + ", " + testCase[1] + ")",
          expectedEPSG,
          actualEPSG);
    }

    for (int[] testCase : testCases_UTMSouth) {
      Geometry geom = GEOMETRY_FACTORY.createPoint(new Coordinate(testCase[0], testCase[1]));
      int actualEPSG = Functions.bestSRID(geom);
      int expectedEPSG = testCase[2];
      assertEquals(
          "Failed at coordinates (" + testCase[0] + ", " + testCase[1] + ")",
          expectedEPSG,
          actualEPSG);
    }

    // Large geometry that does not fit into UTM or polar categories
    Geometry geom =
        GEOMETRY_FACTORY.createPolygon(
            new Coordinate[] {
              new Coordinate(-160, -40),
              new Coordinate(-160, 40),
              new Coordinate(160, 40),
              new Coordinate(160, -40),
              new Coordinate(-160, -40)
            });
    int expectedEPSG = 3395; // EPSG code for World Mercator
    int actualEPSG = Functions.bestSRID(geom);

    assertEquals(
        "Expected World Mercator projection for wide range geometry", expectedEPSG, actualEPSG);
  }

  @Test
  public void testBestSRIDNearSouthPole() throws ParseException {
    int actualEPSG =
        Functions.bestSRID(
            geomFromWKT("LINESTRING (-179.9999994 -82.42408, -157.330902 -85.0511284)", 4326));

    assertEquals(
        "Expected South Pole Lambert Azimuthal Equal Area projection near the south pole",
        Spheroid.EPSG_SOUTH_LAMBERT,
        actualEPSG);
  }

  @Test
  public void testBestSRIDPartsOnBothSidesOfDateLine() throws ParseException {
    // a polygon cut at the date line, the way GeoJSON (RFC 7946) writes one that crosses it
    Geometry polygon =
        geomFromWKT(
            "MULTIPOLYGON (((177 -19, 180 -19, 180 -16, 177 -16, 177 -19)), ((-180 -19, -178 -19, -178 -16, -180 -16, -180 -19)))",
            4326);
    assertEquals(32760, Functions.bestSRID(polygon));
    assertEquals(
        32660, Functions.bestSRID(geomFromWKT("MULTIPOINT ((179.5 17), (-179.5 17))", 4326)));
    // most of it lies east of the date line, in zone 1
    assertEquals(
        32601,
        Functions.bestSRID(
            geomFromWKT("MULTILINESTRING ((179.5 10, 180 10), (-180 10, -176 10))", 4326)));
    // too wide for a UTM zone
    Geometry widePolygon =
        geomFromWKT(
            "MULTIPOLYGON (((170 0, 180 0, 180 10, 170 10, 170 0)), ((-180 0, -170 0, -170 10, -180 10, -180 0)))",
            4326);
    assertEquals(Spheroid.EPSG_WORLD_MERCATOR, Functions.bestSRID(widePolygon));
  }

  @Test
  public void testBestSRIDRoundTheGlobe() throws ParseException {
    assertEquals(
        Spheroid.EPSG_WORLD_MERCATOR,
        Functions.bestSRID(geomFromWKT("LINESTRING (-179 0, -90 0, 0 0, 90 0, 179 0)", 4326)));
    assertEquals(
        Spheroid.EPSG_WORLD_MERCATOR,
        Functions.bestSRID(geomFromWKT("MULTIPOINT ((-178 40), (0 40), (178 40))", 4326)));
  }

  @Test
  public void testBufferSpheroidalPartsOnBothSidesOfDateLine() throws ParseException {
    Geometry drawnAcross =
        geomFromWKT("POLYGON ((177 -19, -178 -19, -178 -16, 177 -16, 177 -19))", 4326);
    Geometry cutAtDateLine =
        geomFromWKT(
            "MULTIPOLYGON (((177 -19, 180 -19, 180 -16, 177 -16, 177 -19)), ((-180 -19, -178 -19, -178 -16, -180 -16, -180 -19)))",
            4326);

    // compare with longitudes from 0 to 360, where both results are in one piece
    Envelope expected =
        Functions.shiftLongitude(Functions.buffer(drawnAcross, 1000, true)).getEnvelopeInternal();
    Envelope actual =
        Functions.shiftLongitude(Functions.buffer(cutAtDateLine, 1000, true)).getEnvelopeInternal();

    assertEquals(expected.getMinX(), actual.getMinX(), 1e-5);
    assertEquals(expected.getMaxX(), actual.getMaxX(), 1e-5);
    assertEquals(expected.getMinY(), actual.getMinY(), 1e-5);
    assertEquals(expected.getMaxY(), actual.getMaxY(), 1e-5);
  }

  @Test
  public void nRingsUnsupported() {
    LineString lineString =
        GEOMETRY_FACTORY.createLineString(coordArray3d(0, 1, 1, 1, 2, 1, 1, 2, 2));
    String expected =
        "Unsupported geometry type: "
            + "LineString"
            + ", only Polygon or MultiPolygon geometries are supported.";
    Exception e = assertThrows(IllegalArgumentException.class, () -> Functions.nRings(lineString));
    assertEquals(expected, e.getMessage());
  }

  @Test
  public void translateEmptyObjectNoDeltaZ() {
    LineString emptyLineString = GEOMETRY_FACTORY.createLineString();
    String expected = emptyLineString.toText();
    String actual = Functions.translate(emptyLineString, 1, 1).toText();
    assertEquals(expected, actual);
  }

  @Test
  public void translateEmptyObjectDeltaZ() {
    LineString emptyLineString = GEOMETRY_FACTORY.createLineString();
    String expected = emptyLineString.toText();
    String actual = Functions.translate(emptyLineString, 1, 3, 2).toText();
    assertEquals(expected, actual);
  }

  @Test
  public void translate2DGeomNoDeltaZ() {
    Polygon polygon = GEOMETRY_FACTORY.createPolygon(coordArray(1, 0, 1, 1, 2, 1, 2, 0, 1, 0));
    String expected =
        GEOMETRY_FACTORY.createPolygon(coordArray(2, 4, 2, 5, 3, 5, 3, 4, 2, 4)).toText();
    String actual = Functions.translate(polygon, 1, 4).toText();
    assertEquals(expected, actual);
  }

  @Test
  public void translate2DGeomDeltaZ() {
    Polygon polygon = GEOMETRY_FACTORY.createPolygon(coordArray(1, 0, 1, 1, 2, 1, 2, 0, 1, 0));
    String expected =
        GEOMETRY_FACTORY.createPolygon(coordArray(2, 3, 2, 4, 3, 4, 3, 3, 2, 3)).toText();
    String actual = Functions.translate(polygon, 1, 3, 2).toText();
    assertEquals(expected, actual);
  }

  @Test
  public void translate3DGeomNoDeltaZ() {
    WKTWriter wktWriter = new WKTWriter(3);
    Polygon polygon =
        GEOMETRY_FACTORY.createPolygon(coordArray3d(1, 0, 1, 1, 1, 1, 2, 1, 1, 2, 0, 1, 1, 0, 1));
    Polygon expectedPolygon =
        GEOMETRY_FACTORY.createPolygon(coordArray3d(2, 5, 1, 2, 6, 1, 3, 6, 1, 3, 5, 1, 2, 5, 1));
    assertEquals(
        wktWriter.write(expectedPolygon), wktWriter.write(Functions.translate(polygon, 1, 5)));
  }

  @Test
  public void translate3DGeomDeltaZ() {
    WKTWriter wktWriter = new WKTWriter(3);
    Polygon polygon =
        GEOMETRY_FACTORY.createPolygon(coordArray3d(1, 0, 1, 1, 1, 1, 2, 1, 1, 2, 0, 1, 1, 0, 1));
    Polygon expectedPolygon =
        GEOMETRY_FACTORY.createPolygon(coordArray3d(2, 2, 4, 2, 3, 4, 3, 3, 4, 3, 2, 4, 2, 2, 4));
    assertEquals(
        wktWriter.write(expectedPolygon), wktWriter.write(Functions.translate(polygon, 1, 2, 3)));
  }

  @Test
  public void translateHybridGeomCollectionNoDeltaZ() {
    Polygon polygon = GEOMETRY_FACTORY.createPolygon(coordArray(1, 0, 1, 1, 2, 1, 2, 0, 1, 0));
    Polygon polygon3D =
        GEOMETRY_FACTORY.createPolygon(coordArray3d(1, 0, 1, 2, 0, 2, 2, 1, 2, 1, 0, 1));
    MultiPolygon multiPolygon =
        GEOMETRY_FACTORY.createMultiPolygon(new Polygon[] {polygon3D, polygon});
    Point point3D = GEOMETRY_FACTORY.createPoint(new Coordinate(1, 1, 1));
    LineString emptyLineString = GEOMETRY_FACTORY.createLineString();
    Geometry geomCollection =
        GEOMETRY_FACTORY.createGeometryCollection(
            new Geometry[] {
              GEOMETRY_FACTORY.createGeometryCollection(
                  new Geometry[] {multiPolygon, point3D, emptyLineString})
            });
    Polygon expectedPolygon =
        GEOMETRY_FACTORY.createPolygon(coordArray(2, 2, 2, 3, 3, 3, 3, 2, 2, 2));
    Polygon expectedPolygon3D =
        GEOMETRY_FACTORY.createPolygon(coordArray3d(2, 2, 1, 3, 2, 2, 3, 3, 2, 2, 2, 1));
    Point expectedPoint3D = GEOMETRY_FACTORY.createPoint(new Coordinate(2, 3, 1));
    WKTWriter wktWriter3D = new WKTWriter(3);
    GeometryCollection actualGeometry =
        (GeometryCollection) Functions.translate(geomCollection, 1, 2);
    assertEquals(
        wktWriter3D.write(expectedPolygon3D),
        wktWriter3D.write(actualGeometry.getGeometryN(0).getGeometryN(0).getGeometryN(0)));
    assertEquals(
        expectedPolygon.toText(),
        actualGeometry.getGeometryN(0).getGeometryN(0).getGeometryN(1).toText());
    assertEquals(
        wktWriter3D.write(expectedPoint3D),
        wktWriter3D.write(actualGeometry.getGeometryN(0).getGeometryN(1)));
    assertEquals(emptyLineString.toText(), actualGeometry.getGeometryN(0).getGeometryN(2).toText());
  }

  @Test
  public void translateHybridGeomCollectionDeltaZ() {
    Polygon polygon = GEOMETRY_FACTORY.createPolygon(coordArray(1, 0, 1, 1, 2, 1, 2, 0, 1, 0));
    Polygon polygon3D =
        GEOMETRY_FACTORY.createPolygon(coordArray3d(1, 0, 1, 2, 0, 2, 2, 1, 2, 1, 0, 1));
    MultiPolygon multiPolygon =
        GEOMETRY_FACTORY.createMultiPolygon(new Polygon[] {polygon3D, polygon});
    Point point3D = GEOMETRY_FACTORY.createPoint(new Coordinate(1, 1, 1));
    LineString emptyLineString = GEOMETRY_FACTORY.createLineString();
    Geometry geomCollection =
        GEOMETRY_FACTORY.createGeometryCollection(
            new Geometry[] {
              GEOMETRY_FACTORY.createGeometryCollection(
                  new Geometry[] {multiPolygon, point3D, emptyLineString})
            });
    Polygon expectedPolygon =
        GEOMETRY_FACTORY.createPolygon(coordArray(2, 3, 2, 4, 3, 4, 3, 3, 2, 3));
    Polygon expectedPolygon3D =
        GEOMETRY_FACTORY.createPolygon(coordArray3d(2, 3, 6, 3, 3, 7, 3, 4, 7, 2, 3, 6));
    Point expectedPoint3D = GEOMETRY_FACTORY.createPoint(new Coordinate(2, 4, 6));
    WKTWriter wktWriter3D = new WKTWriter(3);
    GeometryCollection actualGeometry =
        (GeometryCollection) Functions.translate(geomCollection, 1, 3, 5);

    assertEquals(
        wktWriter3D.write(expectedPolygon3D),
        wktWriter3D.write(actualGeometry.getGeometryN(0).getGeometryN(0).getGeometryN(0)));
    assertEquals(
        expectedPolygon.toText(),
        actualGeometry.getGeometryN(0).getGeometryN(0).getGeometryN(1).toText());
    assertEquals(
        wktWriter3D.write(expectedPoint3D),
        wktWriter3D.write(actualGeometry.getGeometryN(0).getGeometryN(1)));
    assertEquals(emptyLineString.toText(), actualGeometry.getGeometryN(0).getGeometryN(2).toText());
  }

  @Test
  public void testFrechetGeom2D() {
    LineString lineString1 = GEOMETRY_FACTORY.createLineString(coordArray(0, 0, 100, 0));
    LineString lineString2 = GEOMETRY_FACTORY.createLineString(coordArray(0, 0, 50, 50, 100, 0));
    double expected = 70.7106781186548;
    double actual = Functions.frechetDistance(lineString1, lineString2);
    assertEquals(expected, actual, 1e-9);
  }

  @Test
  public void testFrechetGeom3D() {
    LineString lineString =
        GEOMETRY_FACTORY.createLineString(coordArray3d(1, 0, 1, 2, 2, 2, 3, 3, 3));
    Polygon polygon =
        GEOMETRY_FACTORY.createPolygon(coordArray3d(1, 0, 0, 1, 1, 1, 2, 1, 1, 1, 0, 0));
    double expected = 3.605551275463989;
    double actual = Functions.frechetDistance(lineString, polygon);
    assertEquals(expected, actual, 1e-9);
  }

  @Test
  public void testFrechetGeomCollection() {
    Geometry point = GEOMETRY_FACTORY.createPoint(new Coordinate(1, 2));
    Geometry lineString1 = GEOMETRY_FACTORY.createLineString(coordArray(2, 2, 3, 3, 4, 4));
    Geometry lineString2 = GEOMETRY_FACTORY.createLineString(coordArray(-1, -1, -4, -4, -10, -10));
    Geometry geometryCollection =
        GEOMETRY_FACTORY.createGeometryCollection(new Geometry[] {point, lineString1, lineString2});
    Polygon polygon = GEOMETRY_FACTORY.createPolygon(coordArray(1, 0, 1, 1, 2, 1, 2, 0, 1, 0));
    double expected = 14.866068747318506;
    double actual = Functions.frechetDistance(polygon, geometryCollection);
    assertEquals(expected, actual, 1e-9);
  }

  @Test
  public void testFrechetGeomEmpty() {
    Polygon p1 = GEOMETRY_FACTORY.createPolygon(coordArray(1, 0, 1, 1, 2, 1, 2, 0, 1, 0));
    LineString emptyPoint = GEOMETRY_FACTORY.createLineString();
    Double actual = Functions.frechetDistance(p1, emptyPoint);
    assertNull(actual);
  }

  @Test
  public void boundingDiagonalGeom2D() {
    Polygon polygon =
        GEOMETRY_FACTORY.createPolygon(coordArray(1, 0, 1, 1, 2, 1, 2, 2, 2, 0, 1, 0));
    String expected = "LINESTRING (1 0, 2 2)";
    String actual = Functions.boundingDiagonal(polygon).toText();
    assertEquals(expected, actual);
  }

  @Test
  public void boundingDiagonalGeom3D() {
    Polygon polygon =
        GEOMETRY_FACTORY.createPolygon(coordArray3d(1, 0, 1, 3, 2, 2, 2, 4, 5, 1, 1, 1, 1, 0, 1));
    WKTWriter wktWriter = new WKTWriter(3);
    String expected = "LINESTRING Z(1 0 1, 3 4 5)";
    String actual = wktWriter.write(Functions.boundingDiagonal(polygon));
    assertEquals(expected, actual);
  }

  @Test
  public void boundingDiagonalGeomEmpty() {
    LineString emptyLineString = GEOMETRY_FACTORY.createLineString();
    String expected = "LINESTRING EMPTY";
    String actual = Functions.boundingDiagonal(emptyLineString).toText();
    assertEquals(expected, actual);
  }

  @Test
  public void boundingDiagonalGeomCollection2D() {
    Polygon polygon1 =
        GEOMETRY_FACTORY.createPolygon(coordArray(1, 1, 1, -1, 2, 2, 2, 9, 9, 1, 1, 1));
    Polygon polygon2 = GEOMETRY_FACTORY.createPolygon(coordArray(5, 5, 4, 4, 2, 2, 5, 5));
    MultiPolygon multiPolygon =
        GEOMETRY_FACTORY.createMultiPolygon(new Polygon[] {polygon1, polygon2});
    LineString lineString = GEOMETRY_FACTORY.createLineString(coordArray(2, 2, 3, 3));
    Point point = GEOMETRY_FACTORY.createPoint(new Coordinate(-1, 0));
    Geometry geometryCollection =
        GEOMETRY_FACTORY.createGeometryCollection(new Geometry[] {multiPolygon, lineString, point});
    String expected = "LINESTRING (-1 -1, 9 9)";
    String actual = Functions.boundingDiagonal(geometryCollection).toText();
    assertEquals(expected, actual);
  }

  @Test
  public void boundingDiagonalGeomCollection3D() {
    Polygon polygon1 =
        GEOMETRY_FACTORY.createPolygon(
            coordArray3d(1, 1, 4, 1, -1, 6, 2, 2, 4, 2, 9, 4, 9, 1, 0, 1, 1, 4));
    Polygon polygon2 =
        GEOMETRY_FACTORY.createPolygon(coordArray3d(5, 5, 1, 4, 4, 1, 2, 2, 2, 5, 5, 1));
    MultiPolygon multiPolygon =
        GEOMETRY_FACTORY.createMultiPolygon(new Polygon[] {polygon1, polygon2});
    LineString lineString = GEOMETRY_FACTORY.createLineString(coordArray3d(2, 2, 9, 3, 3, -5));
    Point point = GEOMETRY_FACTORY.createPoint(new Coordinate(-1, 9, 1));
    Geometry geometryCollection =
        GEOMETRY_FACTORY.createGeometryCollection(new Geometry[] {multiPolygon, lineString, point});
    String expected = "LINESTRING Z(-1 -1 -5, 9 9 9)";
    WKTWriter wktWriter = new WKTWriter(3);
    String actual = wktWriter.write(Functions.boundingDiagonal(geometryCollection));
    assertEquals(expected, actual);
  }

  @Test
  public void boundingDiagonalKeepsMeasures() throws ParseException {
    Geometry xym = Constructors.geomFromWKT("LINESTRING M (0 0 30, 5 5 10, 10 0 20)", 4326);
    Geometry diagonal = Functions.boundingDiagonal(xym);
    assertEquals("LINESTRING M(0 0 10, 10 5 30)", new WKTWriter(4).write(diagonal));
    assertEquals(4326, diagonal.getSRID());

    Geometry xyzm = Constructors.geomFromWKT("LINESTRING ZM (0 0 7 30, 5 5 9 10, 10 0 8 20)", 0);
    assertEquals(
        "LINESTRING ZM(0 0 7 10, 10 5 9 30)",
        new WKTWriter(4).write(Functions.boundingDiagonal(xyzm)));
  }

  @Test
  public void boundingDiagonalSingleVertex() {
    Point point = GEOMETRY_FACTORY.createPoint(new Coordinate(10, 5));
    String expected = "LINESTRING (10 5, 10 5)";
    String actual = Functions.boundingDiagonal(point).toText();
    assertEquals(expected, actual);
  }

  @Test
  public void azimuthNorth() {
    Point a = GEOMETRY_FACTORY.createPoint(new Coordinate(0, 0));
    Point b = GEOMETRY_FACTORY.createPoint(new Coordinate(0, 1));
    Double result = Functions.azimuth(a, b);
    assertNotNull(result);
    assertEquals(0.0, result, 1e-9);
  }

  @Test
  public void azimuthSouth() {
    Point a = GEOMETRY_FACTORY.createPoint(new Coordinate(0, 25));
    Point b = GEOMETRY_FACTORY.createPoint(new Coordinate(0, 0));
    Double result = Functions.azimuth(a, b);
    assertNotNull(result);
    assertEquals(Math.PI, result, 1e-9);
  }

  @Test
  public void azimuthIdenticalPoints() {
    Point a = GEOMETRY_FACTORY.createPoint(new Coordinate(0, 25));
    Point b = GEOMETRY_FACTORY.createPoint(new Coordinate(0, 25));
    Double result = Functions.azimuth(a, b);
    assertNull(result);
  }

  @Test
  public void azimuthEmptyGeometry() {
    Point point = GEOMETRY_FACTORY.createPoint(new Coordinate(1, 1));
    Geometry[] empties = {
      GEOMETRY_FACTORY.createPoint(),
      GEOMETRY_FACTORY.createMultiPoint(),
      GEOMETRY_FACTORY.createLineString()
    };
    for (Geometry empty : empties) {
      assertNull(Functions.azimuth(empty, point));
      assertNull(Functions.azimuth(point, empty));
      for (Geometry otherEmpty : empties) {
        assertNull(Functions.azimuth(empty, otherEmpty));
      }
    }
  }

  @Test
  public void boundsEmptyGeometryReturnsNull() {
    Geometry emptyPoint = GEOMETRY_FACTORY.createPoint();
    assertNull(Functions.xMin(emptyPoint));
    assertNull(Functions.xMax(emptyPoint));
    assertNull(Functions.yMin(emptyPoint));
    assertNull(Functions.yMax(emptyPoint));

    Geometry emptyPolygon = GEOMETRY_FACTORY.createPolygon();
    assertNull(Functions.xMin(emptyPolygon));
    assertNull(Functions.xMax(emptyPolygon));
    assertNull(Functions.yMin(emptyPolygon));
    assertNull(Functions.yMax(emptyPolygon));

    Geometry emptyLineString = GEOMETRY_FACTORY.createLineString();
    assertNull(Functions.xMin(emptyLineString));
    assertNull(Functions.xMax(emptyLineString));
    assertNull(Functions.yMin(emptyLineString));
    assertNull(Functions.yMax(emptyLineString));
  }

  @Test
  public void boundsNonEmptyGeometry() throws ParseException {
    Geometry polygon = Constructors.geomFromWKT("POLYGON ((-1 -11, 0 10, 1 11, 2 12, -1 -11))", 0);
    assertEquals(-1.0, Functions.xMin(polygon), 1e-9);
    assertEquals(2.0, Functions.xMax(polygon), 1e-9);
    assertEquals(-11.0, Functions.yMin(polygon), 1e-9);
    assertEquals(12.0, Functions.yMax(polygon), 1e-9);
  }

  @Test
  public void angleFourPoints() {
    Point start1 = GEOMETRY_FACTORY.createPoint(new Coordinate(0, 0));
    Point end1 = GEOMETRY_FACTORY.createPoint(new Coordinate(1, 1));
    Point start2 = GEOMETRY_FACTORY.createPoint(new Coordinate(1, 0));
    Point end2 = GEOMETRY_FACTORY.createPoint(new Coordinate(6, 2));

    double expected = 0.4048917862850834;
    double expectedDegrees = 23.198590513648185;
    double reverseExpectedDegrees = 336.8014094863518;
    double reverseExpected = 5.878293520894503;

    double actualPointsFour = Functions.angle(start1, end1, start2, end2);
    double actualPointsFourDegrees = Functions.degrees(actualPointsFour);
    double actualPointsFourReverse = Functions.angle(start2, end2, start1, end1);
    double actualPointsFourReverseDegrees = Functions.degrees(actualPointsFourReverse);

    assertEquals(expected, actualPointsFour, 1e-9);
    assertEquals(expectedDegrees, actualPointsFourDegrees, 1e-9);
    assertEquals(reverseExpected, actualPointsFourReverse, 1e-9);
    assertEquals(reverseExpectedDegrees, actualPointsFourReverseDegrees, 1e-9);
  }

  @Test
  public void angleFourPoints3D() {
    Point start1 = GEOMETRY_FACTORY.createPoint(new Coordinate(0, 0, 4));
    Point end1 = GEOMETRY_FACTORY.createPoint(new Coordinate(1, 1, 5));
    Point start2 = GEOMETRY_FACTORY.createPoint(new Coordinate(1, 0, 9));
    Point end2 = GEOMETRY_FACTORY.createPoint(new Coordinate(6, 2, 2));

    double expected = 0.4048917862850834;
    double expectedDegrees = 23.198590513648185;
    double reverseExpectedDegrees = 336.8014094863518;
    double reverseExpected = 5.878293520894503;

    double actualPointsFour = Functions.angle(start1, end1, start2, end2);
    double actualPointsFourDegrees = Functions.degrees(actualPointsFour);
    double actualPointsFourReverse = Functions.angle(start2, end2, start1, end1);
    double actualPointsFourReverseDegrees = Functions.degrees(actualPointsFourReverse);

    assertEquals(expected, actualPointsFour, 1e-9);
    assertEquals(expectedDegrees, actualPointsFourDegrees, 1e-9);
    assertEquals(reverseExpected, actualPointsFourReverse, 1e-9);
    assertEquals(reverseExpectedDegrees, actualPointsFourReverseDegrees, 1e-9);
  }

  @Test
  public void angleThreePoints() {
    Point point1 = GEOMETRY_FACTORY.createPoint(new Coordinate(1, 1));
    Point point2 = GEOMETRY_FACTORY.createPoint(new Coordinate(0, 0));
    Point point3 = GEOMETRY_FACTORY.createPoint(new Coordinate(3, 2));

    double expected = 0.19739555984988044;
    double expectedDegrees = 11.309932474020195;

    double actualPointsThree = Functions.angle(point1, point2, point3);
    double actualPointsThreeDegrees = Functions.degrees(actualPointsThree);

    assertEquals(expected, actualPointsThree, 1e-9);
    assertEquals(expectedDegrees, actualPointsThreeDegrees, 1e-9);
  }

  @Test
  public void angleTwoLineStrings() {
    LineString lineString1 = GEOMETRY_FACTORY.createLineString(coordArray(0, 0, 1, 1));
    LineString lineString2 = GEOMETRY_FACTORY.createLineString(coordArray(0, 0, 3, 2));

    double expected = 0.19739555984988044;
    double expectedDegrees = 11.309932474020195;
    double reverseExpected = 6.085789747329706;
    double reverseExpectedDegrees = 348.69006752597977;

    double actualLineString = Functions.angle(lineString1, lineString2);
    double actualLineStringReverse = Functions.angle(lineString2, lineString1);
    double actualLineStringDegrees = Functions.degrees(actualLineString);
    double actualLineStringReverseDegrees = Functions.degrees(actualLineStringReverse);

    assertEquals(expected, actualLineString, 1e-9);
    assertEquals(reverseExpected, actualLineStringReverse, 1e-9);
    assertEquals(expectedDegrees, actualLineStringDegrees, 1e-9);
    assertEquals(reverseExpectedDegrees, actualLineStringReverseDegrees, 1e-9);
  }

  @Test
  public void angleInvalidEmptyGeom() {
    Point point1 = GEOMETRY_FACTORY.createPoint(new Coordinate(3, 5));
    Point point2 = GEOMETRY_FACTORY.createPoint();
    Point point3 = GEOMETRY_FACTORY.createPoint(new Coordinate(1, 1));

    Exception e =
        assertThrows(IllegalArgumentException.class, () -> Functions.angle(point1, point2, point3));
    assertEquals("ST_Angle cannot support empty geometries.", e.getMessage());
  }

  @Test
  public void angleInvalidUnsupportedGeom() {
    Point point1 = GEOMETRY_FACTORY.createPoint(new Coordinate(3, 5));
    Polygon polygon = GEOMETRY_FACTORY.createPolygon(coordArray(1, 0, 1, 1, 2, 1, 2, 0, 1, 0));
    Point point3 = GEOMETRY_FACTORY.createPoint(new Coordinate(1, 1));

    Exception e =
        assertThrows(
            IllegalArgumentException.class, () -> Functions.angle(point1, polygon, point3));
    assertEquals(
        "ST_Angle supports either only POINT or only LINESTRING geometries.", e.getMessage());
  }

  @Test
  public void isCollectionWithCollection() {
    Point[] points =
        new Point[] {
          GEOMETRY_FACTORY.createPoint(new Coordinate(5.0, 6.0)),
          GEOMETRY_FACTORY.createPoint(new Coordinate(7.0, 8.0))
        };
    GeometryCollection geometryCollection = GEOMETRY_FACTORY.createGeometryCollection(points);

    boolean actualResult = Functions.isCollection(geometryCollection);
    boolean expectedResult = true;
    assertEquals(actualResult, expectedResult);
  }

  @Test
  public void isCollectionWithOutCollection() {
    Point point = GEOMETRY_FACTORY.createPoint(new Coordinate(6.0, 6.0));

    boolean actualResult = Functions.isCollection(point);
    boolean expectedResult = false;
    assertEquals(actualResult, expectedResult);
  }

  @Test
  public void affineEmpty3D() {
    LineString emptyLineString = GEOMETRY_FACTORY.createLineString();
    String expected = emptyLineString.toText();
    String actual =
        Functions.affine(
                emptyLineString, 1.0, 1.0, 4.0, 2.0, 2.0, 4.0, 5.0, 5.0, 6.0, 3.0, 3.0, 6.0)
            .toText();
    assertEquals(expected, actual);
  }

  @Test
  public void affineEmpty2D() {
    LineString emptyLineString = GEOMETRY_FACTORY.createLineString();
    String expected = emptyLineString.toText();
    String actual = Functions.affine(emptyLineString, 1.0, 2.0, 3.0, 4.0, 1.0, 2.0).toText();
    assertEquals(expected, actual);
  }

  @Test
  public void affine3DGeom2D() {
    LineString lineString = GEOMETRY_FACTORY.createLineString(coordArray(1, 0, 1, 1, 1, 2));
    String expected = GEOMETRY_FACTORY.createLineString(coordArray(4, 5, 5, 7, 6, 9)).toText();
    String actual =
        Functions.affine(lineString, 1.0, 1.0, 4.0, 2.0, 2.0, 4.0, 5.0, 5.0, 6.0, 3.0, 3.0, 6.0)
            .toText();
    assertEquals(expected, actual);
  }

  @Test
  public void affine3DGeom3D() {
    WKTWriter wktWriter = new WKTWriter(3);
    LineString lineString =
        GEOMETRY_FACTORY.createLineString(coordArray3d(1, 0, 1, 1, 1, 2, 1, 2, 2));
    String expected =
        wktWriter.write(
            GEOMETRY_FACTORY.createLineString(coordArray3d(8, 9, 17, 13, 15, 28, 14, 17, 33)));
    String actual =
        wktWriter.write(
            Functions.affine(
                lineString, 1.0, 1.0, 4.0, 2.0, 2.0, 4.0, 5.0, 5.0, 6.0, 3.0, 3.0, 6.0));
    assertEquals(expected, actual);
  }

  @Test
  public void affine3DHybridGeomCollection() {
    Point point3D = GEOMETRY_FACTORY.createPoint(new Coordinate(1, 1, 1));
    Polygon polygon1 =
        GEOMETRY_FACTORY.createPolygon(coordArray3d(1, 0, 2, 1, 1, 2, 2, 1, 2, 2, 0, 2, 1, 0, 2));
    Polygon polygon2 =
        GEOMETRY_FACTORY.createPolygon(coordArray3d(1, 0, 1, 1, 1, 1, 2, 2, 2, 1, 0, 1));
    MultiPolygon multiPolygon =
        GEOMETRY_FACTORY.createMultiPolygon(new Polygon[] {polygon1, polygon2});
    Geometry geomCollection =
        GEOMETRY_FACTORY.createGeometryCollection(
            new Geometry[] {
              GEOMETRY_FACTORY.createGeometryCollection(new Geometry[] {point3D, multiPolygon})
            });
    Geometry actualGeomCollection =
        Functions.affine(
            geomCollection, 1.0, 2.0, 1.0, 3.0, 1.0, 2.0, 3.0, 1.0, 2.0, 2.0, 3.0, 3.0);
    WKTWriter wktWriter3D = new WKTWriter(3);
    Point expectedPoint3D = GEOMETRY_FACTORY.createPoint(new Coordinate(6, 9, 9));
    Polygon expectedPolygon1 =
        GEOMETRY_FACTORY.createPolygon(
            coordArray3d(5, 10, 10, 7, 11, 11, 8, 14, 14, 6, 13, 13, 5, 10, 10));
    Polygon expectedPolygon2 =
        GEOMETRY_FACTORY.createPolygon(coordArray3d(4, 8, 8, 6, 9, 9, 10, 15, 15, 4, 8, 8));
    assertEquals(
        wktWriter3D.write(expectedPoint3D),
        wktWriter3D.write(actualGeomCollection.getGeometryN(0).getGeometryN(0)));
    assertEquals(
        wktWriter3D.write(expectedPolygon1),
        wktWriter3D.write(actualGeomCollection.getGeometryN(0).getGeometryN(1).getGeometryN(0)));
    assertEquals(
        wktWriter3D.write(expectedPolygon2),
        wktWriter3D.write(actualGeomCollection.getGeometryN(0).getGeometryN(1).getGeometryN(1)));
  }

  @Test
  public void affine2DGeom3D() {
    WKTWriter wktWriter = new WKTWriter(3);
    LineString lineString =
        GEOMETRY_FACTORY.createLineString(coordArray3d(1, 0, 1, 1, 1, 2, 1, 2, 2));
    String expected =
        wktWriter.write(
            GEOMETRY_FACTORY.createLineString(coordArray3d(6, 8, 1, 7, 11, 2, 8, 14, 2)));
    String actual = wktWriter.write(Functions.affine(lineString, 1d, 1d, 2d, 3d, 5d, 6d));
    assertEquals(expected, actual);
  }

  @Test
  public void affine2DGeom2D() {
    LineString lineString = GEOMETRY_FACTORY.createLineString(coordArray(1, 0, 1, 1, 1, 2));
    String expected = GEOMETRY_FACTORY.createLineString(coordArray(6, 8, 7, 11, 8, 14)).toText();
    String actual = Functions.affine(lineString, 1.0, 1.0, 2.0, 3.0, 5.0, 6.0).toText();
    assertEquals(expected, actual);
  }

  @Test
  public void affine2DHybridGeomCollection() {
    Point point3D = GEOMETRY_FACTORY.createPoint(new Coordinate(1, 1));
    Polygon polygon1 = GEOMETRY_FACTORY.createPolygon(coordArray(1, 0, 1, 1, 2, 1, 2, 0, 1, 0));
    Polygon polygon2 = GEOMETRY_FACTORY.createPolygon(coordArray(3, 4, 3, 5, 3, 7, 10, 7, 3, 4));
    MultiPolygon multiPolygon =
        GEOMETRY_FACTORY.createMultiPolygon(new Polygon[] {polygon1, polygon2});
    Geometry geomCollection =
        GEOMETRY_FACTORY.createGeometryCollection(
            new Geometry[] {
              GEOMETRY_FACTORY.createGeometryCollection(new Geometry[] {point3D, multiPolygon})
            });
    Geometry actualGeomCollection = Functions.affine(geomCollection, 1.0, 2.0, 1.0, 2.0, 1.0, 2.0);
    Point expectedPoint3D = GEOMETRY_FACTORY.createPoint(new Coordinate(4, 5));
    Polygon expectedPolygon1 =
        GEOMETRY_FACTORY.createPolygon(coordArray(2, 3, 4, 5, 5, 6, 3, 4, 2, 3));
    Polygon expectedPolygon2 =
        GEOMETRY_FACTORY.createPolygon(coordArray(12, 13, 14, 15, 18, 19, 25, 26, 12, 13));
    assertEquals(
        expectedPoint3D.toText(), actualGeomCollection.getGeometryN(0).getGeometryN(0).toText());
    assertEquals(
        expectedPolygon1.toText(),
        actualGeomCollection.getGeometryN(0).getGeometryN(1).getGeometryN(0).toText());
    assertEquals(
        expectedPolygon2.toText(),
        actualGeomCollection.getGeometryN(0).getGeometryN(1).getGeometryN(1).toText());
  }

  @Test
  public void geometryTypeWithMeasured2D() {
    String expected1 = "POINT";
    String actual1 =
        Functions.geometryTypeWithMeasured(GEOMETRY_FACTORY.createPoint(new Coordinate(10, 5)));
    assertEquals(expected1, actual1);

    // Create a point with measure value
    CoordinateXYM coords = new CoordinateXYM(2, 3, 4);
    Point measuredPoint = GEOMETRY_FACTORY.createPoint(coords);
    String expected2 = "POINTM";
    String actual2 = Functions.geometryTypeWithMeasured(measuredPoint);
    assertEquals(expected2, actual2);

    // Create a linestring with measure value
    CoordinateXYM[] coordsLineString =
        new CoordinateXYM[] {new CoordinateXYM(1, 2, 3), new CoordinateXYM(4, 5, 6)};
    LineString measuredLineString = GEOMETRY_FACTORY.createLineString(coordsLineString);
    String expected3 = "LINESTRINGM";
    String actual3 = Functions.geometryTypeWithMeasured(measuredLineString);
    assertEquals(expected3, actual3);

    // Create a polygon with measure value
    CoordinateXYM[] coordsPolygon =
        new CoordinateXYM[] {
          new CoordinateXYM(0, 0, 0),
          new CoordinateXYM(1, 1, 0),
          new CoordinateXYM(0, 1, 0),
          new CoordinateXYM(0, 0, 0)
        };
    Polygon measuredPolygon = GEOMETRY_FACTORY.createPolygon(coordsPolygon);
    String expected4 = "POLYGONM";
    String actual4 = Functions.geometryTypeWithMeasured(measuredPolygon);
    assertEquals(expected4, actual4);
  }

  @Test
  public void geometryTypeWithMeasured3D() {
    String expected1 = "POINT";
    String actual1 =
        Functions.geometryTypeWithMeasured(GEOMETRY_FACTORY.createPoint(new Coordinate(10, 5, 1)));
    assertEquals(expected1, actual1);

    // Create a point with measure value
    CoordinateXYZM coordsPoint = new CoordinateXYZM(2, 3, 4, 0);
    Point measuredPoint = GEOMETRY_FACTORY.createPoint(coordsPoint);
    String expected2 = "POINTM";
    String actual2 = Functions.geometryTypeWithMeasured(measuredPoint);
    assertEquals(expected2, actual2);

    // Create a linestring with measure value
    CoordinateXYZM[] coordsLineString =
        new CoordinateXYZM[] {new CoordinateXYZM(1, 2, 3, 0), new CoordinateXYZM(4, 5, 6, 0)};
    LineString measuredLineString = GEOMETRY_FACTORY.createLineString(coordsLineString);
    String expected3 = "LINESTRINGM";
    String actual3 = Functions.geometryTypeWithMeasured(measuredLineString);
    assertEquals(expected3, actual3);

    // Create a polygon with measure value
    CoordinateXYZM[] coordsPolygon =
        new CoordinateXYZM[] {
          new CoordinateXYZM(0, 0, 0, 0),
          new CoordinateXYZM(1, 1, 0, 0),
          new CoordinateXYZM(0, 1, 0, 0),
          new CoordinateXYZM(0, 0, 0, 0)
        };
    Polygon measuredPolygon = GEOMETRY_FACTORY.createPolygon(coordsPolygon);
    String expected4 = "POLYGONM";
    String actual4 = Functions.geometryTypeWithMeasured(measuredPolygon);
    assertEquals(expected4, actual4);
  }

  @Test
  public void geometryTypeWithMeasuredCollection() {
    String expected1 = "GEOMETRYCOLLECTION";
    String actual1 =
        Functions.geometryTypeWithMeasured(
            GEOMETRY_FACTORY.createGeometryCollection(
                new Geometry[] {GEOMETRY_FACTORY.createPoint(new Coordinate(10, 5))}));
    assertEquals(expected1, actual1);

    // Create a geometrycollection with measure value
    CoordinateXYM coords = new CoordinateXYM(2, 3, 4);
    Point measuredPoint = GEOMETRY_FACTORY.createPoint(coords);
    String expected2 = "GEOMETRYCOLLECTIONM";
    String actual2 =
        Functions.geometryTypeWithMeasured(
            GEOMETRY_FACTORY.createGeometryCollection(new Geometry[] {measuredPoint}));
    assertEquals(expected2, actual2);

    // Create a geometrycollection with measure value
    CoordinateXYM[] coordsLineString =
        new CoordinateXYM[] {new CoordinateXYM(1, 2, 3), new CoordinateXYM(4, 5, 6)};
    LineString measuredLineString = GEOMETRY_FACTORY.createLineString(coordsLineString);
    String expected3 = "GEOMETRYCOLLECTIONM";
    String actual3 =
        Functions.geometryTypeWithMeasured(
            GEOMETRY_FACTORY.createGeometryCollection(new Geometry[] {measuredLineString}));
    assertEquals(expected3, actual3);

    // Create a geometrycollection with measure value
    CoordinateXYM[] coordsPolygon =
        new CoordinateXYM[] {
          new CoordinateXYM(0, 0, 0),
          new CoordinateXYM(1, 1, 0),
          new CoordinateXYM(0, 1, 0),
          new CoordinateXYM(0, 0, 0)
        };
    Polygon measuredPolygon = GEOMETRY_FACTORY.createPolygon(coordsPolygon);
    String expected4 = "GEOMETRYCOLLECTIONM";
    String actual4 =
        Functions.geometryTypeWithMeasured(
            GEOMETRY_FACTORY.createGeometryCollection(new Geometry[] {measuredPolygon}));
    assertEquals(expected4, actual4);
  }

  @Test
  public void geometryTypeWithMeasuredEmpty() {
    // Regression test for GH-2390: GeometryType fails on all EMPTY geometries
    assertEquals("POINT", Functions.geometryTypeWithMeasured(GEOMETRY_FACTORY.createEmpty(0)));
    assertEquals(
        "LINESTRING", Functions.geometryTypeWithMeasured(GEOMETRY_FACTORY.createLineString()));
    assertEquals(
        "POLYGON",
        Functions.geometryTypeWithMeasured(
            GEOMETRY_FACTORY.createPolygon(GEOMETRY_FACTORY.createLinearRing())));
    assertEquals(
        "MULTIPOINT", Functions.geometryTypeWithMeasured(GEOMETRY_FACTORY.createMultiPoint()));
    assertEquals(
        "MULTILINESTRING",
        Functions.geometryTypeWithMeasured(GEOMETRY_FACTORY.createMultiLineString()));
    assertEquals(
        "MULTIPOLYGON", Functions.geometryTypeWithMeasured(GEOMETRY_FACTORY.createMultiPolygon()));
    assertEquals(
        "GEOMETRYCOLLECTION",
        Functions.geometryTypeWithMeasured(GEOMETRY_FACTORY.createGeometryCollection()));
  }

  @Test
  public void setSRIDEmptyGeometries() throws ParseException {
    // Regression test for GH-2403: SetSRID doesn't work on POLYGON EMPTY
    String[] emptyWkts = {
      "POINT EMPTY",
      "LINESTRING EMPTY",
      "POLYGON EMPTY",
      "MULTIPOINT EMPTY",
      "MULTILINESTRING EMPTY",
      "MULTIPOLYGON EMPTY",
      "GEOMETRYCOLLECTION EMPTY"
    };
    for (String wkt : emptyWkts) {
      Geometry geom = Constructors.geomFromWKT(wkt, 0);
      Geometry result = Functions.setSRID(geom, 4236);
      assertEquals("SRID should be set for " + wkt, 4236, result.getSRID());
      assertTrue("Result should be empty for " + wkt, result.isEmpty());
    }
  }

  @Test
  public void setSRIDPreservesEmptyPolygonHoles() throws ParseException {
    Polygon source =
        (Polygon) Constructors.geomFromWKT("POLYGON ((0 0, 10 0, 10 10, 0 0), EMPTY)", 100);

    Polygon result = (Polygon) Functions.setSRID(source, 4326);

    assertEquals(1, result.getNumInteriorRing());
    assertTrue(result.getInteriorRingN(0).isEmpty());
    assertEquals(source.getExteriorRing(), result.getExteriorRing());
    assertNotSame(source.getInteriorRingN(0), result.getInteriorRingN(0));
    assertGeometryTreeUsesFactory(result, result.getFactory(), 4326);
    assertEquals(100, source.getSRID());
    assertEquals(1, source.getNumInteriorRing());
  }

  @Test
  public void setSRIDCopiesEmptyPolygonWithoutMutatingInput() throws ParseException {
    Polygon source = (Polygon) Constructors.geomFromWKT("POLYGON EMPTY", 100);
    source.setUserData("source metadata");
    source.getExteriorRing().setUserData("shell metadata");

    Polygon result = (Polygon) Functions.setSRID(source, 4326);

    assertEquals(100, source.getSRID());
    assertNotSame(source, result);
    assertNotSame(source.getExteriorRing(), result.getExteriorRing());
    assertTrue(result.isEmpty());
    assertGeometryTreeUsesFactory(result, result.getFactory(), 4326);
    assertNull(result.getUserData());
    assertNull(result.getExteriorRing().getUserData());
    assertEquals("source metadata", source.getUserData());
    assertEquals("shell metadata", source.getExteriorRing().getUserData());
  }

  @Test
  public void setSRIDPreservesNestedEmptyComponentsAndCopiesStructure() {
    GeometryFactory sourceFactory =
        new GeometryFactory(new PrecisionModel(), 100, CoordinateArraySequenceFactory.instance());
    Point emptyPoint =
        sourceFactory.createPoint(sourceFactory.getCoordinateSequenceFactory().create(0, 3, 0));
    Polygon emptyPolygon =
        sourceFactory.createPolygon(
            sourceFactory.createLinearRing(
                sourceFactory.getCoordinateSequenceFactory().create(0, 4, 1)));
    Point populatedPoint = sourceFactory.createPoint(new Coordinate(1, 2));
    GeometryCollection nested =
        sourceFactory.createGeometryCollection(new Geometry[] {emptyPolygon, populatedPoint});
    GeometryCollection source =
        sourceFactory.createGeometryCollection(new Geometry[] {emptyPoint, nested});
    source.setSRID(100);
    emptyPoint.setSRID(101);
    nested.setSRID(102);
    emptyPolygon.setSRID(103);
    populatedPoint.setSRID(104);
    source.setUserData("root metadata");
    emptyPoint.setUserData("child metadata");
    nested.setUserData("nested metadata");

    GeometryCollection result = (GeometryCollection) Functions.setSRID(source, 4326);

    assertEquals(2, result.getNumGeometries());
    assertEquals(2, result.getGeometryN(1).getNumGeometries());
    assertGeometryTreeUsesFactory(result, result.getFactory(), 4326);
    assertNull(result.getUserData());
    assertNull(result.getGeometryN(0).getUserData());
    assertNull(result.getGeometryN(1).getUserData());
    assertEquals(3, ((Point) result.getGeometryN(0)).getCoordinateSequence().getDimension());
    assertEquals(
        4,
        ((Polygon) result.getGeometryN(1).getGeometryN(0))
            .getExteriorRing()
            .getCoordinateSequence()
            .getDimension());
    assertEquals(
        1,
        ((Polygon) result.getGeometryN(1).getGeometryN(0))
            .getExteriorRing()
            .getCoordinateSequence()
            .getMeasures());
    assertNotSame(source, result);
    assertNotSame(source.getGeometryN(0), result.getGeometryN(0));
    Point resultPoint = (Point) result.getGeometryN(1).getGeometryN(1);
    resultPoint.getCoordinateSequence().setOrdinate(0, 0, 9);
    assertEquals(1, populatedPoint.getX(), 0);
    assertEquals(100, source.getSRID());
    assertEquals(101, emptyPoint.getSRID());
    assertEquals(102, nested.getSRID());
    assertEquals(103, emptyPolygon.getSRID());
    assertEquals(104, populatedPoint.getSRID());
    assertEquals("root metadata", source.getUserData());
    assertEquals("child metadata", emptyPoint.getUserData());
    assertEquals("nested metadata", nested.getUserData());
  }

  @Test
  public void setSRIDPreservesPackedCoordinateSequenceFactoryAndEmptyLayouts() {
    GeometryFactory sourceFactory =
        new GeometryFactory(
            new PrecisionModel(), 7, PackedCoordinateSequenceFactory.DOUBLE_FACTORY);
    Point emptyXym =
        sourceFactory.createPoint(sourceFactory.getCoordinateSequenceFactory().create(0, 3, 1));
    LineString emptyXyz =
        sourceFactory.createLineString(
            sourceFactory.getCoordinateSequenceFactory().create(0, 3, 0));
    LinearRing emptyXyzmShell =
        sourceFactory.createLinearRing(
            sourceFactory.getCoordinateSequenceFactory().create(0, 4, 1));
    GeometryCollection source =
        sourceFactory.createGeometryCollection(
            new Geometry[] {
              sourceFactory.createMultiPoint(new Point[] {emptyXym}),
              sourceFactory.createMultiLineString(new LineString[] {emptyXyz}),
              sourceFactory.createMultiPolygon(
                  new Polygon[] {sourceFactory.createPolygon(emptyXyzmShell)})
            });

    GeometryCollection result = (GeometryCollection) Functions.setSRID(source, 3857);

    assertSame(
        PackedCoordinateSequenceFactory.DOUBLE_FACTORY,
        result.getFactory().getCoordinateSequenceFactory());
    assertEquals(1, result.getGeometryN(0).getNumGeometries());
    assertEquals(1, result.getGeometryN(1).getNumGeometries());
    assertEquals(1, result.getGeometryN(2).getNumGeometries());
    CoordinateSequence pointSequence =
        ((Point) result.getGeometryN(0).getGeometryN(0)).getCoordinateSequence();
    CoordinateSequence lineSequence =
        ((LineString) result.getGeometryN(1).getGeometryN(0)).getCoordinateSequence();
    CoordinateSequence shellSequence =
        ((Polygon) result.getGeometryN(2).getGeometryN(0))
            .getExteriorRing()
            .getCoordinateSequence();
    assertEquals(3, pointSequence.getDimension());
    assertEquals(1, pointSequence.getMeasures());
    assertEquals(3, lineSequence.getDimension());
    assertEquals(0, lineSequence.getMeasures());
    assertEquals(4, shellSequence.getDimension());
    assertEquals(1, shellSequence.getMeasures());
    assertGeometryTreeUsesFactory(result, result.getFactory(), 3857);
    assertEquals(7, source.getFactory().getSRID());
  }

  private static void assertGeometryTreeUsesFactory(
      Geometry geometry, GeometryFactory factory, int srid) {
    assertSame(factory, geometry.getFactory());
    assertEquals(srid, geometry.getSRID());
    assertEquals(srid, geometry.getFactory().getSRID());
    for (int i = 0; i < geometry.getNumGeometries(); i++) {
      Geometry child = geometry.getGeometryN(i);
      if (child != geometry) assertGeometryTreeUsesFactory(child, factory, srid);
    }
    if (geometry instanceof Polygon) {
      Polygon polygon = (Polygon) geometry;
      assertGeometryTreeUsesFactory(polygon.getExteriorRing(), factory, srid);
      for (int i = 0; i < polygon.getNumInteriorRing(); i++)
        assertGeometryTreeUsesFactory(polygon.getInteriorRingN(i), factory, srid);
    }
  }

  @Test
  public void closestPoint() {
    Point point1 = GEOMETRY_FACTORY.createPoint(new Coordinate(1, 1));
    LineString lineString1 =
        GEOMETRY_FACTORY.createLineString(coordArray(1, 0, 1, 1, 2, 1, 2, 0, 1, 0));
    String expected1 = "POINT (1 1)";
    String actual1 = Functions.closestPoint(point1, lineString1).toText();
    assertEquals(expected1, actual1);

    Point point2 = GEOMETRY_FACTORY.createPoint(new Coordinate(160, 40));
    LineString lineString2 =
        GEOMETRY_FACTORY.createLineString(
            coordArray(10, 30, 50, 50, 30, 110, 70, 90, 180, 140, 130, 190));
    String expected2 = "POINT (160 40)";
    String actual2 = Functions.closestPoint(point2, lineString2).toText();
    assertEquals(expected2, actual2);
    Point expectedPoint3 =
        GEOMETRY_FACTORY.createPoint(new Coordinate(125.75342465753425, 115.34246575342466));
    Double expected3 = Functions.closestPoint(lineString2, point2).distance(expectedPoint3);
    assertEquals(expected3, 0, 1e-6);

    Point point4 = GEOMETRY_FACTORY.createPoint(new Coordinate(80, 160));
    Polygon polygonA =
        GEOMETRY_FACTORY.createPolygon(coordArray(190, 150, 20, 10, 160, 70, 190, 150));
    Geometry polygonB = Functions.buffer(point4, 30);
    Point expectedPoint4 =
        GEOMETRY_FACTORY.createPoint(new Coordinate(131.59149149528952, 101.89887534906197));
    Double expected4 = Functions.closestPoint(polygonA, polygonB).distance(expectedPoint4);
    assertEquals(expected4, 0, 1e-6);
  }

  @Test
  public void closestPoint3d() {
    // One of the object is 3D
    Point point1 = GEOMETRY_FACTORY.createPoint(new Coordinate(1, 1, 10000));
    LineString lineString1 =
        GEOMETRY_FACTORY.createLineString(coordArray(1, 0, 1, 1, 2, 1, 2, 0, 1, 0));
    String expected1 = "POINT (1 1)";
    String actual1 = Functions.closestPoint(point1, lineString1).toText();
    assertEquals(expected1, actual1);

    // Both of the object are 3D
    LineString lineString3D =
        GEOMETRY_FACTORY.createLineString(
            coordArray3d(1, 0, 100, 1, 1, 20, 2, 1, 40, 2, 0, 60, 1, 0, 70));
    String expected2 = "POINT (1 1)";
    String actual2 = Functions.closestPoint(point1, lineString3D).toText();
    assertEquals(expected2, actual2);
  }

  @Test
  public void closestPointGeometryCollection() {
    LineString line = GEOMETRY_FACTORY.createLineString(coordArray(2, 0, 0, 2));
    Geometry[] geometry =
        new Geometry[] {
          GEOMETRY_FACTORY.createLineString(coordArray(2, 0, 2, 1)),
          GEOMETRY_FACTORY.createPolygon(coordArray(0.0, 0.0, 1.0, 1.0, 1.0, 0.0, 0.0, 0.0))
        };
    GeometryCollection geometryCollection = GEOMETRY_FACTORY.createGeometryCollection(geometry);
    String actual1 = Functions.closestPoint(line, geometryCollection).toText();
    String expected1 = "POINT (2 0)";
    assertEquals(actual1, expected1);
  }

  @Test
  public void closestPointEmpty() {
    // One of the object is empty
    Point point = GEOMETRY_FACTORY.createPoint(new Coordinate(1, 1));
    LineString emptyLineString = GEOMETRY_FACTORY.createLineString();
    String expected = "ST_ClosestPoint doesn't support empty geometry object.";
    Exception e1 =
        assertThrows(
            IllegalArgumentException.class, () -> Functions.closestPoint(point, emptyLineString));
    assertEquals(expected, e1.getMessage());

    // Both objects are empty
    Polygon emptyPolygon = GEOMETRY_FACTORY.createPolygon();
    Exception e2 =
        assertThrows(
            IllegalArgumentException.class,
            () -> Functions.closestPoint(emptyPolygon, emptyLineString));
    assertEquals(expected, e2.getMessage());
  }

  @Test
  public void shortestLinePointToPoint() {
    Point point1 = GEOMETRY_FACTORY.createPoint(new Coordinate(0, 0));
    Point point2 = GEOMETRY_FACTORY.createPoint(new Coordinate(3, 4));
    String expected = "LINESTRING (0 0, 3 4)";
    String actual = Functions.shortestLine(point1, point2).toText();
    assertEquals(expected, actual);
  }

  @Test
  public void shortestLinePointToLineString() {
    Point point = GEOMETRY_FACTORY.createPoint(new Coordinate(160, 40));
    LineString lineString =
        GEOMETRY_FACTORY.createLineString(
            coordArray(10, 30, 50, 50, 30, 110, 70, 90, 180, 140, 130, 190));
    Geometry result = Functions.shortestLine(point, lineString);
    assertNotNull(result);
    assertEquals("LineString", result.getGeometryType());
    // First point should be on the point geometry, second on the linestring
    assertEquals(160.0, result.getCoordinates()[0].x, 1e-6);
    assertEquals(40.0, result.getCoordinates()[0].y, 1e-6);
  }

  @Test
  public void shortestLinePolygonToPolygon() {
    Polygon polygonA =
        GEOMETRY_FACTORY.createPolygon(coordArray(190, 150, 20, 10, 160, 70, 190, 150));
    Point point = GEOMETRY_FACTORY.createPoint(new Coordinate(80, 160));
    Geometry polygonB = Functions.buffer(point, 30);
    Geometry result = Functions.shortestLine(polygonA, polygonB);
    assertNotNull(result);
    assertEquals("LineString", result.getGeometryType());
    // The length of the shortest line should equal the distance between the polygons
    assertEquals(Functions.distance(polygonA, polygonB), result.getLength(), 1e-6);
  }

  @Test
  public void shortestLineEmptyGeometry() {
    Point point = GEOMETRY_FACTORY.createPoint(new Coordinate(1, 1));
    LineString emptyLineString = GEOMETRY_FACTORY.createLineString();
    assertNull(Functions.shortestLine(point, emptyLineString));

    Polygon emptyPolygon = GEOMETRY_FACTORY.createPolygon();
    assertNull(Functions.shortestLine(emptyPolygon, emptyLineString));
  }

  @Test
  public void shortestLineSameGeometry() {
    Point point = GEOMETRY_FACTORY.createPoint(new Coordinate(5, 5));
    Geometry result = Functions.shortestLine(point, point);
    assertNotNull(result);
    assertEquals("LINESTRING (5 5, 5 5)", result.toText());
    assertEquals(0.0, result.getLength(), 1e-6);
  }

  @Test
  public void offsetCurvePositiveDistance() throws ParseException {
    // Offset to the left of a horizontal line
    Geometry line = Constructors.geomFromWKT("LINESTRING (0 0, 10 0)", 0);
    Geometry result = Functions.offsetCurve(line, 5.0);
    String actual = Functions.asWKT(result);
    assertEquals("LINESTRING (0 5, 10 5)", actual);
  }

  @Test
  public void offsetCurveNegativeDistance() throws ParseException {
    // Offset to the right of a horizontal line
    Geometry line = Constructors.geomFromWKT("LINESTRING (0 0, 10 0)", 0);
    Geometry result = Functions.offsetCurve(line, -5.0);
    String actual = Functions.asWKT(result);
    assertEquals("LINESTRING (0 -5, 10 -5)", actual);
  }

  @Test
  public void offsetCurveZeroDistance() throws ParseException {
    // Zero distance returns a copy of the input
    Geometry line = Constructors.geomFromWKT("LINESTRING (0 0, 10 0)", 0);
    Geometry result = Functions.offsetCurve(line, 0.0);
    String actual = Functions.asWKT(result);
    assertEquals("LINESTRING (0 0, 10 0)", actual);
  }

  @Test
  public void offsetCurveEmptyGeometry() throws ParseException {
    // Empty geometry returns null
    Geometry empty = Constructors.geomFromWKT("LINESTRING EMPTY", 0);
    Geometry result = Functions.offsetCurve(empty, 5.0);
    assertNull(result);
  }

  @Test
  public void offsetCurveWithQuadrantSegments() throws ParseException {
    // Test with custom quadrant segments on a line with a corner
    Geometry line = Constructors.geomFromWKT("LINESTRING (0 0, 10 0, 10 10)", 0);
    Geometry defaultResult = Functions.offsetCurve(line, -3.0);
    Geometry customResult = Functions.offsetCurve(line, -3.0, 16);
    assertNotNull(customResult);
    // Higher quadrantSegments produces more points on the arc at outer corners
    assertTrue(customResult.getNumPoints() > defaultResult.getNumPoints());
  }

  @Test
  public void testZmFlag() throws ParseException {
    int _2D = 0, _3DM = 1, _3DZ = 2, _4D = 3;
    Geometry geom = Constructors.geomFromWKT("POINT (1 2)", 0);
    assertEquals(_2D, Functions.zmFlag(geom));

    geom = Constructors.geomFromWKT("LINESTRING (1 2 3, 4 5 6)", 0);
    assertEquals(_3DZ, Functions.zmFlag(geom));

    geom = Constructors.geomFromWKT("POLYGON M((1 2 3, 3 4 3, 5 6 3, 3 4 3, 1 2 3))", 0);
    assertEquals(_3DM, Functions.zmFlag(geom));

    geom =
        Constructors.geomFromWKT(
            "MULTIPOLYGON ZM (((30 10 5 1, 40 40 10 2, 20 40 15 3, 10 20 20 4, 30 10 5 1)), ((15 5 3 1, 20 10 6 2, 10 10 7 3, 15 5 3 1)))",
            0);
    assertEquals(_4D, Functions.zmFlag(geom));
  }

  @Test
  public void testZmFlagEmptyGeometries() throws ParseException {
    String[] emptyWkts = {
      "POINT EMPTY",
      "LINESTRING EMPTY",
      "POLYGON EMPTY",
      "MULTIPOINT EMPTY",
      "MULTILINESTRING EMPTY",
      "MULTIPOLYGON EMPTY",
      "GEOMETRYCOLLECTION EMPTY"
    };
    for (String wkt : emptyWkts) {
      assertEquals(wkt, 0, Functions.zmFlag(Constructors.geomFromWKT(wkt, 0)));
    }
    assertEquals(0, Functions.zmFlag(GEOMETRY_FACTORY.createPoint()));
    assertEquals(0, Functions.zmFlag(GEOMETRY_FACTORY.createGeometryCollection()));
  }

  @Test
  public void hausdorffDistanceDefaultGeom2D() throws Exception {
    Polygon polygon1 =
        GEOMETRY_FACTORY.createPolygon(coordArray3d(1, 0, 1, 1, 1, 2, 2, 1, 5, 2, 0, 1, 1, 0, 1));
    Polygon polygon2 =
        GEOMETRY_FACTORY.createPolygon(coordArray3d(4, 0, 4, 6, 1, 4, 6, 4, 9, 6, 1, 3, 4, 0, 4));
    Double expected = 5.0;
    Double actual = Functions.hausdorffDistance(polygon1, polygon2);
    assertEquals(expected, actual);
  }

  @Test
  public void hausdorffDistanceGeom2D() throws Exception {
    Point point = GEOMETRY_FACTORY.createPoint(new Coordinate(10, 34));
    LineString lineString = GEOMETRY_FACTORY.createLineString(coordArray(1, 2, 1, 5, 2, 6, 1, 2));
    Double expected = 33.24154027718932;
    Double actual = Functions.hausdorffDistance(point, lineString, 0.33);
    assertEquals(expected, actual);
  }

  @Test
  public void hausdorffDistanceInvalidDensityFrac() throws Exception {
    Point point = GEOMETRY_FACTORY.createPoint(new Coordinate(10, 34));
    LineString lineString = GEOMETRY_FACTORY.createLineString(coordArray(1, 2, 1, 5, 2, 6, 1, 2));
    Exception e =
        assertThrows(
            IllegalArgumentException.class,
            () -> Functions.hausdorffDistance(point, lineString, 3));
    String expected = "Fraction is not in range (0.0 - 1.0]";
    String actual = e.getMessage();
    assertEquals(expected, actual);
  }

  @Test
  public void hausdorffDistanceDefaultGeomCollection() throws Exception {
    Polygon polygon = GEOMETRY_FACTORY.createPolygon(coordArray(1, 2, 2, 1, 2, 0, 4, 1, 1, 2));
    Geometry point1 = GEOMETRY_FACTORY.createPoint(new Coordinate(1, 0));
    Geometry point2 = GEOMETRY_FACTORY.createPoint(new Coordinate(40, 10));
    Geometry point3 = GEOMETRY_FACTORY.createPoint(new Coordinate(-10, -40));
    GeometryCollection multiPoint =
        GEOMETRY_FACTORY.createGeometryCollection(new Geometry[] {point1, point2, point3});
    Double actual = Functions.hausdorffDistance(polygon, multiPoint);
    Double expected = 41.7612260356422;
    assertEquals(expected, actual);
  }

  @Test
  public void hausdorffDistanceGeomCollection() throws Exception {
    Polygon polygon = GEOMETRY_FACTORY.createPolygon(coordArray(1, 2, 2, 1, 2, 0, 4, 1, 1, 2));
    LineString lineString1 = GEOMETRY_FACTORY.createLineString(coordArray(1, 1, 2, 1, 4, 4, 5, 5));
    LineString lineString2 =
        GEOMETRY_FACTORY.createLineString(coordArray(10, 10, 11, 11, 12, 12, 14, 14));
    LineString lineString3 =
        GEOMETRY_FACTORY.createLineString(coordArray(-11, -20, -11, -21, -15, -19));
    MultiLineString multiLineString =
        GEOMETRY_FACTORY.createMultiLineString(
            new LineString[] {lineString1, lineString2, lineString3});
    Double actual = Functions.hausdorffDistance(polygon, multiLineString, 0.0000001);
    Double expected = 25.495097567963924;
    assertEquals(expected, actual);
  }

  @Test
  public void hausdorffDistanceEmptyGeom() throws Exception {
    Polygon polygon = GEOMETRY_FACTORY.createPolygon(coordArray(1, 2, 2, 1, 2, 0, 4, 1, 1, 2));
    LineString emptyLineString = GEOMETRY_FACTORY.createLineString();
    Double actual = Functions.hausdorffDistance(polygon, emptyLineString, 0.00001);
    assertNull(actual);
  }

  @Test
  public void hausdorffDistanceDefaultEmptyGeom() throws Exception {
    Polygon polygon = GEOMETRY_FACTORY.createPolygon(coordArray(1, 2, 2, 1, 2, 0, 4, 1, 1, 2));
    LineString emptyLineString = GEOMETRY_FACTORY.createLineString();
    Double actual = Functions.hausdorffDistance(polygon, emptyLineString);
    assertNull(actual);
  }

  @Test
  public void transform() throws FactoryException, TransformException {
    // The source and target CRS are the same
    Point geomExpected = GEOMETRY_FACTORY.createPoint(new Coordinate(120, 60));
    Geometry geomActual = FunctionsGeoTools.transform(geomExpected, "EPSG:4326", "EPSG:4326");
    assertEquals(geomExpected.getCoordinate().x, geomActual.getCoordinate().x, FP_TOLERANCE);
    assertEquals(geomExpected.getCoordinate().y, geomActual.getCoordinate().y, FP_TOLERANCE);
    assertEquals(4326, geomActual.getSRID());
    assertEquals(4326, geomActual.getFactory().getSRID());

    // The source and target CRS are different
    geomActual = FunctionsGeoTools.transform(geomExpected, "EPSG:4326", "EPSG:3857");
    assertEquals(1.3358338895192828E7, geomActual.getCoordinate().x, FP_TOLERANCE);
    assertEquals(8399737.889818355, geomActual.getCoordinate().y, FP_TOLERANCE);
    assertEquals(3857, geomActual.getSRID());
    assertEquals(3857, geomActual.getFactory().getSRID());

    // The source CRS is not specified and the geometry has no SRID
    Exception e =
        assertThrows(
            IllegalArgumentException.class,
            () -> FunctionsGeoTools.transform(geomExpected, "EPSG:3857"));
    assertEquals("Source CRS must be specified. No SRID found on geometry.", e.getMessage());

    // The source CRS is an invalid SRID
    e =
        assertThrows(
            FactoryException.class,
            () -> FunctionsGeoTools.transform(geomExpected, "abcde", "EPSG:3857"));
    assertTrue(e.getMessage().contains("First failed to read as a well-known CRS code"));

    // The source CRS is a WKT CRS string
    String crsWkt = CRS.decode("EPSG:4326", true).toWKT();
    geomActual = FunctionsGeoTools.transform(geomExpected, crsWkt, "EPSG:3857");
    assertEquals(1.3358338895192828E7, geomActual.getCoordinate().x, FP_TOLERANCE);
    assertEquals(8399737.889818355, geomActual.getCoordinate().y, FP_TOLERANCE);
    assertEquals(3857, geomActual.getSRID());
    assertEquals(3857, geomActual.getFactory().getSRID());

    // The source CRS is not specified but the geometry has a valid SRID
    geomExpected.setSRID(4326);
    geomActual = FunctionsGeoTools.transform(geomExpected, "EPSG:3857");
    assertEquals(1.3358338895192828E7, geomActual.getCoordinate().x, FP_TOLERANCE);
    assertEquals(8399737.889818355, geomActual.getCoordinate().y, FP_TOLERANCE);
    assertEquals(3857, geomActual.getSRID());
    assertEquals(3857, geomActual.getFactory().getSRID());

    // The source and target CRS are different, and latitude is out of range
    Point geometryWrong = GEOMETRY_FACTORY.createPoint(new Coordinate(60, 120));
    assertThrows(
        ProjectionException.class,
        () -> FunctionsGeoTools.transform(geometryWrong, "EPSG:4326", "EPSG:3857"));
  }

  @Test
  public void testAddMeasure() throws ParseException {
    Geometry geom = Constructors.geomFromEWKT("LINESTRING (1 1, 2 2, 2 2, 3 3)");
    String actual = Functions.asWKT(Functions.addMeasure(geom, 1, 70));
    String expected = "LINESTRING M(1 1 1, 2 2 35.5, 2 2 35.5, 3 3 70)";
    assertEquals(expected, actual);

    actual = Functions.asWKT(Functions.addMeasure(geom, 1, 2));
    expected = "LINESTRING M(1 1 1, 2 2 1.5, 2 2 1.5, 3 3 2)";
    assertEquals(expected, actual);

    geom =
        Constructors.geomFromEWKT("MULTILINESTRING M((1 0 4, 2 0 4, 4 0 4),(1 0 4, 2 0 4, 4 0 4))");
    actual = Functions.asWKT(Functions.addMeasure(geom, 1, 70));
    expected = "MULTILINESTRING M((1 0 1, 2 0 12.5, 4 0 35.5), (1 0 35.5, 2 0 47, 4 0 70))";
    assertEquals(expected, actual);
  }

  @Test
  public void testAddMeasureUsesSegmentLengths() throws ParseException {
    Geometry geom = Constructors.geomFromEWKT("LINESTRING (0 0, 3 0, 3 4)");
    assertEquals(
        "LINESTRING M(0 0 0, 3 0 3, 3 4 7)", Functions.asWKT(Functions.addMeasure(geom, 0, 7)));

    geom = Constructors.geomFromEWKT("MULTILINESTRING ((0 0, 10 0), (0 1, 10 1))");
    assertEquals(
        "MULTILINESTRING M((0 0 0, 10 0 10), (0 1 10, 10 1 20))",
        Functions.asWKT(Functions.addMeasure(geom, 0, 20)));

    geom =
        Constructors.geomFromEWKT(
            "MULTILINESTRING ZM((0 0 1 99, 3 0 5 99, 3 4 9 99), (20 0 2 99, 30 0 3 99))");
    assertEquals(
        "MULTILINESTRING ZM((0 0 1 17, 3 0 5 14, 3 4 9 10), (20 0 2 10, 30 0 3 0))",
        Functions.asWKT(Functions.addMeasure(geom, 17, 0)));
  }

  @Test
  public void testAddMeasurePreservesCoordinateLayout() throws ParseException {
    String[] wkts = {
      "LINESTRING (0 0, 3 0, 3 4)",
      "LINESTRING M (0 0 99, 3 0 99, 3 4 99)",
      "LINESTRING Z (0 0 1, 3 0 5, 3 4 9)",
      "LINESTRING ZM (0 0 1 99, 3 0 5 99, 3 4 9 99)"
    };
    for (int i = 0; i < wkts.length; i++) {
      LineString source = (LineString) Constructors.geomFromEWKT("SRID=4326;" + wkts[i]);
      LineString measured = (LineString) Functions.addMeasure(source, 10, 17);
      CoordinateSequence coordinates = measured.getCoordinateSequence();
      boolean hasZ = i >= 2;
      assertEquals(hasZ ? 4 : 3, coordinates.getDimension());
      assertEquals(1, coordinates.getMeasures());
      assertEquals(hasZ, coordinates.hasZ());
      assertEquals(source.getSRID(), measured.getSRID());
      assertEquals(10, coordinates.getM(0), 0);
      assertEquals(13, coordinates.getM(1), 0);
      assertEquals(17, coordinates.getM(2), 0);
      for (int j = 0; j < coordinates.size(); j++) {
        assertEquals(source.getCoordinateSequence().getX(j), coordinates.getX(j), 0);
        assertEquals(source.getCoordinateSequence().getY(j), coordinates.getY(j), 0);
        if (hasZ) {
          assertEquals(source.getCoordinateSequence().getZ(j), coordinates.getZ(j), 0);
        }
      }
    }

    MultiLineString multi =
        (MultiLineString)
            Constructors.geomFromEWKT(
                "SRID=4326;MULTILINESTRING M ((0 0 99, 10 0 99), (0 1 99, 10 1 99))");
    MultiLineString measured = (MultiLineString) Functions.addMeasure(multi, 0, 20);
    assertEquals(multi.getSRID(), measured.getSRID());
    for (int i = 0; i < measured.getNumGeometries(); i++) {
      CoordinateSequence coordinates =
          ((LineString) measured.getGeometryN(i)).getCoordinateSequence();
      assertEquals(3, coordinates.getDimension());
      assertEquals(1, coordinates.getMeasures());
      assertFalse(coordinates.hasZ());
      assertEquals(i * 10, coordinates.getM(0), 0);
      assertEquals((i + 1) * 10, coordinates.getM(1), 0);
    }
  }

  @Test
  public void isValidValidatorErrorReturnsFalse() throws ParseException {
    // Near Double.MAX_VALUE the orientation determinant overflows to NaN, so JTS places the
    // hole's first vertex on the shell boundary but then cannot find the shell segment it lies on.
    Geometry geom =
        geomFromWKT(
            "POLYGON ((-1.7e308 -10, 1.7e308 -10, 1.7e308 0, 1.7e308 10, -1.7e308 10, -1.7e308 -10),"
                + " (-1e308 0, -5e307 5, -5e307 -5, -1e308 0))",
            0);
    IllegalArgumentException validatorError =
        assertThrows(
            "fixture no longer makes the JTS validator throw",
            IllegalArgumentException.class,
            () -> new org.locationtech.jts.operation.valid.IsValidOp(geom).isValid());
    assertEquals("Segment vertex does not intersect ring", validatorError.getMessage());

    assertFalse(Functions.isValid(geom));
    assertFalse(Functions.isValid(geom, 0));
    assertFalse(Functions.isValid(geom, 1));

    // The reason carries the validator's error, in the form GEOS reports it
    String reason = "IllegalArgumentException: Segment vertex does not intersect ring";
    assertEquals(reason, Functions.isValidReason(geom));
    assertEquals(reason, Functions.isValidReason(geom, 0));
    assertEquals(reason, Functions.isValidReason(geom, 1));
    ValidDetail expectedDetail = new ValidDetail(false, reason, null);
    assertTrue(expectedDetail.equals(Functions.isValidDetail(geom)));
    assertTrue(expectedDetail.equals(Functions.isValidDetail(geom, 0)));
    assertTrue(expectedDetail.equals(Functions.isValidDetail(geom, 1)));
  }

  @Test
  public void isValidReasonAndDetailOfNullAreNull() {
    assertNull(Functions.isValidReason(null));
    assertNull(Functions.isValidReason(null, 1));
    assertNull(Functions.isValidDetail(null));
    assertNull(Functions.isValidDetail(null, 1));
  }

  @Test
  public void isValidKeepsOrdinaryResults() throws ParseException {
    assertTrue(Functions.isValid(geomFromWKT("POLYGON ((0 0, 10 0, 10 10, 0 10, 0 0))", 0)));
    assertFalse(Functions.isValid(geomFromWKT("POLYGON ((0 0, 1 1, 0 1, 1 0, 0 0))", 0)));
    assertTrue(Functions.isValid(geomFromWKT("POLYGON EMPTY", 0)));
    assertTrue(Functions.isValid(geomFromWKT("GEOMETRYCOLLECTION EMPTY", 0)));
    assertFalse(Functions.isValid(geomFromWKT("POINT (NaN NaN)", 0)));

    // The shell touches itself at (5 10) and encloses an inverted hole: invalid under OGC,
    // valid under the Esri model.
    Geometry invertedHole =
        geomFromWKT("POLYGON ((0 0, 10 0, 10 10, 5 10, 7 5, 3 5, 5 10, 0 10, 0 0))", 0);
    assertFalse(Functions.isValid(invertedHole, 0));
    assertTrue(Functions.isValid(invertedHole, 1));
  }

  @Test
  public void testAddMeasureWithDefaultJtsCoordinates() {
    // JTS's default XY coordinates carry a NaN Z slot, not an actual Z dimension.
    LineString source =
        GEOMETRY_FACTORY.createLineString(
            new Coordinate[] {new Coordinate(0, 0), new Coordinate(3, 4)});
    CoordinateSequence measured =
        ((LineString) Functions.addMeasure(source, 0, 5)).getCoordinateSequence();
    assertEquals(3, measured.getDimension());
    assertEquals(1, measured.getMeasures());
    assertFalse(measured.hasZ());
    assertEquals(0, measured.getM(0), 0);
    assertEquals(5, measured.getM(1), 0);
  }

  @Test
  public void testAddMeasureEmptyLine() throws ParseException {
    // As in PostGIS: an empty line gives an empty line with measures, instead of an exception
    LineString measured =
        (LineString)
            Functions.addMeasure(Constructors.geomFromEWKT("SRID=4326;LINESTRING EMPTY"), 1, 2);
    assertTrue(measured.isEmpty());
    assertEquals(3, measured.getCoordinateSequence().getDimension());
    assertEquals(1, measured.getCoordinateSequence().getMeasures());
    assertEquals(4326, measured.getSRID());

    measured =
        (LineString) Functions.addMeasure(Constructors.geomFromEWKT("LINESTRING Z EMPTY"), 1, 2);
    assertTrue(measured.isEmpty());
    assertEquals(4, measured.getCoordinateSequence().getDimension());
    assertEquals(1, measured.getCoordinateSequence().getMeasures());

    // An empty line in a MultiLineString keeps its place and takes none of the measure range
    Geometry multi = Constructors.geomFromEWKT("MULTILINESTRING (EMPTY, (0 0, 3 4))");
    assertEquals(
        "MULTILINESTRING M(EMPTY, (0 0 1, 3 4 2))",
        Functions.asWKT(Functions.addMeasure(multi, 1, 2)));
  }

  @Test
  public void testAddMeasureEmptyMemberTakesZFromMultiLineString() throws ParseException {
    // The WKT has no explicit Z, so the empty member's own sequence does not say it has Z
    for (String wkt :
        new String[] {
          "MULTILINESTRING (EMPTY, (0 0 1, 3 4 2))", "MULTILINESTRING ((0 0 1, 3 4 2), EMPTY)"
        }) {
      Geometry measured = Functions.addMeasure(Constructors.geomFromWKT(wkt, 4326), 1, 2);
      for (int i = 0; i < measured.getNumGeometries(); i++) {
        CoordinateSequence seq = ((LineString) measured.getGeometryN(i)).getCoordinateSequence();
        assertEquals(wkt, 4, seq.getDimension());
        assertEquals(wkt, 1, seq.getMeasures());
      }
      Geometry roundTrip = GeometrySerializer.deserialize(GeometrySerializer.serialize(measured));
      assertEquals(Functions.asWKT(measured), Functions.asWKT(roundTrip));
    }
  }

  @Test
  public void voronoiPolygons() {
    MultiPoint multiPoint = GEOMETRY_FACTORY.createMultiPointFromCoords(coordArray(0, 0, 2, 2));
    Geometry actual1 = Functions.voronoiPolygons(multiPoint, 0, null);
    assertGeometryEquals(
        "GEOMETRYCOLLECTION (POLYGON ((-2 -2, -2 4, 4 -2, -2 -2)), POLYGON ((-2 4, 4 4, 4 -2, -2 4)))",
        actual1.toText());

    Geometry actual2 = Functions.voronoiPolygons(multiPoint, 30, null);
    assertGeometryEquals(
        "GEOMETRYCOLLECTION (POLYGON ((-2 -2, -2 4, 4 4, 4 -2, -2 -2)))", actual2.toText());

    Geometry buf = Functions.buffer(GEOMETRY_FACTORY.createPoint(new Coordinate(1, 1)), 10);
    Geometry actual3 = Functions.voronoiPolygons(multiPoint, 0, buf);
    assertGeometryEquals(
        "GEOMETRYCOLLECTION (POLYGON ((-9 -9, -9 11, 11 -9, -9 -9)), POLYGON ((-9 11, 11 11, 11 -9, -9 11)))",
        actual3.toText());

    Geometry actual4 = Functions.voronoiPolygons(multiPoint, 30, buf);
    assertGeometryEquals(
        "GEOMETRYCOLLECTION (POLYGON ((-9 -9, -9 11, 11 11, 11 -9, -9 -9)))", actual4.toText());

    Geometry actual5 = Functions.voronoiPolygons(null, 0, null);
    assertEquals(null, actual5);
  }

  @Test
  public void lineLocatePoint() {
    LineString lineString = GEOMETRY_FACTORY.createLineString(coordArray(0, 0, 1, 1, 2, 2));
    Geometry point1 = GEOMETRY_FACTORY.createPoint(new Coordinate(-1, 1));
    Geometry point2 = GEOMETRY_FACTORY.createPoint(new Coordinate(0, 2));
    Geometry point3 = GEOMETRY_FACTORY.createPoint(new Coordinate(1, 3));

    Double actual1 = Functions.lineLocatePoint(lineString, point1);
    Double actual2 = Functions.lineLocatePoint(lineString, point2);
    Double actual3 = Functions.lineLocatePoint(lineString, point3);

    Double expectedResult1 = 0.0;
    Double expectedResult2 = 0.5;
    Double expectedResult3 = 1.0;

    assertEquals(expectedResult1, actual1, FP_TOLERANCE);
    assertEquals(expectedResult2, actual2, FP_TOLERANCE);
    assertEquals(expectedResult3, actual3, FP_TOLERANCE);
  }

  @Test
  public void lineLocatePointEmpty() {
    LineString emptyLine = GEOMETRY_FACTORY.createLineString();
    Geometry point = GEOMETRY_FACTORY.createPoint(new Coordinate(1, 1));
    assertNull(Functions.lineLocatePoint(emptyLine, point));
  }

  @Test
  public void lineLocatePointEmptyPoint() {
    LineString line =
        GEOMETRY_FACTORY.createLineString(
            new Coordinate[] {new Coordinate(0, 0), new Coordinate(1, 1)});
    Geometry emptyPoint = GEOMETRY_FACTORY.createPoint();
    assertNull(Functions.lineLocatePoint(line, emptyPoint));
  }

  @Test
  public void lineLocatePointZeroLength() {
    LineString zeroLen =
        GEOMETRY_FACTORY.createLineString(
            new Coordinate[] {new Coordinate(1, 1), new Coordinate(1, 1)});
    Geometry point = GEOMETRY_FACTORY.createPoint(new Coordinate(2, 2));
    Double result = Functions.lineLocatePoint(zeroLen, point);
    assertTrue(Double.isNaN(result));
  }

  @Test
  public void lineInterpolatePointEmpty() {
    LineString emptyLine = GEOMETRY_FACTORY.createLineString();
    Geometry actual = Functions.lineInterpolatePoint(emptyLine, 0.5);
    assertTrue(actual.isEmpty());
    assertEquals("Point", actual.getGeometryType());
  }

  @Test
  public void locateAlong() throws ParseException {
    Geometry geom =
        Constructors.geomFromEWKT("MULTIPOINT M(1 2 3, 3 4 3, 9 4 3, 3 2 1, 1 2 3, 5 4 2)");
    String actual = Functions.asWKT(Functions.locateAlong(geom, 3, 0));
    String expected = "MULTIPOINT M((1 2 3), (3 4 3), (9 4 3), (1 2 3))";
    assertEquals(expected, actual);

    // offset doesn't affect Point or MultiPoint
    actual = Functions.asWKT(Functions.locateAlong(geom, 3, 4));
    assertEquals(expected, actual);

    geom = Constructors.geomFromEWKT("LINESTRING M(1 2 3, 3 4 3, 5 4 2, 9 4 3)");
    actual = Functions.asWKT(Functions.locateAlong(geom, 3, 0));
    expected = "MULTIPOINT M((2 3 3), (3 4 3), (9 4 3))";
    assertEquals(expected, actual);

    actual = Functions.asWKT(Functions.locateAlong(geom, 3, 2));
    expected = "MULTIPOINT M((0.5857864376269051 4.414213562373095 3), (3 6 3), (9 6 3))";
    assertEquals(expected, actual);

    geom = Constructors.geomFromEWKT("LINESTRING M(1 2 3, 3 4 3, 5 4 2, 5 4 2, 9 4 3)");
    actual = Functions.asWKT(Functions.locateAlong(geom, 2, 0));
    expected = "MULTIPOINT M((5 4 2))";
    assertEquals(expected, actual);

    geom = Constructors.geomFromEWKT("MULTILINESTRING M((1 2 3, 3 4 2, 9 4 3),(1 2 3, 5 4 5))");
    actual = Functions.asWKT(Functions.locateAlong(geom, 2, 0));
    expected = "MULTIPOINT M((3 4 2))";
    assertEquals(expected, actual);

    actual = Functions.asWKT(Functions.locateAlong(geom, 2, -3));
    expected = "MULTIPOINT M((5.121320343559642 1.8786796564403572 2), (3 1 2))";
    assertEquals(expected, actual);

    geom = Constructors.geomFromEWKT("POLYGON M((0 0 1, 1 1 1, 5 1 1, 5 0 1, 1 0 1, 0 0 1))");
    Geometry finalGeom = geom;
    Exception e =
        assertThrows(IllegalArgumentException.class, () -> Functions.locateAlong(finalGeom, 1));
    assertEquals(
        "Polygon geometry type not supported, supported types are: (Multi)Point and (Multi)LineString.",
        e.getMessage());
  }

  @Test
  public void locateAlongNeedsMeasures() throws ParseException {
    // without M the first line used to give MULTIPOINT M((NaN NaN 0), (NaN NaN 0))
    String[] noMeasure = {
      "LINESTRING (0 0, 1 1, 2 0)",
      "LINESTRING Z (0 0 0, 1 1 1)",
      "MULTILINESTRING ((0 0, 1 1), (1 1, 2 0))",
      "POINT (1 2)",
      "MULTIPOINT ((1 2), (3 4))"
    };
    for (String wkt : noMeasure) {
      Geometry geom = Constructors.geomFromWKT(wkt, 0);
      Exception e =
          assertThrows(wkt, IllegalArgumentException.class, () -> Functions.locateAlong(geom, 0));
      assertEquals("Input geometry does not have a measure dimension", e.getMessage());
    }

    // an empty input still gives an empty result
    Geometry empty = Constructors.geomFromWKT("LINESTRING EMPTY", 0);
    assertTrue(Functions.locateAlong(empty, 0).isEmpty());
  }

  @Test
  public void locateAlongWithNaNMeasure() throws ParseException {
    // the input has M and one value is NaN: the point at measure 5 is found in either order
    String[] wkts = {"MULTIPOINT M ((0 0 NaN), (1 1 5))", "MULTIPOINT M ((1 1 5), (0 0 NaN))"};
    for (String wkt : wkts) {
      Geometry geom = Constructors.geomFromWKT(wkt, 0);
      assertEquals(wkt, "MULTIPOINT M((1 1 5))", Functions.asWKT(Functions.locateAlong(geom, 5)));
    }
  }

  @Test
  public void locateAlongLeavesOutEmptyPoints() throws ParseException {
    assertNull(Functions.locateAlong(Constructors.geomFromWKT("POINT EMPTY", 0), 5));

    // {input, points at measure 5}
    String[][] cases = {
      {"MULTIPOINT M (EMPTY, (1 1 5))", "MULTIPOINT M((1 1 5))"},
      {"MULTIPOINT M ((1 1 5), EMPTY)", "MULTIPOINT M((1 1 5))"},
      {"MULTIPOINT M (EMPTY, (1 1 6))", "MULTIPOINT EMPTY"}
    };
    for (String[] c : cases) {
      Geometry geom = Constructors.geomFromWKT(c[0], 0);
      assertEquals(c[0], c[1], Functions.asWKT(Functions.locateAlong(geom, 5)));
    }
  }

  @Test
  public void maximumInscribedCircle() throws ParseException {
    Geometry geom =
        Constructors.geomFromEWKT(
            "POLYGON ((40 180, 110 160, 180 180, 180 120, 140 90, 160 40, 80 10, 70 40, 20 50, 40 180),(60 140, 50 90, 90 140, 60 140))");
    InscribedCircle actual = Functions.maximumInscribedCircle(geom);
    InscribedCircle expected =
        new InscribedCircle(
            Constructors.geomFromEWKT("POINT (96.9287109375 76.3232421875)"),
            Constructors.geomFromEWKT("POINT (61.64205411585366 104.55256764481707)"),
            45.18896951053177);
    assertEquals(expected, actual);
    assertNull(Functions.maximumInscribedCircle(geom, Double.NaN));

    geom =
        Constructors.geomFromEWKT(
            "MULTILINESTRING ((59.5 17, 65 17), (60 16.5, 66 12), (65 12, 69 17))");
    actual = Functions.maximumInscribedCircle(geom);
    expected =
        new InscribedCircle(
            Constructors.geomFromEWKT("POINT (65.043212890625 15.098388671875)"),
            Constructors.geomFromEWKT("POINT (66.52827267530488 13.910340844131097)"),
            1.9018044602641058);
    assertTrue(expected.equals(actual));

    geom =
        Constructors.geomFromEWKT(
            "MULTIPOINT ((60.8 15.5), (63.2 16.3), (63 14), (67.4 14.8), (66.3 18.4), (65. 13.), (67.5 16.9), (64.2 18))");
    actual = Functions.maximumInscribedCircle(geom);
    expected =
        new InscribedCircle(
            Constructors.geomFromEWKT("POINT (65.44223632812499 15.945361328125001)"),
            Constructors.geomFromEWKT("POINT (67.4 14.8)"),
            2.2681911662992174);
    assertTrue(expected.equals(actual));

    geom = Constructors.geomFromEWKT("MULTIPOINT ((60.8 15.5), (63.2 16.3))");
    actual = Functions.maximumInscribedCircle(geom);
    expected =
        new InscribedCircle(
            Constructors.geomFromEWKT("POINT (60.8 15.5)"),
            Constructors.geomFromEWKT("POINT (60.8 15.5)"),
            0.0);
    assertTrue(expected.equals(actual));

    geom =
        Constructors.geomFromEWKT(
            "GEOMETRYCOLLECTION (POINT (60.8 15.5), POINT (63.2 16.3), POINT (63 14), POINT (67.4 14.8), POINT (66.3 18.4), POINT (65 13), POINT (67.5 16.9), POINT (64.2 18))");
    actual = Functions.maximumInscribedCircle(geom);
    expected =
        new InscribedCircle(
            Constructors.geomFromEWKT("POINT (65.44223632812499 15.945361328125001)"),
            Constructors.geomFromEWKT("POINT (67.4 14.8)"),
            2.2681911662992174);
    assertTrue(expected.equals(actual));

    geom = Constructors.geomFromWKT("POLYGON ((0 0, 1 0, 1 1, 0 0))", 3857);
    actual = Functions.maximumInscribedCircle(geom, 2.0);
    expected =
        new InscribedCircle(
            Constructors.geomFromWKT("POINT (0.75 0.5)", 3857),
            Constructors.geomFromWKT("POINT (0.625 0.625)", 3857),
            0.1767766952966369);
    assertEquals(expected, actual);
    assertEquals(3857, actual.center.getSRID());
    assertEquals(3857, actual.nearest.getSRID());
    assertEquals(
        Functions.maximumInscribedCircle(geom), Functions.maximumInscribedCircle(geom, 0.0));

    geom = Constructors.geomFromWKT("POLYGON ((0 0, 0 0, 0 0, 0 0))", 3857);
    actual = Functions.maximumInscribedCircle(geom);
    expected =
        new InscribedCircle(
            Constructors.geomFromWKT("POINT (0 0)", 3857),
            Constructors.geomFromWKT("POINT (0 0)", 3857),
            0.0);
    assertEquals(expected, actual);
    assertEquals(expected, Functions.maximumInscribedCircle(geom, 0.0));
    assertEquals(expected, Functions.maximumInscribedCircle(geom, 2.0));

    Geometry finalGeom = geom;
    IllegalArgumentException error =
        assertThrows(
            IllegalArgumentException.class,
            () -> Functions.maximumInscribedCircle(finalGeom, -1.0));
    assertEquals("Tolerance must be positive", error.getMessage());
  }

  @Test
  public void test() throws ParseException {
    Geometry geom = Constructors.geomFromEWKT("MULTILINESTRING M ((0 0 1,0 1 2), (0 0 1,0 1 2))");
    boolean actual = Functions.isValidTrajectory(geom);
    assertFalse(actual);

    geom = Constructors.geomFromEWKT("LINESTRING M (0 0 1, 0 1 2)");
    actual = Functions.isValidTrajectory(geom);
    assertTrue(actual);

    geom = Constructors.geomFromEWKT("LINESTRING M (0 0 1, 0 1 1)");
    actual = Functions.isValidTrajectory(geom);
    assertFalse(actual);
  }

  @Test
  public void isValidDetail() throws ParseException {
    // Valid geometry
    Geometry validGeom =
        GEOMETRY_FACTORY.createPolygon(coordArray(30, 10, 40, 40, 20, 40, 10, 20, 30, 10));
    ValidDetail actualValidDetail = Functions.isValidDetail(validGeom);
    ValidDetail expectedValidDetail = new ValidDetail(true, null, null);
    assertTrue(expectedValidDetail.equals(actualValidDetail));

    Integer OGC_SFS_VALIDITY = 0;
    Integer ESRI_VALIDITY = 1;

    actualValidDetail = Functions.isValidDetail(validGeom, OGC_SFS_VALIDITY);
    assertTrue(expectedValidDetail.equals(actualValidDetail));

    actualValidDetail = Functions.isValidDetail(validGeom, ESRI_VALIDITY);
    assertTrue(expectedValidDetail.equals(actualValidDetail));

    // Invalid geometry (self-intersection)
    Geometry invalidGeom =
        GEOMETRY_FACTORY.createPolygon(coordArray(30, 10, 40, 40, 20, 40, 30, 10, 10, 20, 30, 10));
    actualValidDetail = Functions.isValidDetail(invalidGeom);
    expectedValidDetail =
        new ValidDetail(
            false,
            "Ring Self-intersection at or near point (30.0, 10.0, NaN)",
            Constructors.geomFromEWKT("POINT (30 10)"));
    assertTrue(expectedValidDetail.equals(actualValidDetail));

    actualValidDetail = Functions.isValidDetail(invalidGeom, OGC_SFS_VALIDITY);
    expectedValidDetail =
        new ValidDetail(
            false,
            "Ring Self-intersection at or near point (30.0, 10.0, NaN)",
            Constructors.geomFromEWKT("POINT (30 10)"));
    assertTrue(expectedValidDetail.equals(actualValidDetail));

    actualValidDetail = Functions.isValidDetail(invalidGeom, ESRI_VALIDITY);
    expectedValidDetail =
        new ValidDetail(
            false,
            "Self-intersection at or near point (10.0, 20.0, NaN)",
            Constructors.geomFromEWKT("POINT (10 20)"));
    assertTrue(expectedValidDetail.equals(actualValidDetail));
  }

  @Test
  public void isValidReason() {
    // Valid geometry
    Geometry validGeom =
        GEOMETRY_FACTORY.createPolygon(coordArray(30, 10, 40, 40, 20, 40, 10, 20, 30, 10));
    String validReasonDefault = Functions.isValidReason(validGeom);
    assertEquals("Valid Geometry", validReasonDefault);

    Integer OGC_SFS_VALIDITY = 0;
    Integer ESRI_VALIDITY = 1;

    String validReasonOGC = Functions.isValidReason(validGeom, OGC_SFS_VALIDITY);
    assertEquals("Valid Geometry", validReasonOGC);

    String validReasonESRI = Functions.isValidReason(validGeom, ESRI_VALIDITY);
    assertEquals("Valid Geometry", validReasonESRI);

    // Invalid geometry (self-intersection)
    Geometry invalidGeom =
        GEOMETRY_FACTORY.createPolygon(coordArray(30, 10, 40, 40, 20, 40, 30, 10, 10, 20, 30, 10));
    String invalidReasonDefault = Functions.isValidReason(invalidGeom);
    assertEquals("Ring Self-intersection at or near point (30.0, 10.0, NaN)", invalidReasonDefault);

    String invalidReasonOGC = Functions.isValidReason(invalidGeom, OGC_SFS_VALIDITY);
    assertEquals("Ring Self-intersection at or near point (30.0, 10.0, NaN)", invalidReasonOGC);

    String invalidReasonESRI = Functions.isValidReason(invalidGeom, ESRI_VALIDITY);
    assertEquals("Self-intersection at or near point (10.0, 20.0, NaN)", invalidReasonESRI);
  }

  @Test
  public void points() throws ParseException {
    Geometry polygon = Constructors.geomFromEWKT("POLYGON ((0 0, 1 1, 5 1, 5 0, 1 0, 0 0))");
    Geometry lineString = Constructors.geomFromEWKT("LINESTRING (0 0, 1 1, 2 2)");
    Geometry point = Constructors.geomFromEWKT("POINT (0 0)");
    Geometry multiPoint = Constructors.geomFromEWKT("MULTIPOINT ((0 0), (1 1), (2 2))");
    Geometry multiLineString =
        Constructors.geomFromEWKT("MULTILINESTRING ((0 0, 1 1), (2 2, 3 3))");
    Geometry multiPolygon =
        Constructors.geomFromEWKT("MULTIPOLYGON (((0 0, 1 1, 1 0, 0 0)), ((2 2, 3 3, 3 2, 2 2)))");
    Geometry geometry3D = Constructors.geomFromEWKT("POLYGON Z ((0 0 1, 1 1 2, 2 2 3, 0 0 1))");

    String result = Functions.asEWKT(Functions.points(polygon));
    assertEquals("MULTIPOINT ((0 0), (1 1), (5 1), (5 0), (1 0), (0 0))", result);
    result = Functions.asEWKT(Functions.points(lineString));
    assertEquals("MULTIPOINT ((0 0), (1 1), (2 2))", result);
    result = Functions.asEWKT(Functions.points(point));
    assertEquals("MULTIPOINT ((0 0))", result);
    result = Functions.asEWKT(Functions.points(multiPoint));
    assertEquals("MULTIPOINT ((0 0), (1 1), (2 2))", result);
    result = Functions.asEWKT(Functions.points(multiLineString));
    assertEquals("MULTIPOINT ((0 0), (1 1), (2 2), (3 3))", result);
    result = Functions.asEWKT(Functions.points(multiPolygon));
    assertEquals("MULTIPOINT ((0 0), (1 1), (1 0), (0 0), (2 2), (3 3), (3 2), (2 2))", result);
    String result1 = Functions.asEWKT(Functions.points(geometry3D));
    assertEquals("MULTIPOINT Z((0 0 1), (1 1 2), (2 2 3), (0 0 1))", result1);
  }

  @Test
  public void scale() throws ParseException {
    Geometry geom = Constructors.geomFromWKT("POLYGON ((0 0, 0 1, 1 1, 1 0, 0 0))", 0);
    Geometry actual = Functions.scale(geom, 3, 2);
    String expected = "POLYGON ((0 0, 0 2, 3 2, 3 0, 0 0))";
    assertEquals(expected, actual.toString());

    geom = Constructors.geomFromWKT("LINESTRING(0 1, 1 0)", 0);
    actual = Functions.scale(geom, 10, 5);
    expected = "LINESTRING (0 5, 10 0)";
    assertEquals(expected, actual.toString());

    geom = Constructors.geomFromWKT("POLYGON ((0 0, 0 1.5, 1.5 1.5, 1.5 0, 0 0))", 1111);
    actual = Functions.scaleGeom(geom, Constructors.point(1.8, 2.1));
    expected = "POLYGON ((0 0, 0 3.1500000000000004, 2.7 3.1500000000000004, 2.7 0, 0 0))";
    assertEquals(expected, actual.toString());
    assertEquals(1111, actual.getSRID());

    actual =
        Functions.scaleGeom(geom, Constructors.point(3, 2), Constructors.point(0.32959, 0.796483));
    expected =
        "POLYGON ((-0.6591799999999999 -0.796483, -0.6591799999999999 2.2035169999999997, 3.84082 2.2035169999999997, 3.84082 -0.796483, -0.6591799999999999 -0.796483))";
    assertEquals(expected, actual.toString());

    // test to check Z and M ordinate preservation
    geom = Constructors.geomFromWKT("POLYGON ((0 0 1, 0 1.5 2, 1.5 1.5 2, 1.5 0 3, 0 0 1))", 0);
    String actualWKT = Functions.asWKT(Functions.scale(geom, 3, 2));
    expected = "POLYGON Z((0 0 1, 0 3 2, 4.5 3 2, 4.5 0 3, 0 0 1))";
    assertEquals(expected, actualWKT);

    geom =
        Constructors.geomFromWKT(
            "POLYGON ZM((0 0 1 2, 0 1.5 2 2, 1.5 1.5 2 2, 1.5 0 3 2, 0 0 1 2))", 0);
    actualWKT = Functions.asWKT(Functions.scale(geom, 3, 2));
    expected = "POLYGON ZM((0 0 1 2, 0 3 2 2, 4.5 3 2 2, 4.5 0 3 2, 0 0 1 2))";
    assertEquals(expected, actualWKT);
  }

  @Test
  public void rotateX() throws ParseException {
    Geometry lineString = Constructors.geomFromEWKT("LINESTRING (50 160, 50 50, 100 50)");
    String actual = Functions.asEWKT(Functions.rotateX(lineString, Math.PI));
    String expected = "LINESTRING (50 -160, 50 -50, 100 -50)";
    assertEquals(expected, actual);

    lineString = Constructors.geomFromWKT("LINESTRING(1 2 3, 1 1 1)", 1234);
    Geometry geomActual = Functions.rotateX(lineString, Math.PI / 2);
    actual = Functions.asWKT(geomActual);
    expected = "LINESTRING Z(1 -3 2, 1 -0.9999999999999999 1)";
    assertEquals(1234, geomActual.getSRID());
    assertEquals(expected, actual);
  }

  @Test
  public void rotateY() throws ParseException {
    Geometry lineString = Constructors.geomFromEWKT("LINESTRING (50 160, 50 50, 100 50)");
    String actual = Functions.asEWKT(Functions.rotateY(lineString, Math.PI));
    String expected = "LINESTRING (-50 160, -50 50, -100 50)";
    assertEquals(expected, actual);

    lineString = Constructors.geomFromWKT("LINESTRING(1 2 3, 1 1 1)", 1234);
    Geometry geomActual = Functions.rotateY(lineString, Math.PI / 2);
    actual = Functions.asWKT(geomActual);
    expected = "LINESTRING Z(3 2 -0.9999999999999998, 1 1 -0.9999999999999999)";
    assertEquals(1234, geomActual.getSRID());
    assertEquals(expected, actual);
  }

  @Test
  public void dateLineFunctionsLeaveTheirArgumentUnchanged() throws ParseException {
    // Both shift the longitudes of a geometry that crosses the date line. They must shift a copy.
    Geometry shortLine = geomFromWKT("LINESTRING (179 10, -179 12)", 4326);
    assertEquals(32660, Functions.bestSRID(shortLine));
    assertEquals("SRID=4326;LINESTRING (179 10, -179 12)", Functions.asEWKT(shortLine));

    Geometry longLine = geomFromWKT("LINESTRING (-170 10, 170 12)", 4326);
    Geometry buffer = Functions.buffer(longLine, 1000, true);
    assertEquals("SRID=4326;LINESTRING (-170 10, 170 12)", Functions.asEWKT(longLine));
    assertEquals(
        "SRID=4326;POLYGON ((-170.000905 12.008803, 170.000905 12.008803, 170.000905 9.991136, -170.000905 9.991136, -170.000905 12.008803))",
        Functions.asEWKT(Functions.reducePrecision(buffer.getEnvelope(), 6)));
  }

  @Test
  public void rotate() throws ParseException {
    Geometry lineString = Constructors.geomFromEWKT("LINESTRING (50 160, 50 50, 100 50)");
    String result = Functions.asEWKT(Functions.rotate(lineString, Math.PI));
    assertEquals(
        "LINESTRING (-50.00000000000002 -160, -50.00000000000001 -49.99999999999999, -100 -49.999999999999986)",
        result);

    lineString = Constructors.geomFromEWKT("LINESTRING (0 0, 1 0, 1 1, 0 0)");
    Geometry pointOrigin = Constructors.geomFromEWKT("POINT (0 0)");
    result = Functions.asEWKT(Functions.rotate(lineString, 10, pointOrigin));
    assertEquals(
        "LINESTRING (0 0, -0.8390715290764524 -0.5440211108893698, -0.29505041818708266 -1.383092639965822, 0 0)",
        result);

    lineString = Constructors.geomFromEWKT("LINESTRING (0 0, 1 0, 1 1, 0 0)");
    result = Functions.asEWKT(Functions.rotate(lineString, 10, 0, 0));
    assertEquals(
        "LINESTRING (0 0, -0.8390715290764524 -0.5440211108893698, -0.29505041818708266 -1.383092639965822, 0 0)",
        result);
  }

  @Test
  public void interpolatePoint() throws ParseException {
    Geometry line = Constructors.geomFromEWKT("LINESTRING M (0 0 0, 2 0 2, 4 0 4)");
    Geometry point = Constructors.geomFromEWKT("POINT(1 1)");

    double actual = Functions.interpolatePoint(line, point);
    double expected = 1.0;
    assertEquals(expected, actual, 1e-6);

    line = Constructors.geomFromEWKT("LINESTRING M (0 0 0, -2 2 2, -4 4 4)");
    point = Constructors.geomFromEWKT("POINT(-1 1)");
    actual = Functions.interpolatePoint(line, point);
    assertEquals(expected, actual, 1e-6);

    line = Constructors.geomFromEWKT("LINESTRING M (0 0 0, 2 2 2, 4 0 4)");
    point = Constructors.geomFromEWKT("POINT(2 0)");
    actual = Functions.interpolatePoint(line, point);
    assertEquals(expected, actual, 1e-6);

    point = Constructors.geomFromEWKT("POINT(2.5 1)");
    actual = Functions.interpolatePoint(line, point);
    expected = 2.75;
    assertEquals(expected, actual, 1e-6);
  }

  @Test
  public void interpolatePointMeasuresNotProportionalToLength() throws ParseException {
    // The M value comes from the segment that holds the closest point, not from the line's first
    // and last measures.
    Geometry line = Constructors.geomFromEWKT("LINESTRING M (0 0 0, 2 0 2, 4 0 20)");
    assertEquals(
        1.0, Functions.interpolatePoint(line, Constructors.geomFromEWKT("POINT (1 1)")), 1e-9);
    assertEquals(
        11.0, Functions.interpolatePoint(line, Constructors.geomFromEWKT("POINT (3 1)")), 1e-9);

    // Closest point is a vertex or an endpoint
    assertEquals(
        2.0, Functions.interpolatePoint(line, Constructors.geomFromEWKT("POINT (2 5)")), 1e-9);
    assertEquals(
        0.0, Functions.interpolatePoint(line, Constructors.geomFromEWKT("POINT (-1 0)")), 1e-9);
    assertEquals(
        20.0, Functions.interpolatePoint(line, Constructors.geomFromEWKT("POINT (9 0)")), 1e-9);

    // Uneven spacing in time: a track that moves slowly on its second segment
    line = Constructors.geomFromEWKT("LINESTRING M (0 0 0, 10 0 10, 20 0 1000)");
    assertEquals(
        5.0, Functions.interpolatePoint(line, Constructors.geomFromEWKT("POINT (5 1)")), 1e-9);
    assertEquals(
        505.0, Functions.interpolatePoint(line, Constructors.geomFromEWKT("POINT (15 1)")), 1e-9);

    // Decreasing measures on an XYZM line
    line = Constructors.geomFromEWKT("LINESTRING ZM (0 0 5 100, 10 0 5 90, 10 10 5 0)");
    assertEquals(
        45.0, Functions.interpolatePoint(line, Constructors.geomFromEWKT("POINT (10 5)")), 1e-9);

    // A stationary track (zero-length segment) keeps the measure of the first closest vertex
    line = Constructors.geomFromEWKT("LINESTRING M (0 0 0, 0 0 10, 10 0 20)");
    assertEquals(
        0.0, Functions.interpolatePoint(line, Constructors.geomFromEWKT("POINT (0 1)")), 1e-9);
    assertEquals(
        0.0, Functions.interpolatePoint(line, Constructors.geomFromEWKT("POINT (-1 0)")), 1e-9);
    assertEquals(
        15.0, Functions.interpolatePoint(line, Constructors.geomFromEWKT("POINT (5 1)")), 1e-9);
  }

  @Test
  public void emptyPoint() throws ParseException {
    Geometry point = Constructors.geomFromEWKT("POINT(1 1)");
    Geometry emptyPoint = Constructors.geomFromEWKT("POINT EMPTY");

    double actualX = Functions.x(point);
    double expectedX = 1.0;
    assertEquals(expectedX, actualX, 1e-6);

    assertNull(Functions.x(emptyPoint));
    assertNull(Functions.y(emptyPoint));
    assertNull(Functions.z(emptyPoint));
    assertNull(Functions.m(emptyPoint));

    assertFalse(Functions.hasM(emptyPoint));
    assertFalse(Functions.hasZ(emptyPoint));
  }

  @Test
  public void subdividePreservesAreaWithFixedPrecision() throws ParseException {
    GeometryFactory factory = new GeometryFactory(new PrecisionModel(1), 4326);
    Geometry polygon = new WKTReader(factory).read("POLYGON ((0 0, 2 -1, 5 0, 5 1, 0 2, 0 0))");
    // The cut at x = 2 meets the upper edge at y = 1.6. Rounding it to 2 adds a unit of area.
    Geometry[] parts = Functions.subDivide(polygon, 5);
    assertEquals(2, parts.length);
    assertEquals(10.0, parts[0].getArea() + parts[1].getArea(), FP_TOLERANCE);
  }

  @Test
  public void subdivideInvalidMaxVertices() {
    LineString lineString = GEOMETRY_FACTORY.createLineString(coordArray(0, 0, 99, 99));
    IllegalArgumentException e =
        assertThrows(IllegalArgumentException.class, () -> Functions.subDivide(lineString, 4));
    assertEquals("ST_Subdivide needs 5 or more max vertices", e.getMessage());
  }

  @Test
  public void segmentize() {
    LineString emptyLineString = GEOMETRY_FACTORY.createLineString();
    Geometry actual = Functions.segmentize(emptyLineString, 0.5);
    Geometry expected = emptyLineString;
    assertEquals(actual, expected);

    MultiLineString multiLineString =
        GEOMETRY_FACTORY.createMultiLineString(
            new LineString[] {
              GEOMETRY_FACTORY.createLineString(coordArray(0, 0, 0, 1, 0, 9)),
              GEOMETRY_FACTORY.createLineString(coordArray(1, 10, 1, 18))
            });
    actual = Functions.segmentize(multiLineString, 5);
    expected =
        GEOMETRY_FACTORY.createMultiLineString(
            new LineString[] {
              GEOMETRY_FACTORY.createLineString(coordArray(0, 0, 0, 1, 0, 5, 0, 9)),
              GEOMETRY_FACTORY.createLineString(coordArray(1, 10, 1, 14, 1, 18))
            });
    assertEquals(expected, actual);

    Polygon polygon = GEOMETRY_FACTORY.createPolygon(coordArray(0, 0, 0, 8, 30, 0, 0, 0));
    actual = Functions.segmentize(polygon, 10);
    expected =
        GEOMETRY_FACTORY.createPolygon(
            coordArray(0, 0, 0, 8, 7.5, 6, 15, 4, 22.5, 2, 30, 0, 20, 0, 10, 0, 0, 0));
    assertEquals(expected, actual);
  }

  @Test
  public void segmentizeInvalidDistance() {
    LineString lineString = GEOMETRY_FACTORY.createLineString(coordArray(0, 0, 99, 99));
    IllegalArgumentException e =
        assertThrows(IllegalArgumentException.class, () -> Functions.segmentize(lineString, 0));
    assertEquals("maxSegmentLength must be greater than 0", e.getMessage());
  }

  @Test
  public void segmentizeInterpolatesMeasures() throws ParseException {
    WKTWriter writer = new WKTWriter(4);
    Geometry line = Constructors.geomFromWKT("LINESTRING M (0 0 10, 10 0 110, 10 4 150)", 4326);
    Geometry actual = Functions.segmentize(line, 5);
    assertEquals("LINESTRING M(0 0 10, 5 0 60, 10 0 110, 10 4 150)", writer.write(actual));
    assertEquals(4326, actual.getSRID());
    assertEquals("LINESTRING M(0 0 10, 10 0 110, 10 4 150)", writer.write(line));

    Geometry lineZM = Constructors.geomFromWKT("LINESTRING ZM (0 0 1 10, 10 0 2 110)", 0);
    assertEquals(
        "LINESTRING ZM(0 0 1 10, 2.5 0 1.25 35, 5 0 1.5 60, 7.5 0 1.75 85, 10 0 2 110)",
        writer.write(Functions.segmentize(lineZM, 2.5)));

    Geometry polygon =
        Constructors.geomFromWKT("POLYGON M ((0 0 1, 4 0 3, 4 4 5, 0 4 7, 0 0 1))", 0);
    assertEquals(
        "POLYGON M((0 0 1, 2 0 2, 4 0 3, 4 2 4, 4 4 5, 2 4 6, 0 4 7, 0 2 4, 0 0 1))",
        writer.write(Functions.segmentize(polygon, 2)));

    Geometry collection =
        Constructors.geomFromWKT(
            "GEOMETRYCOLLECTION M (POINT M (1 1 5), MULTILINESTRING M ((0 0 0, 4 0 8), (9 0 3, 9 2 3)))",
            0);
    assertEquals(
        "GEOMETRYCOLLECTION M(POINT M(1 1 5), MULTILINESTRING M((0 0 0, 2 0 4, 4 0 8), (9 0 3, 9 2 3)))",
        writer.write(Functions.segmentize(collection, 2)));

    // a repeated point is left out, as before, and the next segment starts at its measure
    Geometry repeated = Constructors.geomFromWKT("LINESTRING M (0 0 1, 0 0 5, 4 0 9)", 0);
    assertEquals(
        "LINESTRING M(0 0 1, 2 0 7, 4 0 9)", writer.write(Functions.segmentize(repeated, 2)));
    assertEquals("LINESTRING M(0 0 1, 0 0 5, 4 0 9)", writer.write(repeated));

    Geometry stop = Constructors.geomFromWKT("LINESTRING M (0 0 0, 0 0 100, 4 0 104)", 0);
    assertEquals(
        "LINESTRING M(0 0 0, 2 0 102, 4 0 104)", writer.write(Functions.segmentize(stop, 2)));
  }

  /**
   * Computes the intersection over union (IoU) between two geometries. 1.0 indicates a perfect
   * match, while 0.0 indicates no overlap.
   */
  private double intersectionOverUnion(Geometry expected, Geometry actual) {
    double intersectionArea = expected.intersection(actual).getArea();
    double actualArea = actual.getArea();
    return intersectionArea / actualArea;
  }

  @Test
  public void straightSkeleton() throws ParseException {
    // Test with a simple square polygon
    // A square's straight skeleton has 4 edges from corners to center
    Polygon square = GEOMETRY_FACTORY.createPolygon(coordArray(0, 0, 10, 0, 10, 10, 0, 10, 0, 0));
    Geometry result = Functions.straightSkeleton(square);

    // Result should be a MultiLineString
    assertTrue(result instanceof MultiLineString);
    assertFalse(result.isEmpty());
    assertEquals(4, result.getNumGeometries()); // Square has 4 skeleton edges

    // For a square, all skeleton edges should converge at the center point
    Point expectedCenter = GEOMETRY_FACTORY.createPoint(new Coordinate(5, 5));
    int edgesAtCenter = 0;
    for (int i = 0; i < result.getNumGeometries(); i++) {
      LineString edge = (LineString) result.getGeometryN(i);
      Coordinate[] coords = edge.getCoordinates();
      // Check if either endpoint is at the center
      if (coords[0].distance(expectedCenter.getCoordinate()) < 0.01
          || coords[1].distance(expectedCenter.getCoordinate()) < 0.01) {
        edgesAtCenter++;
      }
    }
    assertEquals("All 4 edges should meet at center", 4, edgesAtCenter);

    // Test with an L-shaped polygon
    Polygon lShape =
        GEOMETRY_FACTORY.createPolygon(coordArray(0, 0, 10, 0, 10, 5, 5, 5, 5, 10, 0, 10, 0, 0));
    result = Functions.straightSkeleton(lShape);

    assertTrue(result instanceof MultiLineString);
    assertFalse(result.isEmpty());
    assertTrue("L-shape should have multiple skeleton edges", result.getNumGeometries() >= 4);

    // Test with a rectangular polygon
    Polygon rectangle = GEOMETRY_FACTORY.createPolygon(coordArray(0, 0, 20, 0, 20, 5, 0, 5, 0, 0));
    result = Functions.straightSkeleton(rectangle);

    assertTrue(result instanceof MultiLineString);
    assertFalse(result.isEmpty());
    assertTrue("Rectangle should have at least 4 skeleton edges", result.getNumGeometries() >= 4);
  }

  @Test
  public void straightSkeletonSRID() throws ParseException {
    // Test SRID preservation
    Geometry geom = Constructors.geomFromWKT("POLYGON ((0 0, 10 0, 10 10, 0 10, 0 0))", 4326);
    Geometry result = Functions.straightSkeleton(geom);

    assertEquals(4326, result.getSRID());
    assertTrue(result instanceof MultiLineString);
  }

  @Test
  public void straightSkeletonNullAndEmpty() {
    // Test null geometry
    Geometry result = Functions.straightSkeleton(null);
    assertNull(result);

    // Test empty geometry
    Polygon emptyPolygon = GEOMETRY_FACTORY.createPolygon();
    result = Functions.straightSkeleton(emptyPolygon);
    assertNull(result);
  }

  @Test
  public void straightSkeletonInvalidGeometry() {
    // Test with non-areal geometry (LineString)
    LineString lineString = GEOMETRY_FACTORY.createLineString(coordArray(0, 0, 10, 10));
    IllegalArgumentException e =
        assertThrows(IllegalArgumentException.class, () -> Functions.straightSkeleton(lineString));
    assertEquals(
        "ST_StraightSkeleton only supports Polygon and MultiPolygon geometries", e.getMessage());

    // Test with Point
    Point point = GEOMETRY_FACTORY.createPoint(new Coordinate(5, 5));
    e = assertThrows(IllegalArgumentException.class, () -> Functions.straightSkeleton(point));
    assertEquals(
        "ST_StraightSkeleton only supports Polygon and MultiPolygon geometries", e.getMessage());
  }

  @Test
  public void straightSkeletonMultiPolygon() throws ParseException {
    // Test with MultiPolygon
    Polygon poly1 = GEOMETRY_FACTORY.createPolygon(coordArray(0, 0, 5, 0, 5, 5, 0, 5, 0, 0));
    Polygon poly2 =
        GEOMETRY_FACTORY.createPolygon(coordArray(10, 10, 15, 10, 15, 15, 10, 15, 10, 10));
    MultiPolygon multiPolygon = GEOMETRY_FACTORY.createMultiPolygon(new Polygon[] {poly1, poly2});

    Geometry result = Functions.straightSkeleton(multiPolygon);

    assertTrue(result instanceof MultiLineString);
    assertFalse(result.isEmpty());
    assertEquals(multiPolygon.getSRID(), result.getSRID());
  }

  /*
   * Geometric Verification Tests for ST_StraightSkeleton
   *
   * Verification Strategy:
   *
   * These tests use geometrically predictable shapes where we can mathematically reason about the
   * expected medial axis:
   *
   * | Shape            | Mathematical Property    | Verification Method           |
   * |------------------|--------------------------|-------------------------------|
   * | Narrow Rectangle | Medial axis ≈ centerline | Distance to center line       |
   * | Square           | Symmetry around center   | Distance to centroid          |
   * | Circle           | Collapses to center      | Centroid proximity            |
   * | T-Shape          | Follows topology         | Checks both stem and top bar  |
   * | Any Polygon      | Deterministic            | Consistency across runs       |
   * | Any Polygon      | Geometric validity       | All points inside/on boundary |
   */

  @Test
  public void straightSkeletonRectangleVerification() throws ParseException {
    // Test with a narrow rectangle where straight skeleton should have centerline structure
    // Rectangle from (0,0) to (100,10) - very elongated
    Polygon rectangle =
        GEOMETRY_FACTORY.createPolygon(coordArray(0, 0, 100, 0, 100, 10, 0, 10, 0, 0));
    Geometry result = Functions.straightSkeleton(rectangle);

    assertTrue(result instanceof MultiLineString);
    assertFalse(result.isEmpty());

    // Straight skeleton of a rectangle should have edges connecting corners to interior
    // All skeleton edges should be contained within or touch the polygon
    for (int i = 0; i < result.getNumGeometries(); i++) {
      Geometry part = result.getGeometryN(i);
      assertTrue(
          "Skeleton edges must be inside or intersect the polygon",
          rectangle.contains(part) || rectangle.intersects(part));
    }

    // Check that skeleton has reasonable length (should be less than perimeter)
    double skeletonLength = result.getLength();
    double perimeter = rectangle.getLength();
    assertTrue("Skeleton length should be less than polygon perimeter", skeletonLength < perimeter);
  }

  @Test
  public void straightSkeletonSquareSymmetry() throws ParseException {
    // Test with a square - straight skeleton should converge to center
    // Square centered at origin for easier verification
    Polygon square =
        GEOMETRY_FACTORY.createPolygon(coordArray(-10, -10, 10, -10, 10, 10, -10, 10, -10, -10));
    Geometry result = Functions.straightSkeleton(square);

    assertTrue(result instanceof MultiLineString);
    assertFalse(result.isEmpty());
    assertEquals(4, result.getNumGeometries()); // Square always has 4 skeleton edges

    // For a square, all 4 skeleton edges should meet at the center (0, 0)
    Point expectedCenter = GEOMETRY_FACTORY.createPoint(new Coordinate(0, 0));
    int edgesAtCenter = 0;
    for (int i = 0; i < result.getNumGeometries(); i++) {
      LineString edge = (LineString) result.getGeometryN(i);
      Coordinate[] coords = edge.getCoordinates();
      // Check if either endpoint is at the center
      if (coords[0].distance(expectedCenter.getCoordinate()) < 0.01
          || coords[1].distance(expectedCenter.getCoordinate()) < 0.01) {
        edgesAtCenter++;
      }
    }
    assertEquals("All 4 skeleton edges should converge at the center", 4, edgesAtCenter);
  }

  @Test
  public void straightSkeletonCircleApproximation() throws ParseException {
    // Test with a circular polygon (approximated by many vertices)
    // For a circle, the straight skeleton edges radiate from center to boundary
    double radius = 10.0;
    int numPoints = 16; // Reasonable approximation (16-gon)
    Coordinate[] coords = new Coordinate[numPoints + 1];

    for (int i = 0; i < numPoints; i++) {
      double angle = 2 * Math.PI * i / numPoints;
      coords[i] = new Coordinate(radius * Math.cos(angle), radius * Math.sin(angle));
    }
    coords[numPoints] = coords[0]; // Close the ring

    Polygon circle = GEOMETRY_FACTORY.createPolygon(coords);
    Geometry result = Functions.straightSkeleton(circle);

    assertTrue(result instanceof MultiLineString);
    assertFalse(result.isEmpty());

    // For a regular polygon, straight skeleton has at least N edges
    // (can have more due to intermediate junction points)
    assertTrue(
        "Circle approximation should have at least one edge per vertex",
        result.getNumGeometries() >= numPoints);

    // All skeleton edges should converge at or near the center
    Point center = GEOMETRY_FACTORY.createPoint(new Coordinate(0, 0));
    int edgesNearCenter = 0;
    for (int i = 0; i < result.getNumGeometries(); i++) {
      LineString edge = (LineString) result.getGeometryN(i);
      Coordinate[] edgeCoords = edge.getCoordinates();
      // Check if either endpoint is near the center
      if (edgeCoords[0].distance(center.getCoordinate()) < 0.5
          || edgeCoords[1].distance(center.getCoordinate()) < 0.5) {
        edgesNearCenter++;
      }
    }
    assertTrue(
        "Most skeleton edges should converge near center",
        edgesNearCenter >= numPoints * 0.5); // At least half should be near center
  }

  @Test
  public void straightSkeletonTShapeTopology() throws ParseException {
    // Test with a T-shaped polygon - straight skeleton should reflect T topology
    // Vertical bar: x from 4-6, y from 0-10
    // Horizontal bar: x from 0-10, y from 8-10
    Coordinate[] coords =
        new Coordinate[] {
          new Coordinate(4, 0),
          new Coordinate(6, 0),
          new Coordinate(6, 8),
          new Coordinate(10, 8),
          new Coordinate(10, 10),
          new Coordinate(0, 10),
          new Coordinate(0, 8),
          new Coordinate(4, 8),
          new Coordinate(4, 0)
        };

    Polygon tShape = GEOMETRY_FACTORY.createPolygon(coords);
    Geometry result = Functions.straightSkeleton(tShape);

    assertTrue(result instanceof MultiLineString);
    assertFalse(result.isEmpty());

    // T-shape has 8 vertices, so straight skeleton should have edges
    assertTrue("T-shape should have multiple skeleton edges", result.getNumGeometries() >= 6);

    // All skeleton edges should be inside or touching the T-shape
    for (int i = 0; i < result.getNumGeometries(); i++) {
      Geometry part = result.getGeometryN(i);
      assertTrue(
          "All skeleton edges should be inside or intersect T-shape",
          tShape.contains(part) || tShape.intersects(part));
    }

    // Verify skeleton has reasonable total length
    double skeletonLength = result.getLength();
    assertTrue("Skeleton should have positive length", skeletonLength > 0);
    assertTrue(
        "Skeleton length should be less than perimeter", skeletonLength < tShape.getLength());
  }

  @Test
  public void straightSkeletonConsistency() throws ParseException {
    // Test that running the function twice on the same geometry gives consistent results
    Polygon polygon =
        GEOMETRY_FACTORY.createPolygon(coordArray(0, 0, 10, 0, 10, 5, 5, 5, 5, 10, 0, 10, 0, 0));

    Geometry result1 = Functions.straightSkeleton(polygon);
    Geometry result2 = Functions.straightSkeleton(polygon);

    // Results should be equal (same geometry)
    assertTrue("Multiple runs should produce consistent results", result1.equals(result2));
  }

  @Test
  public void straightSkeletonAllPointsInsidePolygon() throws ParseException {
    // Verify that all coordinate points in the medial axis are inside or on the boundary
    Polygon polygon = GEOMETRY_FACTORY.createPolygon(coordArray(0, 0, 20, 0, 20, 10, 0, 10, 0, 0));
    Geometry result = Functions.straightSkeleton(polygon);

    assertTrue(result instanceof MultiLineString);

    // Extract all coordinates from the medial axis
    Coordinate[] allCoords = result.getCoordinates();

    // Every coordinate should be inside or on the polygon boundary
    for (Coordinate coord : allCoords) {
      Point point = GEOMETRY_FACTORY.createPoint(coord);
      assertTrue(
          "All medial axis points should be inside or on polygon boundary",
          polygon.contains(point) || polygon.touches(point) || polygon.distance(point) < 0.01);
    }
  }

  @Test
  public void approximateMedialAxis() throws ParseException {
    // Test basic functionality with an L-shaped polygon
    // L-shapes have interior edges, unlike simple squares/rectangles
    Polygon lShape =
        GEOMETRY_FACTORY.createPolygon(
            coordArray(0, 0, 100, 0, 100, 40, 40, 40, 40, 100, 0, 100, 0, 0));
    Geometry result = Functions.approximateMedialAxis(lShape);

    assertNotNull(result);
    assertTrue(result instanceof MultiLineString);
    assertTrue(result.getNumGeometries() > 0);

    // Approximate medial axis should have fewer or equal segments than raw skeleton due to
    // filtering
    Geometry straightSkel = Functions.straightSkeleton(lShape);
    assertTrue(
        "Filtered skeleton should have <= segments than raw skeleton",
        result.getNumGeometries() <= straightSkel.getNumGeometries());

    // Test T-shaped polygon - another shape with interior edges
    Polygon tShape =
        GEOMETRY_FACTORY.createPolygon(
            coordArray(45, 0, 55, 0, 55, 40, 70, 40, 70, 50, 30, 50, 30, 40, 45, 40, 45, 0));
    result = Functions.approximateMedialAxis(tShape);
    assertNotNull(result);
    assertTrue(result.getNumGeometries() > 0);
  }

  @Test
  public void approximateMedialAxisSRID() throws ParseException {
    // Use L-shaped polygon to ensure interior edges exist
    Polygon geom =
        GEOMETRY_FACTORY.createPolygon(coordArray(0, 0, 10, 0, 10, 4, 4, 4, 4, 10, 0, 10, 0, 0));
    geom.setSRID(4326);
    Geometry result = Functions.approximateMedialAxis(geom);
    assertEquals(4326, result.getSRID());
  }

  @Test
  public void approximateMedialAxisNullAndEmpty() {
    // Test null input
    Geometry result = Functions.approximateMedialAxis(null);
    assertNull(result);

    // Test empty polygon
    Polygon emptyPolygon = GEOMETRY_FACTORY.createPolygon();
    result = Functions.approximateMedialAxis(emptyPolygon);
    assertNull(result);
  }

  @Test
  public void approximateMedialAxisInvalidGeometry() {
    // Test with LineString (should throw exception)
    LineString lineString = GEOMETRY_FACTORY.createLineString(coordArray(0, 0, 10, 0, 10, 10));
    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class, () -> Functions.approximateMedialAxis(lineString));
    assertTrue(
        e.getMessage().contains("ST_ApproximateMedialAxis only supports Polygon and MultiPolygon"));

    // Test with Point (should throw exception)
    Point point = GEOMETRY_FACTORY.createPoint(new Coordinate(5, 5));
    e = assertThrows(IllegalArgumentException.class, () -> Functions.approximateMedialAxis(point));
    assertTrue(
        e.getMessage().contains("ST_ApproximateMedialAxis only supports Polygon and MultiPolygon"));
  }

  @Test
  public void approximateMedialAxisMultiPolygon() throws ParseException {
    // Create a MultiPolygon with two L-shaped polygons (which have interior edges)
    Polygon poly1 =
        GEOMETRY_FACTORY.createPolygon(coordArray(0, 0, 10, 0, 10, 4, 4, 4, 4, 10, 0, 10, 0, 0));
    Polygon poly2 =
        GEOMETRY_FACTORY.createPolygon(
            coordArray(20, 20, 30, 20, 30, 24, 24, 24, 24, 30, 20, 30, 20, 20));
    MultiPolygon multiPolygon = GEOMETRY_FACTORY.createMultiPolygon(new Polygon[] {poly1, poly2});

    Geometry result = Functions.approximateMedialAxis(multiPolygon);

    assertNotNull(result);
    assertTrue(result instanceof MultiLineString);
    // Should have segments from both polygons
    assertTrue(result.getNumGeometries() > 0);
  }

  @Test
  public void approximateMedialAxisPruningEffectiveness() throws ParseException {
    // Test T-shaped polygon - should demonstrate effective pruning
    // T-shape has many small corner branches that should be pruned
    Polygon tShape =
        GEOMETRY_FACTORY.createPolygon(
            coordArray(45, 0, 55, 0, 55, 40, 70, 40, 70, 50, 30, 50, 30, 40, 45, 40, 45, 0));

    Geometry straightSkel = Functions.straightSkeleton(tShape);
    Geometry prunedSkel = Functions.approximateMedialAxis(tShape);

    // The pruned skeleton should have significantly fewer segments
    assertTrue(
        "Pruned skeleton should have fewer segments for T-shape",
        prunedSkel.getNumGeometries() < straightSkel.getNumGeometries());

    // All points should still be inside or on the polygon
    Coordinate[] allCoords = prunedSkel.getCoordinates();
    for (Coordinate coord : allCoords) {
      Point point = GEOMETRY_FACTORY.createPoint(coord);
      assertTrue(
          "All pruned medial axis points should be inside or on polygon boundary",
          tShape.contains(point) || tShape.touches(point) || tShape.distance(point) < 0.01);
    }
  }

  @Test
  public void approximateMedialAxisConsistency() throws ParseException {
    // Verify that the function produces consistent results for the same input
    Polygon polygon =
        GEOMETRY_FACTORY.createPolygon(coordArray(0, 0, 100, 0, 100, 50, 0, 50, 0, 0));
    Geometry result1 = Functions.approximateMedialAxis(polygon);
    Geometry result2 = Functions.approximateMedialAxis(polygon);

    assertTrue("Results should be equal", result1.equalsExact(result2, 1e-6));
  }

  @Test
  public void approximateMedialAxisAllPointsInsidePolygon() throws ParseException {
    // Verify that all coordinate points in the pruned medial axis are inside or on the boundary
    Polygon polygon = GEOMETRY_FACTORY.createPolygon(coordArray(0, 0, 20, 0, 20, 10, 0, 10, 0, 0));
    Geometry result = Functions.approximateMedialAxis(polygon);

    assertTrue(result instanceof MultiLineString);

    // Extract all coordinates from the medial axis
    Coordinate[] allCoords = result.getCoordinates();

    // Every coordinate should be inside or on the polygon boundary
    for (Coordinate coord : allCoords) {
      Point point = GEOMETRY_FACTORY.createPoint(coord);
      assertTrue(
          "All pruned medial axis points should be inside or on polygon boundary",
          polygon.contains(point) || polygon.touches(point) || polygon.distance(point) < 0.01);
    }
  }

  @Test
  public void approximateMedialAxisPolygonWithHole() throws ParseException {
    // Test polygon with a rectangular hole (donut shape)
    LinearRing shell =
        GEOMETRY_FACTORY.createLinearRing(coordArray(0, 0, 100, 0, 100, 60, 0, 60, 0, 0));
    LinearRing hole =
        GEOMETRY_FACTORY.createLinearRing(coordArray(20, 20, 80, 20, 80, 40, 20, 40, 20, 20));
    Polygon polygonWithHole = GEOMETRY_FACTORY.createPolygon(shell, new LinearRing[] {hole});

    Geometry result = Functions.approximateMedialAxis(polygonWithHole);

    assertNotNull("Result should not be null for polygon with hole", result);
    assertTrue("Result should be MultiLineString", result instanceof MultiLineString);
    assertTrue(
        "Result should have segments, got: " + result.getNumGeometries(),
        result.getNumGeometries() > 0);

    // Verify the result has fewer or equal segments compared to straight skeleton
    Geometry straightSkel = Functions.straightSkeleton(polygonWithHole);
    assertNotNull("Straight skeleton should not be null", straightSkel);
    assertTrue(
        "Pruned skeleton should have <= segments than raw skeleton. Pruned: "
            + result.getNumGeometries()
            + ", Raw: "
            + straightSkel.getNumGeometries(),
        result.getNumGeometries() <= straightSkel.getNumGeometries());
  }

  @Test
  public void testGeoHashNeighborsKnownValues() {
    // Known values from geohash-java: GeoHashTest.testKnownNeighbouringHashes()
    // Center: "u1pb"
    assertEquals("u1pc", Functions.geohashNeighbor("u1pb", "n"));
    assertEquals("u0zz", Functions.geohashNeighbor("u1pb", "s"));
    assertEquals("u300", Functions.geohashNeighbor("u1pb", "e"));
    assertEquals("u1p8", Functions.geohashNeighbor("u1pb", "w"));

    // Double east: u1pb -> e -> u300 -> e -> u302
    assertEquals("u302", Functions.geohashNeighbor(Functions.geohashNeighbor("u1pb", "e"), "e"));
  }

  @Test
  public void testGeoHashNeighborsAllEight() {
    // Known values from geohash-java: GeoHashTest.testKnownAdjacentNeighbours()
    // Center: "dqcjqc"
    String[] neighbors = Functions.geohashNeighbors("dqcjqc");
    assertNotNull(neighbors);
    assertEquals(8, neighbors.length);
    // Verify all 8 expected values are present
    java.util.Set<String> expected =
        new java.util.HashSet<>(
            java.util.Arrays.asList(
                "dqcjqf", "dqcjr4", "dqcjr1", "dqcjr0", "dqcjq9", "dqcjq8", "dqcjqb", "dqcjqd"));
    java.util.Set<String> actual = new java.util.HashSet<>(java.util.Arrays.asList(neighbors));
    assertEquals(expected, actual);

    // Center: "u1x0dfg" (7-char precision)
    neighbors = Functions.geohashNeighbors("u1x0dfg");
    assertNotNull(neighbors);
    assertEquals(8, neighbors.length);
    expected =
        new java.util.HashSet<>(
            java.util.Arrays.asList(
                "u1x0dg4", "u1x0dg5", "u1x0dgh", "u1x0dfu", "u1x0dfs", "u1x0dfe", "u1x0dfd",
                "u1x0dff"));
    actual = new java.util.HashSet<>(java.util.Arrays.asList(neighbors));
    assertEquals(expected, actual);

    // Center: "sp2j" (near prime meridian — neighbors cross into "ezr*" prefix)
    neighbors = Functions.geohashNeighbors("sp2j");
    assertNotNull(neighbors);
    assertEquals(8, neighbors.length);
    expected =
        new java.util.HashSet<>(
            java.util.Arrays.asList(
                "ezry", "sp2n", "sp2q", "sp2m", "sp2k", "sp2h", "ezru", "ezrv"));
    actual = new java.util.HashSet<>(java.util.Arrays.asList(neighbors));
    assertEquals(expected, actual);
  }

  @Test
  public void testGeoHashNeighborNearMeridian() {
    // From geohash-java: GeoHashTest.testNeibouringHashesNearMeridian()
    // "sp2j" is near the prime meridian; western neighbors cross into "ezr*" prefix
    assertEquals("ezrv", Functions.geohashNeighbor("sp2j", "w"));
    assertEquals("ezrt", Functions.geohashNeighbor(Functions.geohashNeighbor("sp2j", "w"), "w"));
  }

  @Test
  public void testGeoHashNeighborCircleMovement() {
    // Moving E -> S -> W -> N should return to the starting cell
    // From geohash-java: GeoHashTest.testMovingInCircle()
    String[] testHashes = {"u1pb", "sp2j", "ezrv", "dqcjqc", "u1x0dfg", "pbpbpbpbpbpb"};
    for (String start : testHashes) {
      String result = Functions.geohashNeighbor(start, "e");
      result = Functions.geohashNeighbor(result, "s");
      result = Functions.geohashNeighbor(result, "w");
      result = Functions.geohashNeighbor(result, "n");
      assertEquals("Circle movement failed for " + start, start, result);
    }
  }

  @Test
  public void testGeoHashNeighborCaseInsensitive() {
    assertEquals(Functions.geohashNeighbor("u1pb", "n"), Functions.geohashNeighbor("u1pb", "N"));
    assertEquals(Functions.geohashNeighbor("u1pb", "ne"), Functions.geohashNeighbor("u1pb", "NE"));
    assertEquals(Functions.geohashNeighbor("u1pb", "sw"), Functions.geohashNeighbor("u1pb", "SW"));
  }

  @Test
  public void testGeoHashNeighborsNullInput() {
    assertNull(Functions.geohashNeighbors(null));
    assertNull(Functions.geohashNeighbor(null, "n"));
  }

  @Test(expected = IllegalArgumentException.class)
  public void testGeoHashNeighborsEmptyInput() {
    Functions.geohashNeighbors("");
  }

  @Test(expected = IllegalArgumentException.class)
  public void testGeoHashNeighborInvalidDirection() {
    Functions.geohashNeighbor("u1pb", "north");
  }

  @Test(expected = IllegalArgumentException.class)
  public void testGeoHashNeighborNullDirection() {
    Functions.geohashNeighbor("u1pb", null);
  }

  @Test(expected = IllegalArgumentException.class)
  public void testGeoHashNeighborsInvalidCharacter() {
    Functions.geohashNeighbors("u1pb!");
  }

  @Test(expected = IllegalArgumentException.class)
  public void testGeoHashNeighborsTooLongInput() {
    // 13 chars * 5 bits = 65 > 64 (MAX_BIT_PRECISION)
    Functions.geohashNeighbors("0123456789abc");
  }

  // =========================================================================
  // Bing Tile function tests
  // =========================================================================

  // --- ST_BingTile (from coordinates and from quadkey) ---

  @Test
  public void testBingTileFromCoordinates() {
    // bing_tile(3, 5, 3) = quadkey "213"
    assertEquals("213", Functions.bingTile(3, 5, 3));
    // bing_tile(21845, 13506, 15) = quadkey "123030123010121"
    assertEquals("123030123010121", Functions.bingTile(21845, 13506, 15));
  }

  @Test
  public void testBingTileQuadKeyRoundTrip() {
    assertEquals("213", Functions.bingTileQuadKey(Functions.bingTile(3, 5, 3)));
    assertEquals(
        "123030123010121", Functions.bingTileQuadKey(Functions.bingTile(21845, 13506, 15)));
  }

  @Test(expected = IllegalArgumentException.class)
  public void testBingTileInvalidEmptyQuadKey() {
    Functions.bingTileQuadKey("");
  }

  @Test(expected = IllegalArgumentException.class)
  public void testBingTileInvalidQuadKeyDigits() {
    Functions.bingTileQuadKey("test");
  }

  @Test(expected = IllegalArgumentException.class)
  public void testBingTileInvalidQuadKeyDigits2() {
    // "12345" contains '4' and '5' which are invalid
    Functions.bingTileQuadKey("12345");
  }

  @Test(expected = IllegalArgumentException.class)
  public void testBingTileQuadKeyTooLong() {
    // quadkey > 23 chars
    Functions.bingTileQuadKey("101010101010101010101010101010100101010101001010");
  }

  @Test(expected = IllegalArgumentException.class)
  public void testBingTileXYOutOfRange() {
    // x=10 at zoom 3 is out of [0, 8) range
    Functions.bingTile(10, 2, 3);
  }

  @Test(expected = IllegalArgumentException.class)
  public void testBingTileXYOutOfRange2() {
    // y=10 at zoom 3 is out of [0, 8) range
    Functions.bingTile(2, 10, 3);
  }

  @Test(expected = IllegalArgumentException.class)
  public void testBingTileZoomOutOfRange() {
    // zoom=37 > 23
    Functions.bingTile(2, 7, 37);
  }

  @Test(expected = IllegalArgumentException.class)
  public void testBingTileZoomZero() {
    // zoom=0 is invalid
    Functions.bingTile(0, 0, 0);
  }

  // --- ST_BingTileAt (point to tile) ---

  @Test
  public void testBingTileAt() {
    // bingTileAt(lon=60, lat=30.12, zoom=15) = tile(21845, 13506, 15)
    String qk = Functions.bingTileAt(60, 30.12, 15);
    assertEquals("123030123010121", qk);
    assertEquals(21845, Functions.bingTileX(qk));
    assertEquals(13506, Functions.bingTileY(qk));

    // bingTileAt(lon=-0.002, lat=0, zoom=1) = tile(0, 1, 1)
    qk = Functions.bingTileAt(-0.002, 0, 1);
    assertEquals(0, Functions.bingTileX(qk));
    assertEquals(1, Functions.bingTileY(qk));
  }

  @Test(expected = IllegalArgumentException.class)
  public void testBingTileAtLongitudeOutOfRange() {
    // longitude 600 is out of range
    Functions.bingTileAt(600, 30.12, 15);
  }

  @Test(expected = IllegalArgumentException.class)
  public void testBingTileAtLatitudeOutOfRange() {
    // latitude 300.12 is out of range
    Functions.bingTileAt(60, 300.12, 15);
  }

  @Test(expected = IllegalArgumentException.class)
  public void testBingTileAtZoomTooSmall() {
    // zoom=0
    Functions.bingTileAt(60, 30.12, 0);
  }

  @Test(expected = IllegalArgumentException.class)
  public void testBingTileAtZoomTooLarge() {
    // zoom=40
    Functions.bingTileAt(60, 30.12, 40);
  }

  // --- ST_BingTileCoordinates (X, Y) ---

  @Test
  public void testBingTileCoordinates() {
    // bing_tile_coordinates('213') = (3, 5)
    assertEquals(3, Functions.bingTileX("213"));
    assertEquals(5, Functions.bingTileY("213"));

    // bing_tile_coordinates('123030123010121') = (21845, 13506)
    assertEquals(21845, Functions.bingTileX("123030123010121"));
    assertEquals(13506, Functions.bingTileY("123030123010121"));
  }

  // --- ST_BingTileZoomLevel ---

  @Test
  public void testBingTileZoomLevel() {
    assertEquals(3, Functions.bingTileZoomLevel("213"));
    assertEquals(15, Functions.bingTileZoomLevel("123030123010121"));
  }

  // --- ST_BingTilesAround ---

  @Test
  public void testBingTilesAround() {
    // bingTilesAround(lon=60, lat=30.12, zoom=1) = ["0", "2", "1", "3"]
    String[] tiles = Functions.bingTilesAround(60, 30.12, 1);
    assertEquals(4, tiles.length);
    assertArrayEquals(new String[] {"0", "2", "1", "3"}, tiles);

    // bingTilesAround(lon=60, lat=30.12, zoom=15) = 9 tiles (3x3 neighborhood)
    tiles = Functions.bingTilesAround(60, 30.12, 15);
    assertEquals(9, tiles.length);
    assertArrayEquals(
        new String[] {
          "123030123010102",
          "123030123010120",
          "123030123010122",
          "123030123010103",
          "123030123010121",
          "123030123010123",
          "123030123010112",
          "123030123010130",
          "123030123010132"
        },
        tiles);
  }

  @Test
  public void testBingTilesAroundCorner() {
    // corner case at (lon=-180, lat=-85.05112878, zoom=1) = all 4 tiles
    String[] tiles = Functions.bingTilesAround(-180, -85.05112878, 1);
    assertArrayEquals(new String[] {"0", "2", "1", "3"}, tiles);

    // corner at (lon=-180, lat=-85.05112878, zoom=3) = 4 tiles
    tiles = Functions.bingTilesAround(-180, -85.05112878, 3);
    assertArrayEquals(new String[] {"220", "222", "221", "223"}, tiles);
  }

  @Test
  public void testBingTilesAroundEdge() {
    // edge case at (lon=0, lat=-85.05112878, zoom=2) = 6 tiles
    String[] tiles = Functions.bingTilesAround(0, -85.05112878, 2);
    assertArrayEquals(new String[] {"21", "23", "30", "32", "31", "33"}, tiles);

    // edge at (lon=0, lat=85.05112878, zoom=2) = 6 tiles
    tiles = Functions.bingTilesAround(0, 85.05112878, 2);
    assertArrayEquals(new String[] {"01", "03", "10", "12", "11", "13"}, tiles);
  }

  // --- ST_BingTilePolygon ---

  @Test
  public void testBingTilePolygon() {
    // bing_tile_polygon('123030123010121')
    Geometry polygon = Functions.bingTilePolygon("123030123010121");
    assertNotNull(polygon);
    assertTrue(polygon instanceof Polygon);
    assertEquals(5, polygon.getCoordinates().length);

    // Expected envelope for tile '123030123010121'
    Envelope env = polygon.getEnvelopeInternal();
    assertEquals(59.996337890625, env.getMinX(), 1e-10);
    assertEquals(60.00732421875, env.getMaxX(), 1e-10);
    assertEquals(30.11662158281937, env.getMinY(), 1e-10);
    assertEquals(30.12612436422458, env.getMaxY(), 1e-10);
  }

  @Test
  public void testBingTilePolygonBottomRightCorner() {
    // bottom-right corner of tile(1,1,1) = (180, -85.05112877980659)
    Geometry polygon = Functions.bingTilePolygon(Functions.bingTile(1, 1, 1));
    Envelope env = polygon.getEnvelopeInternal();
    assertEquals(180.0, env.getMaxX(), 1e-10);
    assertEquals(-85.05112877980659, env.getMinY(), 1e-10);

    // bottom-right corner of tile(3,3,2) = (180, -85.05112877980659)
    polygon = Functions.bingTilePolygon(Functions.bingTile(3, 3, 2));
    env = polygon.getEnvelopeInternal();
    assertEquals(180.0, env.getMaxX(), 1e-10);
    assertEquals(-85.05112877980659, env.getMinY(), 1e-10);
  }

  @Test
  public void testBingTilePolygonOriginCorner() {
    // top-left corner of tile(0,0,1) bottom-right = (0, 0)
    Geometry polygon = Functions.bingTilePolygon(Functions.bingTile(0, 0, 1));
    Envelope env = polygon.getEnvelopeInternal();
    assertEquals(0.0, env.getMaxX(), 1e-10);
    assertEquals(0.0, env.getMinY(), 1e-10);

    // top-left corner of tile(0,0,1) = (-180, 85.05112877980659)
    assertEquals(-180.0, env.getMinX(), 1e-10);
    assertEquals(85.05112877980659, env.getMaxY(), 1e-10);
  }

  // --- ST_BingTileCellIDs (geometry_to_bing_tiles) ---

  @Test
  public void testBingTileCellIDsPoint() {
    // geometry_to_bing_tiles(POINT(60 30.12), 10) = ["1230301230"]
    Geometry point = GEOMETRY_FACTORY.createPoint(new Coordinate(60, 30.12));
    String[] tiles = Functions.bingTileCellIDs(point, 10);
    assertArrayEquals(new String[] {"1230301230"}, tiles);

    // geometry_to_bing_tiles(POINT(60 30.12), 15) = ["123030123010121"]
    tiles = Functions.bingTileCellIDs(point, 15);
    assertArrayEquals(new String[] {"123030123010121"}, tiles);

    // geometry_to_bing_tiles(POINT(60 30.12), 16) = ["1230301230101212"]
    tiles = Functions.bingTileCellIDs(point, 16);
    assertArrayEquals(new String[] {"1230301230101212"}, tiles);
  }

  @Test
  public void testBingTileCellIDsPolygon() {
    // geometry_to_bing_tiles(POLYGON((0 0, 0 10, 10 10, 10 0)), 6)
    Geometry polygon =
        GEOMETRY_FACTORY.createPolygon(
            coordArray(0.0, 0.0, 0.0, 10.0, 10.0, 10.0, 10.0, 0.0, 0.0, 0.0));
    String[] tiles = Functions.bingTileCellIDs(polygon, 6);
    assertArrayEquals(new String[] {"122220", "122222", "122221", "122223"}, tiles);
  }

  @Test
  public void testBingTileCellIDsTriangle() {
    // geometry_to_bing_tiles(POLYGON((10 10, -10 10, -20 -15, 10 10)), 3)
    Geometry triangle =
        GEOMETRY_FACTORY.createPolygon(
            coordArray(10.0, 10.0, -10.0, 10.0, -20.0, -15.0, 10.0, 10.0));
    String[] tiles = Functions.bingTileCellIDs(triangle, 3);
    assertArrayEquals(new String[] {"033", "211", "122"}, tiles);
  }

  @Test
  public void testBingTileCellIDsEmpty() {
    // POINT EMPTY, POLYGON EMPTY → empty list
    Geometry emptyPoint = GEOMETRY_FACTORY.createPoint();
    assertEquals(0, Functions.bingTileCellIDs(emptyPoint, 10).length);

    Geometry emptyPolygon = GEOMETRY_FACTORY.createPolygon();
    assertEquals(0, Functions.bingTileCellIDs(emptyPolygon, 10).length);
  }

  @Test
  public void testBingTileCellIDsSelfRoundTrip() {
    // geometry_to_bing_tiles(bing_tile_polygon('1230301230'), 10) = ["1230301230"]
    Geometry tilePolygon = Functions.bingTilePolygon("1230301230");
    String[] tiles = Functions.bingTileCellIDs(tilePolygon, 10);
    assertArrayEquals(new String[] {"1230301230"}, tiles);

    // expanding to zoom 11 = 4 child tiles
    tiles = Functions.bingTileCellIDs(tilePolygon, 11);
    assertArrayEquals(
        new String[] {"12303012300", "12303012302", "12303012301", "12303012303"}, tiles);
  }

  @Test
  public void testBingTileCellIDsOnTileBoundaries() {
    for (int zoom : new int[] {1, 11}) {
      for (double[] lonLat :
          new double[][] {
            {0.0, 0.0},
            {-180.0, 10.0},
            {-90.0, 10.0},
            {10.0, 0.0},
            {0.0, 10.0},
            {0.0, 85.05112877980659}
          }) {
        Geometry point = GEOMETRY_FACTORY.createPoint(new Coordinate(lonLat[0], lonLat[1]));
        String[] tiles = Functions.bingTileCellIDs(point, zoom);
        assertArrayEquals(new String[] {Functions.bingTileAt(lonLat[0], lonLat[1], zoom)}, tiles);
      }

      Geometry verticalMeridian =
          GEOMETRY_FACTORY.createLineString(coordArray(0.0, 10.0, 0.0, 20.0));
      String[] verticalTiles = Functions.bingTileCellIDs(verticalMeridian, zoom);
      assertTrue(verticalTiles.length > 0);
      for (String tile : verticalTiles) {
        assertFalse(Functions.bingTilePolygon(tile).disjoint(verticalMeridian));
      }

      Geometry westEdgeLine =
          GEOMETRY_FACTORY.createLineString(coordArray(-180.0, 10.0, -180.0, 20.0));
      String[] westEdgeTiles = Functions.bingTileCellIDs(westEdgeLine, zoom);
      assertTrue(westEdgeTiles.length > 0);
      for (String tile : westEdgeTiles) {
        assertFalse(Functions.bingTilePolygon(tile).disjoint(westEdgeLine));
      }

      Geometry horizontalEquator =
          GEOMETRY_FACTORY.createLineString(coordArray(10.0, 0.0, 20.0, 0.0));
      String[] horizontalTiles = Functions.bingTileCellIDs(horizontalEquator, zoom);
      assertTrue(horizontalTiles.length > 0);
      for (String tile : horizontalTiles) {
        assertFalse(Functions.bingTilePolygon(tile).disjoint(horizontalEquator));
      }
    }

    Geometry boundarySliver =
        GEOMETRY_FACTORY.createPolygon(
            coordArray(-1e-15, 0.0, 0.0, 0.0, 0.0, 10.0, -1e-15, 10.0, -1e-15, 0.0));
    String[] sliverTiles = Functions.bingTileCellIDs(boundarySliver, 1);
    assertArrayEquals(new String[] {"0"}, sliverTiles);
    assertTrue(Functions.bingTilePolygon(sliverTiles[0]).covers(boundarySliver));
  }

  @Test(expected = IllegalArgumentException.class)
  public void testBingTileCellIDsZoomTooSmall() {
    // zoom=0 is invalid
    Geometry point = GEOMETRY_FACTORY.createPoint(new Coordinate(60, 30.12));
    Functions.bingTileCellIDs(point, 0);
  }

  @Test(expected = IllegalArgumentException.class)
  public void testBingTileCellIDsZoomTooLarge() {
    // zoom=40 is invalid
    Geometry point = GEOMETRY_FACTORY.createPoint(new Coordinate(60, 30.12));
    Functions.bingTileCellIDs(point, 40);
  }

  // --- ST_BingTileToGeom ---

  @Test
  public void testBingTileToGeom() {
    String[] quadkeys = new String[] {"0", "1", "2", "3"};
    Geometry[] polygons = Functions.bingTileToGeom(quadkeys);
    assertEquals(4, polygons.length);
    for (Geometry g : polygons) {
      assertTrue(g instanceof Polygon);
      assertEquals(5, g.getCoordinates().length);
    }
  }

  @Test
  public void intersectionRejectsMixedSrids() throws ParseException {
    Geometry polygon =
        Functions.setSRID(
            Constructors.geomFromWKT("POLYGON ((0 0, 10 0, 10 10, 0 10, 0 0))", 0), 3857);
    // a point inside, a point on the boundary, a point outside and a line crossing the boundary
    String[] others = {"POINT (5 5)", "POINT (10 5)", "POINT (20 20)", "LINESTRING (5 5, 20 5)"};
    for (String wkt : others) {
      for (int srid : new int[] {4326, 0}) {
        Geometry other = Functions.setSRID(Constructors.geomFromWKT(wkt, 0), srid);
        IllegalArgumentException e =
            assertThrows(
                wkt, IllegalArgumentException.class, () -> Functions.intersection(polygon, other));
        assertEquals("Operation on mixed SRID geometries (3857 != " + srid + ")", e.getMessage());
        e =
            assertThrows(
                wkt, IllegalArgumentException.class, () -> Functions.intersection(other, polygon));
        assertEquals("Operation on mixed SRID geometries (" + srid + " != 3857)", e.getMessage());
      }
      Geometry sameSrid = Functions.setSRID(Constructors.geomFromWKT(wkt, 0), 3857);
      assertEquals(wkt, 3857, Functions.intersection(polygon, sameSrid).getSRID());
    }
  }
}
