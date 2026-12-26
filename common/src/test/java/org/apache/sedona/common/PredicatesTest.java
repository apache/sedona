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
import static org.apache.sedona.common.Functions.crossesDateLine;
import static org.junit.Assert.*;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.function.BiFunction;
import org.apache.sedona.common.geometryObjects.Box2D;
import org.apache.sedona.common.geometryObjects.Box3D;
import org.apache.sedona.common.geometrySerde.GeometrySerializer;
import org.datasyslab.jts.geom.impl.DeclaredCoordinateSequence;
import org.junit.Test;
import org.locationtech.jts.geom.Coordinate;
import org.locationtech.jts.geom.CoordinateSequence;
import org.locationtech.jts.geom.CoordinateSequenceFactory;
import org.locationtech.jts.geom.Geometry;
import org.locationtech.jts.geom.GeometryCollection;
import org.locationtech.jts.geom.GeometryFactory;
import org.locationtech.jts.geom.LineString;
import org.locationtech.jts.geom.Point;
import org.locationtech.jts.geom.PrecisionModel;
import org.locationtech.jts.geom.impl.CoordinateArraySequence;
import org.locationtech.jts.geom.impl.CoordinateArraySequenceFactory;
import org.locationtech.jts.geom.impl.PackedCoordinateSequenceFactory;
import org.locationtech.jts.io.ParseException;
import org.locationtech.jts.io.WKBWriter;

public class PredicatesTest extends TestBase {

  private static final GeometryFactory GEOMETRY_FACTORY = new GeometryFactory();

  @Test
  public void testContainsAcrossCollectionMembers() throws ParseException {
    Geometry adjacent =
        geomFromEWKT(
            "GEOMETRYCOLLECTION (POLYGON ((0 0, 2 0, 2 2, 0 2, 0 0)), "
                + "POLYGON ((2 0, 4 0, 4 2, 2 2, 2 0)))");
    Geometry spanning = geomFromEWKT("POLYGON ((1 0.5, 3 0.5, 3 1.5, 1 1.5, 1 0.5))");
    assertTrue(Predicates.contains(adjacent, spanning));
    assertTrue(Predicates.within(spanning, adjacent));
    assertFalse(Predicates.contains(spanning, adjacent));
    assertFalse(Predicates.within(adjacent, spanning));
  }

  @Test
  public void testContainsWithOverlappingCollectionMembers() throws ParseException {
    Geometry overlapping =
        geomFromEWKT(
            "GEOMETRYCOLLECTION (POLYGON ((0 0, 2 0, 2 2, 0 2, 0 0)), "
                + "POLYGON ((1 0, 3 0, 3 2, 1 2, 1 0)))");
    Geometry interior = geomFromEWKT("POINT (2 1)");
    Geometry boundary = geomFromEWKT("POINT (2 0)");
    assertTrue(Predicates.contains(overlapping, interior));
    assertTrue(Predicates.within(interior, overlapping));
    assertFalse(Predicates.contains(overlapping, boundary));
    assertFalse(Predicates.within(boundary, overlapping));
  }

  @Test
  public void testCrossesGeometryCollections() throws ParseException {
    // The original report: a collection containing a line endpoint does not cross the line.
    assertCrosses("LINESTRING (1 1, 1 2)", "GEOMETRYCOLLECTION (POINT (1 1))", false);
    assertCrosses("LINESTRING (0 0, 2 2)", "GEOMETRYCOLLECTION (POINT (1 1), POINT (3 3))", true);
    assertCrosses(
        "LINESTRING (0 0, 2 2)", "GEOMETRYCOLLECTION (POINT (10 10), LINESTRING (0 2, 2 0))", true);
    assertCrosses(
        "GEOMETRYCOLLECTION (LINESTRING (0 0, 2 2))",
        "GEOMETRYCOLLECTION (LINESTRING (0 2, 2 0))",
        true);
    assertCrosses("LINESTRING (0 0, 2 2)", "GEOMETRYCOLLECTION (LINESTRING (3 3, 4 4))", false);
    assertCrosses("LINESTRING (0 0, 2 2)", "GEOMETRYCOLLECTION (LINESTRING (1 1, 3 3))", false);
  }

  @Test
  public void testCrossesNestedGeometryCollections() throws ParseException {
    assertCrosses(
        "LINESTRING (0 0, 2 2)",
        "GEOMETRYCOLLECTION (POINT EMPTY, GEOMETRYCOLLECTION (LINESTRING (0 2, 2 0)))",
        true);
  }

  @Test
  public void testCrossesGeometryCollectionUnion() throws ParseException {
    String polygon = "POLYGON ((1 1, 4 1, 4 4, 1 4, 1 1))";
    assertCrosses("LINESTRING (0 0, 2 2)", polygon, true);
    // The line crosses the polygon, but the entire collection has an area intersection.
    // Evaluating components separately and OR-ing their results would incorrectly return true.
    assertCrosses(
        "GEOMETRYCOLLECTION (LINESTRING (0 0, 2 2), "
            + "POLYGON ((-1 -1, 3 -1, 3 3, -1 3, -1 -1)))",
        polygon,
        false);
  }

  @Test
  public void testCrossesEmptyGeometryCollections() throws ParseException {
    assertCrosses("GEOMETRYCOLLECTION EMPTY", "LINESTRING (0 0, 2 2)", false);
    assertCrosses(
        "GEOMETRYCOLLECTION (POINT EMPTY, LINESTRING EMPTY)", "LINESTRING (0 0, 2 2)", false);
    assertCrosses("GEOMETRYCOLLECTION EMPTY", "GEOMETRYCOLLECTION EMPTY", false);
  }

  private static void assertCrosses(String leftWkt, String rightWkt, boolean expected)
      throws ParseException {
    Geometry left = geomFromEWKT(leftWkt);
    Geometry right = geomFromEWKT(rightWkt);
    assertEquals(leftWkt + " crosses " + rightWkt, expected, Predicates.crosses(left, right));
    assertEquals(rightWkt + " crosses " + leftWkt, expected, Predicates.crosses(right, left));
  }

  @Test
  public void testBoxIntersects() {
    Box2D a = new Box2D(0.0, 0.0, 5.0, 5.0);

    // Full overlap
    assertTrue(Predicates.boxIntersects(a, new Box2D(1.0, 1.0, 2.0, 2.0)));
    // Partial overlap
    assertTrue(Predicates.boxIntersects(a, new Box2D(3.0, 3.0, 7.0, 7.0)));
    // Edge-touching (closed intervals)
    assertTrue(Predicates.boxIntersects(a, new Box2D(5.0, 0.0, 10.0, 5.0)));
    // Corner-touching (closed intervals)
    assertTrue(Predicates.boxIntersects(a, new Box2D(5.0, 5.0, 10.0, 10.0)));
    // Disjoint on X
    assertFalse(Predicates.boxIntersects(a, new Box2D(6.0, 0.0, 10.0, 5.0)));
    // Disjoint on Y
    assertFalse(Predicates.boxIntersects(a, new Box2D(0.0, 6.0, 5.0, 10.0)));
  }

  @Test
  public void testBoxContains() {
    Box2D outer = new Box2D(0.0, 0.0, 10.0, 10.0);

    assertTrue(Predicates.boxContains(outer, new Box2D(2.0, 2.0, 5.0, 5.0)));
    // Boundaries are inclusive
    assertTrue(Predicates.boxContains(outer, new Box2D(0.0, 0.0, 10.0, 10.0)));
    assertTrue(Predicates.boxContains(outer, new Box2D(0.0, 0.0, 1.0, 1.0)));
    // Outside on X
    assertFalse(Predicates.boxContains(outer, new Box2D(-1.0, 0.0, 5.0, 5.0)));
    // Crosses boundary on X
    assertFalse(Predicates.boxContains(outer, new Box2D(5.0, 0.0, 11.0, 5.0)));
  }

  @Test
  public void testDWithinBox2D() {
    Box2D a = new Box2D(0.0, 0.0, 10.0, 10.0);

    // Overlapping → distance 0, matches any non-negative radius.
    assertTrue(Predicates.dWithin(a, new Box2D(5.0, 5.0, 15.0, 15.0), 0.0));
    // Edge-touching → distance 0 (closed-interval).
    assertTrue(Predicates.dWithin(a, new Box2D(10.0, 0.0, 20.0, 10.0), 0.0));
    // Corner-touching diagonally → distance 0.
    assertTrue(Predicates.dWithin(a, new Box2D(10.0, 10.0, 20.0, 20.0), 0.0));
    // Separated by 1 on X only → distance 1.0.
    Box2D rightOf = new Box2D(11.0, 0.0, 20.0, 10.0);
    assertTrue(Predicates.dWithin(a, rightOf, 1.0));
    assertFalse(Predicates.dWithin(a, rightOf, 0.999));
    // Separated by (3, 4) → distance 5 (Pythagorean).
    Box2D diagonal = new Box2D(13.0, 14.0, 20.0, 20.0);
    assertTrue(Predicates.dWithin(a, diagonal, 5.0));
    assertFalse(Predicates.dWithin(a, diagonal, 4.999));
    // Negative radius never matches, even for overlapping boxes.
    assertFalse(Predicates.dWithin(a, a, -1.0));
  }

  @Test
  public void testDWithinBox2DRejectInvertedBounds() {
    Box2D normal = new Box2D(0.0, 0.0, 5.0, 5.0);
    Box2D wrapX = new Box2D(170.0, 10.0, -170.0, 20.0);
    IllegalArgumentException ex =
        assertThrows(IllegalArgumentException.class, () -> Predicates.dWithin(wrapX, normal, 1.0));
    assertTrue(ex.getMessage().contains("inverted bounds"));
  }

  @Test
  public void testBoxPredicatesRejectInvertedBounds() {
    // Box2D allows xmin > xmax (reserved for future antimeridian wraparound); planar predicates
    // refuse to evaluate them rather than silently returning misleading results.
    Box2D normal = new Box2D(0.0, 0.0, 5.0, 5.0);
    Box2D wrapX = new Box2D(170.0, 10.0, -170.0, 20.0); // longitude crosses antimeridian
    Box2D wrapY = new Box2D(0.0, 5.0, 5.0, 0.0); // ymin > ymax

    IllegalArgumentException ex1 =
        assertThrows(IllegalArgumentException.class, () -> Predicates.boxIntersects(wrapX, normal));
    assertTrue(ex1.getMessage().contains("inverted bounds"));

    IllegalArgumentException ex2 =
        assertThrows(IllegalArgumentException.class, () -> Predicates.boxContains(normal, wrapY));
    assertTrue(ex2.getMessage().contains("inverted bounds"));
  }

  @Test
  public void testBox3DIntersects() {
    Box3D a = new Box3D(0.0, 0.0, 0.0, 5.0, 5.0, 5.0);

    // Full overlap on all axes
    assertTrue(Predicates.box3dIntersects(a, new Box3D(1.0, 1.0, 1.0, 2.0, 2.0, 2.0)));
    // Partial overlap on all axes
    assertTrue(Predicates.box3dIntersects(a, new Box3D(3.0, 3.0, 3.0, 7.0, 7.0, 7.0)));
    // Face-touching (closed intervals)
    assertTrue(Predicates.box3dIntersects(a, new Box3D(5.0, 0.0, 0.0, 10.0, 5.0, 5.0)));
    // Corner-touching (closed intervals)
    assertTrue(Predicates.box3dIntersects(a, new Box3D(5.0, 5.0, 5.0, 10.0, 10.0, 10.0)));
    // Disjoint on Z only
    assertFalse(Predicates.box3dIntersects(a, new Box3D(0.0, 0.0, 6.0, 5.0, 5.0, 10.0)));
  }

  @Test
  public void testBox3DContains() {
    Box3D outer = new Box3D(0.0, 0.0, 0.0, 10.0, 10.0, 10.0);

    assertTrue(Predicates.box3dContains(outer, new Box3D(2.0, 2.0, 2.0, 5.0, 5.0, 5.0)));
    // Equal boxes contain each other
    assertTrue(Predicates.box3dContains(outer, new Box3D(0.0, 0.0, 0.0, 10.0, 10.0, 10.0)));
    // Crosses on Z
    assertFalse(Predicates.box3dContains(outer, new Box3D(2.0, 2.0, 2.0, 5.0, 5.0, 11.0)));
  }

  @Test
  public void testBox3DRejectInvertedBounds() {
    Box3D normal = new Box3D(0.0, 0.0, 0.0, 5.0, 5.0, 5.0);
    Box3D wrapZ = new Box3D(0.0, 0.0, 5.0, 5.0, 5.0, 0.0); // zmin > zmax
    IllegalArgumentException ex =
        assertThrows(
            IllegalArgumentException.class, () -> Predicates.box3dIntersects(wrapZ, normal));
    assertTrue(ex.getMessage().contains("inverted bounds"));
  }

  @Test
  public void testDWithinSuccess() {
    Geometry point1 = GEOMETRY_FACTORY.createPoint(new Coordinate(1, 1));
    Geometry point2 = GEOMETRY_FACTORY.createPoint(new Coordinate(2, 2));
    double distance = 1.42;
    boolean actual = Predicates.dWithin(point1, point2, distance);
    assertTrue(actual);
  }

  @Test
  public void testDWithinFailure() {
    Geometry polygon1 = GEOMETRY_FACTORY.createPolygon(coordArray(0, 0, 0, 1, 1, 1, 1, 0, 0, 0));
    Geometry polygon2 = GEOMETRY_FACTORY.createPolygon(coordArray(3, 0, 3, 3, 6, 3, 6, 0, 3, 0));

    double distance = 1.2;
    boolean actual = Predicates.dWithin(polygon1, polygon2, distance);
    assertFalse(actual);
  }

  @Test
  public void testDWithinGeomCollection() {
    Geometry polygon1 = GEOMETRY_FACTORY.createPolygon(coordArray(0, 0, 0, 1, 1, 1, 1, 0, 0, 0));
    Geometry polygon2 = GEOMETRY_FACTORY.createPolygon(coordArray(3, 0, 3, 3, 6, 3, 6, 0, 3, 0));
    Geometry point = GEOMETRY_FACTORY.createPoint(new Coordinate(1.1, 0));
    Geometry geometryCollection =
        GEOMETRY_FACTORY.createGeometryCollection(new Geometry[] {polygon2, point});

    double distance = 1.2;
    boolean actual = Predicates.dWithin(polygon1, geometryCollection, distance);
    assertTrue(actual);
  }

  @Test
  public void testDWithinEmptyGeometries() throws ParseException {
    Geometry origin = GEOMETRY_FACTORY.createPoint(new Coordinate(0, 0));
    Geometry nearOrigin = GEOMETRY_FACTORY.createPoint(new Coordinate(-0.5, -0.5));
    Geometry emptyPoint = GEOMETRY_FACTORY.createPoint();
    Geometry emptyPolygon = GEOMETRY_FACTORY.createPolygon();
    Geometry emptyCollection = GEOMETRY_FACTORY.createGeometryCollection();

    for (Geometry empty : new Geometry[] {emptyPoint, emptyPolygon, emptyCollection}) {
      // Spheroid distance is undefined for empty geometries
      assertFalse(Predicates.dWithin(origin, empty, 1000.0, true));
      assertFalse(Predicates.dWithin(empty, origin, 1000.0, true));
      assertFalse(Predicates.dWithin(empty, empty, 1000.0, true));
      // Planar: JTS would report true once the envelope pre-check passes
      assertFalse(Predicates.dWithin(origin, empty, 1000.0));
      assertFalse(Predicates.dWithin(nearOrigin, empty, 1.0));
      assertFalse(Predicates.dWithin(empty, origin, 1000.0, false));
    }

    // A geometry with an empty component is not empty, so it is still measured
    Geometry partiallyEmpty = geomFromEWKT("GEOMETRYCOLLECTION (POLYGON EMPTY, POINT (0.001 0))");
    assertTrue(Predicates.dWithin(origin, partiallyEmpty, 1000.0, true));
    assertTrue(Predicates.dWithin(origin, partiallyEmpty, 0.01));
  }

  @Test
  public void testDWithin3DGeometryXY() {
    // XY-only inputs fold to z=0, so 3D distance equals 2D distance.
    Geometry point1 = GEOMETRY_FACTORY.createPoint(new Coordinate(1, 1));
    Geometry point2 = GEOMETRY_FACTORY.createPoint(new Coordinate(2, 2));
    assertTrue(Predicates.dWithin3D(point1, point2, 1.42));
    assertFalse(Predicates.dWithin3D(point1, point2, 1.41));
  }

  @Test
  public void testDWithin3DGeometryXYZ() {
    // Pure Z offset of 3 between two points at the same XY.
    Geometry point1 = GEOMETRY_FACTORY.createPoint(new Coordinate(1, 1, 0));
    Geometry point2 = GEOMETRY_FACTORY.createPoint(new Coordinate(1, 1, 3));
    assertTrue(Predicates.dWithin3D(point1, point2, 3.0));
    assertFalse(Predicates.dWithin3D(point1, point2, 2.999));
  }

  @Test
  public void testDWithin3DGeometryThresholdEdge() {
    // 1-1-1 offset gives distance sqrt(3) ≈ 1.7320508; threshold equal to it is inclusive.
    Geometry point1 = GEOMETRY_FACTORY.createPoint(new Coordinate(0, 0, 0));
    Geometry point2 = GEOMETRY_FACTORY.createPoint(new Coordinate(1, 1, 1));
    assertTrue(Predicates.dWithin3D(point1, point2, Math.sqrt(3)));
  }

  @Test
  public void testDWithin3DGeometryXYLineToPoint() throws ParseException {
    // XY LineString vs XY Point — the path that previously hit Distance3DOp's NaN guard
    // and threw "Ordinates must not be NaN". After force3D folding, distance is 0.
    Geometry line = geomFromEWKT("LINESTRING(0 0, 3 4)");
    Geometry point = GEOMETRY_FACTORY.createPoint(new Coordinate(0, 0));
    assertTrue(Predicates.dWithin3D(line, point, 0.0));
    assertTrue(Predicates.dWithin3D(line, point, 1.0));
  }

  @Test
  public void testDWithin3DGeometryXYPolygonToPoint() throws ParseException {
    // XY Polygon vs XY Point at the centroid → distance 0 after Z fold.
    Geometry polygon = geomFromEWKT("POLYGON((0 0, 10 0, 10 10, 0 10, 0 0))");
    Geometry inside = GEOMETRY_FACTORY.createPoint(new Coordinate(5, 5));
    Geometry outside = GEOMETRY_FACTORY.createPoint(new Coordinate(12, 5));
    assertTrue(Predicates.dWithin3D(polygon, inside, 0.0));
    assertTrue(Predicates.dWithin3D(polygon, outside, 2.0));
    assertFalse(Predicates.dWithin3D(polygon, outside, 1.999));
  }

  @Test
  public void testDWithin3DGeometryMixedDimensions() throws ParseException {
    // XYZ point vs XY line. The line's Z folds to 0; the point sits 5 units above the
    // origin, so the 3D distance from (0,0,5) to the nearest point on z=0 line is 5.
    Geometry pointXYZ = geomFromEWKT("POINT Z(0 0 5)");
    Geometry lineXY = geomFromEWKT("LINESTRING(0 0, 10 0)");
    assertTrue(Predicates.dWithin3D(pointXYZ, lineXY, 5.0));
    assertFalse(Predicates.dWithin3D(pointXYZ, lineXY, 4.999));
  }

  @Test
  public void testDWithin3DBoxOverlapping() {
    Box3D a = new Box3D(0.0, 0.0, 0.0, 5.0, 5.0, 5.0);
    Box3D b = new Box3D(4.0, 4.0, 4.0, 6.0, 6.0, 6.0);
    // Overlap → distance 0, matches any non-negative radius.
    assertTrue(Predicates.dWithin3D(a, b, 0.0));
  }

  @Test
  public void testDWithin3DBoxFaceTouching() {
    Box3D a = new Box3D(0.0, 0.0, 0.0, 5.0, 5.0, 5.0);
    // Face touching on x = 5 → distance 0.
    assertTrue(Predicates.dWithin3D(a, new Box3D(5.0, 0.0, 0.0, 10.0, 5.0, 5.0), 0.0));
  }

  @Test
  public void testDWithin3DBoxSeparatedAlongZ() {
    // Separated only on Z by 3 units (Y and X intervals overlap).
    Box3D a = new Box3D(0.0, 0.0, 0.0, 5.0, 5.0, 5.0);
    Box3D b = new Box3D(0.0, 0.0, 8.0, 5.0, 5.0, 10.0);
    assertTrue(Predicates.dWithin3D(a, b, 3.0));
    assertFalse(Predicates.dWithin3D(a, b, 2.999));
  }

  @Test
  public void testDWithin3DBoxDiagonalThreshold() {
    // Diagonally separated by (3, 4, 12) → distance 13 exactly.
    Box3D a = new Box3D(0.0, 0.0, 0.0, 1.0, 1.0, 1.0);
    Box3D b = new Box3D(4.0, 5.0, 13.0, 5.0, 6.0, 14.0);
    assertTrue(Predicates.dWithin3D(a, b, 13.0));
    assertFalse(Predicates.dWithin3D(a, b, 12.999));
  }

  @Test
  public void testDWithin3DBoxRejectInvertedBounds() {
    Box3D normal = new Box3D(0.0, 0.0, 0.0, 5.0, 5.0, 5.0);
    Box3D wrapZ = new Box3D(0.0, 0.0, 5.0, 5.0, 5.0, 0.0);
    IllegalArgumentException ex =
        assertThrows(
            IllegalArgumentException.class, () -> Predicates.dWithin3D(wrapZ, normal, 1.0));
    assertTrue(ex.getMessage().contains("inverted bounds"));
  }

  @Test
  public void testDWithinSpheroid() {
    Geometry seattlePoint = GEOMETRY_FACTORY.createPoint(new Coordinate(-122.335167, 47.608013));
    Geometry newYorkPoint = GEOMETRY_FACTORY.createPoint(new Coordinate(-73.935242, 40.730610));

    double distance = 4000 * 1e3; // distance between NY and Seattle is less than 4000 km
    boolean actual = Predicates.dWithin(newYorkPoint, seattlePoint, distance, true);
    assertTrue(actual);
  }

  @Test
  public void testRelateString() throws ParseException {
    Geometry geom1 = geomFromEWKT("POINT(1 2)");
    Geometry geom2 = Functions.buffer(geomFromEWKT("POINT(1 2)"), 2);
    String actual = Predicates.relate(geom1, geom2);
    assertEquals("0FFFFF212", actual);

    geom1 = geomFromEWKT("LINESTRING(1 2, 3 4)");
    geom2 = geomFromEWKT("LINESTRING(5 6, 7 8)");
    actual = Predicates.relate(geom1, geom2);
    assertEquals("FF1FF0102", actual);

    geom1 = geomFromEWKT("LINESTRING (1 1, 5 5)");
    geom2 = geomFromEWKT("POLYGON ((3 3, 3 7, 7 7, 7 3, 3 3))");
    actual = Predicates.relate(geom1, geom2);
    assertEquals("1010F0212", actual);
  }

  @Test
  public void testEqualsGeometryCollection() throws ParseException {
    Geometry gc1 = geomFromEWKT("GEOMETRYCOLLECTION(POINT(0 0), LINESTRING(0 0, 1 1))");
    Geometry gc2 = geomFromEWKT("GEOMETRYCOLLECTION(POINT(0 0), LINESTRING(0 0, 1 1))");
    assertTrue(Predicates.equals(gc1, gc2));

    Geometry gc3 = geomFromEWKT("GEOMETRYCOLLECTION(POINT(0 0), LINESTRING(0 0, 2 2))");
    assertFalse(Predicates.equals(gc1, gc3));
  }

  @Test
  public void testEqualsEmptyGeometries() throws ParseException {
    // Empty geometries of different types should be considered equal
    Geometry pointEmpty = geomFromEWKT("POINT EMPTY");
    Geometry multipolygonEmpty = geomFromEWKT("MULTIPOLYGON EMPTY");
    assertTrue(Predicates.equals(pointEmpty, multipolygonEmpty));

    // Empty geometries of the same type should be equal
    Geometry linestringEmpty = geomFromEWKT("LINESTRING EMPTY");
    Geometry linestringEmpty2 = geomFromEWKT("LINESTRING EMPTY");
    assertTrue(Predicates.equals(linestringEmpty, linestringEmpty2));

    // An empty geometry and a non-empty geometry should not be equal
    Geometry point = geomFromEWKT("POINT(0 0)");
    assertFalse(Predicates.equals(pointEmpty, point));
  }

  @Test
  public void testEqualsExact() throws ParseException {
    Geometry origin = geomFromEWKT("POINT(0 0)");
    Geometry nearby = geomFromEWKT("POINT(0.03 0.04)");
    assertTrue(Predicates.equalsExact(origin, origin, 0.0));
    assertTrue(Predicates.equalsExact(origin, nearby, 0.05));
    assertTrue(Predicates.equalsExact(origin, nearby, 0.051));
    assertFalse(Predicates.equalsExact(origin, nearby, 0.049));
    assertFalse(Predicates.equalsExact(origin, origin, -1.0));
    assertFalse(Predicates.equalsExact(origin, origin, Double.NaN));
    assertTrue(Predicates.equalsExact(origin, nearby, Double.POSITIVE_INFINITY));

    Geometry line = geomFromEWKT("LINESTRING(0 0, 1 1, 2 0)");
    Geometry reversed = geomFromEWKT("LINESTRING(2 0, 1 1, 0 0)");
    assertFalse(Predicates.equalsExact(line, reversed, 0.0));

    Geometry pointZ1 = geomFromEWKT("POINT Z (1 2 3)");
    Geometry pointZ2 = geomFromEWKT("POINT Z (1 2 99)");
    assertTrue(Predicates.equalsExact(pointZ1, pointZ2, 0.0));

    Geometry pointM1 = geomFromEWKT("POINT M (1 2 3)");
    Geometry pointM2 = geomFromEWKT("POINT M (1 2 99)");
    assertTrue(Predicates.equalsExact(pointM1, pointM2, 0.0));
  }

  @Test
  public void testEqualsExactEmptyAndCollectionStructure() throws ParseException {
    Geometry pointEmpty = geomFromEWKT("POINT EMPTY");
    assertTrue(Predicates.equalsExact(pointEmpty, geomFromEWKT("POINT EMPTY"), 0.0));
    assertFalse(Predicates.equalsExact(pointEmpty, geomFromEWKT("POLYGON EMPTY"), 0.0));

    Geometry collection = geomFromEWKT("GEOMETRYCOLLECTION(POINT(0 0), LINESTRING(0 0, 1 1))");
    Geometry reordered = geomFromEWKT("GEOMETRYCOLLECTION(LINESTRING(0 0, 1 1), POINT(0 0))");
    assertFalse(Predicates.equalsExact(collection, reordered, 0.0));
  }

  @Test
  public void testEqualsIdenticalDimensionsAndOrdinateValues() {
    // Construct explicit coordinate sequences here so the predicate receives the dimensional
    // metadata being compared. Default JTS sequences cannot distinguish ordinary XY from XYZ when
    // every Z ordinate is NaN, so such a sequence counts as XY, as in the geometry serializer; an
    // XYZ layout with NaN Z values needs a declared sequence.
    GeometryFactory factory = coordinateArrayFactory(0);
    Point xy = point(factory, false, false, 1, 2, Double.NaN, Double.NaN);
    Point xyz = point(factory, true, false, 1, 2, 3, Double.NaN);
    Point xym = point(factory, false, true, 1, 2, Double.NaN, 3);
    Point xyzm = point(factory, true, true, 1, 2, 3, 4);

    assertTrue(Predicates.equalsIdentical(xy, xy.copy()));
    assertFalse(Predicates.equalsIdentical(xy, xyz));
    assertFalse(Predicates.equalsIdentical(xyz, xym));
    Point xyzNaN = point(declaredFactory(0), true, false, 1, 2, Double.NaN, Double.NaN);
    assertTrue(Predicates.equalsIdentical(xyzNaN, xyzNaN.copy()));
    assertFalse(Predicates.equalsIdentical(xy, xyzNaN));
    assertTrue(
        Predicates.equalsIdentical(xy, point(factory, true, false, 1, 2, Double.NaN, Double.NaN)));
    assertFalse(Predicates.equalsIdentical(xyz, point(factory, true, false, 1, 2, 4, Double.NaN)));
    assertFalse(Predicates.equalsIdentical(xym, point(factory, false, true, 1, 2, Double.NaN, 4)));
    assertTrue(Predicates.equalsIdentical(xyzm, xyzm.copy()));
    assertFalse(Predicates.equalsIdentical(xyzm, point(factory, true, true, 1, 2, 3, 5)));

    Point nan = point(factory, false, false, Double.NaN, 2, Double.NaN, Double.NaN);
    assertTrue(Predicates.equalsIdentical(nan, nan.copy()));
    assertTrue(
        Predicates.equalsIdentical(
            point(factory, false, false, 1, 0.0, Double.NaN, Double.NaN),
            point(factory, false, false, 1, -0.0, Double.NaN, Double.NaN)));
    assertTrue(
        Predicates.equalsIdentical(
            point(factory, false, false, 1, Double.POSITIVE_INFINITY, Double.NaN, Double.NaN),
            point(factory, false, false, 1, Double.POSITIVE_INFINITY, Double.NaN, Double.NaN)));
    assertFalse(
        Predicates.equalsIdentical(
            point(factory, false, false, 1, Double.POSITIVE_INFINITY, Double.NaN, Double.NaN),
            point(factory, false, false, 1, Double.NEGATIVE_INFINITY, Double.NaN, Double.NaN)));

    Point wgs84 = point(coordinateArrayFactory(4326), false, false, 1, 2, 0, 0);
    Point webMercator = point(coordinateArrayFactory(3857), false, false, 1, 2, 0, 0);
    assertTrue(Predicates.equalsIdentical(wgs84, webMercator));
    assertFalse(Predicates.equalsIdentical(null, null));
    assertFalse(Predicates.equalsIdentical(xy, null));
  }

  @Test
  public void testEqualsIdenticalComparesRepresentedEmptyDimensions() {
    // These empty geometries retain explicit sequence dimensions in memory. An empty XYZ layout
    // needs a declared sequence: a default JTS sequence without Z values counts as XY. Some empty
    // and zero-member values do not retain the declaration after serialization.
    GeometryFactory factory = coordinateArrayFactory(0);
    GeometryFactory declared = declaredFactory(0);
    Point emptyXY = emptyPoint(factory, false, false);
    Point emptyXYZ = emptyPoint(declared, true, false);
    Point emptyXYM = emptyPoint(factory, false, true);

    assertTrue(Predicates.equalsIdentical(emptyXY, emptyXY.copy()));
    assertTrue(Predicates.equalsIdentical(emptyXYZ, emptyXYZ.copy()));
    assertFalse(Predicates.equalsIdentical(emptyXY, emptyXYZ));
    assertFalse(Predicates.equalsIdentical(emptyXYZ, emptyXYM));
    assertFalse(
        Predicates.equalsIdentical(
            emptyXY,
            factory.createLineString(factory.getCoordinateSequenceFactory().create(0, 2, 0))));
    assertFalse(
        Predicates.equalsIdentical(
            factory.createLineString(coordinateSequence(factory, 0, false, false)),
            declared.createLineString(coordinateSequence(declared, 0, true, false))));
    assertFalse(
        Predicates.equalsIdentical(
            factory.createPolygon(
                factory.createLinearRing(coordinateSequence(factory, 0, false, false))),
            declared.createPolygon(
                declared.createLinearRing(coordinateSequence(declared, 0, true, false)))));
  }

  @Test
  public void testEqualsIdenticalRequiresMatchingStructureAndOrder() throws ParseException {
    Geometry line = geomFromEWKT("LINESTRING(0 0, 1 1, 2 0)");
    assertTrue(Predicates.equalsIdentical(line, line.copy()));
    assertFalse(Predicates.equalsIdentical(line, geomFromEWKT("LINESTRING(2 0, 1 1, 0 0)")));
    assertFalse(Predicates.equalsIdentical(line, geomFromEWKT("LINESTRING(0 0, 1 1, 1 1, 2 0)")));
    assertFalse(
        Predicates.equalsIdentical(
            GEOMETRY_FACTORY.createLinearRing(coordArray(0, 0, 1, 1, 2, 0, 0, 0)),
            GEOMETRY_FACTORY.createLineString(coordArray(0, 0, 1, 1, 2, 0, 0, 0))));

    Geometry polygon =
        geomFromEWKT(
            "POLYGON((0 0, 10 0, 10 10, 0 10, 0 0),"
                + "(1 1, 2 1, 1 2, 1 1),(3 3, 4 3, 3 4, 3 3))");
    Geometry holesReordered =
        geomFromEWKT(
            "POLYGON((0 0, 10 0, 10 10, 0 10, 0 0),"
                + "(3 3, 4 3, 3 4, 3 3),(1 1, 2 1, 1 2, 1 1))");
    Geometry shellRotated =
        geomFromEWKT(
            "POLYGON((10 0, 10 10, 0 10, 0 0, 10 0),"
                + "(1 1, 2 1, 1 2, 1 1),(3 3, 4 3, 3 4, 3 3))");
    assertTrue(Predicates.equalsIdentical(polygon, polygon.copy()));
    assertFalse(Predicates.equalsIdentical(polygon, holesReordered));
    assertFalse(Predicates.equalsIdentical(polygon, shellRotated));
  }

  @Test
  public void testEqualsIdenticalCollectionsAndMixedDimensions() throws ParseException {
    GeometryFactory factory = coordinateArrayFactory(0);
    Geometry xy = point(factory, false, false, 0, 0, 0, 0);
    Geometry xyz = point(factory, true, false, 1, 1, 2, 0);
    Geometry xym = point(factory, false, true, 2, 2, 0, 3);
    GeometryCollection mixed = factory.createGeometryCollection(new Geometry[] {xy, xyz, xym});
    GeometryCollection same =
        factory.createGeometryCollection(new Geometry[] {xy.copy(), xyz.copy(), xym.copy()});
    GeometryCollection dimensionChanged =
        factory.createGeometryCollection(
            new Geometry[] {xy.copy(), point(factory, false, true, 1, 1, 0, 2), xym.copy()});

    assertTrue(Predicates.equalsIdentical(mixed, same));
    assertFalse(Predicates.equalsIdentical(mixed, dimensionChanged));
    assertFalse(
        Predicates.equalsIdentical(
            mixed,
            factory.createGeometryCollection(new Geometry[] {xym.copy(), xyz.copy(), xy.copy()})));
    assertFalse(
        Predicates.equalsIdentical(
            geomFromEWKT("MULTIPOINT((0 0))"), geomFromEWKT("GEOMETRYCOLLECTION(POINT(0 0))")));
  }

  @Test
  public void testEqualsIdenticalComparesTaggedAllNaNZFromWKT() throws ParseException {
    Geometry xy = Constructors.geomFromWKT("POINT (1 2)", 0);
    Geometry z = Constructors.geomFromWKT("POINT Z (1 2 NaN)", 0);
    assertFalse(Predicates.equalsIdentical(xy, z));
    assertFalse(
        Predicates.equalsIdentical(
            GeometrySerializer.deserialize(GeometrySerializer.serialize(xy)), z));
    Geometry zFromWkb = Constructors.geomFromWKB(new WKBWriter(3, true).write(z));
    assertTrue(Predicates.equalsIdentical(zFromWkb, z));
    assertFalse(
        Predicates.equalsIdentical(
            Constructors.geomFromWKT("POINT EMPTY", 0),
            Constructors.geomFromWKT("POINT Z EMPTY", 0)));
  }

  @Test
  public void testEqualsIdenticalMatchesSerializedRoundTrip() throws ParseException {
    // WKT parsing stores 2D coordinates with a NaN Z ordinate, while the serializer reads them
    // back as declared XY, so a stored geometry must be identical to the geometry it came from.
    String[] wkts = {
      "POINT (1 2)",
      "POINT Z (1 2 3)",
      "POINT M (1 2 3)",
      "POINT ZM (1 2 3 4)",
      "LINESTRING (0 0, 1 1, 2 0)",
      "LINESTRING Z (0 0 1, 1 1 NaN, 2 0 3)",
      "POLYGON ((0 0, 10 0, 10 10, 0 10, 0 0), (1 1, 2 1, 1 2, 1 1))",
      "MULTIPOINT ((0 0), (1 1))",
      "MULTIPOINT Z ((0 0 1), (1 1 NaN))",
      "MULTILINESTRING ((0 0, 1 1), (2 2, 3 3))",
      "MULTIPOLYGON (((0 0, 1 0, 1 1, 0 0)), ((2 2, 3 2, 3 3, 2 2)))",
      "GEOMETRYCOLLECTION (POINT (1 2), LINESTRING Z (0 0 1, 1 1 2), POINT M (1 2 3))",
      "POINT EMPTY",
      "LINESTRING EMPTY",
      "POLYGON EMPTY",
      "GEOMETRYCOLLECTION EMPTY",
    };
    for (String wkt : wkts) {
      Geometry parsed = geomFromEWKT(wkt);
      Geometry stored = GeometrySerializer.deserialize(GeometrySerializer.serialize(parsed));
      assertTrue(wkt, Predicates.equalsIdentical(parsed, stored));
      assertTrue(wkt, Predicates.equalsIdentical(stored, parsed));
    }

    Geometry storedXY =
        GeometrySerializer.deserialize(GeometrySerializer.serialize(geomFromEWKT("POINT (1 2)")));
    assertFalse(Predicates.equalsIdentical(storedXY, geomFromEWKT("POINT Z (1 2 3)")));
    assertFalse(Predicates.equalsIdentical(storedXY, geomFromEWKT("POINT M (1 2 3)")));
    assertFalse(Predicates.equalsIdentical(storedXY, geomFromEWKT("POINT (1 3)")));
  }

  @Test
  public void testEqualsIdenticalIsSymmetricAndTransitiveAcrossSequenceLayouts() {
    // MultiPoints with the same X/Y values whose members mix default and declared sequences, NaN
    // and set Z values, and measures: some have a storable layout and some do not.
    GeometryFactory array = coordinateArrayFactory(0);
    GeometryFactory declared = declaredFactory(0);
    List<BiFunction<Double, Double, Point>> kinds =
        Arrays.asList(
            (x, y) -> point(array, false, false, x, y, Double.NaN, Double.NaN),
            (x, y) -> point(array, true, false, x, y, Double.NaN, Double.NaN),
            (x, y) -> point(array, true, false, x, y, 5, Double.NaN),
            (x, y) -> point(declared, false, false, x, y, Double.NaN, Double.NaN),
            (x, y) -> point(declared, true, false, x, y, Double.NaN, Double.NaN),
            (x, y) -> point(declared, true, false, x, y, 5, Double.NaN),
            (x, y) -> point(array, false, true, x, y, Double.NaN, Double.NaN));
    List<Geometry> multiPoints = new ArrayList<>();
    for (BiFunction<Double, Double, Point> first : kinds) {
      for (BiFunction<Double, Double, Point> second : kinds) {
        multiPoints.add(
            array.createMultiPoint(new Point[] {first.apply(0.0, 0.0), second.apply(1.0, 1.0)}));
      }
    }
    for (int a = 0; a < multiPoints.size(); a++) {
      for (int b = 0; b < multiPoints.size(); b++) {
        boolean ab = Predicates.equalsIdentical(multiPoints.get(a), multiPoints.get(b));
        assertEquals(
            a + "," + b, ab, Predicates.equalsIdentical(multiPoints.get(b), multiPoints.get(a)));
        if (!ab) {
          continue;
        }
        for (int c = 0; c < multiPoints.size(); c++) {
          if (Predicates.equalsIdentical(multiPoints.get(b), multiPoints.get(c))) {
            assertTrue(
                a + "," + b + "," + c,
                Predicates.equalsIdentical(multiPoints.get(a), multiPoints.get(c)));
          }
        }
      }
    }
  }

  @Test
  public void testEqualsIdenticalComparesComponentTypes() {
    GeometryFactory factory = coordinateArrayFactory(0);
    Coordinate[] closed = coordArray(0, 0, 1, 0, 1, 1, 0, 0);
    Geometry withRing =
        factory.createMultiLineString(new LineString[] {factory.createLinearRing(closed)});
    Geometry withLine =
        factory.createMultiLineString(new LineString[] {factory.createLineString(closed)});
    assertTrue(Predicates.equalsIdentical(withRing, withRing.copy()));
    assertFalse(Predicates.equalsIdentical(withRing, withLine));
    assertFalse(Predicates.equalsIdentical(withLine, withRing));
  }

  @Test
  public void testEqualsIdenticalRejectsMismatchesWithoutReadingZ() {
    // Different sizes or a different first X are found before the coordinate layouts are
    // resolved, which for default sequences means reading every Z value.
    ZCountingSequence line = zCountingSequence(100_000, 0);
    ZCountingSequence shortLine = zCountingSequence(2, 0);
    ZCountingSequence otherFirstX = zCountingSequence(100_000, 1);
    assertFalse(
        Predicates.equalsIdentical(
            GEOMETRY_FACTORY.createLineString(line), GEOMETRY_FACTORY.createLineString(shortLine)));
    assertFalse(
        Predicates.equalsIdentical(
            GEOMETRY_FACTORY.createLineString(line),
            GEOMETRY_FACTORY.createLineString(otherFirstX)));
    assertEquals(0, line.zReads + shortLine.zReads + otherFirstX.zReads);
  }

  /** A default XY sequence (dimension 3, NaN Z) that counts reads of its Z ordinate. */
  private static final class ZCountingSequence extends CoordinateArraySequence {
    private int zReads;

    private ZCountingSequence(Coordinate[] coordinates) {
      super(coordinates, 3, 0);
    }

    @Override
    public double getZ(int index) {
      zReads++;
      return super.getZ(index);
    }

    @Override
    public double getOrdinate(int index, int ordinateIndex) {
      if (ordinateIndex == CoordinateSequence.Z) {
        zReads++;
      }
      return super.getOrdinate(index, ordinateIndex);
    }
  }

  private static ZCountingSequence zCountingSequence(int size, double firstX) {
    Coordinate[] coordinates = new Coordinate[size];
    for (int i = 0; i < size; i++) {
      coordinates[i] = new Coordinate(i == 0 ? firstX : i, i);
    }
    return new ZCountingSequence(coordinates);
  }

  @Test
  public void testEqualsIdenticalIgnoresCoordinateSequenceImplementation() {
    GeometryFactory arrayFactory = coordinateArrayFactory(0);
    GeometryFactory packedFactory =
        new GeometryFactory(
            new PrecisionModel(), 0, PackedCoordinateSequenceFactory.DOUBLE_FACTORY);

    Point arrayPoint = point(arrayFactory, true, true, 1, 2, 3, 4);
    Point packedPoint = point(packedFactory, true, true, 1, 2, 3, 4);
    assertNotEquals(
        arrayPoint.getCoordinateSequence().getClass(),
        packedPoint.getCoordinateSequence().getClass());
    assertTrue(Predicates.equalsIdentical(arrayPoint, packedPoint));
  }

  @Test
  public void testRelateBoolean() throws ParseException {
    Geometry geom1 = geomFromEWKT("POINT(1 2)");
    Geometry geom2 = Functions.buffer(geomFromEWKT("POINT(1 2)"), 2);
    boolean actual = Predicates.relate(geom1, geom2, "0FFFFF212");
    assertTrue(actual);

    actual = Predicates.relate(geom1, geom2, "0F0FFF212");
    assertFalse(actual);

    geom1 = geomFromEWKT("LINESTRING(1 2, 3 4)");
    geom2 = geomFromEWKT("LINESTRING(5 6, 7 8)");
    actual = Predicates.relate(geom1, geom2, "FF1F***02");
    assertTrue(actual);

    actual = Predicates.relate(geom1, geom2, "FF10***02");
    assertFalse(actual);

    geom1 = geomFromEWKT("LINESTRING (1 1, 5 5)");
    geom2 = geomFromEWKT("POLYGON ((3 3, 3 7, 7 7, 7 3, 3 3))");
    actual = Predicates.relate(geom1, geom2, "1010F0212");
    assertTrue(actual);
  }

  @Test
  public void testRelateMatch() {
    String matrix1 = "101202FFF";
    String matrix2 = "TTTTTTFFF";
    boolean actual = Predicates.relateMatch(matrix1, matrix2);
    assertTrue(actual);

    matrix2 = "TTFTTTFFF";
    actual = Predicates.relateMatch(matrix1, matrix2);
    assertFalse(actual);

    matrix1 = "FF1FF0102";
    matrix2 = "FF1F***02";
    actual = Predicates.relateMatch(matrix1, matrix2);
    assertTrue(actual);
  }

  @Test
  public void testCrossesDateLine() throws ParseException {
    Geometry geom1 = geomFromEWKT("LINESTRING(170 30, -170 30)");
    Geometry geom2 = geomFromEWKT("LINESTRING(-120 30, -130 40)");
    Geometry geom3 = geomFromEWKT("POLYGON((175 10, -175 10, -175 -10, 175 -10, 175 10))");
    Geometry geom4 = geomFromEWKT("POLYGON((-120 10, -130 10, -130 -10, -120 -10, -120 10))");
    Geometry geom5 = geomFromEWKT("POINT(180 30)");
    Geometry geom6 =
        geomFromEWKT(
            "POLYGON((160 20, 180 20, 180 -20, 160 -20, 160 20), (165 15, 175 15, 175 -15, 165 -15, 165 15))");
    Geometry geom8 =
        geomFromEWKT(
            "POLYGON((170 -10, -170 -10, -170 10, 170 10, 170 -10), (175 -5, -175 -5, -175 5, 175 5, 175 -5))");

    // Multi-geometry test cases
    Geometry multiGeom1 = geomFromEWKT("MULTILINESTRING((170 30, -170 30), (-120 30, -130 40))");
    Geometry multiGeom2 =
        geomFromEWKT(
            "MULTIPOLYGON(((175 10, -175 10, -175 -10, 175 -10, 175 10)), ((-120 10, -130 10, -130 -10, -120 -10, -120 10)))");
    Geometry multiGeom3 = geomFromEWKT("MULTIPOINT((180 30), (170 -20))");
    Geometry multiGeom4 =
        geomFromEWKT(
            "MULTIPOLYGON(((160 20, 180 20, 180 -20, 160 -20, 160 20)), ((-120 10, -130 10, -130 -10, -120 -10, -120 10)))");

    assertEquals(true, crossesDateLine(geom1));
    assertEquals(false, crossesDateLine(geom2));
    assertEquals(true, crossesDateLine(geom3));
    assertEquals(false, crossesDateLine(geom4));
    assertEquals(false, crossesDateLine(geom5));
    assertEquals(false, crossesDateLine(geom6));
    assertEquals(true, crossesDateLine(geom8));
    assertEquals(true, crossesDateLine(multiGeom1));
    assertEquals(true, crossesDateLine(multiGeom2));
    assertEquals(false, crossesDateLine(multiGeom3));
    assertEquals(false, crossesDateLine(multiGeom4));
  }

  private static GeometryFactory coordinateArrayFactory(int srid) {
    return new GeometryFactory(
        new PrecisionModel(), srid, CoordinateArraySequenceFactory.instance());
  }

  /** Sequences that declare their dimension, as geometries read by the serializer do. */
  private static GeometryFactory declaredFactory(int srid) {
    return new GeometryFactory(new PrecisionModel(), srid, new DeclaredSequenceFactory());
  }

  private static final class DeclaredSequenceFactory implements CoordinateSequenceFactory {
    @Override
    public CoordinateSequence create(Coordinate[] coordinates) {
      return new DeclaredCoordinateSequence(coordinates, 3, 0);
    }

    @Override
    public CoordinateSequence create(CoordinateSequence coordinates) {
      return new DeclaredCoordinateSequence(
          coordinates.toCoordinateArray(), coordinates.getDimension(), coordinates.getMeasures());
    }

    @Override
    public CoordinateSequence create(int size, int dimension) {
      return new DeclaredCoordinateSequence(size, dimension, 0);
    }

    @Override
    public CoordinateSequence create(int size, int dimension, int measures) {
      return new DeclaredCoordinateSequence(size, dimension, measures);
    }
  }

  private static Point point(
      GeometryFactory factory, boolean hasZ, boolean hasM, double x, double y, double z, double m) {
    CoordinateSequence coordinates = coordinateSequence(factory, 1, hasZ, hasM);
    coordinates.setOrdinate(0, CoordinateSequence.X, x);
    coordinates.setOrdinate(0, CoordinateSequence.Y, y);
    if (hasZ) {
      coordinates.setOrdinate(0, CoordinateSequence.Z, z);
    }
    if (hasM) {
      coordinates.setOrdinate(0, coordinates.getDimension() - coordinates.getMeasures(), m);
    }
    return factory.createPoint(coordinates);
  }

  private static Point emptyPoint(GeometryFactory factory, boolean hasZ, boolean hasM) {
    return factory.createPoint(coordinateSequence(factory, 0, hasZ, hasM));
  }

  private static CoordinateSequence coordinateSequence(
      GeometryFactory factory, int size, boolean hasZ, boolean hasM) {
    int measures = hasM ? 1 : 0;
    int dimension = 2 + (hasZ ? 1 : 0) + measures;
    return factory.getCoordinateSequenceFactory().create(size, dimension, measures);
  }
}
