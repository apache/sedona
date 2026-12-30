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

import static org.junit.Assert.*;

import java.util.Random;
import org.apache.sedona.common.approximate.StraightSkeleton;
import org.apache.sedona.common.sphere.Haversine;
import org.apache.sedona.common.sphere.Spheroid;
import org.apache.sedona.common.utils.GeomUtils;
import org.apache.sedona.common.utils.GeometryGeoHashEncoder;
import org.apache.sedona.common.utils.PointGeoHashEncoder;
import org.junit.Test;
import org.locationtech.jts.geom.Coordinate;
import org.locationtech.jts.geom.Geometry;
import org.locationtech.jts.geom.GeometryFactory;
import org.locationtech.jts.geom.Point;
import org.locationtech.jts.geom.Polygon;

/** Exercises the public API, including overloads which delegate to an annotated implementation. */
public class NullOnEmptyTest {
  private static final GeometryFactory FACTORY = new GeometryFactory();

  @Test
  public void geoHashRequiresALocation() throws Exception {
    for (Geometry missing :
        new Geometry[] {
          null,
          FACTORY.createPoint(),
          FACTORY.createLineString(),
          FACTORY.createPolygon(),
          FACTORY.createMultiPoint(),
          FACTORY.createGeometryCollection(new Geometry[] {FACTORY.createPoint()})
        }) {
      assertNull(Functions.geohash(missing, 5));
      assertNull(GeometryGeoHashEncoder.calculate(missing, 5));
    }
    assertNull(PointGeoHashEncoder.calculateGeoHash(null, 5));
    assertNull(PointGeoHashEncoder.calculateGeoHash(FACTORY.createPoint(), 5));
    Geometry mixed = Constructors.geomFromEWKT("MULTIPOINT (EMPTY, (1 1))");
    String expected = Functions.geohash(Constructors.point(1, 1), 5);
    assertNotNull(expected);
    assertEquals(expected, Functions.geohash(mixed, 5));
  }

  @Test
  public void binaryFunctionsCheckEveryGeometryArgument() {
    Point point = FACTORY.createPoint(new Coordinate(1, 1));
    Geometry line =
        FACTORY.createLineString(new Coordinate[] {new Coordinate(0, 0), new Coordinate(2, 2)});
    Geometry emptyCollection =
        FACTORY.createGeometryCollection(
            new Geometry[] {FACTORY.createPoint(), FACTORY.createPolygon()});

    for (Geometry missing : new Geometry[] {null, FACTORY.createPoint(), emptyCollection}) {
      assertMeasurementsAreNull(missing, point);
      assertMeasurementsAreNull(point, missing);
      assertMeasurementsAreNull(missing, missing);
      assertNull(Functions.lineLocatePoint(line, missing));
    }
    assertNull(Functions.lineLocatePoint(null, point));
    assertNull(Functions.lineLocatePoint(FACTORY.createLineString(), point));
    assertEquals(0.5, Functions.lineLocatePoint(line, point), 1e-12);
  }

  private static void assertMeasurementsAreNull(Geometry left, Geometry right) {
    assertNull(Functions.azimuth(left, right));
    assertNull(Functions.distance(left, right));
    assertNull(Functions.distance3d(left, right));
    assertNull(Functions.shortestLine(left, right));
    assertNull(Functions.longestLine(left, right));
    assertNull(Functions.maxDistance(left, right));
    assertNull(Functions.frechetDistance(left, right));
    assertNull(Functions.hausdorffDistance(left, right));
    assertNull(Functions.hausdorffDistance(left, right, 0.5));
    assertNull(GeomUtils.getFrechetDistance(left, right));
    assertNull(GeomUtils.getHausdorffDistance(left, right, 0.5));
    assertNull(Haversine.distance(left, right));
    assertNull(Haversine.distance(left, right, 6371000));
    assertNull(Spheroid.distance(left, right));
  }

  @Test
  public void accessorsAndWritersPropagateMissingGeometry() {
    for (Geometry missing :
        new Geometry[] {null, FACTORY.createPoint(), FACTORY.createGeometryCollection()}) {
      assertNull(Functions.x(missing));
      assertNull(Functions.y(missing));
      assertNull(Functions.z(missing));
      assertNull(Functions.m(missing));
      assertNull(Functions.xMin(missing));
      assertNull(Functions.xMax(missing));
      assertNull(Functions.yMin(missing));
      assertNull(Functions.yMax(missing));
      assertNull(Functions.zMin(missing));
      assertNull(Functions.zMax(missing));
      assertNull(Functions.mMin(missing));
      assertNull(Functions.mMax(missing));
      assertNull(Functions.box2D(missing));
      assertNull(Functions.box3D(missing));
      assertNull(Functions.asGML(missing));
      assertNull(Functions.asKML(missing));
    }
  }

  @Test
  public void geometryResultsPropagateNullAndEmptyInputs() {
    for (Geometry line : new Geometry[] {null, FACTORY.createLineString()}) {
      assertNull(Functions.offsetCurve(line, 1));
      assertNull(Functions.offsetCurve(line, 1, 8));
    }
    StraightSkeleton skeleton = new StraightSkeleton();
    for (Polygon polygon : new Polygon[] {null, FACTORY.createPolygon()}) {
      assertNull(skeleton.computeSkeleton(polygon, 0));
      assertNull(Functions.straightSkeleton(polygon));
      assertNull(Functions.straightSkeleton(polygon, 10));
      assertNull(Functions.approximateMedialAxis(polygon));
      assertNull(Functions.approximateMedialAxis(polygon, 10));
      assertNull(Functions.generatePoints(polygon, 3));
      assertNull(Functions.generatePoints(polygon, 3, 42L));
      assertNull(Functions.generatePoints(polygon, 3, new Random(42)));
    }
  }

  @Test
  public void pointEditorsRequireCoordinates() {
    Point point = FACTORY.createPoint(new Coordinate(1, 2));
    Geometry line =
        FACTORY.createLineString(new Coordinate[] {new Coordinate(0, 0), new Coordinate(2, 2)});
    for (Point missing : new Point[] {null, FACTORY.createPoint()}) {
      assertNull(Functions.addPoint(line, missing));
      assertNull(Functions.addPoint(line, missing, 1));
      assertNull(Functions.setPoint(line, -1, missing));
      assertNull(Functions.project(missing, 1, 0));
      assertNull(Functions.project(missing, 1, 0, true));
    }
    Geometry emptyLine = FACTORY.createLineString();
    assertNull(Functions.addPoint(emptyLine, point));
    assertNull(Functions.addPoint(emptyLine, point, 0));
    assertNull(Functions.setPoint(emptyLine, 0, point));
    assertThrows(IllegalArgumentException.class, () -> Functions.project(emptyLine, 1, 0));
    assertEquals("POINT EMPTY", Functions.project(emptyLine, 1, 0, true).toText());
  }

  @Test
  public void interpolatePointRequiresBothCoordinates() throws Exception {
    Geometry track = Constructors.geomFromEWKT("LINESTRING M (0 0 1, 2 0 3)");
    Point point = FACTORY.createPoint(new Coordinate(1, 1));
    assertNull(Functions.interpolatePoint(FACTORY.createLineString(), point));
    assertNull(Functions.interpolatePoint(track, FACTORY.createPoint()));
    assertNull(Functions.interpolatePoint(null, point));
    assertNull(Functions.interpolatePoint(track, null));
    assertEquals(2.0, Functions.interpolatePoint(track, point), 0.0);
    assertThrows(
        IllegalArgumentException.class,
        () -> Functions.interpolatePoint(FACTORY.createPoint(), point));
    assertThrows(
        IllegalArgumentException.class,
        () -> Functions.interpolatePoint(track, FACTORY.createLineString()));
  }

  @Test
  public void interpolatePointChecksNullsThenTypesBeforeEmptiness() throws Exception {
    Geometry point = FACTORY.createPoint(new Coordinate(1, 2));
    Geometry line = Constructors.geomFromEWKT("LINESTRING (0 0, 2 0)");
    assertNull(Functions.interpolatePoint(point, null));
    assertNull(Functions.interpolatePoint(null, line));
    assertThrows(
        IllegalArgumentException.class,
        () -> Functions.interpolatePoint(point, FACTORY.createPoint()));
    assertThrows(
        IllegalArgumentException.class,
        () -> Functions.interpolatePoint(FACTORY.createLineString(), line));
  }

  @Test
  public void interpolatePointChecksSridsBeforeEmptiness() throws Exception {
    Geometry line = Constructors.geomFromEWKT("SRID=4326;LINESTRING M (0 0 1, 2 0 3)");
    Geometry point = Constructors.geomFromEWKT("SRID=3857;POINT EMPTY");
    IllegalArgumentException error =
        assertThrows(IllegalArgumentException.class, () -> Functions.interpolatePoint(line, point));
    assertTrue(error.getMessage().contains("The Line has SRID 4326 and Point has SRID 3857"));
  }

  @Test
  public void maximumInscribedCircleHasNoResultForEmptyInputs() {
    for (Geometry missing :
        new Geometry[] {
          null, FACTORY.createPoint(), FACTORY.createLineString(), FACTORY.createPolygon()
        }) {
      assertNull(Functions.maximumInscribedCircle(missing));
      assertNull(Functions.maximumInscribedCircle(missing, 0));
      assertNull(Functions.maximumInscribedCircle(missing, 1));
    }
  }

  @Test
  public void makeLineKeepsTheCoordinatesThatRemain() throws Exception {
    Geometry empty = Constructors.geomFromEWKT("SRID=3857;POINT EMPTY");
    Geometry point = Constructors.geomFromEWKT("POINT ZM (1 2 3 4)");
    Geometry line = Functions.makeLine(empty, point);
    assertEquals(3857, line.getSRID());
    assertEquals(2, line.getNumPoints());
    assertEquals(4.0, line.getCoordinates()[1].getM(), 0);
    assertNotSame(line.getCoordinates()[0], line.getCoordinates()[1]);
    assertEquals("LINESTRING (1 2, 1 2)", line.toText());
    assertEquals(line.toText(), Functions.makeLine(new Geometry[] {point, empty}).toText());
    assertEquals("LINESTRING EMPTY", Functions.makeLine(empty, empty).toText());
    assertEquals(line.toText(), Functions.makeLine(empty, line).toText());
  }

  @Test
  public void voronoiUsesTheExtentEnvelopeAndPreservesTheInputFactory() throws Exception {
    Geometry sites = Constructors.geomFromEWKT("SRID=3857;MULTIPOINT ((0 0), (2 2))");
    for (String extent :
        new String[] {
          "POLYGON EMPTY", "POINT (0 0)", "LINESTRING (0 0, 0 2)", "LINESTRING (0 0, 2 0)"
        }) {
      Geometry result = Functions.voronoiPolygons(sites, 0, Constructors.geomFromEWKT(extent));
      assertEquals("GEOMETRYCOLLECTION EMPTY", result.toText());
      assertSame(sites.getFactory(), result.getFactory());
    }
    assertEquals(2, Functions.voronoiPolygons(sites, 0, null).getNumGeometries());
    assertEquals(
        2,
        Functions.voronoiPolygons(sites, 0, Constructors.geomFromEWKT("LINESTRING (0 0, 2 2)"))
            .getNumGeometries());
  }

  @Test
  public void aNonemptyCollectionCanContainEmptyMembers() {
    Point empty = FACTORY.createPoint();
    Point origin = FACTORY.createPoint(new Coordinate(0, 0));
    Geometry mixed =
        FACTORY.createGeometryCollection(
            new Geometry[] {empty, FACTORY.createPoint(new Coordinate(3, 4))});
    assertEquals(5.0, Functions.distance(origin, mixed), 0.0);
    assertEquals(3.0, Functions.xMin(mixed), 0.0);
    assertNotNull(Functions.asGML(mixed));
    assertNotNull(Functions.asKML(mixed));
  }

  @Test
  public void emptyGeometryRemainsAValueForOtherOperations() {
    Point empty = FACTORY.createPoint();
    assertTrue(Functions.isEmpty(empty));
    assertTrue(Predicates.equals(empty, FACTORY.createPolygon()));
    assertFalse(Predicates.dWithin(empty, empty, 1));
    assertEquals("POINT EMPTY", Functions.asWKT(Functions.envelope(empty)));
    assertEquals(
        "POINT EMPTY",
        Functions.asWKT(Functions.lineInterpolatePoint(FACTORY.createLineString(), 0.5)));
    assertNull(Functions.generatePoints(FACTORY.createMultiPolygon(), 3));
    assertThrows(IllegalArgumentException.class, () -> Functions.generatePoints(empty, 3));
    assertThrows(IllegalArgumentException.class, () -> Functions.angle(empty, empty, empty));
    assertThrows(
        IllegalArgumentException.class,
        () -> Constructors.makeBox2D(empty, FACTORY.createLineString()));
  }
}
