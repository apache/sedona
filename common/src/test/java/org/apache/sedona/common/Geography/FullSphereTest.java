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
package org.apache.sedona.common.Geography;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertTrue;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import org.apache.sedona.common.S2Geography.Geography;
import org.apache.sedona.common.S2Geography.PolygonGeography;
import org.apache.sedona.common.S2Geography.WKBGeography;
import org.apache.sedona.common.S2Geography.WkbS2Shape;
import org.apache.sedona.common.geography.Constructors;
import org.apache.sedona.common.geography.Functions;
import org.apache.sedona.common.sphere.Haversine;
import org.junit.Test;
import org.locationtech.jts.io.ParseException;

/** The full sphere as a Geography value: its WKB and WKT, and the functions that read it. */
public class FullSphereTest {
  private static final String FULL_SPHERE = "POLYGON ((0 -90, 0 -90))";
  private static final String SQUARE = "POLYGON ((10 10, 11 10, 11 11, 10 11, 10 10))";
  private static final double EARTH_AREA =
      4.0 * Math.PI * Haversine.AVG_EARTH_RADIUS * Haversine.AVG_EARTH_RADIUS;

  private static Geography geog(String wkt) throws ParseException {
    return Constructors.geogFromWKT(wkt, 4326);
  }

  private static boolean isFullS2Polygon(Geography geography) {
    Geography s2 = ((WKBGeography) geography).getS2Geography();
    return s2 instanceof PolygonGeography && ((PolygonGeography) s2).polygon.isFull();
  }

  @Test
  public void wktAndWkbUseTheOneVertexRing() throws Exception {
    Geography fullSphere = Constructors.geogFromWKT(FULL_SPHERE, 4269);
    assertEquals(4269, fullSphere.getSRID());
    assertEquals(FULL_SPHERE, Functions.asText(fullSphere));
    assertEquals("SRID=4269; " + FULL_SPHERE, Functions.asEWKT(fullSphere));
    assertEquals(
        EARTH_AREA, Functions.area(Constructors.geogFromWKT("POLYGON((0 -90,0 -90))", 0)), 0.0);

    // Little-endian WKB of a polygon with one ring of two (0, -90) points.
    byte[] expected =
        ByteBuffer.allocate(45)
            .order(ByteOrder.LITTLE_ENDIAN)
            .put((byte) 1)
            .putInt(3)
            .putInt(1)
            .putInt(2)
            .putDouble(0.0)
            .putDouble(-90.0)
            .putDouble(0.0)
            .putDouble(-90.0)
            .array();
    byte[] wkb = ((WKBGeography) fullSphere).getWKBBytes();
    assertArrayEquals(expected, wkb);

    // Both readers of the WKB, the S2 parse and the WkbS2Shape predicate path, see the full sphere.
    Geography fromWkb = WKBGeography.fromWKB(wkb, 4269);
    assertTrue(isFullS2Polygon(fromWkb));
    WkbS2Shape shape = new WkbS2Shape(wkb);
    assertEquals(0, shape.numEdges());
    assertTrue(shape.containsOrigin());
    assertEquals(EARTH_AREA, Functions.area(fromWkb), 0.0);

    // JTS pads the ring to four points, and that form reads as the full sphere too.
    assertEquals(EARTH_AREA, Functions.area(geog("POLYGON ((0 -90, 0 -90, 0 -90, 0 -90))")), 0.0);
  }

  @Test
  public void javaSerializationKeepsTheFullSphere() throws Exception {
    ByteArrayOutputStream bytes = new ByteArrayOutputStream();
    try (ObjectOutputStream out = new ObjectOutputStream(bytes)) {
      out.writeObject(Constructors.geogFromWKT(FULL_SPHERE, 4269));
    }
    Geography restored;
    try (ObjectInputStream in =
        new ObjectInputStream(new ByteArrayInputStream(bytes.toByteArray()))) {
      restored = (Geography) in.readObject();
    }
    assertEquals(4269, restored.getSRID());
    assertEquals(EARTH_AREA, Functions.area(restored), 0.0);
  }

  @Test
  public void fullSphereContainsEverything() throws Exception {
    Geography fullSphere = geog(FULL_SPHERE);
    Geography point = geog("POINT (10 10)");
    assertTrue(Functions.contains(fullSphere, point));
    assertTrue(Functions.contains(fullSphere, geog(SQUARE)));
    assertTrue(Functions.intersects(point, fullSphere));
    assertTrue(Functions.within(point, fullSphere));
    assertEquals(0.0, Functions.distance(fullSphere, point), 0.0);
  }

  @Test
  public void areaCountsTheFullSphereInsideMultiPolygonsAndCollections() throws Exception {
    // The sums are exact to rounding: the steradians are added before scaling by R squared.
    double squareArea = Functions.area(geog(SQUARE));
    String multiPolygon =
        "MULTIPOLYGON (((0 -90, 0 -90, 0 -90, 0 -90)), ((10 10, 11 10, 11 11, 10 11, 10 10)))";
    assertEquals(EARTH_AREA + squareArea, Functions.area(geog(multiPolygon)), 1.0);
    assertEquals(
        EARTH_AREA + squareArea,
        Functions.area(
            Functions.createMultiGeography(new Geography[] {geog(FULL_SPHERE), geog(SQUARE)})),
        1.0);
    assertEquals(
        EARTH_AREA, Functions.area(geog("MULTIPOLYGON (((0 -90, 0 -90, 0 -90, 0 -90)))")), 0.0);
    assertEquals(
        EARTH_AREA,
        Functions.area(geog("GEOMETRYCOLLECTION (POLYGON ((0 -90, 0 -90, 0 -90, 0 -90)))")),
        0.0);
  }

  @Test
  public void bufferAndIntersectionKeepTheFullSphere() throws Exception {
    Geography fullSphere = Constructors.geogFromWKT(FULL_SPHERE, 4269);
    for (double radius : new double[] {1000.0, -1000.0}) {
      Geography buffered = Functions.buffer(fullSphere, radius);
      assertEquals(FULL_SPHERE, Functions.asText(buffered));
      assertEquals(4269, buffered.getSRID());
    }
    assertEquals(FULL_SPHERE, Functions.asText(Functions.intersection(fullSphere, fullSphere)));
    assertEquals(SQUARE, Functions.asText(Functions.intersection(fullSphere, geog(SQUARE))));
  }

  @Test
  public void onlyOneRingAtExactlyZeroMinusNinetyIsTheFullSphere() throws Exception {
    Geography point = geog("POINT (10 10)");
    String[] degenerate = {
      "POLYGON ((-180 -90, 180 -90, 180 -90, -180 -90, -180 -90))",
      "POLYGON ((10 -90, 10 -90, 10 -90, 10 -90))",
      "POLYGON ((0 -89.99999999, 0 -89.99999999, 0 -89.99999999, 0 -89.99999999))",
    };
    for (String wkt : degenerate) {
      Geography geography = geog(wkt);
      assertFalse(wkt, isFullS2Polygon(geography));
      assertFalse(wkt, Functions.intersects(point, geography));
      assertEquals(wkt, 0.0, Functions.area(geography), 0.0);
      assertEquals(wkt, Functions.asText(geography));
    }

    String withHole = "POLYGON ((0 -90, 0 -90, 0 -90, 0 -90), (0 0, 1 0, 1 1, 0 0))";
    Geography geography = geog(withHole);
    assertFalse(isFullS2Polygon(geography));
    assertNotEquals(0, new WkbS2Shape(((WKBGeography) geography).getWKBBytes()).numEdges());
    assertNotEquals(EARTH_AREA, Functions.area(geography), 1.0);
  }
}
