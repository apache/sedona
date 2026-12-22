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

import java.util.EnumSet;
import org.apache.sedona.common.geometryObjects.Box2D;
import org.apache.sedona.common.geometrySerde.CoordinateType;
import org.apache.sedona.common.geometrySerde.GeometrySerializer;
import org.apache.sedona.common.utils.GeomUtils;
import org.junit.Test;
import org.locationtech.jts.geom.*;
import org.locationtech.jts.io.Ordinate;
import org.locationtech.jts.io.ParseException;
import org.locationtech.jts.io.WKBReader;
import org.locationtech.jts.io.WKBWriter;
import org.xml.sax.SAXException;

public class ConstructorsTest {

  @Test
  public void geomFromWKTKeepsTaggedDimensionsWhoseValuesAreAllNaN() throws ParseException {
    // WKT, layout it is stored with
    Object[][] cases = {
      {"POINT Z (1 2 NaN)", CoordinateType.XYZ},
      {"POINT Z EMPTY", CoordinateType.XYZ},
      {"LINESTRING ZM (0 0 NaN NaN, 1 1 NaN NaN)", CoordinateType.XYZM},
      {"POLYGON Z ((0 0 NaN, 1 0 NaN, 1 1 NaN, 0 0 NaN))", CoordinateType.XYZ},
      {"MULTIPOINT Z (0 0 NaN, 1 1 NaN)", CoordinateType.XYZ},
      {"POINT M (1 2 NaN)", CoordinateType.XYM},
      // Untagged WKT is read as before, including a Z in the old JTS syntax
      {"POINT (1 2)", CoordinateType.XY},
      {"POINT (1 2 3)", CoordinateType.XYZ},
      {"POINT (1 2 NaN)", CoordinateType.XY},
      {"POINT EMPTY", CoordinateType.XY},
    };
    for (Object[] c : cases) {
      Geometry geometry = Constructors.geomFromWKT((String) c[0], 0);
      assertEquals((String) c[0], c[1], GeometrySerializer.getCoordinateType(geometry));
      Geometry stored = GeometrySerializer.deserialize(GeometrySerializer.serialize(geometry));
      assertEquals((String) c[0], c[1], GeometrySerializer.getCoordinateType(stored));
    }
    Geometry ewkt = Constructors.geomFromEWKT("SRID=4326;POINT Z (1 2 NaN)");
    assertEquals(4326, ewkt.getSRID());
    assertEquals(CoordinateType.XYZ, GeometrySerializer.getCoordinateType(ewkt));
  }

  @Test
  public void geomFromWKBReadsAPointWithOneNaNOrdinate() throws ParseException {
    Geometry nanX =
        Constructors.geomFromWKB(
            WKBReader.hexToBytes("0101000000000000000000F87F000000000000F03F"));
    assertFalse(nanX.isEmpty());
    assertTrue(Double.isNaN(nanX.getCoordinate().getX()));
    assertEquals(1.0, nanX.getCoordinate().getY(), 0.0);
    // POINT (NaN NaN) is how WKB encodes POINT EMPTY
    assertTrue(
        Constructors.geomFromWKB(WKBReader.hexToBytes("0101000000000000000000F87F000000000000F87F"))
            .isEmpty());
  }

  @Test
  public void geomFromWKT() throws ParseException {
    assertNull(Constructors.geomFromWKT(null, 0));

    Geometry geom = Constructors.geomFromWKT("POINT (1 1)", 0);
    assertEquals(0, geom.getSRID());
    assertEquals("POINT (1 1)", geom.toText());

    geom = Constructors.geomFromWKT("POINT (1 1)", 3006);
    assertEquals(3006, geom.getSRID());
    assertEquals("POINT (1 1)", geom.toText());

    ParseException invalid =
        assertThrows(ParseException.class, () -> Constructors.geomFromWKT("not valid", 0));
    assertEquals("Unknown geometry type: NOT (line 1)", invalid.getMessage());
  }

  @Test
  public void geomFromEWKT() throws ParseException {
    assertNull(Constructors.geomFromEWKT(null));

    Geometry geom = Constructors.geomFromEWKT("POINT (1 1)");
    assertEquals(0, geom.getSRID());
    assertEquals("POINT (1 1)", geom.toText());

    geom = Constructors.geomFromEWKT("SRID=4269; POINT (1 1)");
    assertEquals(4269, geom.getSRID());
    assertEquals("POINT (1 1)", geom.toText());

    geom = Constructors.geomFromEWKT("SRID=4269;POINT (1 1)");
    assertEquals(4269, geom.getSRID());
    assertEquals("POINT (1 1)", geom.toText());

    ParseException invalid =
        assertThrows(ParseException.class, () -> Constructors.geomFromEWKT("not valid"));
    assertEquals("Unknown geometry type: NOT (line 1)", invalid.getMessage());
  }

  @Test
  public void geomFromWKB() throws ParseException {
    GeometryFactory factory = new GeometryFactory();
    Geometry geom = factory.createPoint(new Coordinate(1, 2));

    // Test WKB without SRID
    WKBWriter wkbWriter = new WKBWriter();
    byte[] wkb = wkbWriter.write(geom);
    Geometry result = Constructors.geomFromWKB(wkb);
    assertEquals(geom, result);
    assertEquals(0, result.getSRID());
    assertEquals(0, result.getFactory().getSRID());

    // Test specifying SRID
    result = Constructors.geomFromWKB(wkb, 1000);
    assertEquals(geom, result);
    assertEquals(1000, result.getSRID());
    assertEquals(1000, result.getFactory().getSRID());

    // Test EWKB with SRID
    wkbWriter = new WKBWriter(2, true);
    geom.setSRID(2000);
    wkb = wkbWriter.write(geom);
    result = Constructors.geomFromWKB(wkb);
    assertEquals(geom, result);
    assertEquals(2000, result.getSRID());
    assertEquals(2000, result.getFactory().getSRID());

    // Test overriding SRID
    result = Constructors.geomFromWKB(wkb, 3000);
    assertEquals(geom, result);
    assertEquals(3000, result.getSRID());
    assertEquals(3000, result.getFactory().getSRID());
    result = Constructors.geomFromWKB(wkb, 0);
    assertEquals(geom, result);
    assertEquals(0, result.getSRID());
    assertEquals(0, result.getFactory().getSRID());
  }

  @Test
  public void geomFromWKBPreservesDeclaredDimensionForEmptyGeometry() throws ParseException {
    GeometryFactory factory = new GeometryFactory();
    int[][] layouts = {{2, 0}, {3, 0}, {3, 1}, {4, 1}};

    for (int[] layout : layouts) {
      int dimension = layout[0];
      int measures = layout[1];
      EnumSet<Ordinate> ordinates = EnumSet.of(Ordinate.X, Ordinate.Y);
      if (dimension - measures > 2) {
        ordinates.add(Ordinate.Z);
      }
      if (measures > 0) {
        ordinates.add(Ordinate.M);
      }
      WKBWriter writer = new WKBWriter(dimension);
      writer.setOutputOrdinates(ordinates);

      CoordinateSequence pointSequence =
          factory.getCoordinateSequenceFactory().create(0, dimension, measures);
      Geometry result = Constructors.geomFromWKB(writer.write(factory.createPoint(pointSequence)));
      assertTrue(result instanceof Point);
      assertEquals(dimension, ((Point) result).getCoordinateSequence().getDimension());
      assertEquals(measures, ((Point) result).getCoordinateSequence().getMeasures());

      CoordinateSequence ringSequence =
          factory.getCoordinateSequenceFactory().create(0, dimension, measures);
      Polygon polygon = factory.createPolygon(factory.createLinearRing(ringSequence));
      result = Constructors.geomFromWKB(writer.write(polygon));
      assertTrue(result instanceof Polygon);
      CoordinateSequence resultSequence =
          ((Polygon) result).getExteriorRing().getCoordinateSequence();
      assertEquals(dimension, resultSequence.getDimension());
      assertEquals(measures, resultSequence.getMeasures());
    }
  }

  @Test
  public void mLineFromWKT() throws ParseException {
    assertNull(Constructors.mLineFromText(null, 0));
    assertNull(Constructors.mLineFromText("POINT (1 1)", 0));
    Geometry geom = Constructors.mLineFromText("MULTILINESTRING((1 2, 3 4), (4 5, 6 7))", 0);
    assertEquals(0, geom.getSRID());
    assertEquals("MULTILINESTRING ((1 2, 3 4), (4 5, 6 7))", geom.toText());

    geom = Constructors.mLineFromText("MULTILINESTRING((1 2, 3 4), (4 5, 6 7))", 3306);
    assertEquals(3306, geom.getSRID());
    assertEquals("MULTILINESTRING ((1 2, 3 4), (4 5, 6 7))", geom.toText());

    ParseException invalid =
        assertThrows(
            ParseException.class,
            () -> Constructors.mLineFromText("MULTILINESTRING(not valid)", 0));
    assertEquals("Expected EMPTY or ( but found 'not' (line 1)", invalid.getMessage());
  }

  @Test
  public void mPolyFromWKT() throws ParseException {
    assertNull(Constructors.mPolyFromText(null, 0));
    assertNull(Constructors.mPolyFromText("POINT (1 1)", 0));
    Geometry geom =
        Constructors.mPolyFromText(
            "MULTIPOLYGON(((0 0 ,20 0 ,20 20 ,0 20 ,0 0 ),(5 5 ,5 7 ,7 7 ,7 5 ,5 5)))", 0);
    assertEquals(0, geom.getSRID());
    assertEquals(
        "MULTIPOLYGON (((0 0, 20 0, 20 20, 0 20, 0 0), (5 5, 5 7, 7 7, 7 5, 5 5)))", geom.toText());

    geom =
        Constructors.mPolyFromText(
            "MULTIPOLYGON(((0 0 ,20 0 ,20 20 ,0 20 ,0 0 ),(5 5 ,5 7 ,7 7 ,7 5 ,5 5)))", 3306);
    assertEquals(3306, geom.getSRID());
    assertEquals(
        "MULTIPOLYGON (((0 0, 20 0, 20 20, 0 20, 0 0), (5 5, 5 7, 7 7, 7 5, 5 5)))", geom.toText());

    IllegalArgumentException invalid =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                Constructors.mPolyFromText(
                    "MULTIPOLYGON(((-70.916 42.1002,-70.9468 42.0946,-70.9765 42.0872 )))", 0));
    assertEquals("Points of LinearRing do not form a closed linestring", invalid.getMessage());

    ParseException parseException =
        assertThrows(
            ParseException.class, () -> Constructors.mPolyFromText("MULTIPOLYGON(not valid)", 0));
    assertEquals("Expected EMPTY or ( but found 'not' (line 1)", parseException.getMessage());
  }

  @Test
  public void mPointFromText() throws ParseException {
    assertNull(Constructors.mPointFromText(null, 0));
    assertNull(
        Constructors.mPointFromText(
            "MULTIPOLYGON (((0 0, 20 0, 20 20, 0 20, 0 0), (5 5, 5 7, 7 7, 7 5, 5 5)))", 0));
    Geometry geom = Constructors.mPointFromText("MULTIPOINT ((10 10), (20 20), (30 30))", 0);
    assertEquals(0, geom.getSRID());
    assertEquals("MULTIPOINT ((10 10), (20 20), (30 30))", geom.toText());

    geom = Constructors.mPointFromText("MULTIPOINT ((10 10), (20 20), (30 30))", 3306);
    assertEquals(3306, geom.getSRID());
    assertEquals("MULTIPOINT ((10 10), (20 20), (30 30))", geom.toText());
  }

  @Test
  public void geomCollFromText() throws ParseException {
    assertNull(Constructors.geomCollFromText(null, 0));
    assertNull(
        Constructors.geomCollFromText(
            "MULTIPOLYGON (((0 0, 20 0, 20 20, 0 20, 0 0), (5 5, 5 7, 7 7, 7 5, 5 5)))", 0));
    Geometry geom =
        Constructors.geomCollFromText(
            "GEOMETRYCOLLECTION (POINT (10 20),LINESTRING (30 40, 50 60, 70 80),POLYGON ((10 10, 20 20, 10 20, 10 10)))",
            0);
    assertEquals(0, geom.getSRID());
    assertEquals(
        "GEOMETRYCOLLECTION (POINT (10 20), LINESTRING (30 40, 50 60, 70 80), POLYGON ((10 10, 20 20, 10 20, 10 10)))",
        geom.toText());

    geom =
        Constructors.geomCollFromText(
            "GEOMETRYCOLLECTION (POINT (10 20),LINESTRING (30 40, 50 60, 70 80),POLYGON ((10 10, 20 20, 10 20, 10 10)))",
            3306);
    assertEquals(3306, geom.getSRID());
    assertEquals(
        "GEOMETRYCOLLECTION (POINT (10 20), LINESTRING (30 40, 50 60, 70 80), POLYGON ((10 10, 20 20, 10 20, 10 10)))",
        geom.toText());

    ParseException parseException =
        assertThrows(
            ParseException.class,
            () -> Constructors.geomCollFromText("GEOMETRYCOLLECTION (POLYGON(not valid))", 0));
    assertEquals("Expected EMPTY or ( but found 'not' (line 1)", parseException.getMessage());
  }

  @Test
  public void point() {
    Geometry point = Constructors.point(1.0d, 2.0d);

    assertTrue(point instanceof Point);
    assertEquals(0, point.getSRID());
    assertEquals("POINT (1 2)", point.toText());
  }

  @Test
  public void pointFromGeoHash() {
    String point = Functions.asWKT(Constructors.pointFromGeoHash("9qqj7nmxncgyy4d0dbxqz0", 4));
    assertEquals("POINT (-115.13671875 36.123046875)", point);

    point = Functions.asWKT(Constructors.pointFromGeoHash("9qqj7nmxncgyy4d0dbxqz0", null));
    assertEquals("POINT (-115.17281600000001 36.11464599999999)", point);

    point = Functions.asWKT(Constructors.pointFromGeoHash("9qqj7nmxncgyy4d0dbxqz0", 1));
    assertEquals("POINT (-112.5 22.5)", point);
  }

  @Test
  public void makeEnvelope() {
    Geometry geom = Constructors.makeEnvelope(10, 10, 11, 11, 4326);
    assertTrue(geom instanceof Polygon);
    String actual = Functions.asWKT(geom);
    String expected = "POLYGON ((10 10, 10 11, 11 11, 11 10, 10 10))";
    assertEquals(expected, actual);

    int actualSrid = geom.getSRID();
    int expectedSrid = 4326;
    assertEquals(expectedSrid, actualSrid);

    geom = Constructors.makeEnvelope(10, 10, 11, 11);
    assertTrue(geom instanceof Polygon);
    actual = Functions.asWKT(geom);
    assertEquals(expected, actual);
  }

  @Test
  public void envelopeCoordinatesAreEditedOnce() {
    String shifted = "POLYGON ((10 20, 10 21, 12 21, 12 20, 10 20))";
    Geometry geom = Functions.translate(Constructors.makeEnvelope(0, 0, 2, 1), 10, 20);
    assertEquals(shifted, Functions.asWKT(geom));
    assertEquals(2.0, Functions.area(geom), 0.0);

    geom = Functions.affine(Constructors.makeEnvelope(0, 0, 2, 1, 4326), 1, 0, 0, 1, 10, 20);
    assertEquals(shifted, Functions.asWKT(geom));
    assertEquals(2.0, Functions.area(geom), 0.0);
    assertEquals(4326, geom.getSRID());

    geom = Functions.flipCoordinates(Constructors.polygonFromEnvelope(1, 2, 2, 4));
    assertEquals("POLYGON ((2 1, 4 1, 4 2, 2 2, 2 1))", Functions.asWKT(geom));
    assertEquals(2.0, Functions.area(geom), 0.0);
  }

  @Test
  public void geomFromBox2D() {
    // 2-D box → POLYGON
    Geometry polygon = Constructors.geomFromBox2D(new Box2D(1.0, 2.0, 4.0, 5.0));
    assertTrue(polygon instanceof Polygon);
    assertEquals("POLYGON ((1 2, 1 5, 4 5, 4 2, 1 2))", Functions.asWKT(polygon));

    // Collapsed in both axes → POINT (matches PostGIS box2d::geometry and ST_Envelope(point)).
    Geometry point = Constructors.geomFromBox2D(new Box2D(3.0, 3.0, 3.0, 3.0));
    assertTrue(point instanceof Point);
    assertEquals("POINT (3 3)", Functions.asWKT(point));

    // Collapsed in one axis → LINESTRING (matches ST_Envelope of an axis-aligned line).
    Geometry horizontalLine = Constructors.geomFromBox2D(new Box2D(1.0, 5.0, 4.0, 5.0));
    assertTrue(horizontalLine instanceof LineString);
    assertEquals("LINESTRING (1 5, 4 5)", Functions.asWKT(horizontalLine));

    Geometry verticalLine = Constructors.geomFromBox2D(new Box2D(2.0, 1.0, 2.0, 4.0));
    assertTrue(verticalLine instanceof LineString);
    assertEquals("LINESTRING (2 1, 2 4)", Functions.asWKT(verticalLine));

    assertNull(Constructors.geomFromBox2D(null));
  }

  @Test
  public void makePointM() {
    Geometry point = Constructors.makePointM(1, 2, 3);

    assertTrue(point instanceof Point);
    String actual = Functions.asWKT(point);
    String expected = "POINT M(1 2 3)";
    assertEquals(expected, actual);
  }

  @Test
  public void point2d() {
    Geometry point = Constructors.makePoint(1.0d, 2.0d, null, null);

    assertTrue(point instanceof Point);
    assertEquals(0, point.getSRID());
    assertEquals("POINT (1 2)", Functions.asWKT(point));
  }

  @Test
  public void point3DZ() {
    Geometry point = Constructors.makePoint(1.0d, 2.0d, 3.0d, null);

    assertTrue(point instanceof Point);
    assertEquals(0, point.getSRID());
    assertEquals("POINT Z(1 2 3)", Functions.asWKT(point));
  }

  @Test
  public void point4DZM() {
    Geometry point = Constructors.makePoint(1.0d, 2.0d, 3.0d, 4.0d);

    assertTrue(point instanceof Point);
    assertTrue(GeomUtils.isMeasuredGeometry(point));
    assertEquals(0, point.getSRID());
    assertEquals("POINT ZM(1 2 3 4)", Functions.asWKT(point));
  }

  @Test
  public void pointZ() {
    Geometry point = Constructors.pointZ(0.0d, 1.0d, 2.0d, 4326);

    assertTrue(point instanceof Point);
    assertEquals(4326, point.getSRID());
    assertEquals("POINT Z(0 1 2)", Functions.asWKT(point));
  }

  @Test
  public void pointM() {
    Geometry point = Constructors.pointM(0.0d, 1.0d, 2.0d, 4326);

    assertTrue(point instanceof Point);
    assertEquals(4326, point.getSRID());
    assertEquals("SRID=4326;POINT ZM(0 1 0 2)", Functions.asEWKT(point));
  }

  @Test
  public void pointZM() {
    Geometry point = Constructors.pointZM(0.0d, 1.0d, 2.0d, 10.0, 4326);

    assertTrue(point instanceof Point);
    assertEquals(4326, point.getSRID());
    assertEquals("POINT ZM(0 1 2 10)", Functions.asWKT(point));
  }

  @Test
  public void geomFromGMLKeepsSridOnFactory() throws Exception {
    String gml =
        "<gml:Polygon srsName=\"EPSG:4326\" xmlns:gml=\"http://www.opengis.net/gml\">"
            + "<gml:outerBoundaryIs><gml:LinearRing>"
            + "<gml:coordinates>0,0 4,0 4,4 0,4 0,0</gml:coordinates>"
            + "</gml:LinearRing></gml:outerBoundaryIs></gml:Polygon>";
    Geometry geom = Constructors.geomFromGML(gml);
    assertEquals(4326, geom.getSRID());
    // a geometry derived from it takes the factory's SRID
    assertEquals(4326, geom.getFactory().getSRID());
    assertEquals(4326, Functions.getCentroid(geom).getSRID());
    assertEquals(4326, Functions.envelope(geom).getSRID());
  }

  @Test
  public void geomFromGMLReadsGeometryCollection() throws Exception {
    String gml =
        "<gml:MultiGeometry srsName=\"EPSG:4326\" xmlns:gml=\"http://www.opengis.net/gml\">"
            + "<gml:geometryMember><gml:Point><gml:coordinates>1,2</gml:coordinates></gml:Point>"
            + "</gml:geometryMember><gml:geometryMember><gml:LineString>"
            + "<gml:coordinates>0,0 1,1</gml:coordinates></gml:LineString></gml:geometryMember>"
            + "</gml:MultiGeometry>";
    Geometry geom = Constructors.geomFromGML(gml);
    assertEquals("GEOMETRYCOLLECTION (POINT (1 2), LINESTRING (0 0, 1 1))", Functions.asWKT(geom));
    assertEquals(4326, geom.getSRID());
    assertEquals(4326, geom.getGeometryN(0).getSRID());

    // what ST_AsGML writes for a collection reads back
    Geometry nested =
        Constructors.geomFromWKT(
            "GEOMETRYCOLLECTION (GEOMETRYCOLLECTION (POINT (1 2)), POLYGON ((0 0, 0 1, 1 1, 1 0, 0 0)))",
            0);
    Geometry readBack = Constructors.geomFromGML(Functions.asGML(nested));
    assertEquals(Functions.asWKT(nested), Functions.asWKT(readBack));
  }

  @Test
  public void geomFromGMLTakesOneSRID() throws Exception {
    String in3857 =
        "<gml:Point srsName=\"EPSG:3857\"><gml:coordinates>500000,200000</gml:coordinates></gml:Point>";
    String in4326 =
        "<gml:Point srsName=\"EPSG:4326\"><gml:coordinates>1,2</gml:coordinates></gml:Point>";

    // only the members name an SRID, and they agree
    Geometry geom =
        Constructors.geomFromGML(
            "<gml:MultiGeometry><gml:geometryMember>"
                + in3857
                + "</gml:geometryMember>"
                + "<gml:geometryMember>"
                + in3857
                + "</gml:geometryMember></gml:MultiGeometry>");
    assertEquals(3857, geom.getSRID());
    assertEquals(3857, geom.getGeometryN(1).getSRID());
    geom =
        Constructors.geomFromGML(
            "<gml:MultiPoint><gml:pointMember>" + in3857 + "</gml:pointMember></gml:MultiPoint>");
    assertEquals(3857, geom.getSRID());

    // a member names another SRID than the collection, or than another member
    String[] mixed = {
      "<gml:MultiGeometry srsName=\"EPSG:4326\"><gml:geometryMember>"
          + in3857
          + "</gml:geometryMember></gml:MultiGeometry>",
      "<gml:MultiGeometry><gml:geometryMember>"
          + in4326
          + "</gml:geometryMember>"
          + "<gml:geometryMember>"
          + in3857
          + "</gml:geometryMember></gml:MultiGeometry>",
      "<gml:MultiPoint srsName=\"EPSG:4326\"><gml:pointMember>"
          + in3857
          + "</gml:pointMember></gml:MultiPoint>"
    };
    for (String gml : mixed) {
      SAXException e = assertThrows(SAXException.class, () -> Constructors.geomFromGML(gml));
      assertEquals("GML geometry has mixed SRIDs: 4326 and 3857", e.getMessage());
    }
  }

  @Test
  public void geomFromGMLNamesUnsupportedElement() {
    // GML 3
    String gml = "<gml:Point><gml:pos>1 2</gml:pos></gml:Point>";
    SAXException e = assertThrows(SAXException.class, () -> Constructors.geomFromGML(gml));
    assertEquals("Unsupported GML element: gml:pos", e.getMessage());
  }
}
