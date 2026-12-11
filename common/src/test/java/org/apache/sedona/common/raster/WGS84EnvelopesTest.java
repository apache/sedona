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
package org.apache.sedona.common.raster;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;

import org.geotools.api.referencing.FactoryException;
import org.geotools.coverage.grid.GridCoverage2D;
import org.geotools.referencing.operation.projection.MapProjection;
import org.junit.Test;
import org.locationtech.jts.geom.Coordinate;
import org.locationtech.jts.geom.Envelope;
import org.locationtech.jts.geom.Geometry;
import org.locationtech.jts.geom.GeometryFactory;
import org.locationtech.jts.io.ParseException;
import org.locationtech.jts.io.WKTReader;

public class WGS84EnvelopesTest {
  private static final GeometryFactory FACTORY = new GeometryFactory();

  private static Geometry at(double longitude, double latitude) {
    return FACTORY.createPoint(new Coordinate(longitude, latitude));
  }

  private static GridCoverage2D raster(
      int srid, double upperLeftX, double upperLeftY, double pixel, int size)
      throws FactoryException {
    return RasterConstructors.makeEmptyRaster(
        1, "B", size, size, upperLeftX, upperLeftY, pixel, -pixel, 0, 0, srid);
  }

  @Test
  public void testGeometryWithCornersNowhereOnTheGlobeHasEveryPlace() {
    // A line in UTM zone 11 that starts at 122.6 degrees west and 37.4 degrees north and goes on
    // to vertices 190,000 km west and east of the zone. The corners of its envelope are nowhere
    // on the globe. GeoTools gives each of them a longitude and a latitude all the same, on the
    // central meridian of the zone, which would make the area a line along that meridian, 5
    // degrees east of where the line starts. The area is the whole globe instead.
    boolean skipped = MapProjection.SKIP_SANITY_CHECKS;
    // GeoTools does not check a coordinate that is out of range in Spark either.
    MapProjection.SKIP_SANITY_CHECKS = true;
    try {
      Geometry line =
          FACTORY.createLineString(
              new Coordinate[] {
                new Coordinate(6859.6, 4145917),
                new Coordinate(-194058830, -73480359),
                new Coordinate(194072550, 178805038)
              });
      line.setSRID(32611);
      Geometry area = WGS84Envelopes.ofGeometry(line);
      assertTrue(area.intersects(at(-122.6, 37.4)));
      assertTrue(area.intersects(at(100, -40)));

      // A line in the zone has the area that it is in.
      Geometry inTheZone =
          FACTORY.createLineString(
              new Coordinate[] {new Coordinate(400000, 4000000), new Coordinate(600000, 4100000)});
      inTheZone.setSRID(32611);
      Geometry areaInTheZone = WGS84Envelopes.ofGeometry(inTheZone);
      assertTrue(areaInTheZone.intersects(at(-117, 36.6)));
      assertFalse(areaInTheZone.intersects(at(-122.6, 37.4)));
    } finally {
      MapProjection.SKIP_SANITY_CHECKS = skipped;
    }
  }

  @Test
  public void testGeometryInACrsWithAHeight() {
    // EPSG:4979 is WGS84 with a height. A geometry has two coordinates in it all the same.
    Geometry point = at(-122.7, 36.4);
    point.setSRID(4979);
    Geometry area = WGS84Envelopes.ofGeometry(point);
    assertTrue(area.intersects(at(-122.7, 36.4)));
    assertFalse(area.intersects(at(-100, 36.4)));
  }

  @Test
  public void testRasterInAUtmZone() throws FactoryException {
    // 123 to 122.3 degrees west, 36.1 to 36.7 degrees north.
    Geometry envelope = WGS84Envelopes.ofRaster(raster(32610, 500000, 4060000, 600, 100));
    assertTrue(envelope.intersects(at(-122.6, 36.4)));
    assertTrue(envelope.intersects(at(-123, 36.143)));
    assertTrue(envelope.intersects(at(-122.33, 36.68)));
    assertFalse(envelope.intersects(at(-122.6, 37)));
    assertFalse(envelope.intersects(at(-121.9, 36.4)));
  }

  @Test
  public void testRasterAroundAPoleIsEveryLongitudeUpToThePole() throws FactoryException {
    // A square of 2,000 km around the north pole, with its corners at 77 degrees north.
    Envelope arctic =
        WGS84Envelopes.ofRaster(raster(3413, -1000000, 1000000, 100000, 20)).getEnvelopeInternal();
    assertEquals(-180, arctic.getMinX(), 0);
    assertEquals(180, arctic.getMaxX(), 0);
    assertEquals(90, arctic.getMaxY(), 0);
    assertTrue(arctic.getMinY() < 77 && arctic.getMinY() > 70);
    Geometry arcticEnvelope = WGS84Envelopes.ofRaster(raster(3413, -1000000, 1000000, 100000, 20));
    for (double longitude : new double[] {-180, -135, -90, -45, 0, 45, 90, 135, 180}) {
      assertTrue(arcticEnvelope.intersects(at(longitude, 85)));
      assertFalse(arcticEnvelope.intersects(at(longitude, 60)));
    }

    // A square of 4,000 km around the south pole, with its corners at 64 degrees south.
    Envelope antarctic =
        WGS84Envelopes.ofRaster(raster(3031, -2000000, 2000000, 40000, 100)).getEnvelopeInternal();
    assertEquals(-180, antarctic.getMinX(), 0);
    assertEquals(180, antarctic.getMaxX(), 0);
    assertEquals(-90, antarctic.getMinY(), 0);
    assertTrue(antarctic.getMaxY() > -64.4 && antarctic.getMaxY() < -55);
  }

  @Test
  public void testRasterAcrossTheAntimeridianIsInTwoParts() throws FactoryException {
    // UTM zone 60 from 173.6 degrees east to 179.6 degrees west, 54.1 to 57.7 degrees north.
    Geometry envelope = WGS84Envelopes.ofRaster(raster(32660, 300000, 6400000, 4000, 100));
    assertEquals(2, envelope.getNumGeometries());
    assertTrue(envelope.intersects(at(174, 56)));
    assertTrue(envelope.intersects(at(179.99, 56)));
    assertTrue(envelope.intersects(at(-179.99, 56)));
    assertTrue(envelope.intersects(at(-179.7, 56)));
    assertFalse(envelope.intersects(at(-170, 56)));
    assertFalse(envelope.intersects(at(165, 56)));
    assertFalse(envelope.intersects(at(0, 56)));
  }

  @Test
  public void testRasterWiderThanHalfTheGlobeHasEveryLongitude() throws FactoryException {
    // Web Mercator, 100 degrees west to 100 degrees east and 83 degrees south to 41 degrees north.
    // The predicates take the four corners of a footprint to WGS84, and read a footprint wider
    // than half of all longitudes as one across the antimeridian. So they accept geometries on
    // the other side of the globe, and the area has every longitude for a join to return them.
    Geometry wide = WGS84Envelopes.ofRaster(raster(3857, -11131949, 5000000, 222638.98, 100));
    assertEquals(1, wide.getNumGeometries());
    for (double longitude : new double[] {-180, -150, -99, -50, 0, 50, 99, 150, 180}) {
      assertTrue(wide.intersects(at(longitude, 0)));
    }
    assertFalse(wide.intersects(at(0, 70)));
    assertFalse(wide.intersects(at(150, 70)));

    // The same of a geometry: a polygon in Web Mercator from 100 degrees west to 100 degrees east.
    Geometry widePolygon = FACTORY.toGeometry(new Envelope(-11131949, 11131949, -1000000, 1000000));
    widePolygon.setSRID(3857);
    Geometry widePolygonArea = WGS84Envelopes.ofGeometry(widePolygon);
    assertTrue(widePolygonArea.intersects(at(0, 0)));
    assertTrue(widePolygonArea.intersects(at(150, 0)));
    assertFalse(widePolygonArea.intersects(at(150, 30)));

    // Web Mercator, the whole world.
    Geometry world = WGS84Envelopes.ofRaster(raster(3857, -20037508, 20037508, 400750.16, 100));
    for (double longitude : new double[] {-180, -100, 0, 100, 180}) {
      assertTrue(world.intersects(at(longitude, 0)));
      assertTrue(world.intersects(at(longitude, 80)));
      assertTrue(world.intersects(at(longitude, -80)));
    }
  }

  @Test
  public void testRasterLargerThanHalfTheGlobe() throws FactoryException {
    // Polar stereographic north, 40,000 km across: the raster reaches 27 degrees south on every
    // meridian, which is more than half the globe. Its outline is also the outline of the cap
    // around the south pole that the raster does not cover, and the area is that of the side with
    // the middle of the raster.
    Geometry envelope = WGS84Envelopes.ofRaster(raster(3413, -20000000, 20000000, 400000, 100));
    assertTrue(envelope.intersects(at(0, 90)));
    assertTrue(envelope.intersects(at(0, 80)));
    assertTrue(envelope.intersects(at(100, 40)));
    assertTrue(envelope.intersects(at(-100, 10)));
    assertTrue(envelope.intersects(at(30, -10)));
    assertTrue(envelope.intersects(at(-150, -20)));
    assertFalse(envelope.intersects(at(0, -80)));
  }

  @Test
  public void testRasterWithThePoleOnItsCorner() throws FactoryException {
    // Polar stereographic north, from the pole 2,000 km along two meridians a quarter of the
    // circle apart.
    Geometry envelope = WGS84Envelopes.ofRaster(raster(3413, 0, 0, 20000, 100));
    assertTrue(envelope.intersects(at(0, 90)));
    assertTrue(envelope.intersects(at(0, 80)));
    assertTrue(envelope.intersects(at(-40, 75)));
    assertTrue(envelope.intersects(at(40, 75)));
    assertFalse(envelope.intersects(at(0, 55)));
  }

  @Test
  public void testRasterInLongitudeAndLatitudeKeepsItsCoordinates() throws FactoryException {
    // A tile from 230 to 240 degrees east, as a grid that counts longitudes from 0 to 360 has it.
    // The predicates compare the coordinates of such a raster with those of a geometry in
    // longitude and latitude as numbers, so the area is in the same numbers.
    Geometry tile = WGS84Envelopes.ofRaster(raster(4326, 230, 10, 0.1, 100));
    assertTrue(tile.intersects(at(235, 5)));
    assertTrue(tile.intersects(at(230.1, 0.1)));
    assertFalse(tile.intersects(at(-125, 5)));
    assertFalse(tile.intersects(at(250, 5)));

    // From 170 to 190 degrees east.
    Geometry pastTheAntimeridian = WGS84Envelopes.ofRaster(raster(4326, 170, 10, 0.2, 100));
    assertTrue(pastTheAntimeridian.intersects(at(175, 5)));
    assertTrue(pastTheAntimeridian.intersects(at(185, 5)));
    assertFalse(pastTheAntimeridian.intersects(at(-175, 5)));

    // The whole world from 0 to 360 degrees east.
    Geometry world =
        WGS84Envelopes.ofRaster(
            RasterConstructors.makeEmptyRaster(1, "B", 100, 100, 0, 90, 3.6, -1.8, 0, 0, 4326));
    assertTrue(world.intersects(at(337, 54)));
    assertTrue(world.intersects(at(1, -89)));
  }

  @Test
  public void testRasterOnAnotherDatumAcross180DegreesHasEveryLongitude() throws FactoryException {
    // NAD83, from 170 to 230 degrees east and from 45 to 65 degrees north. The way from another
    // datum to WGS84 counts longitudes from -180 to 180, so the raster is from 170 to 180 and from
    // -180 to -130 there, and a point of its own CRS at 185 degrees is looked for at -175. The
    // envelope of the two parts is around everything between them, from -130 to 170, so the area
    // has every longitude.
    GridCoverage2D raster =
        RasterConstructors.makeEmptyRaster(1, "B", 300, 100, 170, 65, 0.2, -0.2, 0, 0, 4269);
    Geometry area = WGS84Envelopes.ofRaster(raster);
    for (double longitude : new double[] {175, 185, 200, 229}) {
      Geometry inside = at(longitude, 55);
      inside.setSRID(4269);
      assertTrue(RasterPredicates.rsIntersects(raster, inside));
      assertTrue("" + longitude, area.intersects(WGS84Envelopes.ofGeometry(inside)));
    }
    assertTrue(area.intersects(at(0, 55)));
    assertFalse(area.intersects(at(-175, 30)));
    assertFalse(area.intersects(at(0, 80)));

    // From the prime meridian to 300 degrees east: the points along its outline are 43 degrees
    // apart, and those on either side of 180 degrees are at 171 and at -146 in WGS84.
    GridCoverage2D wide =
        RasterConstructors.makeEmptyRaster(1, "B", 100, 100, 0, 60, 3, -0.6, 0, 0, 4269);
    Geometry justPast180 = at(181, 30);
    justPast180.setSRID(4269);
    assertTrue(RasterPredicates.rsIntersects(wide, justPast180));
    assertTrue(WGS84Envelopes.ofRaster(wide).intersects(WGS84Envelopes.ofGeometry(justPast180)));

    // A tile of the same datum from 230 to 240 degrees east is from -130 to -120 in WGS84, all of
    // it, and its area is no wider than that.
    GridCoverage2D tile = raster(4269, 230, 10, 0.1, 100);
    Geometry tileArea = WGS84Envelopes.ofRaster(tile);
    Geometry inTheTile = at(235, 5);
    inTheTile.setSRID(4269);
    assertTrue(RasterPredicates.rsIntersects(tile, inTheTile));
    assertTrue(tileArea.intersects(WGS84Envelopes.ofGeometry(inTheTile)));
    assertTrue(tileArea.intersects(at(-125, 5)));
    assertFalse(tileArea.intersects(at(0, 5)));
    assertFalse(tileArea.intersects(at(235, 5)));
  }

  @Test
  public void testRasterOnAnotherDatumAtAPoleHasEveryLongitudeUpToThePole()
      throws FactoryException {
    // NAD27, from 120 to 80 degrees west and from 89.99 degrees north to the pole. The pole of
    // WGS84 is 134 m from that of NAD27, at 97.6 degrees west and 89.99879 degrees north there,
    // which is in this raster. So is the point a metre from it, and in WGS84 that point is further
    // north than any point of the raster's outline.
    GridCoverage2D raster =
        RasterConstructors.makeEmptyRaster(1, "B", 100, 100, -120, 90, 0.4, -0.0001, 0, 0, 4267);
    Geometry area = WGS84Envelopes.ofRaster(raster);
    Geometry atThePoleOfWgs84 = at(-97.6, 89.9988);
    atThePoleOfWgs84.setSRID(4267);
    assertTrue(RasterPredicates.rsIntersects(raster, atThePoleOfWgs84));
    assertTrue(WGS84Envelopes.ofGeometry(atThePoleOfWgs84).getCoordinate().y > 89.9999);
    assertTrue(area.intersects(WGS84Envelopes.ofGeometry(atThePoleOfWgs84)));
    // Around the pole of WGS84 the raster has every longitude.
    for (double longitude : new double[] {-170, -100, -30, 40, 110, 180}) {
      assertTrue("" + longitude, area.intersects(at(longitude, 89.9995)));
    }
    assertFalse(area.intersects(at(-100, 89.98)));
  }

  @Test
  public void testGeometryOnAnotherDatumHasThePlacesBetweenItsEnds()
      throws FactoryException, ParseException {
    // NAD27, along the parallel of 40 degrees north from 120 to 80 degrees west. The shift to
    // WGS84 is another in every place: the parallel is at 39.999956 degrees at one end of the
    // line, at 39.999938 at the other and at 39.999992 near 102 degrees west, north of both.
    Geometry line = new WKTReader().read("LINESTRING (-120 40, -80 40)");
    line.setSRID(4267);
    Geometry area = WGS84Envelopes.ofGeometry(line);
    for (double longitude : new double[] {-119, -110, -102, -95, -90, -81}) {
      // A raster of 10 by 10 pixels of a millionth of a degree with the line through its middle.
      GridCoverage2D small = raster(4267, longitude, 40.000005, 0.000001, 10);
      assertTrue(RasterPredicates.rsIntersects(small, line));
      assertTrue("" + longitude, area.intersects(WGS84Envelopes.ofRaster(small)));
    }
    assertFalse(area.intersects(at(-100, 40.001)));
    assertFalse(area.intersects(at(-100, 39.999)));
    assertFalse(area.intersects(at(-70, 39.99996)));
  }

  @Test
  public void testRasterInAProjectionOfASphereIsWhereItIs() throws FactoryException {
    // Tiles of 100 km in projections of spheres: EASE-Grid North and South, the US National Atlas
    // and the Mercator projection of a sphere. GeoTools takes a point from them to WGS84 and back
    // 12 to 130 m from where it was, as it drops the height that the change of datum gives the
    // point. Each tile is still a few degrees wide, and its area too.
    double[][] tiles = {
      {3408, -1600000, -1500000, -45, 70.31},
      {3409, -1600000, -1500000, -135, -70.31},
      {2163, -1600000, -1500000, -116.02, 29.89},
      {3785, -12000000, 3100000, -107.35, 26.56}
    };
    for (double[] tile : tiles) {
      Geometry area = WGS84Envelopes.ofRaster(raster((int) tile[0], tile[1], tile[2], 1000, 100));
      Envelope envelope = area.getEnvelopeInternal();
      String name = "EPSG:" + (int) tile[0] + " " + envelope;
      assertTrue(name, envelope.getWidth() < 5 && envelope.getHeight() < 2);
      // The middle of the tile.
      assertTrue(name, area.intersects(at(tile[3], tile[4])));
      assertFalse(name, area.intersects(at(tile[3] + 10, tile[4])));
    }

    // A tile of 1 m in EPSG:3785 and a point that the predicates take from WGS84 into its CRS 11.5
    // m north of it, as near as the way there and the way back differ, so on its side. The area is
    // made the other way, where the point is 21.8 m north of the tile, and holds it all the same.
    GridCoverage2D small = raster(3785, -11950050, 3050001, 0.01, 100);
    Geometry beside = at(-107.349121118348, 26.564124652032);
    assertTrue(RasterPredicates.rsIntersects(small, beside));
    assertTrue(WGS84Envelopes.ofRaster(small).intersects(beside));
  }

  @Test
  public void testRasterWithoutACrsIsItsOwnEnvelope() throws FactoryException {
    Envelope envelope = WGS84Envelopes.ofRaster(raster(0, 10, 30, 0.5, 20)).getEnvelopeInternal();
    assertEquals(new Envelope(10, 20, 20, 30), envelope);
  }

  @Test
  public void testGeometry() throws ParseException {
    Geometry lonLat = new WKTReader().read("LINESTRING (10 20, 30 40)");
    assertSame(lonLat, WGS84Envelopes.ofGeometry(lonLat));
    lonLat.setSRID(4326);
    assertSame(lonLat, WGS84Envelopes.ofGeometry(lonLat));

    // A polygon in UTM zone 1 from 177.8 degrees east to 175.3 degrees west, around 69.5 north.
    Geometry acrossTheAntimeridian =
        new WKTReader()
            .read(
                "POLYGON ((306210 7589490, 563010 7589490, 563010 7840890, 306210 7840890,"
                    + " 306210 7589490))");
    acrossTheAntimeridian.setSRID(32601);
    Geometry envelope = WGS84Envelopes.ofGeometry(acrossTheAntimeridian);
    assertTrue(envelope.intersects(at(178, 69.5)));
    assertTrue(envelope.intersects(at(-176, 69.5)));
    assertFalse(envelope.intersects(at(0, 69.5)));
    assertFalse(envelope.intersects(at(170, 69.5)));
    assertFalse(envelope.intersects(at(-170, 69.5)));

    // A point in Web Mercator: 100 degrees east on the equator.
    Geometry point = at(11131949.08, 0);
    point.setSRID(3857);
    Envelope pointEnvelope = WGS84Envelopes.ofGeometry(point).getEnvelopeInternal();
    assertEquals(100, pointEnvelope.getMinX(), 1e-6);
    assertEquals(100, pointEnvelope.getMaxX(), 1e-6);
    assertEquals(0, pointEnvelope.getMinY(), 1e-6);
  }

  @Test
  public void testGeometryThatIsNotOnTheGlobeInWgs84LiesEverywhere() throws ParseException {
    // 9,500 km east of the middle of UTM zone 10, where the zone has no coordinates. With its
    // assertions off, as they are in Spark, GeoTools takes the point to 277.5 degrees north. A
    // geometry without a place on the globe is not taken to be apart from any raster.
    Geometry point = at(10000000, 5000000);
    point.setSRID(32610);
    boolean skipped = MapProjection.SKIP_SANITY_CHECKS;
    MapProjection.SKIP_SANITY_CHECKS = true;
    try {
      Geometry area = WGS84Envelopes.ofGeometry(point);
      assertTrue(area.intersects(at(0, 0)));
      assertTrue(area.intersects(at(-150, -60)));
      assertTrue(area.intersects(at(135, 89)));
    } finally {
      MapProjection.SKIP_SANITY_CHECKS = skipped;
    }
  }

  @Test
  public void testGeometryWhoseEndsAreOnePlaceOnTheGlobe() throws ParseException {
    // Two points a tenth of a nanometre apart on the middle meridian of UTM zone 10, near 36.1
    // degrees north. They have the same longitude and latitude, so the line between them is one
    // place on the globe, and its area is there and nowhere else.
    Geometry line = new WKTReader().read("LINESTRING (500000 4000000, 500000.0000000001 4000000)");
    line.setSRID(32610);
    Geometry area = WGS84Envelopes.ofGeometry(line);
    assertTrue(area.intersects(FACTORY.toGeometry(new Envelope(-123.001, -122.999, 36, 36.3))));
    assertEquals(0, area.getEnvelopeInternal().getWidth(), 1e-9);
    assertEquals(0, area.getEnvelopeInternal().getHeight(), 1e-9);
  }

  @Test
  public void testRasterHoldsTheGreatCirclesBetweenItsCorners() throws FactoryException {
    // 2,000 km long, 4 km wide and turned by 10 degrees, in Albers for the contiguous states.
    // RS_DWithin measures to the great circles between the corners of a footprint. The one between
    // the northern corners runs 160 m north of the raster's side, which is straight in Albers, and
    // a join has to pair what the predicate accepts.
    GridCoverage2D raster =
        RasterConstructors.makeEmptyRaster(
            1, "B", 256, 256, -2484460, 2675618, 7693.81, -15.3876, -2.71325, -1356.63, 5070);
    Geometry onTheGreatCircle = at(-113.67348, 44.26914);
    assertTrue(RasterPredicates.rsDWithin(raster, onTheGreatCircle, 50));
    Geometry area = WGS84Envelopes.ofRaster(raster);
    assertTrue(area.intersects(onTheGreatCircle));
    assertFalse(area.intersects(at(-113.67348, 44.5)));
  }

  @Test
  public void testGeometryHoldsTheGreatCircleBetweenItsEnds()
      throws ParseException, FactoryException {
    // Along the parallel of 13.35 degrees north in Web Mercator, 36 degrees long. The great circle
    // between its ends is at 14.01 degrees north halfway, and RS_DWithin measures to that.
    Geometry line = new WKTReader().read("LINESTRING (-2000000 1500000, 2000000 1500000)");
    line.setSRID(3857);
    GridCoverage2D onTheGreatCircle = raster(4326, -0.0001, 14.0104, 0.0001, 2);
    assertTrue(RasterPredicates.rsDWithin(onTheGreatCircle, line, 50));
    Geometry area = WGS84Envelopes.ofGeometry(line);
    assertTrue(area.intersects(WGS84Envelopes.ofRaster(onTheGreatCircle)));
    assertFalse(area.intersects(at(0, 15)));
  }

  @Test
  public void testGeometryTooThinForTheGlobeIsTheLineItIsThere() throws ParseException {
    // 100 km along the middle meridian of Albers for the contiguous states, with ends that are
    // six millionths of a micrometre apart from west to east. Its envelope has an inside in Albers
    // and none on the globe, where its two long sides are the same points.
    Geometry line =
        new WKTReader().read("LINESTRING (-0.000000000003 1450000, 0.000000000003 1550000)");
    line.setSRID(5070);
    Geometry area = WGS84Envelopes.ofGeometry(line);
    assertTrue(area.intersects(FACTORY.toGeometry(new Envelope(-96.001, -95.999, 36.1, 36.11))));
    assertTrue(area.intersects(FACTORY.toGeometry(new Envelope(-96.001, -95.999, 36.5, 36.6))));
    assertTrue(area.intersects(FACTORY.toGeometry(new Envelope(-96.001, -95.999, 36.98, 36.99))));
    assertFalse(area.intersects(FACTORY.toGeometry(new Envelope(-96.001, -95.999, 37.2, 37.3))));
  }

  @Test
  public void testGeometryWithAFlatEnvelopeBesideTheAntimeridian() throws ParseException {
    // Along the parallel of 40.9 degrees north in Web Mercator, from 170 to 179.5 degrees east. The
    // envelope of each has no height, and a tenth of its width more on either side takes it across
    // the antimeridian, so its area is two lines.
    for (String wkt :
        new String[] {
          "LINESTRING (18924313 5000000, 19981849 5000000)",
          "MULTIPOINT ((18924313 5000000), (19981849 5000000))"
        }) {
      Geometry flat = new WKTReader().read(wkt);
      flat.setSRID(3857);
      Geometry area = WGS84Envelopes.ofGeometry(flat);
      assertEquals(wkt, 2, area.getNumGeometries());
      assertTrue(wkt, area.intersects(FACTORY.toGeometry(new Envelope(174, 176, 40, 42))));
      assertTrue(wkt, area.intersects(FACTORY.toGeometry(new Envelope(-179.9, -179.7, 40, 42))));
      assertFalse(wkt, area.intersects(FACTORY.toGeometry(new Envelope(-170, -160, 40, 42))));
      assertFalse(wkt, area.intersects(FACTORY.toGeometry(new Envelope(174, 176, 42, 44))));
    }
  }
}
