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
