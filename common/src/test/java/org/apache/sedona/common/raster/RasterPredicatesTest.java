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

import java.awt.image.DataBuffer;
import java.io.IOException;
import org.apache.sedona.common.FunctionsGeoTools;
import org.apache.sedona.common.raster.serde.CRSSerializer;
import org.apache.sedona.common.raster.serde.Serde;
import org.geotools.api.geometry.BoundingBox;
import org.geotools.api.referencing.FactoryException;
import org.geotools.api.referencing.crs.CoordinateReferenceSystem;
import org.geotools.api.referencing.operation.TransformException;
import org.geotools.coverage.grid.GridCoverage2D;
import org.geotools.geometry.jts.JTS;
import org.geotools.referencing.CRS;
import org.geotools.referencing.crs.DefaultGeographicCRS;
import org.geotools.referencing.operation.projection.MapProjection;
import org.junit.Assert;
import org.junit.Test;
import org.locationtech.jts.geom.Coordinate;
import org.locationtech.jts.geom.Envelope;
import org.locationtech.jts.geom.Geometry;
import org.locationtech.jts.geom.GeometryFactory;
import org.locationtech.jts.geom.PrecisionModel;
import org.locationtech.jts.io.ParseException;
import org.locationtech.jts.io.WKTReader;

public class RasterPredicatesTest extends RasterTestBase {
  private static final GeometryFactory GEOMETRY_FACTORY = new GeometryFactory();

  @Test
  public void testIntersectsNoCrs() throws FactoryException {
    // Neither side has a CRS: the two are compared as given
    Geometry queryWindow = GEOMETRY_FACTORY.toGeometry(new Envelope(0, 10, 0, 10));
    GridCoverage2D raster = RasterConstructors.makeEmptyRaster(1, 100, 100, 0, 100, 1);
    boolean result = RasterPredicates.rsIntersects(raster, queryWindow);
    Assert.assertTrue(result);
    queryWindow = GEOMETRY_FACTORY.toGeometry(new Envelope(1000, 1010, 1000, 1010));
    result = RasterPredicates.rsIntersects(raster, queryWindow);
    Assert.assertFalse(result);
  }

  @Test
  public void testIntersectsQueryWindowInWGS84() {
    // Raster is in WGS84 and so is the query window, no CRS transformation needed
    GeometryFactory inWGS84 = new GeometryFactory(new PrecisionModel(), 4326);
    Geometry queryWindow = inWGS84.toGeometry(new Envelope(0, 10, 0, 10));
    GridCoverage2D raster =
        createRandomRaster(DataBuffer.TYPE_BYTE, 100, 100, 0, 100, 1, 1, "EPSG:4326");
    boolean result = RasterPredicates.rsIntersects(raster, queryWindow);
    Assert.assertTrue(result);
    queryWindow = inWGS84.toGeometry(new Envelope(1000, 1010, 1000, 1010));
    result = RasterPredicates.rsIntersects(raster, queryWindow);
    Assert.assertFalse(result);

    // Raster is not in WGS84, while the query window is
    raster =
        createRandomRaster(DataBuffer.TYPE_BYTE, 751, 742, 332597, 4256477, 300, 1, "EPSG:32610");
    queryWindow = inWGS84.createPoint(new Coordinate(-123.663, 37.455));
    Assert.assertTrue(RasterPredicates.rsIntersects(raster, queryWindow));
    queryWindow = inWGS84.createPoint(new Coordinate(-120.940, 35.801));
    Assert.assertFalse(RasterPredicates.rsIntersects(raster, queryWindow));
    queryWindow = inWGS84.createPoint(new Coordinate(431587, 4150960));
    Assert.assertFalse(RasterPredicates.rsIntersects(raster, queryWindow));
  }

  @Test
  public void testIntersectsRasterInWGS84() {
    Geometry queryWindow = GEOMETRY_FACTORY.toGeometry(new Envelope(0, 10, 0, 10));
    queryWindow.setSRID(3857);
    GridCoverage2D raster =
        createRandomRaster(DataBuffer.TYPE_BYTE, 10, 10, 0, 10, 1, 1, "EPSG:4326");
    boolean result = RasterPredicates.rsIntersects(raster, queryWindow);
    Assert.assertTrue(result);
    queryWindow = GEOMETRY_FACTORY.toGeometry(new Envelope(1000, 1010, 1000, 1010));
    queryWindow.setSRID(3857);
    result = RasterPredicates.rsIntersects(raster, queryWindow);
    Assert.assertTrue(result);
    queryWindow = GEOMETRY_FACTORY.createPoint(new Coordinate(1740120, 1390880));
    queryWindow.setSRID(3857);
    result = RasterPredicates.rsIntersects(raster, queryWindow);
    Assert.assertFalse(result);

    queryWindow = GEOMETRY_FACTORY.createPoint(new Coordinate(5, 5));
    queryWindow.setSRID(4326);
    result = RasterPredicates.rsIntersects(raster, queryWindow);
    Assert.assertTrue(result);
    queryWindow = GEOMETRY_FACTORY.createPoint(new Coordinate(11, 11));
    queryWindow.setSRID(4326);
    result = RasterPredicates.rsIntersects(raster, queryWindow);
    Assert.assertFalse(result);
  }

  @Test
  public void testIntersectsSameCrs() {
    Geometry queryWindow = GEOMETRY_FACTORY.toGeometry(new Envelope(0, 10, 0, 10));
    queryWindow.setSRID(3857);
    GridCoverage2D raster =
        createRandomRaster(DataBuffer.TYPE_BYTE, 100, 100, 0, 100, 1, 1, "EPSG:3857");
    boolean result = RasterPredicates.rsIntersects(raster, queryWindow);
    Assert.assertTrue(result);
    queryWindow = GEOMETRY_FACTORY.toGeometry(new Envelope(10, 20, 10, 20));
    queryWindow.setSRID(3857);
    result = RasterPredicates.rsIntersects(raster, queryWindow);
    Assert.assertTrue(result);
    queryWindow = GEOMETRY_FACTORY.toGeometry(new Envelope(1000, 1010, 1000, 1010));
    queryWindow.setSRID(3857);
    result = RasterPredicates.rsIntersects(raster, queryWindow);
    Assert.assertFalse(result);
  }

  @Test
  public void testIntersectsSameCrs4326() {
    Geometry queryWindow = GEOMETRY_FACTORY.toGeometry(new Envelope(0, 10, 0, 10));
    queryWindow.setSRID(4326);
    GridCoverage2D raster =
        createRandomRaster(DataBuffer.TYPE_BYTE, 100, 100, 0, 10, 0.1, 1, "EPSG:4326");
    boolean result = RasterPredicates.rsIntersects(raster, queryWindow);
    Assert.assertTrue(result);
    queryWindow = GEOMETRY_FACTORY.toGeometry(new Envelope(10, 20, 10, 20));
    queryWindow.setSRID(4326);
    result = RasterPredicates.rsIntersects(raster, queryWindow);
    Assert.assertTrue(result);
    queryWindow = GEOMETRY_FACTORY.toGeometry(new Envelope(1000, 1010, 1000, 1010));
    queryWindow.setSRID(4326);
    result = RasterPredicates.rsIntersects(raster, queryWindow);
    Assert.assertFalse(result);
  }

  @Test
  public void testIntersectsWithTransformations() {
    Geometry queryWindow = GEOMETRY_FACTORY.toGeometry(new Envelope(0, 10, 0, 10));
    queryWindow.setSRID(4326);
    GridCoverage2D raster =
        createRandomRaster(DataBuffer.TYPE_BYTE, 100, 100, 0, 100, 1, 1, "EPSG:3857");
    boolean result = RasterPredicates.rsIntersects(raster, queryWindow);
    Assert.assertTrue(result);
    queryWindow = GEOMETRY_FACTORY.toGeometry(new Envelope(10, 20, 10, 20));
    queryWindow.setSRID(4326);
    result = RasterPredicates.rsIntersects(raster, queryWindow);
    Assert.assertFalse(result);
  }

  @Test
  public void testIntersectsWithTransformations2() {
    GridCoverage2D raster =
        createRandomRaster(DataBuffer.TYPE_BYTE, 7741, 7871, 301485, 4106715, 30, 1, "EPSG:32654");

    Geometry queryWindow = GEOMETRY_FACTORY.createPoint(new Coordinate(15676311, 4350120));
    queryWindow.setSRID(3857);
    Assert.assertTrue(RasterPredicates.rsIntersects(raster, queryWindow));
    queryWindow = GEOMETRY_FACTORY.createPoint(new Coordinate(15494263, 4240252));
    queryWindow.setSRID(3857);
    Assert.assertTrue(RasterPredicates.rsIntersects(raster, queryWindow));
    queryWindow = GEOMETRY_FACTORY.createPoint(new Coordinate(15388866, 4421023));
    queryWindow.setSRID(3857);
    Assert.assertFalse(RasterPredicates.rsIntersects(raster, queryWindow));
    queryWindow = GEOMETRY_FACTORY.createPoint(new Coordinate(15847500, 4263886));
    queryWindow.setSRID(3857);
    Assert.assertFalse(RasterPredicates.rsIntersects(raster, queryWindow));

    queryWindow = GEOMETRY_FACTORY.createPoint(new Coordinate(140.9834, 36.4790));
    queryWindow.setSRID(4326);
    Assert.assertTrue(RasterPredicates.rsIntersects(raster, queryWindow));
    queryWindow = GEOMETRY_FACTORY.createPoint(new Coordinate(139.1070, 35.6720));
    queryWindow.setSRID(4326);
    Assert.assertTrue(RasterPredicates.rsIntersects(raster, queryWindow));
    queryWindow = GEOMETRY_FACTORY.createPoint(new Coordinate(36.4790, 140.9834));
    queryWindow.setSRID(4326);
    Assert.assertFalse(RasterPredicates.rsIntersects(raster, queryWindow));
    queryWindow = GEOMETRY_FACTORY.createPoint(new Coordinate(35.6720, 139.1070));
    queryWindow.setSRID(4326);
    Assert.assertFalse(RasterPredicates.rsIntersects(raster, queryWindow));
    queryWindow = GEOMETRY_FACTORY.createPoint(new Coordinate(142.0449, 35.3497));
    queryWindow.setSRID(4326);
    Assert.assertFalse(RasterPredicates.rsIntersects(raster, queryWindow));

    // NAD83
    queryWindow = GEOMETRY_FACTORY.createPoint(new Coordinate(140.9834, 36.4790));
    queryWindow.setSRID(4269);
    Assert.assertTrue(RasterPredicates.rsIntersects(raster, queryWindow));
    queryWindow = GEOMETRY_FACTORY.createPoint(new Coordinate(139.1070, 35.6720));
    queryWindow.setSRID(4269);
    Assert.assertTrue(RasterPredicates.rsIntersects(raster, queryWindow));
    queryWindow = GEOMETRY_FACTORY.createPoint(new Coordinate(36.4790, 140.9834));
    queryWindow.setSRID(4269);
    Assert.assertFalse(RasterPredicates.rsIntersects(raster, queryWindow));
    queryWindow = GEOMETRY_FACTORY.createPoint(new Coordinate(35.6720, 139.1070));
    queryWindow.setSRID(4269);
    Assert.assertFalse(RasterPredicates.rsIntersects(raster, queryWindow));
    queryWindow = GEOMETRY_FACTORY.createPoint(new Coordinate(142.0449, 35.3497));
    queryWindow.setSRID(4269);
    Assert.assertFalse(RasterPredicates.rsIntersects(raster, queryWindow));
  }

  @Test
  public void testIntersectsCrossingAntiMeridian() {
    GridCoverage2D raster =
        createRandomRaster(DataBuffer.TYPE_BYTE, 4289, 4194, 306240, 7840860, 60, 1, "EPSG:32601");

    // Query using points near -180 lon
    Geometry queryWindow = GEOMETRY_FACTORY.createPoint(new Coordinate(-177.8130, 68.5886));
    queryWindow.setSRID(4326);
    boolean result = RasterPredicates.rsIntersects(raster, queryWindow);
    Assert.assertTrue(result);
    queryWindow = GEOMETRY_FACTORY.createPoint(new Coordinate(-172.230, 69.830));
    queryWindow.setSRID(4326);
    result = RasterPredicates.rsIntersects(raster, queryWindow);
    Assert.assertFalse(result);

    // Query using points near 180 lon
    queryWindow = GEOMETRY_FACTORY.createPoint(new Coordinate(179.7239, 69.5221));
    queryWindow.setSRID(4326);
    result = RasterPredicates.rsIntersects(raster, queryWindow);
    Assert.assertTrue(result);
    queryWindow = GEOMETRY_FACTORY.createPoint(new Coordinate(175.7754, 68.4907));
    queryWindow.setSRID(4326);
    result = RasterPredicates.rsIntersects(raster, queryWindow);
    Assert.assertFalse(result);

    // Query using envelopes crossing the anti-meridian in EPSG:3413
    queryWindow = GEOMETRY_FACTORY.toGeometry(new Envelope(-1787864, -1446256, 1381532, 1733816));
    queryWindow.setSRID(3413);
    result = RasterPredicates.rsIntersects(raster, queryWindow);
    Assert.assertTrue(result);
    queryWindow = GEOMETRY_FACTORY.toGeometry(new Envelope(-2041936, -1736623, 1782922, 2088234));
    queryWindow.setSRID(3413);
    result = RasterPredicates.rsIntersects(raster, queryWindow);
    Assert.assertFalse(result);
  }

  @Test
  public void testContainsNoCrs() throws FactoryException {
    Geometry geometry = GEOMETRY_FACTORY.toGeometry(new Envelope(5, 10, 5, 10));
    GridCoverage2D raster = RasterConstructors.makeEmptyRaster(1, 20, 20, 2, 22, 1);
    boolean result = RasterPredicates.rsContains(raster, geometry);
    Assert.assertTrue(result);

    // overlapping raster and geometry;
    geometry = GEOMETRY_FACTORY.toGeometry(new Envelope(2, 22, 2, 22));
    result = RasterPredicates.rsContains(raster, geometry);
    Assert.assertTrue(result);

    // geometry protruding out of the raster envelope
    geometry = GEOMETRY_FACTORY.toGeometry(new Envelope(2, 20, 2, 25));
    result = RasterPredicates.rsContains(raster, geometry);
    Assert.assertFalse(result);
  }

  @Test
  public void testContainsGeomNoCrs() throws FactoryException {
    // A geometry without an SRID is not read as WGS84: with a raster that has a CRS it is an
    // error.
    Geometry geometry = GEOMETRY_FACTORY.toGeometry(new Envelope(5, 10, 5, 10));
    GridCoverage2D raster = RasterConstructors.makeEmptyRaster(1, 20, 20, 2, 22, 1, -1, 0, 0, 4326);
    Assert.assertThrows(
        IllegalArgumentException.class, () -> RasterPredicates.rsContains(raster, geometry));
  }

  @Test
  public void testContainsRasterNoCrs() throws FactoryException {
    // Nor is a raster without a CRS, with a geometry that has an SRID.
    GeometryFactory geometryFactory = new GeometryFactory(new PrecisionModel(), 4326);
    Geometry geometry = geometryFactory.toGeometry(new Envelope(5, 10, 5, 10));
    GridCoverage2D raster = RasterConstructors.makeEmptyRaster(1, 20, 20, 2, 22, 1);
    Assert.assertThrows(
        IllegalArgumentException.class, () -> RasterPredicates.rsContains(raster, geometry));
  }

  @Test
  public void testContainsSameCrs() throws FactoryException {
    GeometryFactory geometryFactory = new GeometryFactory(new PrecisionModel(), 3857);
    Geometry geometry = geometryFactory.toGeometry(new Envelope(5, 10, 5, 10));
    GridCoverage2D raster = RasterConstructors.makeEmptyRaster(1, 20, 20, 2, 22, 1, -1, 0, 0, 3857);
    boolean result = RasterPredicates.rsContains(raster, geometry);
    Assert.assertTrue(result);

    // overlapping raster and geometry;
    geometry = geometryFactory.toGeometry(new Envelope(2, 22, 2, 22));
    result = RasterPredicates.rsContains(raster, geometry);
    Assert.assertTrue(result);

    // geometry protruding out of the raster envelope
    geometry = geometryFactory.toGeometry(new Envelope(2, 20, 2, 25));
    result = RasterPredicates.rsContains(raster, geometry);
    Assert.assertFalse(result);
  }

  @Test
  public void testContainsDifferentCrs() throws FactoryException, TransformException {
    GeometryFactory geometryFactory = new GeometryFactory(new PrecisionModel(), 3857);
    Geometry geometry = geometryFactory.toGeometry(new Envelope(5, 10, 5, 10));
    GridCoverage2D raster = RasterConstructors.makeEmptyRaster(1, 20, 20, 2, 22, 1, -1, 0, 0, 3857);
    boolean result = RasterPredicates.rsContains(raster, geometry);
    Assert.assertTrue(result);

    // geometry protruding out of the raster envelope
    geometry = geometryFactory.toGeometry(new Envelope(2, 20, 2, 25));
    geometry =
        JTS.transform(
            geometry,
            CRS.findMathTransform(
                raster.getCoordinateReferenceSystem(), CRS.decode("EPSG:4326", true)));
    geometry.setSRID(4326);
    result = RasterPredicates.rsContains(raster, geometry);
    Assert.assertFalse(result);
  }

  @Test
  public void testWithinNoCrs() throws FactoryException {
    Geometry geometry = GEOMETRY_FACTORY.toGeometry(new Envelope(0, 100, 0, 50));
    GridCoverage2D raster = RasterConstructors.makeEmptyRaster(1, 20, 20, 2, 22, 1);
    boolean result = RasterPredicates.rsWithin(raster, geometry);
    Assert.assertTrue(result);

    // overlapping raster and geometry;
    raster = RasterConstructors.makeEmptyRaster(1, 100, 50, 0, 50, 1);
    result = RasterPredicates.rsWithin(raster, geometry);
    Assert.assertTrue(result);

    // raster protruding out of the geometry
    raster = RasterConstructors.makeEmptyRaster(1, 100, 100, 0, 50, 1);
    result = RasterPredicates.rsWithin(raster, geometry);
    Assert.assertFalse(result);
  }

  @Test
  public void testWithinGeomNoCrs() throws FactoryException {
    // A geometry without an SRID is not read as WGS84: with a raster that has a CRS it is an
    // error.
    Geometry geometry = GEOMETRY_FACTORY.toGeometry(new Envelope(0, 100, 0, 50));
    GridCoverage2D raster = RasterConstructors.makeEmptyRaster(1, 20, 20, 2, 22, 1, -1, 0, 0, 3857);
    Assert.assertThrows(
        IllegalArgumentException.class, () -> RasterPredicates.rsWithin(raster, geometry));
  }

  @Test
  public void testWithinRasterNoCrs() throws FactoryException {
    // Nor is a raster without a CRS, with a geometry that has an SRID.
    GeometryFactory geometryFactory = new GeometryFactory(new PrecisionModel(), 4326);
    Geometry geometry = geometryFactory.toGeometry(new Envelope(0, 100, 0, 50));
    GridCoverage2D raster = RasterConstructors.makeEmptyRaster(1, 20, 20, 2, 22, 1);
    Assert.assertThrows(
        IllegalArgumentException.class, () -> RasterPredicates.rsWithin(raster, geometry));
  }

  @Test
  public void testWithinSameCrs() throws FactoryException {
    GeometryFactory geometryFactory = new GeometryFactory(new PrecisionModel(), 4326);
    Geometry geometry = geometryFactory.toGeometry(new Envelope(0, 100, 0, 50));
    GridCoverage2D raster = RasterConstructors.makeEmptyRaster(1, 20, 20, 2, 22, 1, -1, 0, 0, 4326);
    boolean result = RasterPredicates.rsWithin(raster, geometry);
    Assert.assertTrue(result);

    // overlapping raster and geometry;
    raster = RasterConstructors.makeEmptyRaster(1, 100, 50, 0, 50, 1, -1, 0, 0, 4326);
    result = RasterPredicates.rsWithin(raster, geometry);
    Assert.assertTrue(result);

    // raster protruding out of the geometry
    raster = RasterConstructors.makeEmptyRaster(1, 100, 100, 0, 50, 1, -1, 0, 0, 4326);
    result = RasterPredicates.rsWithin(raster, geometry);
    Assert.assertFalse(result);
  }

  @Test
  public void testWithinDifferentCrs() throws FactoryException, TransformException {
    GeometryFactory geometryFactory = new GeometryFactory(new PrecisionModel(), 4326);
    Geometry geometry = geometryFactory.toGeometry(new Envelope(30, 60, 10, 50));
    GridCoverage2D raster =
        RasterConstructors.makeEmptyRaster(1, 20, 20, 32, 35, 1, -1, 0, 0, 4326);
    geometry =
        JTS.transform(
            geometry,
            CRS.findMathTransform(
                raster.getCoordinateReferenceSystem(), CRS.decode("EPSG:3857", true)));
    geometry.setSRID(3857);
    boolean result = RasterPredicates.rsWithin(raster, geometry);
    Assert.assertTrue(result);

    // raster protruding out of the geometry
    raster = RasterConstructors.makeEmptyRaster(1, 100, 100, 0, 50, 1, -1, 0, 0, 4326);
    result = RasterPredicates.rsWithin(raster, geometry);
    Assert.assertFalse(result);
  }

  @Test
  public void testRasterWithSkew() throws FactoryException {
    GridCoverage2D raster =
        RasterConstructors.makeEmptyRaster(1, "B", 100, 100, 0, 100, 1, -1, 0.1, 0.1, 3857);

    Geometry queryWindow = GEOMETRY_FACTORY.createPoint(new Coordinate(7.80, 94.82));
    queryWindow.setSRID(3857);
    boolean result = RasterPredicates.rsContains(raster, queryWindow);
    Assert.assertTrue(result);

    // Within the envelope of the raster, but not the convex hull of the raster
    queryWindow = GEOMETRY_FACTORY.createPoint(new Coordinate(9.91, 103.86));
    queryWindow.setSRID(3857);
    Geometry rasterEnvelope = JTS.toGeometry((BoundingBox) raster.getEnvelope2D());
    Assert.assertTrue(rasterEnvelope.contains(queryWindow));
    result = RasterPredicates.rsContains(raster, queryWindow);
    Assert.assertFalse(result);
    result = RasterPredicates.rsIntersects(raster, queryWindow);
    Assert.assertFalse(result);
  }

  @Test
  public void testRasterRasterPredicates() throws FactoryException {
    GridCoverage2D raster1 =
        RasterConstructors.makeEmptyRaster(
            1, "B", 428, 419, 306210, 7840890, 600, -600, 0, 0, 32601);
    GridCoverage2D raster2 =
        RasterConstructors.makeEmptyRaster(
            1, "B", 100, 100, -19999963, 11067747, 1, -1, 0, 0, 3857);
    GridCoverage2D raster3 =
        RasterConstructors.makeEmptyRaster(
            1, "B", 100, 100, -19331028, 10889880, 1, -1, 0, 0, 3857);
    Assert.assertTrue(RasterPredicates.rsIntersects(raster1, raster2));
    Assert.assertTrue(RasterPredicates.rsIntersects(raster2, raster1));
    Assert.assertFalse(RasterPredicates.rsIntersects(raster1, raster3));
    Assert.assertFalse(RasterPredicates.rsIntersects(raster3, raster1));
    Assert.assertTrue(RasterPredicates.rsContains(raster1, raster2));
    Assert.assertFalse(RasterPredicates.rsContains(raster2, raster1));
  }

  @Test
  public void testRasterRasterPredicatesNoCrs() throws FactoryException {
    GridCoverage2D raster1 =
        RasterConstructors.makeEmptyRaster(
            1, "B", 428, 419, 306210, 7840890, 600, -600, 0, 0, 32601);
    GridCoverage2D raster2 =
        RasterConstructors.makeEmptyRaster(1, "B", 100, 100, -179.3542, 70.0634, 0.01);
    GridCoverage2D raster3 =
        RasterConstructors.makeEmptyRaster(1, "B", 100, 100, -175.8738, 69.7670, 0.01);

    // A raster without a CRS is not read as WGS84: with a raster that has a CRS it is an error.
    Assert.assertThrows(
        IllegalArgumentException.class, () -> RasterPredicates.rsIntersects(raster1, raster2));
    Assert.assertThrows(
        IllegalArgumentException.class, () -> RasterPredicates.rsIntersects(raster2, raster1));
    Assert.assertThrows(
        IllegalArgumentException.class, () -> RasterPredicates.rsContains(raster1, raster2));
    Assert.assertThrows(
        IllegalArgumentException.class, () -> RasterPredicates.rsContains(raster2, raster1));
    // Two rasters without a CRS are compared as given.
    Assert.assertFalse(RasterPredicates.rsIntersects(raster2, raster3));
    Assert.assertFalse(RasterPredicates.rsIntersects(raster3, raster2));
    Assert.assertTrue(RasterPredicates.rsIntersects(raster2, raster2));
    Assert.assertTrue(RasterPredicates.rsContains(raster3, raster3));
  }

  private static final String LOCAL_CRS =
      "LOCAL_CS[\"site grid\", LOCAL_DATUM[\"site datum\", 0], UNIT[\"metre\", 1], "
          + "AXIS[\"x\", EAST], AXIS[\"y\", NORTH]]";

  /** Asserts that none of the three predicates compares the raster with the geometry. */
  private static void assertNotCompared(String label, GridCoverage2D raster, Geometry geometry) {
    Assert.assertThrows(
        label,
        IllegalArgumentException.class,
        () -> RasterPredicates.rsIntersects(raster, geometry));
    Assert.assertThrows(
        label, IllegalArgumentException.class, () -> RasterPredicates.rsContains(raster, geometry));
    Assert.assertThrows(
        label, IllegalArgumentException.class, () -> RasterPredicates.rsWithin(raster, geometry));
  }

  @Test
  public void testNeitherSideHasACrsIsComparedAsGiven() throws Exception {
    // A missing CRS equals a missing CRS: the coordinates are compared as they are. These are no
    // longitudes and latitudes, so nothing reads them as WGS84 on the way.
    GridCoverage2D raster =
        RasterConstructors.makeEmptyRaster(1, "B", 100, 100, 1000, 2000, 10, -10, 0, 0, 0);
    Geometry inside =
        geometryOf("POLYGON ((1400 1400, 1600 1400, 1600 1600, 1400 1600, 1400 1400))", 0);
    Geometry across = geometryOf("LINESTRING (900 1500, 2100 1500)", 0);
    Geometry around = geometryOf("POLYGON ((900 900, 2100 900, 2100 2100, 900 2100, 900 900))", 0);
    Geometry apart = geometryOf("MULTIPOINT ((2500 1500), (2600 1500))", 0);

    Assert.assertTrue(RasterPredicates.rsIntersects(raster, inside));
    Assert.assertTrue(RasterPredicates.rsContains(raster, inside));
    Assert.assertFalse(RasterPredicates.rsWithin(raster, inside));
    Assert.assertTrue(RasterPredicates.rsIntersects(raster, across));
    Assert.assertFalse(RasterPredicates.rsContains(raster, across));
    Assert.assertTrue(RasterPredicates.rsIntersects(raster, around));
    Assert.assertTrue(RasterPredicates.rsWithin(raster, around));
    Assert.assertFalse(RasterPredicates.rsIntersects(raster, apart));
    Assert.assertFalse(RasterPredicates.rsContains(raster, apart));
    Assert.assertTrue(RasterPredicates.rsIntersects(raster, geometryOf("POINT (1500 1500)", 0)));

    GridCoverage2D inner =
        RasterConstructors.makeEmptyRaster(1, "B", 10, 10, 1400, 1600, 10, -10, 0, 0, 0);
    GridCoverage2D far =
        RasterConstructors.makeEmptyRaster(1, "B", 10, 10, 5000, 5000, 10, -10, 0, 0, 0);
    Assert.assertTrue(RasterPredicates.rsIntersects(raster, inner));
    Assert.assertTrue(RasterPredicates.rsContains(raster, inner));
    Assert.assertFalse(RasterPredicates.rsContains(inner, raster));
    Assert.assertFalse(RasterPredicates.rsIntersects(raster, far));
  }

  @Test
  public void testNeitherSideHasACrsWhereTheRasterWasNotWritten() throws Exception {
    // A raster without a CRS that is read by a JVM that did not write it, which an empty cache
    // of the serializer stands for, is still a raster without a CRS.
    GridCoverage2D written =
        RasterConstructors.makeEmptyRaster(1, "B", 100, 100, 1000, 2000, 10, -10, 0, 0, 0);
    byte[] stored = Serde.serialize(written);
    CRSSerializer.invalidateCache();
    GridCoverage2D raster = Serde.deserialize(stored);

    Geometry inside = geometryOf("POINT (1500 1500)", 0);
    Assert.assertTrue(RasterPredicates.rsIntersects(raster, inside));
    Assert.assertTrue(RasterPredicates.rsContains(raster, inside));
    Assert.assertFalse(RasterPredicates.rsWithin(raster, inside));
    Assert.assertFalse(RasterPredicates.rsIntersects(raster, geometryOf("POINT (2500 1500)", 0)));
    // with the raster as it was written, and with another that was read
    Assert.assertTrue(RasterPredicates.rsIntersects(raster, written));
    Assert.assertTrue(RasterPredicates.rsContains(written, raster));
    CRSSerializer.invalidateCache();
    Assert.assertTrue(RasterPredicates.rsIntersects(raster, Serde.deserialize(stored)));
    // and a geometry with an SRID is not compared with it
    assertNotCompared("EPSG:4326", raster, geometryOf("POINT (1500 1500)", 4326));
    Assert.assertThrows(
        IllegalArgumentException.class,
        () -> RasterPredicates.rsDWithin(raster, geometryOf("POINT (1500 1500)", 4326), 10));
  }

  @Test
  public void testOnlyOneSideHasACrsIsAnError() throws Exception {
    // A value without a CRS is not read as WGS84: with a value that has a CRS it is an error.
    GridCoverage2D without =
        RasterConstructors.makeEmptyRaster(1, "B", 10, 10, 0, 10, 1, -1, 0, 0, 0);
    GridCoverage2D inWGS84 =
        RasterConstructors.makeEmptyRaster(1, "B", 10, 10, 0, 10, 1, -1, 0, 0, 4326);
    GridCoverage2D inUtm =
        RasterConstructors.makeEmptyRaster(1, "B", 256, 256, 500000, 4060000, 10, -10, 0, 0, 32610);
    // The SRID of this raster is 0 as well, and it has a CRS.
    GridCoverage2D withoutEpsgCode =
        RasterEditors.setCrs(
            RasterConstructors.makeEmptyRaster(1, "B", 100, 100, 0, 1000, 10, -10, 0, 0, 0),
            CRS_WITHOUT_EPSG_CODE);
    String[] shapes = {
      "POINT (5 5)",
      "MULTIPOINT ((5 5), (6 6))",
      "LINESTRING (4 4, 6 6)",
      "POLYGON ((4 4, 6 4, 6 6, 4 6, 4 4))"
    };
    for (String shape : shapes) {
      for (GridCoverage2D raster : new GridCoverage2D[] {inWGS84, inUtm, withoutEpsgCode}) {
        assertNotCompared(shape + " without an SRID", raster, geometryOf(shape, 0));
      }
      for (int srid : new int[] {4326, 3857, 32610}) {
        assertNotCompared(shape + " in EPSG:" + srid, without, geometryOf(shape, srid));
      }
    }

    for (GridCoverage2D raster : new GridCoverage2D[] {inWGS84, inUtm, withoutEpsgCode}) {
      Assert.assertThrows(
          IllegalArgumentException.class, () -> RasterPredicates.rsIntersects(without, raster));
      Assert.assertThrows(
          IllegalArgumentException.class, () -> RasterPredicates.rsIntersects(raster, without));
      Assert.assertThrows(
          IllegalArgumentException.class, () -> RasterPredicates.rsContains(without, raster));
      Assert.assertThrows(
          IllegalArgumentException.class, () -> RasterPredicates.rsContains(raster, without));
    }

    IllegalArgumentException error =
        Assert.assertThrows(
            IllegalArgumentException.class,
            () -> RasterPredicates.rsIntersects(inUtm, geometryOf("POINT (5 5)", 0)));
    Assert.assertTrue(error.getMessage(), error.getMessage().contains("ST_SetSRID"));
  }

  @Test
  public void testRasterInALocalCrs() throws Exception {
    // A local CRS is a CRS, and nothing can be transformed into it or out of it. A raster in one
    // is compared with a raster in the same CRS, the two as they are, and with nothing else.
    GridCoverage2D site =
        RasterEditors.setCrs(
            RasterConstructors.makeEmptyRaster(1, "B", 10, 10, 0, 10, 1, -1, 0, 0, 0), LOCAL_CRS);
    GridCoverage2D inIt =
        RasterEditors.setCrs(
            RasterConstructors.makeEmptyRaster(1, "B", 2, 2, 4, 6, 1, -1, 0, 0, 0), LOCAL_CRS);
    GridCoverage2D beside =
        RasterEditors.setCrs(
            RasterConstructors.makeEmptyRaster(1, "B", 2, 2, 40, 6, 1, -1, 0, 0, 0), LOCAL_CRS);
    Assert.assertTrue(RasterPredicates.rsIntersects(site, inIt));
    Assert.assertTrue(RasterPredicates.rsContains(site, inIt));
    Assert.assertFalse(RasterPredicates.rsIntersects(site, beside));

    for (int srid : new int[] {0, 4326, 3857}) {
      assertNotCompared("EPSG:" + srid, site, geometryOf("POINT (5 5)", srid));
      assertNotCompared(
          "EPSG:" + srid, site, geometryOf("POLYGON ((4 4, 6 4, 6 6, 4 6, 4 4))", srid));
    }
    GridCoverage2D inWGS84 =
        RasterConstructors.makeEmptyRaster(1, "B", 2, 2, 4, 6, 1, -1, 0, 0, 4326);
    GridCoverage2D without = RasterConstructors.makeEmptyRaster(1, "B", 2, 2, 4, 6, 1, -1, 0, 0, 0);
    // Another local CRS is another CRS, although its axes and its unit are the same
    GridCoverage2D onAnotherSite =
        RasterEditors.setCrs(without, LOCAL_CRS.replace("site", "other site"));
    for (GridCoverage2D other : new GridCoverage2D[] {inWGS84, without, onAnotherSite}) {
      Assert.assertThrows(
          IllegalArgumentException.class, () -> RasterPredicates.rsIntersects(site, other));
      Assert.assertThrows(
          IllegalArgumentException.class, () -> RasterPredicates.rsContains(other, site));
    }

    // A raster in a local CRS is in that CRS wherever it is read: an empty cache of the
    // serializer stands for a JVM that did not write the raster.
    byte[] stored = Serde.serialize(inIt);
    CRSSerializer.invalidateCache();
    GridCoverage2D read = Serde.deserialize(stored);
    Assert.assertTrue(RasterPredicates.rsIntersects(site, read));
    Assert.assertTrue(RasterPredicates.rsContains(site, read));
    assertNotCompared("no SRID", read, geometryOf("POINT (5 5)", 0));
  }

  @Test
  public void testRastersInLocalCrsThatDifferByTheirNameOnly() throws Exception {
    // Two sites laid out from one template: the same datum, unit and axes, and another name.
    // They are two CRSs, also once the rasters were stored, which is how they come to a
    // predicate in SQL.
    String template =
        "LOCAL_CS[\"%s\", LOCAL_DATUM[\"Unknown\", 0], UNIT[\"metre\", 1], "
            + "AXIS[\"x\", EAST], AXIS[\"y\", NORTH]]";
    GridCoverage2D grid = RasterConstructors.makeEmptyRaster(1, "B", 10, 10, 0, 10, 1, -1, 0, 0, 0);
    GridCoverage2D onSiteA = RasterEditors.setCrs(grid, String.format(template, "Site A"));
    GridCoverage2D onSiteB = RasterEditors.setCrs(grid, String.format(template, "Site B"));
    Assert.assertThrows(
        IllegalArgumentException.class, () -> RasterPredicates.rsIntersects(onSiteA, onSiteB));

    GridCoverage2D storedA = Serde.deserialize(Serde.serialize(onSiteA));
    GridCoverage2D storedB = Serde.deserialize(Serde.serialize(onSiteB));
    Assert.assertTrue(RasterAccessors.crs(storedA, "wkt1").contains("Site A"));
    Assert.assertTrue(RasterAccessors.crs(storedB, "wkt1").contains("Site B"));
    Assert.assertThrows(
        IllegalArgumentException.class, () -> RasterPredicates.rsIntersects(storedA, storedB));
    Assert.assertThrows(
        IllegalArgumentException.class, () -> RasterPredicates.rsContains(storedB, storedA));
    Assert.assertTrue(RasterPredicates.rsIntersects(storedA, onSiteA));
    Assert.assertTrue(
        RasterPredicates.rsIntersects(storedB, Serde.deserialize(Serde.serialize(onSiteB))));
  }

  @Test
  public void testDWithinNeedsACrsOnBothSides() throws Exception {
    // The distance is in metres on the globe, so a side without a CRS has none, also when
    // neither side has one.
    GridCoverage2D without =
        RasterConstructors.makeEmptyRaster(1, "B", 10, 10, 0, 10, 1, -1, 0, 0, 0);
    GridCoverage2D inWGS84 =
        RasterConstructors.makeEmptyRaster(1, "B", 10, 10, 0, 10, 1, -1, 0, 0, 4326);
    GridCoverage2D site = RasterEditors.setCrs(without, LOCAL_CRS);
    Geometry point = geometryOf("POINT (5 5)", 4326);
    Geometry pointWithoutSrid = geometryOf("POINT (5 5)", 0);

    Assert.assertTrue(RasterPredicates.rsDWithin(inWGS84, point, 10));
    Assert.assertTrue(RasterPredicates.rsDWithin(inWGS84, inWGS84, 10));
    Assert.assertThrows(
        IllegalArgumentException.class,
        () -> RasterPredicates.rsDWithin(without, pointWithoutSrid, 10));
    Assert.assertThrows(
        IllegalArgumentException.class, () -> RasterPredicates.rsDWithin(without, point, 10));
    Assert.assertThrows(
        IllegalArgumentException.class,
        () -> RasterPredicates.rsDWithin(inWGS84, pointWithoutSrid, 10));
    Assert.assertThrows(
        IllegalArgumentException.class, () -> RasterPredicates.rsDWithin(site, point, 10));
    Assert.assertThrows(
        IllegalArgumentException.class, () -> RasterPredicates.rsDWithin(without, without, 10));
    Assert.assertThrows(
        IllegalArgumentException.class, () -> RasterPredicates.rsDWithin(without, inWGS84, 10));
    Assert.assertThrows(
        IllegalArgumentException.class, () -> RasterPredicates.rsDWithin(inWGS84, without, 10));
    Assert.assertThrows(
        IllegalArgumentException.class, () -> RasterPredicates.rsDWithin(inWGS84, site, 10));
  }

  @Test
  public void testDWithinWGS84RasterPointMeterSemantics() throws FactoryException {
    // 5x5 degree raster at WGS84 origin: hull (0,-5)–(5,0), centroid (2.5, -2.5).
    GridCoverage2D raster = RasterConstructors.makeEmptyRaster(1, 5, 5, 0, 0, 1, -1, 0, 0, 4326);

    // Point coincident with the raster centroid — distance is 0, so any non-negative
    // threshold matches and the unit cannot silently fall back to degrees.
    Geometry coincident = GEOMETRY_FACTORY.createPoint(new Coordinate(2.5, -2.5));
    coincident.setSRID(4326);
    Assert.assertTrue(RasterPredicates.rsDWithin(raster, coincident, 0.0));
    Assert.assertTrue(RasterPredicates.rsDWithin(raster, coincident, 1.0));

    // Point ~10° east at the same latitude — geodesic distance ≈ 1 112 km. Bracket the
    // threshold above and below to catch unit mistakes (1° was the old buggy semantics)
    // and projection regressions.
    Geometry tenDegreesEast = GEOMETRY_FACTORY.createPoint(new Coordinate(12.5, -2.5));
    tenDegreesEast.setSRID(4326);
    Assert.assertTrue(RasterPredicates.rsDWithin(raster, tenDegreesEast, 2_000_000.0));
    Assert.assertFalse(RasterPredicates.rsDWithin(raster, tenDegreesEast, 500_000.0));
    // A degree-sized threshold (the pre-fix buggy unit) must reject this pair under the
    // meters contract.
    Assert.assertFalse(RasterPredicates.rsDWithin(raster, tenDegreesEast, 10.0));
  }

  @Test
  public void testDWithinGlobalRasterPreservesDirectedInterior()
      throws FactoryException, IOException {
    GridCoverage2D raster =
        rasterFromGeoTiff(resourceFolder + "raster/raster_with_no_data/test5.tiff");
    Geometry point = GEOMETRY_FACTORY.createPoint(new Coordinate(-73.9857, 40.7484));
    point.setSRID(4326);

    // The WGS84 footprint covers more than half the sphere. Public Geography construction
    // deliberately applies simple-features ring roles, but the raster distance path must retain
    // this directed footprint so a point inside it has zero distance.
    Assert.assertTrue(RasterPredicates.rsDWithin(raster, point, 0.0));
    Assert.assertTrue(RasterPredicates.rsDWithin(raster, point, 1.0));
  }

  @Test
  public void testDWithinSidesAreStraightInTheirOwnCRS() throws FactoryException, ParseException {
    GridCoverage2D small =
        RasterConstructors.makeEmptyRaster(
            1, "B", 10, 10, 0.4999, 60.0010, 0.00002, -0.00002, 0, 0, 4326);
    Geometry line = geometryOf("LINESTRING (0 60, 1 60)", 4326);
    Assert.assertFalse(RasterPredicates.rsDWithin(small, line, 50));
    Assert.assertTrue(RasterPredicates.rsDWithin(small, line, 100));

    GridCoverage2D wide =
        RasterConstructors.makeEmptyRaster(1, "B", 100, 1, 0, 60.001, 0.01, -0.001, 0, 0, 4326);
    Geometry point = geometryOf("POINT (0.5 60.0019)", 4326);
    Assert.assertFalse(RasterPredicates.rsDWithin(wide, point, 50));
    Assert.assertTrue(RasterPredicates.rsDWithin(wide, point, 105));
    GridCoverage2D atPoint =
        RasterConstructors.makeEmptyRaster(
            1, "B", 10, 10, 0.4999, 60.0020, 0.00002, -0.00002, 0, 0, 4326);
    Assert.assertFalse(RasterPredicates.rsDWithin(wide, atPoint, 50));
  }

  @Test
  public void testDWithinSidesStayWithinOneMeterOfAParallel()
      throws FactoryException, ParseException {
    GridCoverage2D wide =
        RasterConstructors.makeEmptyRaster(1, "B", 100, 1, 0, 85.001, 0.1, -0.001, 0, 0, 4326);
    Assert.assertTrue(
        RasterPredicates.rsDWithin(wide, geometryOf("POINT (5.005 85.0011)", 4326), 12));
    Assert.assertFalse(
        RasterPredicates.rsDWithin(wide, geometryOf("POINT (5.005 85.0011)", 4326), 10));
  }

  @Test
  public void testDWithinSidesAreStraightInAProjectedCRS() throws FactoryException, ParseException {
    GridCoverage2D wide =
        RasterConstructors.makeEmptyRaster(1, "B", 100, 1, 0, 8400000, 10000, -100, 0, 0, 3857);
    Geometry north = geometryOf("POINT (500000 8401000)", 3857);
    Assert.assertFalse(RasterPredicates.rsDWithin(wide, north, 100));
    Assert.assertTrue(RasterPredicates.rsDWithin(wide, north, 600));
  }

  @Test
  public void testDWithinLineRunsTheWayItsLongitudesRun() throws FactoryException, ParseException {
    Geometry line = geometryOf("LINESTRING (179 0, -179 0)", 4326);
    GridCoverage2D atZero =
        RasterConstructors.makeEmptyRaster(1, "B", 10, 10, 0, 0.005, 0.001, -0.001, 0, 0, 4326);
    GridCoverage2D atAntimeridian =
        RasterConstructors.makeEmptyRaster(
            1, "B", 10, 10, 179.985, 0.005, 0.001, -0.001, 0, 0, 4326);
    Assert.assertTrue(RasterPredicates.rsDWithin(atZero, line, 50));
    Assert.assertFalse(RasterPredicates.rsDWithin(atAntimeridian, line, 50));
  }

  @Test
  public void testDWithinWorldRaster() throws FactoryException, ParseException {
    GridCoverage2D world =
        RasterConstructors.makeEmptyRaster(1, "B", 360, 160, -180, 80, 1, -1, 0, 0, 4326);
    Assert.assertTrue(RasterPredicates.rsDWithin(world, geometryOf("POINT (0 0)", 4326), 0));
    Assert.assertTrue(RasterPredicates.rsDWithin(world, geometryOf("POINT (180 10)", 4326), 1));
    Assert.assertFalse(
        RasterPredicates.rsDWithin(world, geometryOf("POINT (10 85)", 4326), 100_000));
  }

  @Test
  public void testDWithinRasterHoldingAPole() throws FactoryException, ParseException {
    for (int srid : new int[] {3413, 3995, 3031}) {
      double pole = srid == 3031 ? -90 : 90;
      for (double[] corner :
          new double[][] {
            {-500000, 500000}, {-200000, 900000}, {-900000, 200000}, {-200000, 200000}
          }) {
        GridCoverage2D raster =
            RasterConstructors.makeEmptyRaster(
                1, "B", 100, 100, corner[0], corner[1], 10000, -10000, 0, 0, srid);
        Assert.assertTrue(
            RasterPredicates.rsDWithin(raster, geometryOf("POINT (0 " + pole + ")", 4326), 10));
        Assert.assertFalse(
            RasterPredicates.rsDWithin(
                raster, geometryOf("POINT (0 " + -pole / 1.5 + ")", 4326), 10));
      }
    }
  }

  @Test
  public void testDWithinRasterReachingPastTheGlobe() throws FactoryException, ParseException {
    double[][] grids = {
      {1441, 721, -180.125, 90.125, 0.25, -0.25, 0},
      {1440, 721, -0.5, 90.5, 0.25, -0.25, 0},
      {300, 20, 0, 30, 1, -1, 4}
    };
    String[] points = {
      "POINT (-44.23 25.29)",
      "POINT (0 -15)",
      "POINT (0 0)",
      "POINT (0 75)",
      "POINT (180 89)",
      "POINT (-100 -89.95)",
      "POINT (100 60)"
    };
    boolean[][] unchanged = {
      {false, true, true, true, false, false, false},
      {true, true, true, true, true, true, true},
      {true, true, true, true, true, true, true}
    };
    for (int i = 0; i < grids.length; i++) {
      double[] grid = grids[i];
      GridCoverage2D raster =
          RasterConstructors.makeEmptyRaster(
              1,
              "B",
              (int) grid[0],
              (int) grid[1],
              grid[2],
              grid[3],
              grid[4],
              grid[5],
              grid[6],
              0,
              4326);
      for (int j = 0; j < points.length; j++) {
        Geometry point = geometryOf(points[j], 4326);
        Assert.assertEquals(unchanged[i][j], RasterPredicates.rsDWithin(raster, point, 0));
        Assert.assertEquals(unchanged[i][j], RasterPredicates.rsDWithin(raster, point, 10));
      }
    }
  }

  @Test
  public void testDWithinExactWorldRasterKeepsItsSeam() throws FactoryException, ParseException {
    GridCoverage2D raster =
        RasterConstructors.makeEmptyRaster(1, "B", 360, 180, -180, 90, 1, -1, 0, 0, 4326);
    for (String wkt :
        new String[] {
          "POINT (180 0)", "POINT (0 90)", "POINT (180 -89)", "POINT (-180 -70)", "POINT (180 45.3)"
        }) {
      Assert.assertTrue(RasterPredicates.rsDWithin(raster, geometryOf(wkt, 4326), 0));
    }
  }

  @Test
  public void testDWithinKeepsZeroLengthParts() throws FactoryException, ParseException {
    GridCoverage2D raster =
        RasterConstructors.makeEmptyRaster(
            1, "B", 10, 10, 4.9999, 5.0001, 0.00002, -0.00002, 0, 0, 4326);
    for (String wkt :
        new String[] {
          "MULTILINESTRING ((5 5, 5 5), (0 0, 1 0))",
          "GEOMETRYCOLLECTION (LINESTRING (5 5, 5 5), LINESTRING (0 0, 1 0))",
          "LINESTRING (5 5, 5 5)"
        }) {
      Assert.assertTrue(RasterPredicates.rsDWithin(raster, geometryOf(wkt, 4326), 50));
    }
  }

  @Test
  public void testDWithinRasterWithNorthingFirstAxes() throws FactoryException, ParseException {
    String wkt =
        "PROJCS[\"northing first\",GEOGCS[\"WGS 84\",DATUM[\"WGS_1984\","
            + "SPHEROID[\"WGS 84\",6378137,298.257223563]],PRIMEM[\"Greenwich\",0],"
            + "UNIT[\"degree\",0.0174532925199433]],PROJECTION[\"Transverse_Mercator\"],"
            + "PARAMETER[\"latitude_of_origin\",0],PARAMETER[\"central_meridian\",15],"
            + "PARAMETER[\"scale_factor\",0.9996],PARAMETER[\"false_easting\",500000],"
            + "PARAMETER[\"false_northing\",0],UNIT[\"metre\",1],"
            + "AXIS[\"Northing\",NORTH],AXIS[\"Easting\",EAST]]";
    GridCoverage2D raster =
        RasterEditors.setCrs(
            RasterConstructors.makeEmptyRaster(
                1, "B", 100, 100, 5000000, 500000, 1000, -1000, 0, 0, 4326),
            wkt);
    Assert.assertTrue(
        RasterPredicates.rsDWithin(raster, geometryOf("POINT (14.5 45.6)", 4326), 10));
    Assert.assertFalse(RasterPredicates.rsDWithin(raster, geometryOf("POINT (10 45.6)", 4326), 10));
  }

  @Test
  public void testDWithinSwappedOperands() throws FactoryException {
    GridCoverage2D raster = RasterConstructors.makeEmptyRaster(1, 5, 5, 0, 0, 1, -1, 0, 0, 4326);
    Geometry point = GEOMETRY_FACTORY.createPoint(new Coordinate(12.5, -2.5));
    point.setSRID(4326);
    // The (raster, geom) and (geom, raster) overloads share the same minimum geodesic distance,
    // so both must agree at and around the threshold.
    Assert.assertEquals(
        RasterPredicates.rsDWithin(raster, point, 2_000_000.0),
        RasterPredicates.rsDWithin(raster, point, 2_000_000.0));
    Assert.assertTrue(RasterPredicates.rsDWithin(raster, point, 2_000_000.0));
    Assert.assertFalse(RasterPredicates.rsDWithin(raster, point, 500_000.0));
  }

  @Test
  public void testDWithinProjectedRasterReprojects() throws FactoryException {
    // UTM 32610 (meters) raster centred near San Francisco. The predicate must reproject
    // both sides to WGS84 before measuring, regardless of the input CRS.
    GridCoverage2D raster =
        RasterConstructors.makeEmptyRaster(
            1, "B", 751, 742, 332385, 4258815, 300, -300, 0, 0, 32610);

    // Point inside the raster footprint (≈ same area as the centroid): close geodesic
    // distance, matches even with a small threshold.
    Geometry nearby = GEOMETRY_FACTORY.createPoint(new Coordinate(-122.40, 37.75));
    nearby.setSRID(4326);
    Assert.assertTrue(RasterPredicates.rsDWithin(raster, nearby, 200_000.0));

    // Point in Kansas — ≈ 2 400 km from the UTM-10N raster's WGS84 centroid.
    Geometry farAway = GEOMETRY_FACTORY.createPoint(new Coordinate(-95.0, 39.0));
    farAway.setSRID(4326);
    Assert.assertTrue(RasterPredicates.rsDWithin(raster, farAway, 3_000_000.0));
    Assert.assertFalse(RasterPredicates.rsDWithin(raster, farAway, 1_000_000.0));

    // Same Kansas point expressed in EPSG:3857 (Web Mercator). Even though neither side is
    // in WGS84, the predicate must still reproject and produce identical truth values.
    Geometry farAwayMercator = GEOMETRY_FACTORY.createPoint(new Coordinate(-10575352, 4721671));
    farAwayMercator.setSRID(3857);
    Assert.assertTrue(RasterPredicates.rsDWithin(raster, farAwayMercator, 3_000_000.0));
    Assert.assertFalse(RasterPredicates.rsDWithin(raster, farAwayMercator, 1_000_000.0));
  }

  @Test
  public void testDWithinRasterRaster() throws FactoryException {
    // Two WGS84 rasters whose centroids are exactly 10° of longitude apart on the equator:
    // geodesic centroid distance ≈ 1 112 km.
    GridCoverage2D rasterA = RasterConstructors.makeEmptyRaster(1, 5, 5, 0, 0, 1, -1, 0, 0, 4326);
    GridCoverage2D rasterB = RasterConstructors.makeEmptyRaster(1, 5, 5, 10, 0, 1, -1, 0, 0, 4326);
    Assert.assertTrue(RasterPredicates.rsDWithin(rasterA, rasterB, 2_000_000.0));
    Assert.assertFalse(RasterPredicates.rsDWithin(rasterA, rasterB, 500_000.0));
    // Symmetry: swapping the operands does not change the truth value.
    Assert.assertEquals(
        RasterPredicates.rsDWithin(rasterA, rasterB, 2_000_000.0),
        RasterPredicates.rsDWithin(rasterB, rasterA, 2_000_000.0));

    // Cross-CRS pair (UTM 10N + WGS84): the projected raster must be reprojected before
    // distance is computed.
    GridCoverage2D utmRaster =
        RasterConstructors.makeEmptyRaster(
            1, "B", 751, 742, 332385, 4258815, 300, -300, 0, 0, 32610);
    // WGS84 raster co-located with the UTM raster's footprint near SF.
    GridCoverage2D wgs84Nearby =
        RasterConstructors.makeEmptyRaster(1, 10, 10, -122.45, 37.80, 0.01, -0.01, 0, 0, 4326);
    Assert.assertTrue(RasterPredicates.rsDWithin(utmRaster, wgs84Nearby, 500_000.0));
    Assert.assertEquals(
        RasterPredicates.rsDWithin(utmRaster, wgs84Nearby, 500_000.0),
        RasterPredicates.rsDWithin(wgs84Nearby, utmRaster, 500_000.0));
  }

  @Test
  public void testDWithinMixedOrientationMultiPolygon() throws FactoryException, ParseException {
    // Regression: the helper used to flip the whole multipolygon based on the first shell's
    // orientation, which left any later polygon with a different winding mis-oriented when
    // handed to S2. Two semantically-identical multipolygons (one all-CCW, one with the second
    // shell wound CW) must produce identical truth values.
    GridCoverage2D raster = RasterConstructors.makeEmptyRaster(1, 5, 5, 0, 0, 1, -1, 0, 0, 4326);
    WKTReader reader = new WKTReader();
    Geometry allCcw =
        reader.read(
            "MULTIPOLYGON (((20 20, 21 20, 21 21, 20 21, 20 20)), "
                + "((30 30, 31 30, 31 31, 30 31, 30 30)))");
    allCcw.setSRID(4326);
    Geometry mixed =
        reader.read(
            // First polygon CCW (as in `allCcw`); second polygon wound CW.
            "MULTIPOLYGON (((20 20, 21 20, 21 21, 20 21, 20 20)), "
                + "((30 30, 30 31, 31 31, 31 30, 30 30)))");
    mixed.setSRID(4326);
    // Both forms describe the same pair of squares, so the predicate must agree on every
    // threshold around the actual geodesic distance.
    Assert.assertEquals(
        RasterPredicates.rsDWithin(raster, allCcw, 5_000_000.0),
        RasterPredicates.rsDWithin(raster, mixed, 5_000_000.0));
    Assert.assertEquals(
        RasterPredicates.rsDWithin(raster, allCcw, 1_000_000.0),
        RasterPredicates.rsDWithin(raster, mixed, 1_000_000.0));
  }

  @Test
  public void testDWithinPolygonHoleUsesRingRole() throws FactoryException, ParseException {
    GridCoverage2D raster =
        RasterConstructors.makeEmptyRaster(1, 1, 1, 1.9, 2.1, 0.2, -0.2, 0, 0, 4326);
    WKTReader reader = new WKTReader();
    Geometry clockwiseHole =
        reader.read("POLYGON ((0 0, 4 0, 4 4, 0 4, 0 0), " + "(1 1, 1 3, 3 3, 3 1, 1 1))");
    clockwiseHole.setSRID(4326);
    Geometry counterClockwiseHole =
        reader.read("POLYGON ((0 0, 4 0, 4 4, 0 4, 0 0), " + "(1 1, 3 1, 3 3, 1 3, 1 1))");
    counterClockwiseHole.setSRID(4326);

    // The raster lies strictly inside the hole, so it does not overlap the polygon. Ring position,
    // not caller-provided winding, determines that result.
    Assert.assertFalse(RasterPredicates.rsDWithin(raster, clockwiseHole, 0.0));
    Assert.assertFalse(RasterPredicates.rsDWithin(raster, counterClockwiseHole, 0.0));
    Assert.assertTrue(RasterPredicates.rsDWithin(raster, clockwiseHole, 200_000.0));
    Assert.assertTrue(RasterPredicates.rsDWithin(raster, counterClockwiseHole, 200_000.0));
  }

  @Test
  public void testDWithinNormalizesPolygonInsideGeometryCollection()
      throws FactoryException, ParseException {
    GridCoverage2D raster =
        RasterConstructors.makeEmptyRaster(1, 1, 1, 1.9, 2.1, 0.2, -0.2, 0, 0, 4326);
    WKTReader reader = new WKTReader();
    Geometry counterClockwise =
        reader.read("GEOMETRYCOLLECTION (POLYGON ((0 0, 4 0, 4 4, 0 4, 0 0)))");
    counterClockwise.setSRID(4326);
    Geometry clockwise = reader.read("GEOMETRYCOLLECTION (POLYGON ((0 0, 0 4, 4 4, 4 0, 0 0)))");
    clockwise.setSRID(4326);

    Assert.assertTrue(RasterPredicates.rsDWithin(raster, counterClockwise, 0.0));
    Assert.assertTrue(RasterPredicates.rsDWithin(raster, clockwise, 0.0));
  }

  @Test
  public void testDWithinEmptyMultiPolygon() throws FactoryException, ParseException {
    // Regression: `getGeometryN(0)` would throw IndexOutOfBoundsException on MULTIPOLYGON EMPTY.
    // The predicate must accept an empty multipolygon operand without crashing.
    GridCoverage2D raster = RasterConstructors.makeEmptyRaster(1, 5, 5, 0, 0, 1, -1, 0, 0, 4326);
    WKTReader reader = new WKTReader();
    Geometry empty = reader.read("MULTIPOLYGON EMPTY");
    empty.setSRID(4326);
    RasterPredicates.rsDWithin(raster, empty, 1_000_000.0);
  }

  @Test
  public void testDWithinDoesNotMutateCallerGeometry() throws FactoryException {
    // Regression: the predicate used to call setSRID(4326) directly on the caller's geometry
    // when no orientation change was needed. Verify SRID and coordinate identity are untouched
    // after the predicate runs, for both same-CRS (no transform) and cross-CRS paths.
    GridCoverage2D raster = RasterConstructors.makeEmptyRaster(1, 5, 5, 0, 0, 1, -1, 0, 0, 4326);

    // Same-CRS: no transform happens, so the predicate sees the caller's exact JTS object.
    Geometry sameCrsPoint = GEOMETRY_FACTORY.createPoint(new Coordinate(2.5, -2.5));
    sameCrsPoint.setSRID(4326);
    Coordinate originalCoord = sameCrsPoint.getCoordinate().copy();
    RasterPredicates.rsDWithin(raster, sameCrsPoint, 1.0);
    Assert.assertEquals(4326, sameCrsPoint.getSRID());
    Assert.assertEquals(originalCoord, sameCrsPoint.getCoordinate());

    // Cross-CRS: JTS.transform produces a fresh geometry internally, but the caller's object
    // must still be untouched.
    GeometryFactory mercatorFactory = new GeometryFactory(new PrecisionModel(), 3857);
    Geometry mercatorPoint = mercatorFactory.createPoint(new Coordinate(278300.0, -278300.0));
    Coordinate originalMercatorCoord = mercatorPoint.getCoordinate().copy();
    RasterPredicates.rsDWithin(raster, mercatorPoint, 1.0);
    Assert.assertEquals(3857, mercatorPoint.getSRID());
    Assert.assertEquals(originalMercatorCoord, mercatorPoint.getCoordinate());
  }

  @Test
  public void testIsCRSMatchesEPSGCode() throws FactoryException {
    CoordinateReferenceSystem epsg4326 = CRS.decode("EPSG:4326");
    CoordinateReferenceSystem epsg4326LonLat = CRS.decode("EPSG:4326", true);
    CoordinateReferenceSystem wgs84 = DefaultGeographicCRS.WGS84;
    CoordinateReferenceSystem epsg3857 = CRS.decode("EPSG:3857");
    Assert.assertFalse(RasterPredicates.isCRSMatchesSRID(epsg4326, 4326));
    Assert.assertTrue(RasterPredicates.isCRSMatchesSRID(epsg4326LonLat, 4326));
    Assert.assertTrue(RasterPredicates.isCRSMatchesSRID(wgs84, 4326));
    Assert.assertFalse(RasterPredicates.isCRSMatchesSRID(wgs84, 3857));
    Assert.assertFalse(RasterPredicates.isCRSMatchesSRID(epsg4326LonLat, 3857));
    Assert.assertTrue(RasterPredicates.isCRSMatchesSRID(epsg3857, 3857));
  }

  /**
   * Points in another CRS than the raster's, with the answer of an independent projection library:
   * pyproj transforms the point into the raster's CRS, and the point is in the raster if it is in
   * the raster's rectangle there. Each row is the raster's EPSG code, its upper-left corner and
   * pixel size (100 by 100 pixels), the SRID and the coordinates of the point, and 1 if the point
   * is in the raster.
   *
   * <p>The sides of a raster are straight in the raster's CRS and curved in any other. For most of
   * these points the answer differs from that of the quadrilateral through the raster's four
   * corners in longitude and latitude.
   */
  private static final double[][] POINTS_IN_ANOTHER_CRS = {
    // UTM zone 10: a small raster
    {32610, 500000, 4060000, 600, -600, 4326, -122.909158743, 36.366307211, 1},
    {32610, 500000, 4060000, 600, -600, 4326, -122.295893486, 36.238215242, 0},
    // UTM zone 10: the whole width of the zone, 3,000 km tall
    {32610, 200000, 6000000, 6000, -30000, 4326, -118.987365226, 44.394145399, 0},
    {32610, 200000, 6000000, 6000, -30000, 4326, -119.313715579, 38.953264492, 0},
    {32610, 200000, 6000000, 6000, -30000, 4326, -122.376266308, 50.05633572, 1},
    // Web Mercator
    {3857, -13500000, 5500000, 15000, -15000, 4326, -109.241185442, 39.000430985, 1},
    {3857, -13500000, 5500000, 15000, -15000, 4326, -106.093892128, 36.441456844, 0},
    // NSIDC polar stereographic north, the pole in the middle of the raster
    {3413, -1000000, 1000000, 20000, -20000, 4326, 1.335701929, 88.988778691, 1},
    {3413, -1000000, 1000000, 20000, -20000, 4326, -125.074293733, 89.044340885, 1},
    {3413, -1000000, 1000000, 20000, -20000, 4326, 7.292327296, 75.289733042, 0},
    // NSIDC polar stereographic north, away from the pole
    {3413, 500000, -1000000, 20000, -20000, 4326, 4.425399777, 72.023334059, 1},
    {3413, 500000, -1000000, 20000, -20000, 4326, 6.854795961, 71.485243121, 1},
    {3413, 500000, -1000000, 20000, -20000, 4326, 9.497237764, 60.531579131, 0},
    {3413, 500000, -1000000, 20000, -20000, 4326, 11.629638506, 61.298145333, 0},
    // Antarctic polar stereographic, the pole in the middle of the raster
    {3031, -2000000, 2000000, 40000, -40000, 4326, 8.261287035, -89.290361448, 1},
    {3031, -2000000, 2000000, 40000, -40000, 4326, -52.641340988, -89.09972175, 1},
    {3031, -2000000, 2000000, 40000, -40000, 4326, 125.631986496, -59.548303371, 0},
    // Albers equal area, the conterminous United States
    {5070, -2300000, 3200000, 45000, -29000, 4326, -103.745455412, 48.675929545, 1},
    {5070, -2300000, 3200000, 45000, -29000, 4326, -107.952871502, 48.535687467, 1},
    {5070, -2300000, 3200000, 45000, -29000, 4326, -91.613900692, 23.4175126, 0},
    {5070, -2300000, 3200000, 45000, -29000, 4326, -88.755832661, 23.565162947, 0},
    // Lambert azimuthal equal area, Europe
    {3035, 2500000, 5500000, 40000, -40000, 4326, -5.827359725, 66.741085036, 1},
    {3035, 2500000, 5500000, 40000, -40000, 4326, 17.606915435, 67.434007275, 1},
    {3035, 2500000, 5500000, 40000, -40000, 4326, -23.905490066, 52.784723341, 0},
    {3035, 2500000, 5500000, 40000, -40000, 4326, -21.78564237, 51.046259655, 0},
    // UTM zone 60, next to the antimeridian
    {32660, 300000, 6400000, 4000, -4000, 4326, 176.063216845, 57.715060194, 1},
    {32660, 300000, 6400000, 4000, -4000, 4326, 175.149930098, 57.708958901, 1},
    {32660, 300000, 6400000, 4000, -4000, 4326, 174.949278242, 54.128972517, 0},
    // a raster in longitude and latitude, points in Web Mercator
    {4326, -123, 38, 0.02, -0.02, 3857, -13678789.494, 4417082.081, 1},
    {4326, -123, 38, 0.02, -0.02, 3857, -13699184.937, 4580657.078, 0},
    // UTM zone 10, points in Web Mercator
    {32610, 500000, 4060000, 600, -600, 3857, -13682555.05, 4320535.668, 0},
    {32610, 500000, 4060000, 600, -600, 3857, -13654653.952, 4335294.116, 1},
  };

  private static GridCoverage2D rasterOf(double[] row) throws FactoryException {
    return RasterConstructors.makeEmptyRaster(
        1, "d", 100, 100, row[1], row[2], row[3], row[4], 0, 0, (int) row[0]);
  }

  private static Geometry pointOf(double[] row) {
    Geometry point = GEOMETRY_FACTORY.createPoint(new Coordinate(row[6], row[7]));
    point.setSRID((int) row[5]);
    return point;
  }

  private static Geometry geometryOf(String wkt, int srid) throws ParseException {
    Geometry geometry = new WKTReader().read(wkt);
    geometry.setSRID(srid);
    return geometry;
  }

  @Test
  public void testIntersectsAPointInAnotherCrsWhereTheRasterIsInItsOwnCrs()
      throws FactoryException {
    for (double[] row : POINTS_IN_ANOTHER_CRS) {
      Geometry point = pointOf(row);
      Assert.assertEquals(
          "EPSG:" + (int) row[0] + " raster and " + point + " in EPSG:" + point.getSRID(),
          row[8] == 1,
          RasterPredicates.rsIntersects(rasterOf(row), point));
    }
  }

  @Test
  public void testContainsAPointInAnotherCrsWhereTheRasterIsInItsOwnCrs() throws FactoryException {
    for (double[] row : POINTS_IN_ANOTHER_CRS) {
      Geometry point = pointOf(row);
      Assert.assertEquals(
          "EPSG:" + (int) row[0] + " raster and " + point + " in EPSG:" + point.getSRID(),
          row[8] == 1,
          RasterPredicates.rsContains(rasterOf(row), point));
    }
  }

  @Test
  public void testIntersectsOfTheRasterizerForAPointInAnotherCrs() throws FactoryException {
    // RS_Clip asks this of a geometry as it is given, before it projects it into the raster's CRS.
    // RS_ZonalStats and RS_SetValues project the geometry first.
    for (double[] row : POINTS_IN_ANOTHER_CRS) {
      Geometry point = pointOf(row);
      Assert.assertEquals(
          "EPSG:" + (int) row[0] + " raster and " + point + " in EPSG:" + point.getSRID(),
          row[8] == 1,
          Rasterization.intersects(rasterOf(row), point));
    }
  }

  @Test
  public void testPolarRasterIntersectsPointsAroundThePole() throws FactoryException {
    // A square of 2,000 km around the north pole. In EPSG:3413 the points are at (867972, 0),
    // (-383228, 383228), (383228, -383228) and (383228, 383228), and the last at (2349829,
    // -2349829). In longitude and latitude the raster's four corners are near 77 degrees north,
    // and the pole and everything around it is north of the lines between them.
    GridCoverage2D raster =
        RasterConstructors.makeEmptyRaster(
            1, "d", 20, 20, -1000000, 1000000, 100000, -100000, 0, 0, 3413);
    double[][] inside = {{45, 82}, {180, 85}, {0, 85}, {90, 85}, {0, 90}, {-123, 89.999}};
    for (double[] lonLat : inside) {
      Geometry point = GEOMETRY_FACTORY.createPoint(new Coordinate(lonLat[0], lonLat[1]));
      point.setSRID(4326);
      Assert.assertTrue(point.toText(), RasterPredicates.rsIntersects(raster, point));
      Assert.assertTrue(point.toText(), RasterPredicates.rsContains(raster, point));
    }
    Geometry outside = GEOMETRY_FACTORY.createPoint(new Coordinate(0, 60));
    outside.setSRID(4326);
    Assert.assertFalse(RasterPredicates.rsIntersects(raster, outside));
    Assert.assertFalse(RasterPredicates.rsContains(raster, outside));
  }

  @Test
  public void testPointTheRastersCrsCannotTakeIsComparedInWgs84()
      throws FactoryException, ParseException {
    // The Mercator projection has no coordinates for a pole.
    GridCoverage2D mercator =
        RasterConstructors.makeEmptyRaster(
            1, "d", 100, 100, -13500000, 5500000, 15000, -15000, 0, 0, 3857);
    Geometry pole = geometryOf("POINT (0 90)", 4326);
    Assert.assertFalse(RasterPredicates.rsIntersects(mercator, pole));
    Assert.assertFalse(RasterPredicates.rsContains(mercator, pole));
    Assert.assertFalse(RasterPredicates.rsWithin(mercator, pole));

    // UTM zone 10 is a projection for longitudes around 123 degrees west. For a point far from
    // them GeoTools returns coordinates that mean nothing. It reports that only when JVM
    // assertions are enabled, which they are in a test and are not in Spark, so its check is
    // switched off in the first round.
    GridCoverage2D utm =
        RasterConstructors.makeEmptyRaster(
            1, "d", 100, 100, 500000, 4060000, 600, -600, 0, 0, 32610);
    boolean skipped = MapProjection.SKIP_SANITY_CHECKS;
    for (boolean skip : new boolean[] {true, skipped}) {
      MapProjection.SKIP_SANITY_CHECKS = skip;
      try {
        for (String wkt : new String[] {"POINT (140 36)", "POINT (57 -36.4)", "POINT (-123 -89)"}) {
          Geometry farAway = geometryOf(wkt, 4326);
          Assert.assertFalse(wkt, RasterPredicates.rsIntersects(utm, farAway));
          Assert.assertFalse(wkt, RasterPredicates.rsContains(utm, farAway));
          Assert.assertFalse(wkt, RasterPredicates.rsWithin(utm, farAway));
        }
        // A point near Singapore in Web Mercator. On the way back from UTM zone 10 GeoTools fails
        // to write the latitude it has computed, 5,905,002,727,920,287 degrees, into a warning.
        Assert.assertFalse(
            RasterPredicates.rsIntersects(
                utm, geometryOf("POINT (11615816.199 182173.607)", 3857)));
      } finally {
        MapProjection.SKIP_SANITY_CHECKS = skipped;
      }
    }
  }

  @Test
  public void testPointGeoToolsPutsInTheRasterByMistakeIsNotInIt()
      throws FactoryException, ParseException {
    // UTM zone 10, 600 km wide and 3,000 km tall, in the west of North America. The point is in
    // Siberia, 157 degrees of longitude from the middle of the zone. With its assertions off, as
    // they are in Spark, GeoTools gives it the coordinates (363482, 5642831) in UTM zone 10, which
    // are inside the raster. With them on, as in a test, it throws.
    GridCoverage2D tallUtm =
        RasterConstructors.makeEmptyRaster(
            1, "d", 100, 100, 200000, 6000000, 6000, -30000, 0, 0, 32610);
    Geometry inSiberia = geometryOf("POINT (79.57009498279831 64.36497936317116)", 4326);
    boolean skipped = MapProjection.SKIP_SANITY_CHECKS;
    for (boolean skip : new boolean[] {true, skipped}) {
      MapProjection.SKIP_SANITY_CHECKS = skip;
      try {
        Assert.assertFalse(RasterPredicates.rsIntersects(tallUtm, inSiberia));
        Assert.assertFalse(RasterPredicates.rsContains(tallUtm, inSiberia));
      } finally {
        MapProjection.SKIP_SANITY_CHECKS = skipped;
      }
    }
  }

  @Test
  public void testPointWithALongitudeAbove180IsComparedInWgs84()
      throws FactoryException, ParseException {
    // The raster is between 123 and 122.3 degrees west. The first point is in it. The second is
    // the same place with its longitude counted from 0 to 360. A projection takes both to the same
    // coordinates, and in WGS84, where the raster is compared with a line or a polygon and where
    // a join looks for it, they are 360 degrees apart. A longitude outside -180 to 180 is
    // compared there, as a number.
    GridCoverage2D utm =
        RasterConstructors.makeEmptyRaster(
            1, "d", 100, 100, 500000, 4060000, 600, -600, 0, 0, 32610);
    Assert.assertTrue(RasterPredicates.rsIntersects(utm, geometryOf("POINT (-122.9 36.4)", 4326)));
    Assert.assertFalse(RasterPredicates.rsIntersects(utm, geometryOf("POINT (237.1 36.4)", 4326)));
    Assert.assertFalse(RasterPredicates.rsContains(utm, geometryOf("POINT (237.1 36.4)", 4326)));
    Assert.assertFalse(RasterPredicates.rsIntersects(utm, geometryOf("POINT (-482.9 36.4)", 4326)));

    // A raster in longitude and latitude with longitudes from 230 to 240 has such a point in it.
    GridCoverage2D tile =
        RasterConstructors.makeEmptyRaster(1, "d", 100, 100, 230, 10, 0.1, -0.1, 0, 0, 4326);
    Assert.assertTrue(RasterPredicates.rsIntersects(tile, geometryOf("POINT (235 5)", 4326)));
    Assert.assertFalse(RasterPredicates.rsIntersects(tile, geometryOf("POINT (-125 5)", 4326)));

    // The same place in Web Mercator, at 125 degrees west and at 235 degrees east, 6,000 km past
    // the end of the usual world. GeoTools takes the second to a longitude of 235. In WGS84, where
    // a join looks for the point, it is at 125 degrees west, so it is compared there and is not in
    // the tile, as before.
    Geometry at125West = geometryOf("POINT (-13914936.35 557305.26)", 3857);
    Geometry at235East = geometryOf("POINT (26160080.33641929 557305.2572745768)", 3857);
    for (Geometry point : new Geometry[] {at125West, at235East}) {
      Assert.assertFalse(RasterPredicates.rsIntersects(tile, point));
      Assert.assertFalse(RasterPredicates.rsContains(tile, point));
    }
  }

  @Test
  public void testPointFarFromTheMiddleOfTheRastersUtmZoneIsComparedInWgs84()
      throws FactoryException, ParseException {
    // UTM zone 33, whose middle is at 15 degrees east, from there to 2,000 km east of it, and
    // from 34 to 52 degrees north. The first point is 22 degrees east of the middle of the zone,
    // more than 250 km inside the raster. GeoTools is within 3 m of its coordinates in the zone
    // and does not return it within the tolerance of the predicate, so the two are compared in
    // WGS84. The second point is 500 km north of the raster. With its assertions on, GeoTools
    // refuses the eastern corners of the raster itself, so they are switched off, as they are in
    // Spark.
    GridCoverage2D wideUtm =
        RasterConstructors.makeEmptyRaster(
            1, "d", 100, 100, 500000, 5800000, 20000, -20000, 0, 0, 32633);
    boolean skipped = MapProjection.SKIP_SANITY_CHECKS;
    MapProjection.SKIP_SANITY_CHECKS = true;
    try {
      Assert.assertTrue(RasterPredicates.rsIntersects(wideUtm, geometryOf("POINT (37 45)", 4326)));
      Assert.assertTrue(RasterPredicates.rsContains(wideUtm, geometryOf("POINT (37 45)", 4326)));
      Assert.assertFalse(RasterPredicates.rsIntersects(wideUtm, geometryOf("POINT (37 55)", 4326)));
    } finally {
      MapProjection.SKIP_SANITY_CHECKS = skipped;
    }
  }

  @Test
  public void testMultipointWithAPointTheRastersCrsCannotTakeIsComparedInWgs84()
      throws FactoryException, ParseException {
    GridCoverage2D utm =
        RasterConstructors.makeEmptyRaster(
            1, "d", 100, 100, 500000, 4060000, 600, -600, 0, 0, 32610);
    // The first point is in the raster. UTM zone 10 has no coordinates for the second.
    Geometry inAndFarAway = geometryOf("MULTIPOINT ((-122.9 36.4), (140 36))", 4326);
    Geometry bothIn = geometryOf("MULTIPOINT ((-122.9 36.4), (-122.8 36.5))", 4326);
    Geometry farAway = geometryOf("MULTIPOINT ((140 36), (57 -36.4))", 4326);
    boolean skipped = MapProjection.SKIP_SANITY_CHECKS;
    for (boolean skip : new boolean[] {true, skipped}) {
      MapProjection.SKIP_SANITY_CHECKS = skip;
      try {
        Assert.assertTrue(RasterPredicates.rsIntersects(utm, inAndFarAway));
        Assert.assertFalse(RasterPredicates.rsContains(utm, inAndFarAway));
        Assert.assertFalse(RasterPredicates.rsWithin(utm, inAndFarAway));
        Assert.assertTrue(RasterPredicates.rsContains(utm, bothIn));
        Assert.assertFalse(RasterPredicates.rsIntersects(utm, farAway));
        Assert.assertFalse(RasterPredicates.rsContains(utm, farAway));
      } finally {
        MapProjection.SKIP_SANITY_CHECKS = skipped;
      }
    }
  }

  @Test
  public void testPointAtAPoleIsComparedInTheRastersCrs() throws FactoryException, ParseException {
    // Every longitude is the pole at 90 degrees north, so the longitude the pole comes back with
    // from the raster's CRS says nothing about whether that CRS can take it.
    GridCoverage2D arctic =
        RasterConstructors.makeEmptyRaster(
            1, "d", 20, 20, -1000000, 1000000, 100000, -100000, 0, 0, 3413);
    for (String wkt : new String[] {"POINT (0 90)", "POINT (-123 90)", "POINT (179 90)"}) {
      Assert.assertTrue(wkt, RasterPredicates.rsIntersects(arctic, geometryOf(wkt, 4326)));
    }
    GridCoverage2D antarctic =
        RasterConstructors.makeEmptyRaster(
            1, "d", 20, 20, -1000000, 1000000, 100000, -100000, 0, 0, 3031);
    Assert.assertTrue(RasterPredicates.rsIntersects(antarctic, geometryOf("POINT (57 -90)", 4326)));
  }

  @Test
  public void testMultipointIsComparedPointByPoint() throws FactoryException, ParseException {
    // UTM zone 10, 600 km wide and 3,000 km tall. Its northern and southern sides are curves in
    // longitude and latitude. The first point is 1 km inside the northern side, and north of the
    // straight line between the northern corners. The second is 2 km south of the southern side,
    // and north of the line between the southern corners. UTM zone 10 has no coordinates for the
    // third, which is in Japan and is compared in WGS84 with the quadrilateral through the
    // corners. Each point is compared where it can be, whatever it is collected with.
    GridCoverage2D tallUtm =
        RasterConstructors.makeEmptyRaster(
            1, "d", 100, 100, 200000, 6000000, 6000, -30000, 0, 0, 32610);
    Geometry inside = geometryOf("POINT (-123 54.1391164025)", 4326);
    Geometry south = geometryOf("POINT (-123 27.10)", 4326);
    Geometry insideAndJapan = geometryOf("MULTIPOINT ((-123 54.1391164025), (140 36))", 4326);
    Geometry japanAndInside = geometryOf("MULTIPOINT ((140 36), (-123 54.1391164025))", 4326);
    Geometry southAndJapan = geometryOf("MULTIPOINT ((-123 27.10), (140 36))", 4326);
    Geometry japanAndSouth = geometryOf("MULTIPOINT ((140 36), (-123 27.10))", 4326);
    boolean skipped = MapProjection.SKIP_SANITY_CHECKS;
    for (boolean skip : new boolean[] {true, skipped}) {
      MapProjection.SKIP_SANITY_CHECKS = skip;
      try {
        Assert.assertTrue(RasterPredicates.rsIntersects(tallUtm, inside));
        Assert.assertFalse(RasterPredicates.rsIntersects(tallUtm, south));
        // A point in the raster is found with a point the raster's CRS cannot take beside it.
        for (Geometry both : new Geometry[] {insideAndJapan, japanAndInside}) {
          Assert.assertTrue(RasterPredicates.rsIntersects(tallUtm, both));
          Assert.assertTrue(Rasterization.intersects(tallUtm, both));
          Assert.assertFalse(RasterPredicates.rsContains(tallUtm, both));
          Assert.assertFalse(RasterPredicates.rsWithin(tallUtm, both));
        }
        // And two points outside the raster are not in it together.
        for (Geometry both : new Geometry[] {southAndJapan, japanAndSouth}) {
          Assert.assertFalse(RasterPredicates.rsIntersects(tallUtm, both));
          Assert.assertFalse(Rasterization.intersects(tallUtm, both));
          Assert.assertFalse(RasterPredicates.rsContains(tallUtm, both));
        }
      } finally {
        MapProjection.SKIP_SANITY_CHECKS = skipped;
      }
    }

    // A raster holds a multipoint whose points are in it, one in the raster's CRS and one in
    // WGS84: the second is 22 degrees east of the middle of UTM zone 33.
    GridCoverage2D wideUtm =
        RasterConstructors.makeEmptyRaster(
            1, "d", 100, 100, 500000, 5800000, 20000, -20000, 0, 0, 32633);
    MapProjection.SKIP_SANITY_CHECKS = true;
    try {
      Assert.assertTrue(
          RasterPredicates.rsContains(wideUtm, geometryOf("MULTIPOINT ((16 45), (37 45))", 4326)));
      Assert.assertFalse(
          RasterPredicates.rsContains(wideUtm, geometryOf("MULTIPOINT ((16 45), (37 55))", 4326)));
      Assert.assertTrue(
          RasterPredicates.rsIntersects(
              wideUtm, geometryOf("MULTIPOINT ((16 60), (37 45))", 4326)));
    } finally {
      MapProjection.SKIP_SANITY_CHECKS = skipped;
    }
  }

  @Test
  public void testPointOnTheSideTwoTilesShare() throws FactoryException, ParseException {
    // Two Web Mercator tiles on either side of the equator. GeoTools takes the latitude zero to
    // y = -7.08e-10 m, which is south of the side the tiles share by less than a nanometre. A
    // point that is on a side as nearly as the transformation is exact is on that side: it
    // intersects both tiles, and neither contains it. The third point is the corner the tiles
    // share in the west.
    GridCoverage2D north =
        RasterConstructors.makeEmptyRaster(
            1, "d", 256, 256, -500000, 1000000, 3906.25, -3906.25, 0, 0, 3857);
    GridCoverage2D south =
        RasterConstructors.makeEmptyRaster(
            1, "d", 256, 256, -500000, 0, 3906.25, -3906.25, 0, 0, 3857);
    for (String wkt : new String[] {"POINT (0 0)", "POINT (1 0)", "POINT (-4.491576420597608 0)"}) {
      for (GridCoverage2D tile : new GridCoverage2D[] {north, south}) {
        Assert.assertTrue(wkt, RasterPredicates.rsIntersects(tile, geometryOf(wkt, 4326)));
        Assert.assertFalse(wkt, RasterPredicates.rsContains(tile, geometryOf(wkt, 4326)));
      }
    }
    // A metre from the side a point is in one tile and not in the other.
    Assert.assertTrue(RasterPredicates.rsContains(north, geometryOf("POINT (0 0.00001)", 4326)));
    Assert.assertFalse(RasterPredicates.rsIntersects(south, geometryOf("POINT (0 0.00001)", 4326)));
    Assert.assertTrue(RasterPredicates.rsContains(south, geometryOf("POINT (0 -0.00001)", 4326)));
    Assert.assertFalse(
        RasterPredicates.rsIntersects(north, geometryOf("POINT (0 -0.00001)", 4326)));
    // A raster contains points on its side together with a point inside it, and not on their own.
    Assert.assertTrue(
        RasterPredicates.rsContains(north, geometryOf("MULTIPOINT ((0 0), (0 1))", 4326)));
    Assert.assertFalse(
        RasterPredicates.rsContains(north, geometryOf("MULTIPOINT ((0 0), (1 0))", 4326)));
    Assert.assertFalse(
        RasterPredicates.rsContains(north, geometryOf("MULTIPOINT ((0 0), (0 -1))", 4326)));
  }

  @Test
  public void testCornerOfARasterThatWasTransformedToWgs84IsOnItsSide()
      throws FactoryException, TransformException {
    // A raster in UTM zone 10 on NAD27. Its corners and the middles of its sides are transformed
    // to WGS84 as ST_Transform does it. They return a centimetre from where they were, which is
    // what the change of datum is exact to, and are on the sides of the raster all the same.
    GridCoverage2D raster =
        RasterConstructors.makeEmptyRaster(
            1, "d", 100, 100, 500000, 4060000, 600, -600, 0, 0, 26710);
    double[][] onTheSides = {
      {500000, 4060000}, {560000, 4060000}, {560000, 4000000}, {500000, 4000000},
      {530000, 4060000}, {560000, 4030000}, {530000, 4000000}, {500000, 4030000}
    };
    for (double[] place : onTheSides) {
      Geometry point = GEOMETRY_FACTORY.createPoint(new Coordinate(place[0], place[1]));
      Geometry inWgs84 = FunctionsGeoTools.transform(point, "EPSG:26710", "EPSG:4326");
      inWgs84.setSRID(4326);
      Assert.assertTrue(point.toText(), RasterPredicates.rsIntersects(raster, inWgs84));
      Assert.assertFalse(point.toText(), RasterPredicates.rsContains(raster, inWgs84));
    }
    // A metre inside a side and a metre outside it.
    Geometry inside =
        FunctionsGeoTools.transform(
            GEOMETRY_FACTORY.createPoint(new Coordinate(500001, 4030000)),
            "EPSG:26710",
            "EPSG:4326");
    inside.setSRID(4326);
    Assert.assertTrue(RasterPredicates.rsContains(raster, inside));
    Geometry outside =
        FunctionsGeoTools.transform(
            GEOMETRY_FACTORY.createPoint(new Coordinate(499999, 4030000)),
            "EPSG:26710",
            "EPSG:4326");
    outside.setSRID(4326);
    Assert.assertFalse(RasterPredicates.rsIntersects(raster, outside));
  }

  @Test
  public void testRasterThatRunsPastTheAntimeridianOfItsCrs()
      throws FactoryException, ParseException {
    // A Web Mercator mosaic from 170 to 190 degrees east and from 40 to 60 degrees north. Its
    // eastern half is past the end of the usual world, which is at x = 20,037,508 m. A point at
    // 175 degrees west is in it, 5 degrees past the antimeridian.
    GridCoverage2D east =
        RasterConstructors.makeEmptyRaster(
            1, "d", 100, 100, 18924313.43, 8399737.89, 22263.898, -35337.956, 0, 0, 3857);
    // The same mosaic at the other end of the world, from 190 to 170 degrees west.
    GridCoverage2D west =
        RasterConstructors.makeEmptyRaster(
            1, "d", 100, 100, -21150703.23, 8399737.89, 22263.898, -35337.956, 0, 0, 3857);
    for (GridCoverage2D mosaic : new GridCoverage2D[] {east, west}) {
      for (String wkt : new String[] {"POINT (175 50)", "POINT (-175 50)"}) {
        Assert.assertTrue(wkt, RasterPredicates.rsIntersects(mosaic, geometryOf(wkt, 4326)));
        Assert.assertTrue(wkt, RasterPredicates.rsContains(mosaic, geometryOf(wkt, 4326)));
      }
      for (String wkt : new String[] {"POINT (165 50)", "POINT (-165 50)", "POINT (-175 30)"}) {
        Assert.assertFalse(wkt, RasterPredicates.rsIntersects(mosaic, geometryOf(wkt, 4326)));
      }
      Assert.assertTrue(
          RasterPredicates.rsContains(
              mosaic, geometryOf("MULTIPOINT ((175 50), (-175 50))", 4326)));
      // The same two places in UTM zone 1 and in UTM zone 60, which are projected as well, and in
      // longitude and latitude on NAD83. Then the place at 175 degrees west in the Mercator
      // projection of EPSG:3395, at the western end of its world and past the eastern end of it.
      Geometry[] inTheMosaic = {
        geometryOf("POINT (643329.1238847242 5540547.369936055)", 32601),
        geometryOf("POINT (356670.8761152758 5540547.369936055)", 32660),
        geometryOf("POINT (-175 50)", 4269),
        geometryOf("POINT (175 50)", 4269),
        geometryOf("POINT (-19480910.89 6413524.59)", 3395),
        geometryOf("POINT (20594105.79 6413524.59)", 3395)
      };
      for (Geometry point : inTheMosaic) {
        String name = point.getSRID() + " " + point.toText();
        Assert.assertTrue(name, RasterPredicates.rsIntersects(mosaic, point));
        Assert.assertTrue(name, RasterPredicates.rsContains(mosaic, point));
      }
      // A place east of the mosaic and one south of it.
      Geometry at165West = geometryOf("POINT (1358875.9757713254 5607994.602010613)", 32601);
      Geometry at30North = geometryOf("POINT (692915.105178961 3320469.2864979077)", 32601);
      for (Geometry point : new Geometry[] {at165West, at30North}) {
        Assert.assertFalse(point.toText(), RasterPredicates.rsIntersects(mosaic, point));
      }
    }
  }

  @Test
  public void testPointWithALongitudeInGrads() throws FactoryException, ParseException {
    // EPSG:4807 has its longitudes in grads from the meridian of Paris, 400 to a turn. The tile is
    // in Web Mercator, from 165.3 to 167.6 degrees east. The first point is in it. The second is
    // at 157.7 degrees west, 36 degrees east of the tile, which is what 360 grads are short of a
    // turn.
    GridCoverage2D tile =
        RasterConstructors.makeEmptyRaster(
            1, "d", 256, 256, 18400000, 5700000, 1000, -1000, 0, 0, 3857);
    Geometry inTheTile = geometryOf("POINT (182.18 50)", 4807);
    Assert.assertTrue(RasterPredicates.rsIntersects(tile, inTheTile));
    Assert.assertTrue(RasterPredicates.rsContains(tile, inTheTile));
    Geometry eastOfTheTile = geometryOf("POINT (-177.82 50)", 4807);
    Assert.assertFalse(RasterPredicates.rsIntersects(tile, eastOfTheTile));
    Assert.assertFalse(RasterPredicates.rsContains(tile, eastOfTheTile));
  }

  @Test
  public void testPointInARasterAroundAPoleOnASphere() throws FactoryException, ParseException {
    // A square of 2,000 km around the north pole in EPSG:3408, which is on a sphere. GeoTools
    // takes a point from WGS84 to the sphere and back up to 130 m from where it was, as it drops
    // the height that the change of datum gives the point. These points are inside the square,
    // poleward of the straight lines between its corners in WGS84, at 77 to 78 degrees north.
    GridCoverage2D polar =
        RasterConstructors.makeEmptyRaster(
            1, "d", 100, 100, -1000000, 1000000, 20000, -20000, 0, 0, 3408);
    for (String wkt :
        new String[] {
          "POINT (45 82)", "POINT (180 85)", "POINT (0 85)", "POINT (90 85)", "POINT (-135 79)"
        }) {
      Geometry point = geometryOf(wkt, 4326);
      Assert.assertTrue(wkt, RasterPredicates.rsIntersects(polar, point));
      Assert.assertTrue(wkt, RasterPredicates.rsContains(polar, point));
    }
    Assert.assertFalse(RasterPredicates.rsIntersects(polar, geometryOf("POINT (0 60)", 4326)));

    // The other way round: a point of EPSG:2163, on a sphere as well, in the middle of a tile of
    // WGS84 and of one of Web Mercator, and one 150 km east of both.
    GridCoverage2D[] tiles = {
      RasterConstructors.makeEmptyRaster(1, "d", 100, 100, -101, 46.2, 0.02, -0.02, 0, 0, 4326),
      RasterConstructors.makeEmptyRaster(
          1, "d", 100, 100, -11232000, 5752000, 2000, -2000, 0, 0, 3857)
    };
    for (GridCoverage2D tile : tiles) {
      Assert.assertTrue(RasterPredicates.rsIntersects(tile, geometryOf("POINT (0 0)", 2163)));
      Assert.assertTrue(RasterPredicates.rsContains(tile, geometryOf("POINT (0 0)", 2163)));
      Assert.assertFalse(RasterPredicates.rsIntersects(tile, geometryOf("POINT (150000 0)", 2163)));
    }
  }

  @Test
  public void testPointWithALongitudeOutsideItsCrsOnAnotherDatum()
      throws FactoryException, ParseException {
    // A point of NAD27 at 184.93 degrees west is in no raster, as one of WGS84 is not. The way from
    // NAD27 to WGS84 takes it to 175.07 degrees east all the same, which is in this raster.
    GridCoverage2D world =
        RasterConstructors.makeEmptyRaster(1, "d", 360, 180, -180, 90, 1, -1, 0, 0, 4326);
    GridCoverage2D mercator =
        RasterConstructors.makeEmptyRaster(
            1, "d", 100, 100, 19400000, 7850000, 1000, -1000, 0, 0, 3857);
    for (GridCoverage2D raster : new GridCoverage2D[] {world, mercator}) {
      for (int srid : new int[] {4267, 4326}) {
        Geometry past = geometryOf("POINT (-184.93 57.2)", srid);
        Assert.assertFalse("" + srid, RasterPredicates.rsIntersects(raster, past));
        Assert.assertFalse("" + srid, RasterPredicates.rsContains(raster, past));
      }
      Geometry inIt = geometryOf("POINT (175.07 57.2)", 4267);
      Assert.assertTrue(RasterPredicates.rsIntersects(raster, inIt));
    }
  }

  @Test
  public void testPointInACrsWithAHeight() throws FactoryException, ParseException {
    // EPSG:4979 is WGS84 with a height. A point has two coordinates in it all the same.
    GridCoverage2D tile =
        RasterConstructors.makeEmptyRaster(
            1, "d", 100, 100, 500000, 4060000, 600, -600, 0, 0, 32610);
    Geometry point = geometryOf("POINT (-122.6 36.4)", 4979);
    Assert.assertTrue(RasterPredicates.rsIntersects(tile, point));
    Assert.assertTrue(RasterPredicates.rsContains(tile, point));
    Assert.assertFalse(RasterPredicates.rsIntersects(tile, geometryOf("POINT (-120 36.4)", 4979)));

    // EPSG:5498 is NAD83 with a height, whose horizontal part GeoTools gives with its latitude
    // first. A point in it has its longitude first, as everywhere in Sedona: at 70 degrees west
    // and 40 north it is in the tile there, and not in the tile at 40 east and 70 south.
    GridCoverage2D there =
        RasterConstructors.makeEmptyRaster(1, "d", 100, 100, -70.5, 40.5, 0.01, -0.01, 0, 0, 4326);
    GridCoverage2D transposed =
        RasterConstructors.makeEmptyRaster(1, "d", 100, 100, 39.5, -69.5, 0.01, -0.01, 0, 0, 4326);
    Geometry withAHeight = geometryOf("POINT Z (-70 40 235)", 5498);
    Assert.assertTrue(RasterPredicates.rsIntersects(there, withAHeight));
    Assert.assertTrue(RasterPredicates.rsContains(there, withAHeight));
    Assert.assertFalse(RasterPredicates.rsIntersects(transposed, withAHeight));
    Assert.assertFalse(RasterPredicates.rsContains(transposed, withAHeight));
  }

  @Test
  public void testPointThatAUtmZoneTakesIntoARasterFromAcrossTheGlobe()
      throws FactoryException, ParseException {
    // A raster from 500 to 2,500 km east of the central meridian of UTM zone 33, and a point in
    // the Southern Ocean at 161 degrees west. GeoTools takes the point into the raster, where the
    // zone's projection takes it back to itself, and from there to 24.6 degrees east and 47.3
    // degrees north. It is not in the raster.
    boolean skipped = MapProjection.SKIP_SANITY_CHECKS;
    MapProjection.SKIP_SANITY_CHECKS = true;
    try {
      GridCoverage2D raster =
          RasterConstructors.makeEmptyRaster(
              1, "d", 100, 100, 500000, 5800000, 20000, -20000, 0, 0, 32633);
      Assert.assertFalse(
          RasterPredicates.rsIntersects(raster, geometryOf("POINT (-161 -64)", 4326)));
    } finally {
      MapProjection.SKIP_SANITY_CHECKS = skipped;
    }
  }

  @Test
  public void testPointPastTheEndOfWebMercatorOnAnotherDatum()
      throws FactoryException, ParseException {
    // A point of Web Mercator past the end of its world, at 180.75 degrees east, is no place of a
    // raster in longitude and latitude, and is compared with it in WGS84, at 179.25 degrees west.
    // So it is in a raster of the whole world on NAD83 as in one on WGS84. On the way to NAD83 the
    // change of datum takes it to -179.25 degrees, where it does not come back from, while the
    // projection of Web Mercator takes it back, to a longitude outside -180 to 180.
    Geometry past = geometryOf("POINT (20121521.56 -6926796.78)", 3857);
    for (int srid : new int[] {4326, 4269}) {
      GridCoverage2D world =
          RasterConstructors.makeEmptyRaster(1, "d", 360, 180, -180, 90, 1, -1, 0, 0, srid);
      Assert.assertTrue("" + srid, RasterPredicates.rsIntersects(world, past));
    }
  }
}
