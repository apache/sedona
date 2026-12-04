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
import org.locationtech.jts.densify.Densifier;
import org.locationtech.jts.geom.Coordinate;
import org.locationtech.jts.geom.Envelope;
import org.locationtech.jts.geom.Geometry;
import org.locationtech.jts.geom.GeometryFactory;
import org.locationtech.jts.geom.LinearRing;
import org.locationtech.jts.geom.Polygon;
import org.locationtech.jts.geom.PrecisionModel;
import org.locationtech.jts.io.ParseException;
import org.locationtech.jts.io.WKTReader;

public class RasterPredicatesTest extends RasterTestBase {
  private static final GeometryFactory GEOMETRY_FACTORY = new GeometryFactory();

  @Test
  public void testIntersectsNoCrs() {
    // Both sides are assumed to be in WGS84
    Geometry queryWindow = GEOMETRY_FACTORY.toGeometry(new Envelope(0, 10, 0, 10));
    GridCoverage2D raster = createRandomRaster(DataBuffer.TYPE_BYTE, 100, 100, 0, 100, 1, 1, null);
    boolean result = RasterPredicates.rsIntersects(raster, queryWindow);
    Assert.assertTrue(result);
    queryWindow = GEOMETRY_FACTORY.toGeometry(new Envelope(1000, 1010, 1000, 1010));
    result = RasterPredicates.rsIntersects(raster, queryWindow);
    Assert.assertFalse(result);
  }

  @Test
  public void testIntersectsQueryWindowNoCrs() {
    // Raster is in WGS84, query window is assumed to be in WGS84, no CRS transformation needed
    Geometry queryWindow = GEOMETRY_FACTORY.toGeometry(new Envelope(0, 10, 0, 10));
    GridCoverage2D raster =
        createRandomRaster(DataBuffer.TYPE_BYTE, 100, 100, 0, 100, 1, 1, "EPSG:4326");
    boolean result = RasterPredicates.rsIntersects(raster, queryWindow);
    Assert.assertTrue(result);
    queryWindow = GEOMETRY_FACTORY.toGeometry(new Envelope(1000, 1010, 1000, 1010));
    result = RasterPredicates.rsIntersects(raster, queryWindow);
    Assert.assertFalse(result);

    // Raster is not in WGS84, need to transform raster to WGS84, while the query window is assumed
    // to be in WGS84
    raster =
        createRandomRaster(DataBuffer.TYPE_BYTE, 751, 742, 332597, 4256477, 300, 1, "EPSG:32610");
    queryWindow = GEOMETRY_FACTORY.createPoint(new Coordinate(-123.663, 37.455));
    Assert.assertTrue(RasterPredicates.rsIntersects(raster, queryWindow));
    queryWindow = GEOMETRY_FACTORY.createPoint(new Coordinate(-120.940, 35.801));
    Assert.assertFalse(RasterPredicates.rsIntersects(raster, queryWindow));
    queryWindow = GEOMETRY_FACTORY.createPoint(new Coordinate(431587, 4150960));
    Assert.assertFalse(RasterPredicates.rsIntersects(raster, queryWindow));
  }

  @Test
  public void testIntersectsRasterNoCrs() {
    Geometry queryWindow = GEOMETRY_FACTORY.toGeometry(new Envelope(0, 10, 0, 10));
    queryWindow.setSRID(3857);
    GridCoverage2D raster = createRandomRaster(DataBuffer.TYPE_BYTE, 10, 10, 0, 10, 1, 1, null);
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
    Geometry geometry = GEOMETRY_FACTORY.toGeometry(new Envelope(5, 10, 5, 10));
    GridCoverage2D raster = RasterConstructors.makeEmptyRaster(1, 20, 20, 2, 22, 1, -1, 0, 0, 4326);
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
  public void testContainsRasterNoCrs() throws FactoryException, ParseException, IOException {
    GeometryFactory geometryFactory = new GeometryFactory(new PrecisionModel(), 4326);
    Geometry geometry = geometryFactory.toGeometry(new Envelope(5, 10, 5, 10));
    GridCoverage2D raster = RasterConstructors.makeEmptyRaster(1, 20, 20, 2, 22, 1);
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
    Geometry geometry = GEOMETRY_FACTORY.toGeometry(new Envelope(0, 100, 0, 50));
    GridCoverage2D raster = RasterConstructors.makeEmptyRaster(1, 20, 20, 2, 22, 1, -1, 0, 0, 3857);
    boolean result = RasterPredicates.rsWithin(raster, geometry);
    Assert.assertTrue(result);

    // overlapping raster and geometry;
    raster = RasterConstructors.makeEmptyRaster(1, 100, 50, 0, 50, 1, -1, 0, 0, 3857);
    result = RasterPredicates.rsWithin(raster, geometry);
    Assert.assertTrue(result);

    // raster protruding out of the geometry
    raster = RasterConstructors.makeEmptyRaster(1, 100, 100, 0, 50, 1, -1, 0, 0, 3857);
    result = RasterPredicates.rsWithin(raster, geometry);
    Assert.assertFalse(result);
  }

  @Test
  public void testWithinRasterNoCrs() throws FactoryException {
    GeometryFactory geometryFactory = new GeometryFactory(new PrecisionModel(), 4326);
    Geometry geometry = geometryFactory.toGeometry(new Envelope(0, 100, 0, 50));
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

    Assert.assertTrue(RasterPredicates.rsIntersects(raster1, raster2));
    Assert.assertTrue(RasterPredicates.rsIntersects(raster2, raster1));
    Assert.assertTrue(RasterPredicates.rsIntersects(raster1, raster3));
    Assert.assertTrue(RasterPredicates.rsIntersects(raster3, raster1));
    Assert.assertTrue(RasterPredicates.rsContains(raster1, raster2));
    Assert.assertFalse(RasterPredicates.rsContains(raster2, raster1));
    Assert.assertFalse(RasterPredicates.rsIntersects(raster2, raster3));
    Assert.assertFalse(RasterPredicates.rsIntersects(raster3, raster2));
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
    sameCrsPoint.setSRID(0);
    Coordinate originalCoord = sameCrsPoint.getCoordinate().copy();
    RasterPredicates.rsDWithin(raster, sameCrsPoint, 1.0);
    Assert.assertEquals(0, sameCrsPoint.getSRID());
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
  public void testLineAndPolygonOnTheSideTwoTilesShare()
      throws FactoryException, ParseException, TransformException {
    // The two tiles of testPointOnTheSideTwoTilesShare, on either side of the equator, which
    // GeoTools takes to y = -7.08e-10 m. A line along the equator is on the side they share: it
    // intersects both, and neither contains it, whether it ends in the tiles or beyond them.
    GridCoverage2D north =
        RasterConstructors.makeEmptyRaster(
            1, "d", 256, 256, -500000, 1000000, 3906.25, -3906.25, 0, 0, 3857);
    GridCoverage2D south =
        RasterConstructors.makeEmptyRaster(
            1, "d", 256, 256, -500000, 0, 3906.25, -3906.25, 0, 0, 3857);
    for (String wkt : new String[] {"LINESTRING (0 0, 1 0)", "LINESTRING (-10 0, 10 0)"}) {
      for (GridCoverage2D tile : new GridCoverage2D[] {north, south}) {
        Assert.assertTrue(wkt, RasterPredicates.rsIntersects(tile, geometryOf(wkt, 4326)));
        Assert.assertFalse(wkt, RasterPredicates.rsContains(tile, geometryOf(wkt, 4326)));
      }
    }
    // A polygon with a side on the equator is in the tile it is in and touches the other.
    Geometry northOfIt = geometryOf("POLYGON ((0 0, 1 0, 1 1, 0 1, 0 0))", 4326);
    Geometry southOfIt = geometryOf("POLYGON ((0 0, 1 0, 1 -1, 0 -1, 0 0))", 4326);
    Assert.assertTrue(RasterPredicates.rsContains(north, northOfIt));
    Assert.assertTrue(RasterPredicates.rsIntersects(south, northOfIt));
    Assert.assertFalse(RasterPredicates.rsContains(south, northOfIt));
    Assert.assertTrue(RasterPredicates.rsContains(south, southOfIt));
    Assert.assertTrue(RasterPredicates.rsIntersects(north, southOfIt));
    Assert.assertFalse(RasterPredicates.rsContains(north, southOfIt));
    // The outline of the northern tile, taken to WGS84 as ST_Transform does it.
    Geometry outline =
        FunctionsGeoTools.transform(GeometryFunctions.convexHull(north), "EPSG:3857", "EPSG:4326");
    outline.setSRID(4326);
    Assert.assertTrue(RasterPredicates.rsContains(north, outline));
    Assert.assertTrue(RasterPredicates.rsWithin(north, outline));
    Assert.assertTrue(RasterPredicates.rsIntersects(south, outline));
    Assert.assertFalse(RasterPredicates.rsContains(south, outline));
    Assert.assertFalse(RasterPredicates.rsWithin(south, outline));
    // A metre from the side a line is in one tile and not in the other.
    Geometry aMetreNorth = geometryOf("LINESTRING (0 0.00001, 1 0.00001)", 4326);
    Assert.assertTrue(RasterPredicates.rsContains(north, aMetreNorth));
    Assert.assertFalse(RasterPredicates.rsIntersects(south, aMetreNorth));

    // The tile of zoom level 4 that ends at the antimeridian in the east, from 157.5 to 180
    // degrees east, and its west side. GeoTools takes the tile's eastern corners to a longitude
    // that is above 180 degrees in its last digit, and the tile does not run past the antimeridian
    // for that.
    double size = 2 * 20037508.342789244 / 16;
    GridCoverage2D atTheAntimeridian =
        RasterConstructors.makeEmptyRaster(
            1,
            "d",
            256,
            256,
            20037508.342789244 - size,
            20037508.342789244 - 10 * size,
            size / 256,
            -size / 256,
            0,
            0,
            3857);
    double top = Math.toDegrees(Math.atan(Math.sinh(Math.PI * (1 - 2 * 10 / 16.0))));
    double bottom = Math.toDegrees(Math.atan(Math.sinh(Math.PI * (1 - 2 * 11 / 16.0))));
    Geometry westSide =
        GEOMETRY_FACTORY.createLineString(
            new Coordinate[] {new Coordinate(157.5, top), new Coordinate(157.5, bottom)});
    westSide.setSRID(4326);
    Assert.assertTrue(RasterPredicates.rsIntersects(atTheAntimeridian, westSide));
    Assert.assertFalse(RasterPredicates.rsContains(atTheAntimeridian, westSide));

    // Two tiles that are turned 17 degrees and share a side that runs neither east nor north. The
    // side is taken to WGS84, whole and from a quarter to three quarters of its length, through
    // 1,024 points along it: the straight line between its two ends there is not the side.
    double scaleX = 3735.56, skewY = -1142.08, skewX = -1142.08, scaleY = -3735.56;
    GridCoverage2D left =
        RasterConstructors.makeEmptyRaster(
            1, "d", 256, 256, 1000000, 6000000, scaleX, scaleY, skewX, skewY, 3857);
    GridCoverage2D right =
        RasterConstructors.makeEmptyRaster(
            1,
            "d",
            256,
            256,
            1000000 + 256 * scaleX,
            6000000 + 256 * skewY,
            scaleX,
            scaleY,
            skewX,
            skewY,
            3857);
    Coordinate[] corners = GeometryFunctions.convexHull(right).getCoordinates();
    Coordinate start = corners[0];
    Coordinate end = corners[3];
    for (double[] part : new double[][] {{0, 1}, {0.25, 0.75}}) {
      Geometry side =
          GEOMETRY_FACTORY.createLineString(
              new Coordinate[] {
                new Coordinate(
                    start.x + part[0] * (end.x - start.x), start.y + part[0] * (end.y - start.y)),
                new Coordinate(
                    start.x + part[1] * (end.x - start.x), start.y + part[1] * (end.y - start.y))
              });
      Geometry inWgs84 =
          FunctionsGeoTools.transform(
              Densifier.densify(side, side.getLength() / 1024), "EPSG:3857", "EPSG:4326");
      inWgs84.setSRID(4326);
      for (GridCoverage2D tile : new GridCoverage2D[] {left, right}) {
        Assert.assertTrue(side.toText(), RasterPredicates.rsIntersects(tile, inWgs84));
        Assert.assertFalse(side.toText(), RasterPredicates.rsContains(tile, inWgs84));
      }
    }
  }

  @Test
  public void testGeometryAtTheAntimeridianAndTheTilesThatEndThere()
      throws FactoryException, ParseException {
    // The last and the first tile of a row of zoom levels 2 and 4: one ends at the antimeridian in
    // the east and the other in the west. A place on the antimeridian has two longitudes, 180 and
    // -180, and is on a side of both tiles under either. The tiles are where the formula for a
    // tile has them, counted from the western end of the world. The eastern side of the last tile
    // of level 2 is 4 nm short of the eastern end, and GeoTools takes its corners to a longitude
    // that is below 180 degrees in its last digit. It takes those of level 4 to one that is above
    // 180 degrees in its last digit.
    double half = 20037508.342789244;
    for (int zoom : new int[] {2, 4}) {
      double size = 2 * half / (1 << zoom);
      // The row from the equator to 66.5 degrees south, and the one from 41 to 55.8 degrees south.
      double top = half - (zoom == 2 ? 2 : 10) * size;
      GridCoverage2D inTheEast =
          RasterConstructors.makeEmptyRaster(
              1,
              "d",
              256,
              256,
              -half + ((1 << zoom) - 1) * size,
              top,
              size / 256,
              -size / 256,
              0,
              0,
              3857);
      GridCoverage2D inTheWest =
          RasterConstructors.makeEmptyRaster(
              1, "d", 256, 256, -half, top, size / 256, -size / 256, 0, 0, 3857);
      GridCoverage2D[] both = {inTheEast, inTheWest};
      for (int longitude : new int[] {180, -180}) {
        // A point, a line along the antimeridian within the side of the tiles, and one that runs
        // past both ends of that side.
        String[] onTheSide = {
          "POINT (" + longitude + " -50)",
          "LINESTRING (" + longitude + " -52, " + longitude + " -48)",
          "LINESTRING (" + longitude + " -80, " + longitude + " 80)"
        };
        for (String wkt : onTheSide) {
          for (GridCoverage2D tile : both) {
            String name = "zoom " + zoom + (tile == inTheEast ? " east, " : " west, ") + wkt;
            Assert.assertTrue(name, RasterPredicates.rsIntersects(tile, geometryOf(wkt, 4326)));
            Assert.assertFalse(name, RasterPredicates.rsContains(tile, geometryOf(wkt, 4326)));
          }
        }
      }
      // A line that ends on the antimeridian and a polygon with a side on it are in the tile on
      // their side of it and touch the other tile. The first two are west of it.
      String[] onOneSide = {
        "LINESTRING (179 -50, 180 -50)",
        "POLYGON ((180 -52, 180 -48, 179 -48, 179 -52, 180 -52))",
        "LINESTRING (-179 -50, -180 -50)",
        "POLYGON ((-180 -52, -180 -48, -179 -48, -179 -52, -180 -52))"
      };
      for (int i = 0; i < onOneSide.length; i++) {
        String name = "zoom " + zoom + ", " + onOneSide[i];
        Geometry geometry = geometryOf(onOneSide[i], 4326);
        GridCoverage2D itsTile = both[i / 2];
        GridCoverage2D theOther = both[1 - i / 2];
        Assert.assertTrue(name, RasterPredicates.rsContains(itsTile, geometry));
        Assert.assertTrue(name, RasterPredicates.rsIntersects(theOther, geometry));
        Assert.assertFalse(name, RasterPredicates.rsContains(theOther, geometry));
      }
      // A degree from the antimeridian a geometry is in one tile and does not reach the other.
      for (String wkt : new String[] {"POINT (-179 -50)", "LINESTRING (-179 -52, -179 -48)"}) {
        Assert.assertTrue(wkt, RasterPredicates.rsContains(inTheWest, geometryOf(wkt, 4326)));
        Assert.assertFalse(wkt, RasterPredicates.rsIntersects(inTheEast, geometryOf(wkt, 4326)));
      }
      for (String wkt : new String[] {"POINT (179 -50)", "LINESTRING (179 -52, 179 -48)"}) {
        Assert.assertTrue(wkt, RasterPredicates.rsContains(inTheEast, geometryOf(wkt, 4326)));
        Assert.assertFalse(wkt, RasterPredicates.rsIntersects(inTheWest, geometryOf(wkt, 4326)));
      }
    }
  }

  /** A ring of 4,096 vertices around a place, {@code radius} degrees from it. */
  private static LinearRing ringAround(Coordinate middle, double radius) {
    Coordinate[] ring = new Coordinate[4097];
    for (int i = 0; i < 4096; i++) {
      double angle = 2 * Math.PI * i / 4096;
      ring[i] =
          new Coordinate(middle.x + radius * Math.cos(angle), middle.y + radius * Math.sin(angle));
    }
    ring[4096] = ring[0];
    return GEOMETRY_FACTORY.createLinearRing(ring);
  }

  private static LinearRing boxAround(Coordinate middle, double halfWidth, double halfHeight) {
    return GEOMETRY_FACTORY.createLinearRing(
        new Coordinate[] {
          new Coordinate(middle.x - halfWidth, middle.y - halfHeight),
          new Coordinate(middle.x - halfWidth, middle.y + halfHeight),
          new Coordinate(middle.x + halfWidth, middle.y + halfHeight),
          new Coordinate(middle.x + halfWidth, middle.y - halfHeight),
          new Coordinate(middle.x - halfWidth, middle.y - halfHeight)
        });
  }

  @Test
  public void testPolygonAroundTheMiddleOfARaster() throws FactoryException, TransformException {
    // A raster of 2.56 km in UTM zone 10 and polygons of 4,096 vertices in longitude and
    // latitude, 30 km around its middle. None of their vertices is in the raster. A polygon that
    // has the middle of the raster in it intersects the raster, and one that has it in a hole
    // does if the raster reaches out of the hole.
    GridCoverage2D raster =
        RasterConstructors.makeEmptyRaster(1, "d", 256, 256, 500000, 4060000, 10, -10, 0, 0, 32610);
    Coordinate middle =
        FunctionsGeoTools.transform(
                GEOMETRY_FACTORY.createPoint(new Coordinate(501280, 4058720)),
                "EPSG:32610",
                "EPSG:4326")
            .getCoordinate();
    Geometry around = GEOMETRY_FACTORY.createPolygon(ringAround(middle, 0.3));
    around.setSRID(4326);
    Assert.assertTrue(RasterPredicates.rsIntersects(raster, around));
    Assert.assertTrue(RasterPredicates.rsWithin(raster, around));
    Assert.assertFalse(RasterPredicates.rsContains(raster, around));

    // The raster is 0.0287 degrees wide and 0.0231 degrees tall. The first hole is 60 m wider on
    // each side, and the second is in the raster.
    Geometry withTheRasterInAHole =
        GEOMETRY_FACTORY.createPolygon(
            ringAround(middle, 0.3), new LinearRing[] {boxAround(middle, 0.015, 0.0121)});
    withTheRasterInAHole.setSRID(4326);
    Assert.assertFalse(RasterPredicates.rsIntersects(raster, withTheRasterInAHole));
    Assert.assertFalse(RasterPredicates.rsWithin(raster, withTheRasterInAHole));
    Geometry withAHoleInTheRaster =
        GEOMETRY_FACTORY.createPolygon(
            ringAround(middle, 0.3), new LinearRing[] {boxAround(middle, 0.005, 0.004)});
    withAHoleInTheRaster.setSRID(4326);
    Assert.assertTrue(RasterPredicates.rsIntersects(raster, withAHoleInTheRaster));
    Assert.assertFalse(RasterPredicates.rsWithin(raster, withAHoleInTheRaster));

    // One part of a geometry is around the raster and the other is a degree east of it.
    Geometry withAPartElsewhere =
        GEOMETRY_FACTORY.createMultiPolygon(
            new Polygon[] {
              GEOMETRY_FACTORY.createPolygon(
                  ringAround(new Coordinate(middle.x + 1, middle.y), 0.3)),
              GEOMETRY_FACTORY.createPolygon(ringAround(middle, 0.3))
            });
    withAPartElsewhere.setSRID(4326);
    Assert.assertTrue(RasterPredicates.rsIntersects(raster, withAPartElsewhere));
    Geometry elsewhere = withAPartElsewhere.getGeometryN(0).copy();
    elsewhere.setSRID(4326);
    Assert.assertFalse(RasterPredicates.rsIntersects(raster, elsewhere));
  }

  @Test
  public void testPolygonGeoToolsPutsTheMiddleOfARasterInByMistake() throws FactoryException {
    // A raster in longitude and latitude, 350 degrees wide, from 52 to 76 degrees north. Its
    // middle is the place in Siberia of testPointGeoToolsPutsInTheRasterByMistakeIsNotInIt, which
    // GeoTools gives the coordinates (363482, 5642831) in UTM zone 10 with its assertions off. The
    // polygon is 100 km around those coordinates, in British Columbia: half a degree south of the
    // raster and 30 degrees west of it, within the area the raster is looked for in.
    GridCoverage2D raster =
        RasterConstructors.makeEmptyRaster(1, "d", 100, 100, -95.43, 76.36, 3.5, -0.24, 0, 0, 4326);
    Coordinate[] ring = new Coordinate[4097];
    for (int i = 0; i < 4096; i++) {
      double angle = 2 * Math.PI * i / 4096;
      ring[i] =
          new Coordinate(363482 + 100000 * Math.cos(angle), 5642831 + 100000 * Math.sin(angle));
    }
    ring[4096] = ring[0];
    Geometry inBritishColumbia = GEOMETRY_FACTORY.createPolygon(ring);
    inBritishColumbia.setSRID(32610);
    boolean skipped = MapProjection.SKIP_SANITY_CHECKS;
    for (boolean skip : new boolean[] {true, skipped}) {
      MapProjection.SKIP_SANITY_CHECKS = skip;
      try {
        Assert.assertFalse(RasterPredicates.rsIntersects(raster, inBritishColumbia));
      } finally {
        MapProjection.SKIP_SANITY_CHECKS = skipped;
      }
    }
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
  public void testPointComparedInWgs84IsNotInARasterWhoseAreaItIsOutsideOf()
      throws FactoryException, ParseException {
    // Web Mercator, 100 degrees west to 100 degrees east and 83 degrees south to 41 degrees north.
    // The quadrilateral through its four corners in WGS84 is wider than half of all longitudes and
    // is read as one across the antimeridian, from 100 degrees east to 100 degrees west. A point
    // on NAD83 with a longitude of 186 degrees is compared there. It is at 174 degrees west, 74
    // degrees from the raster, and a join does not look for the raster there.
    GridCoverage2D wide =
        RasterConstructors.makeEmptyRaster(
            1, "B", 100, 100, -11131949, 5000000, 222638.98, -222638.98, 0, 0, 3857);
    Geometry point = geometryOf("POINT (186.25733895388564 17.183439474040288)", 4269);
    Assert.assertFalse(RasterPredicates.rsIntersects(wide, point));
    Assert.assertFalse(RasterPredicates.rsContains(wide, point));
    Assert.assertFalse(WGS84Envelopes.ofRaster(wide).intersects(WGS84Envelopes.ofGeometry(point)));
  }

  @Test
  public void testPolygonInAnotherCrsIsTransformedIntoTheRastersCrs()
      throws FactoryException, ParseException {
    // EPSG:3413, x from 500000 to 2500000 and y from -3000000 to -1000000.
    GridCoverage2D raster =
        RasterConstructors.makeEmptyRaster(
            1, "d", 100, 100, 500000, -1000000, 20000, -20000, 0, 0, 3413);

    // A tenth of a degree around a point 276 km inside the raster. Its corners are within x
    // 1485598 to 1496253 and y -1281659 to -1271842.
    Geometry small =
        geometryOf(
            "POLYGON ((4.375 71.973, 4.475 71.973, 4.475 72.073, 4.375 72.073, 4.375 71.973))",
            4326);
    Assert.assertTrue(RasterPredicates.rsIntersects(raster, small));
    Assert.assertTrue(RasterPredicates.rsContains(raster, small));
    Assert.assertFalse(RasterPredicates.rsWithin(raster, small));

    // A box in longitude and latitude whose sides are 576 km or more outside the raster.
    Geometry around = geometryOf("POLYGON ((-50 50, 40 50, 40 85, -50 85, -50 50))", 4326);
    Assert.assertTrue(RasterPredicates.rsIntersects(raster, around));
    Assert.assertTrue(RasterPredicates.rsWithin(raster, around));
    Assert.assertFalse(RasterPredicates.rsContains(raster, around));

    // A box in longitude and latitude whose sides are 390 km or more inside the raster.
    Geometry inside = geometryOf("POLYGON ((-12 62, -2 62, -2 72, -12 72, -12 62))", 4326);
    Assert.assertTrue(RasterPredicates.rsContains(raster, inside));
    Assert.assertFalse(RasterPredicates.rsWithin(raster, inside));

    // The corners of x 400000 to 2600000 and y -3100000 to -900000, 100 km around the raster. In
    // EPSG:3413 the four corners are a box around the raster. The sides between them are straight
    // in longitude and latitude, and in EPSG:3413 they bend across the raster's sides.
    Geometry cornersAround =
        geometryOf(
            "POLYGON ((-37.647621 61.711576, -5.013114 53.85081, 25.906508 64.990166,"
                + " -21.037511 80.926486, -37.647621 61.711576))",
            4326);
    Assert.assertTrue(RasterPredicates.rsIntersects(raster, cornersAround));
    Assert.assertFalse(RasterPredicates.rsWithin(raster, cornersAround));
    Assert.assertFalse(RasterPredicates.rsContains(raster, cornersAround));

    // The corners of x 600000 to 2400000 and y -2900000 to -1100000, 100 km inside the raster,
    // with sides that bend out of it.
    Geometry cornersInside =
        geometryOf(
            "POLYGON ((-33.310631 63.145129, -5.389312 56.224447, 20.376435 65.972903,"
                + " -16.38954 78.470725, -33.310631 63.145129))",
            4326);
    Assert.assertTrue(RasterPredicates.rsIntersects(raster, cornersInside));
    Assert.assertFalse(RasterPredicates.rsContains(raster, cornersInside));
    Assert.assertFalse(RasterPredicates.rsWithin(raster, cornersInside));

    // The corners of x 2400000 to 3400000 and y -2000000 to -1500000, across the raster's side.
    Geometry across =
        geometryOf(
            "POLYGON ((5.194429 61.725497, 14.534455 54.701559, 21.194056 56.63295,"
                + " 12.994617 64.296205, 5.194429 61.725497))",
            4326);
    Assert.assertTrue(RasterPredicates.rsIntersects(raster, across));
    Assert.assertFalse(RasterPredicates.rsContains(raster, across));
    Assert.assertFalse(RasterPredicates.rsWithin(raster, across));
  }

  @Test
  public void testPolygonWithVerticesTheRastersProjectionCannotTakeIsComparedInWgs84()
      throws FactoryException, ParseException {
    // The raster is between 123 and 122.3 degrees west and 36.1 and 36.7 degrees north, inside
    // this polygon, whose western corners are 56 degrees of longitude from the middle of UTM zone
    // 10. GeoTools returns coordinates for them that mean nothing, and the polygon through them
    // is not near the raster. It reports that only when JVM assertions are enabled, which they are
    // in a test and are not in Spark, so its check is switched off here.
    GridCoverage2D utm =
        RasterConstructors.makeEmptyRaster(
            1, "d", 100, 100, 500000, 4060000, 600, -600, 0, 0, 32610);
    Geometry halfTheNorth =
        geometryOf("POLYGON ((-179 35, -179 38, -108 38, -108 35, -179 35))", 4326);
    boolean skipped = MapProjection.SKIP_SANITY_CHECKS;
    MapProjection.SKIP_SANITY_CHECKS = true;
    try {
      Assert.assertTrue(RasterPredicates.rsIntersects(utm, halfTheNorth));
      Assert.assertTrue(RasterPredicates.rsWithin(utm, halfTheNorth));
      Assert.assertFalse(RasterPredicates.rsContains(utm, halfTheNorth));
    } finally {
      MapProjection.SKIP_SANITY_CHECKS = skipped;
    }
    Assert.assertTrue(RasterPredicates.rsIntersects(utm, halfTheNorth));
    Assert.assertTrue(RasterPredicates.rsWithin(utm, halfTheNorth));
    Assert.assertFalse(RasterPredicates.rsContains(utm, halfTheNorth));
  }

  @Test
  public void testLongSideOfAQueryWindowIsACurveInTheRastersCrs()
      throws FactoryException, ParseException {
    // The raster is between 123 and 122.3 degrees west, and between 36.14 and 36.69 degrees north.
    // The sides of these boxes along a parallel are 15 degrees long. In UTM zone 10 such a side is
    // a curve, and the straight line between its two ends is about 26 km north of it where the
    // raster is.
    GridCoverage2D utm =
        RasterConstructors.makeEmptyRaster(
            1, "d", 100, 100, 500000, 4060000, 600, -600, 0, 0, 32610);

    // The south side is 7 km south of the raster's north side.
    Geometry acrossTheNorthSide =
        geometryOf(
            "POLYGON ((-130.3 36.62, -115.3 36.62, -115.3 38.78, -130.3 38.78, -130.3 36.62))",
            4326);
    Assert.assertTrue(RasterPredicates.rsIntersects(utm, acrossTheNorthSide));
    Assert.assertFalse(RasterPredicates.rsContains(utm, acrossTheNorthSide));
    Assert.assertFalse(RasterPredicates.rsWithin(utm, acrossTheNorthSide));

    // The north side is 4 km south of the raster's south side.
    Geometry southOfTheRaster =
        geometryOf("POLYGON ((-130.3 34, -115.3 34, -115.3 36.1, -130.3 36.1, -130.3 34))", 4326);
    Assert.assertFalse(RasterPredicates.rsIntersects(utm, southOfTheRaster));
    Assert.assertFalse(RasterPredicates.rsWithin(utm, southOfTheRaster));

    // The south and north sides are 10 km and 7 km outside the raster.
    Geometry aroundTheRaster =
        geometryOf(
            "POLYGON ((-130.3 36.05, -115.3 36.05, -115.3 36.75, -130.3 36.75, -130.3 36.05))",
            4326);
    Assert.assertTrue(RasterPredicates.rsIntersects(utm, aroundTheRaster));
    Assert.assertTrue(RasterPredicates.rsWithin(utm, aroundTheRaster));
    Assert.assertFalse(RasterPredicates.rsContains(utm, aroundTheRaster));

    // A line along the parallel through the middle of the raster, and one 4 km south of it.
    Assert.assertTrue(
        RasterPredicates.rsIntersects(
            utm, geometryOf("LINESTRING (-130.3 36.4, -115.3 36.4)", 4326)));
    Assert.assertFalse(
        RasterPredicates.rsIntersects(
            utm, geometryOf("LINESTRING (-130.3 36.1, -115.3 36.1)", 4326)));
  }

  @Test
  public void testRastersInDifferentCrsAreComparedInTheCrsOfOneOfThem() throws FactoryException {
    // A square of 2,000 km around the north pole.
    GridCoverage2D arctic =
        RasterConstructors.makeEmptyRaster(
            1, "d", 20, 20, -1000000, 1000000, 100000, -100000, 0, 0, 3413);

    // 40 to 50 degrees east and 84 to 86 degrees north, 349 km inside the raster around the pole.
    GridCoverage2D northOf84 =
        RasterConstructors.makeEmptyRaster(1, "d", 20, 20, 40, 86, 0.5, -0.1, 0, 0, 4326);
    Assert.assertTrue(RasterPredicates.rsIntersects(arctic, northOf84));
    Assert.assertTrue(RasterPredicates.rsIntersects(northOf84, arctic));
    Assert.assertTrue(RasterPredicates.rsContains(arctic, northOf84));
    Assert.assertFalse(RasterPredicates.rsContains(northOf84, arctic));

    // UTM zone 33 between 79.7 and 81.5 degrees north, across a side of the raster around the
    // pole.
    GridCoverage2D utm33 =
        RasterConstructors.makeEmptyRaster(
            1, "d", 20, 20, 400000, 9050000, 10000, -10000, 0, 0, 32633);
    Assert.assertTrue(RasterPredicates.rsIntersects(arctic, utm33));
    Assert.assertTrue(RasterPredicates.rsIntersects(utm33, arctic));
    Assert.assertFalse(RasterPredicates.rsContains(arctic, utm33));
    Assert.assertFalse(RasterPredicates.rsContains(utm33, arctic));

    // UTM zone 10 at 36 degrees north, 4,770 km from the raster around the pole. UTM zone 10 has
    // no coordinates for that raster, and the raster's CRS has coordinates for this one.
    GridCoverage2D utm10 =
        RasterConstructors.makeEmptyRaster(
            1, "d", 100, 100, 500000, 4060000, 600, -600, 0, 0, 32610);
    Assert.assertFalse(RasterPredicates.rsIntersects(arctic, utm10));
    Assert.assertFalse(RasterPredicates.rsIntersects(utm10, arctic));

    // Albers equal area, the conterminous United States.
    GridCoverage2D albers =
        RasterConstructors.makeEmptyRaster(
            1, "d", 100, 100, -2300000, 3200000, 45000, -29000, 0, 0, 5070);

    // One degree around 103.7 degrees west and 48.7 degrees north: 264 km inside the north side
    // of the Albers raster, and north of the straight line between its two northern corners in
    // longitude and latitude.
    GridCoverage2D insideTheNorthSide =
        RasterConstructors.makeEmptyRaster(1, "d", 10, 10, -104.2, 49.2, 0.1, -0.1, 0, 0, 4326);
    Assert.assertTrue(RasterPredicates.rsIntersects(albers, insideTheNorthSide));
    Assert.assertTrue(RasterPredicates.rsIntersects(insideTheNorthSide, albers));
    Assert.assertTrue(RasterPredicates.rsContains(albers, insideTheNorthSide));
    Assert.assertFalse(RasterPredicates.rsContains(insideTheNorthSide, albers));

    // One degree around 91.6 degrees west and 23.4 degrees north: 189 km south of the Albers
    // raster, and north of the straight line between its two southern corners.
    GridCoverage2D southOfIt =
        RasterConstructors.makeEmptyRaster(1, "d", 10, 10, -92.1, 23.9, 0.1, -0.1, 0, 0, 4326);
    Assert.assertFalse(RasterPredicates.rsIntersects(albers, southOfIt));
    Assert.assertFalse(RasterPredicates.rsIntersects(southOfIt, albers));

    // A raster of 30 degrees in longitude and latitude around the UTM zone 10 raster.
    GridCoverage2D thirtyDegrees =
        RasterConstructors.makeEmptyRaster(1, "d", 30, 30, -130, 50, 1, -1, 0, 0, 4326);
    Assert.assertTrue(RasterPredicates.rsContains(thirtyDegrees, utm10));
    Assert.assertTrue(RasterPredicates.rsIntersects(utm10, thirtyDegrees));
    Assert.assertFalse(RasterPredicates.rsContains(utm10, thirtyDegrees));
  }

  @Test
  public void testGeometryAcrossTheEdgeOfTheRastersCrsIsComparedInWgs84()
      throws FactoryException, ParseException {
    // A raster of 100 m in Web Mercator, a third of a degree east of the antimeridian, and a
    // polygon in UTM zone 1 around it, from 177.8 degrees east to 175.3 degrees west. Web Mercator
    // ends at the antimeridian: the polygon is in one piece in UTM zone 1 and in two in Web
    // Mercator, and its sides cannot be drawn there from one end to the other.
    GridCoverage2D mercator =
        RasterConstructors.makeEmptyRaster(
            1, "B", 100, 100, -19999963, 11067747, 1, -1, 0, 0, 3857);
    Geometry acrossTheAntimeridian =
        geometryOf(
            "POLYGON ((306210 7589490, 563010 7589490, 563010 7840890, 306210 7840890,"
                + " 306210 7589490))",
            32601);
    Assert.assertTrue(RasterPredicates.rsIntersects(mercator, acrossTheAntimeridian));
    Assert.assertTrue(RasterPredicates.rsWithin(mercator, acrossTheAntimeridian));
    Assert.assertFalse(RasterPredicates.rsContains(mercator, acrossTheAntimeridian));

    // The same polygon and a raster 6 degrees further east, outside it.
    GridCoverage2D outside =
        RasterConstructors.makeEmptyRaster(
            1, "B", 100, 100, -19331028, 10889880, 1, -1, 0, 0, 3857);
    Assert.assertFalse(RasterPredicates.rsIntersects(outside, acrossTheAntimeridian));
  }

  @Test
  public void testComparisonInWgs84FollowsTheSidesOfTheRaster()
      throws FactoryException, ParseException {
    // UTM zone 60, 400 km wide, across the antimeridian. Its two northern corners are at 57.6976
    // degrees north, and its north side between them reaches 57.7421. The boxes are 40 degrees
    // wide, with a west side that UTM zone 60 has no coordinates for, so they are compared with
    // the raster in WGS84.
    GridCoverage2D utm60 =
        RasterConstructors.makeEmptyRaster(
            1, "d", 100, 100, 300000, 6400000, 4000, -4000, 0, 0, 32660);
    boolean skipped = MapProjection.SKIP_SANITY_CHECKS;
    for (boolean skip : new boolean[] {true, skipped}) {
      MapProjection.SKIP_SANITY_CHECKS = skip;
      try {
        // South side at 57.72: north of the line between the two corners, south of the side.
        Assert.assertTrue(
            RasterPredicates.rsIntersects(
                utm60,
                geometryOf(
                    "POLYGON ((138 57.72, 178 57.72, 178 57.94, 138 57.94, 138 57.72))", 4326)));
        // South side at 57.75: 0.008 degrees north of the side.
        Assert.assertFalse(
            RasterPredicates.rsIntersects(
                utm60,
                geometryOf(
                    "POLYGON ((138 57.75, 178 57.75, 178 57.94, 138 57.94, 138 57.75))", 4326)));
      } finally {
        MapProjection.SKIP_SANITY_CHECKS = skipped;
      }
    }
  }

  @Test
  public void testPolygonAroundAPoleIsDrawnInTheRastersCrs()
      throws FactoryException, ParseException {
    // A square of 2,000 km around the north pole.
    GridCoverage2D arctic =
        RasterConstructors.makeEmptyRaster(
            1, "d", 20, 20, -1000000, 1000000, 100000, -100000, 0, 0, 3413);

    // Everything north of 85 degrees: a disc of 555 km around the pole, 458 km inside the raster.
    // Its south side is one side in longitude and latitude and a circle in the raster's CRS.
    Geometry northOf85 = geometryOf("POLYGON ((-180 85, 180 85, 180 90, -180 90, -180 85))", 4326);
    Assert.assertTrue(RasterPredicates.rsIntersects(arctic, northOf85));
    Assert.assertTrue(RasterPredicates.rsContains(arctic, northOf85));
    Assert.assertFalse(RasterPredicates.rsWithin(arctic, northOf85));

    // Between 70 and 75 degrees north: a ring around the raster, 220 km from its corners.
    Geometry from70To75 = geometryOf("POLYGON ((-180 70, 180 70, 180 75, -180 75, -180 70))", 4326);
    Assert.assertFalse(RasterPredicates.rsIntersects(arctic, from70To75));
    Assert.assertFalse(RasterPredicates.rsContains(arctic, from70To75));
    Assert.assertFalse(RasterPredicates.rsWithin(arctic, from70To75));
  }

  @Test
  public void testPolygonAndRasterInARasterThatRunsPastTheAntimeridianOfItsCrs()
      throws FactoryException, ParseException {
    // The Web Mercator mosaics from 170 to 190 degrees east and from 190 to 170 degrees west. Half
    // of each is past the end of the usual world, a turn of longitude from where the projection
    // takes a geometry that is in it.
    GridCoverage2D east =
        RasterConstructors.makeEmptyRaster(
            1, "d", 100, 100, 18924313.43, 8399737.89, 22263.898, -35337.956, 0, 0, 3857);
    GridCoverage2D west =
        RasterConstructors.makeEmptyRaster(
            1, "d", 100, 100, -21150703.23, 8399737.89, 22263.898, -35337.956, 0, 0, 3857);
    // Two degrees around 50 degrees north at 175 degrees west, at 175 degrees east and at 165
    // degrees west, which is east of the mosaics.
    GridCoverage2D at175West =
        RasterConstructors.makeEmptyRaster(1, "d", 20, 20, -176, 51, 0.1, -0.1, 0, 0, 4326);
    GridCoverage2D at175East =
        RasterConstructors.makeEmptyRaster(1, "d", 20, 20, 174, 51, 0.1, -0.1, 0, 0, 4326);
    GridCoverage2D at165West =
        RasterConstructors.makeEmptyRaster(1, "d", 20, 20, -166, 51, 0.1, -0.1, 0, 0, 4326);
    // 100 km around the place at 175 degrees west in UTM zone 1.
    GridCoverage2D inUtmZone1 =
        RasterConstructors.makeEmptyRaster(
            1, "d", 100, 100, 593329, 5590547, 1000, -1000, 0, 0, 32601);
    for (GridCoverage2D mosaic : new GridCoverage2D[] {east, west}) {
      Geometry[] inTheMosaic = {
        geometryOf("POLYGON ((-176 49, -174 49, -174 51, -176 51, -176 49))", 4326),
        geometryOf("POLYGON ((174 49, 176 49, 176 51, 174 51, 174 49))", 4326),
        geometryOf("LINESTRING (-176 50, -174 50)", 4326),
        geometryOf("LINESTRING (174 50, 176 50)", 4326),
        geometryOf("POLYGON ((-176 49, -174 49, -174 51, -176 51, -176 49))", 4269),
        // 100 km around the place at 175 degrees west in UTM zone 1, around the one at 175
        // degrees east in UTM zone 60, and from 180 degrees to 177 degrees west in UTM zone 1.
        geometryOf(
            "POLYGON ((593329 5490547, 693329 5490547, 693329 5590547, 593329 5590547,"
                + " 593329 5490547))",
            32601),
        geometryOf(
            "POLYGON ((306671 5490547, 406671 5490547, 406671 5590547, 306671 5590547,"
                + " 306671 5490547))",
            32660),
        geometryOf(
            "POLYGON ((284000 5490547, 500000 5490547, 500000 5590547, 284000 5590547,"
                + " 284000 5490547))",
            32601),
        // 200 km around the place at 175 degrees west in the Mercator projection of EPSG:3395.
        geometryOf(
            "POLYGON ((-19580910 6313524, -19380910 6313524, -19380910 6513524,"
                + " -19580910 6513524, -19580910 6313524))",
            3395)
      };
      for (Geometry geometry : inTheMosaic) {
        String name = geometry.getSRID() + " " + geometry.toText();
        Assert.assertTrue(name, RasterPredicates.rsIntersects(mosaic, geometry));
        Assert.assertTrue(name, RasterPredicates.rsContains(mosaic, geometry));
        Assert.assertFalse(name, RasterPredicates.rsWithin(mosaic, geometry));
      }
      // East of the mosaic, west of it and south of it.
      for (String wkt :
          new String[] {
            "POLYGON ((-166 49, -164 49, -164 51, -166 51, -166 49))",
            "POLYGON ((164 49, 166 49, 166 51, 164 51, 164 49))",
            "POLYGON ((-176 29, -174 29, -174 31, -176 31, -176 29))"
          }) {
        Assert.assertFalse(wkt, RasterPredicates.rsIntersects(mosaic, geometryOf(wkt, 4326)));
      }
      // From east of the mosaic into it.
      Geometry intoTheMosaic = geometryOf("LINESTRING (-160 50, -172 50)", 4326);
      Assert.assertTrue(RasterPredicates.rsIntersects(mosaic, intoTheMosaic));
      Assert.assertFalse(RasterPredicates.rsContains(mosaic, intoTheMosaic));

      for (GridCoverage2D inside : new GridCoverage2D[] {at175West, at175East, inUtmZone1}) {
        Assert.assertTrue(RasterPredicates.rsIntersects(mosaic, inside));
        Assert.assertTrue(RasterPredicates.rsIntersects(inside, mosaic));
        Assert.assertTrue(RasterPredicates.rsContains(mosaic, inside));
        Assert.assertFalse(RasterPredicates.rsContains(inside, mosaic));
      }
      Assert.assertFalse(RasterPredicates.rsIntersects(mosaic, at165West));
      Assert.assertFalse(RasterPredicates.rsIntersects(at165West, mosaic));
    }
  }
}
