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

import static org.junit.Assert.*;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import org.apache.sedona.common.Constructors;
import org.apache.sedona.common.Functions;
import org.apache.sedona.common.utils.RasterUtils;
import org.geotools.api.referencing.FactoryException;
import org.geotools.api.referencing.operation.TransformException;
import org.geotools.coverage.grid.GridCoverage2D;
import org.geotools.referencing.operation.transform.AffineTransform2D;
import org.junit.Assert;
import org.junit.Test;
import org.locationtech.jts.geom.Coordinate;
import org.locationtech.jts.geom.Geometry;
import org.locationtech.jts.geom.GeometryFactory;
import org.locationtech.jts.geom.Point;
import org.locationtech.jts.io.ParseException;

public class FunctionsTest extends RasterTestBase {

  @Test
  public void testSetSrid() throws FactoryException {
    assertEquals(0, RasterAccessors.srid(oneBandRaster));
    assertEquals(4326, RasterAccessors.srid(multiBandRaster));

    GridCoverage2D oneBandRasterWithUpdatedSrid = RasterEditors.setSrid(oneBandRaster, 4326);
    assertEquals(4326, RasterAccessors.srid(oneBandRasterWithUpdatedSrid));
    assertEquals(4326, GeometryFunctions.envelope(oneBandRasterWithUpdatedSrid).getSRID());
    assertTrue(
        GeometryFunctions.envelope(oneBandRasterWithUpdatedSrid)
            .equalsTopo(GeometryFunctions.envelope(oneBandRaster)));

    AffineTransform2D oneBandAffine = RasterUtils.getGDALAffineTransform(oneBandRaster);
    AffineTransform2D oneBandUpdatedAffine =
        RasterUtils.getGDALAffineTransform(oneBandRasterWithUpdatedSrid);
    Assert.assertEquals(oneBandAffine, oneBandUpdatedAffine);

    GridCoverage2D multiBandRasterWithUpdatedSrid = RasterEditors.setSrid(multiBandRaster, 0);
    assertEquals(0, RasterAccessors.srid(multiBandRasterWithUpdatedSrid));

    AffineTransform2D multiBandAffine = RasterUtils.getGDALAffineTransform(multiBandRaster);
    AffineTransform2D multiBandUpdatedAffine =
        RasterUtils.getGDALAffineTransform(multiBandRasterWithUpdatedSrid);
    Assert.assertEquals(multiBandAffine, multiBandUpdatedAffine);
  }

  @Test
  public void value() throws TransformException, FactoryException {
    assertNull(
        "Points outside of the envelope should return null.",
        PixelFunctions.value(oneBandRaster, point(1, 1), 1));

    Double value = PixelFunctions.value(oneBandRaster, point(378923, 4072346), 1);
    assertNotNull(value);
    assertEquals(2.0d, value, 0.1d);

    assertNull(
        "Null should be returned for no data values.",
        PixelFunctions.value(oneBandRaster, point(378923, 4072376), 1));
  }

  @Test
  public void emptySamplePointsKeepTheirPositions() throws TransformException, FactoryException {
    GeometryFactory factory = new GeometryFactory();
    Geometry empty = factory.createPoint();
    Geometry valid = point(378923, 4072346);
    assertNull(PixelFunctions.value(oneBandRaster, empty));
    assertNull(PixelFunctions.value(oneBandRaster, empty, 1));
    assertEquals(
        Arrays.asList(null, 2d, null, null),
        PixelFunctions.values(oneBandRaster, Arrays.asList(empty, valid, null, empty)));
    assertThrows(
        IllegalArgumentException.class,
        () -> PixelFunctions.value(oneBandRaster, factory.createPolygon()));
  }

  @Test
  public void valueImplicitTransform()
      throws TransformException, FactoryException, IOException, ParseException {
    GridCoverage2D raster =
        rasterFromGeoTiff(resourceFolder + "raster_geotiff_color/FAA_UTM18N_NAD83.tif");

    Geometry point = Constructors.geomFromWKT("POINT (-90 50)", 0);
    assertNull(PixelFunctions.value(raster, point, 1));

    point = Constructors.geomFromWKT("POINT (-77.9146 37.8916)", 0);
    Double value = PixelFunctions.value(raster, point, 1);
    assertNotNull(value);
    assertEquals(99.0d, value, 0.1d);
  }

  @Test
  public void valueWithGridCoords() throws TransformException {
    // Grid coordinates are 1-based, as in PostGIS ST_Value.
    int insideX = 2;
    int insideY = 1;
    int outsideX = 5;
    int outsideY = 5;

    Double insideValue = PixelFunctions.value(oneBandRaster, insideX, insideY, 1);
    assertNotNull("Value should not be null for points inside the envelope.", insideValue);
    assertNull(
        "Points outside of the envelope should return null.",
        PixelFunctions.value(oneBandRaster, outsideX, outsideY, 1));

    int noDataX = 1;
    int noDataY = 1;

    assertNull(
        "Null should be returned for no data values.",
        PixelFunctions.value(oneBandRaster, noDataX, noDataY, 1));

    assertNull(
        "Column 0 is outside the 1-based grid.", PixelFunctions.value(oneBandRaster, 0, 2, 1));
    assertNull("Row 0 is outside the 1-based grid.", PixelFunctions.value(oneBandRaster, 2, 0, 1));
  }

  @Test
  public void valueWithMultibandRaster() throws TransformException, FactoryException {
    // Multiband raster
    assertEquals(9d, PixelFunctions.value(multiBandRaster, point(4.5d, 4.5d), 3), 0.1d);
    assertEquals(255d, PixelFunctions.value(multiBandRaster, point(4.5d, 4.5d), 4), 0.1d);
    assertEquals(4d, PixelFunctions.value(multiBandRaster, 3, 3, 3), 0.1d);
    assertEquals(255d, PixelFunctions.value(multiBandRaster, 4, 5, 4), 0.1d);
  }

  @Test
  public void testPixelAsPolygon() throws FactoryException, TransformException {
    GridCoverage2D emptyRaster = RasterConstructors.makeEmptyRaster(1, 5, 10, 123, -230, 8);
    String actual = Functions.asWKT(PixelFunctions.getPixelAsPolygon(emptyRaster, 2, 3));
    String expected = "POLYGON ((131 -246, 139 -246, 139 -254, 131 -254, 131 -246))";
    assertEquals(expected, actual);

    // Testing with skewed rasters
    emptyRaster = RasterConstructors.makeEmptyRaster(1, 5, 10, 234, -43, 3, 4, 2, 3, 0);
    actual = Functions.asWKT(PixelFunctions.getPixelAsPolygon(emptyRaster, 2, 3));
    expected = "POLYGON ((241 -32, 244 -29, 246 -25, 243 -28, 241 -32))";
    assertEquals(expected, actual);
  }

  @Test
  public void testPixelAsPointsPolygons() throws FactoryException, TransformException {
    GridCoverage2D emptyRaster = RasterConstructors.makeEmptyRaster(1, 5, 10, 123, -230, 8);
    List<PixelRecord> points = PixelFunctions.getPixelAsPolygons(emptyRaster, 1);

    PixelRecord point = points.get(11);
    Geometry geom = point.geom;
    String expected = "POLYGON ((131 -246, 139 -246, 139 -254, 131 -254, 131 -246))";
    assertEquals(expected, geom.toString());

    // Testing with skewed raster
    emptyRaster = RasterConstructors.makeEmptyRaster(1, 5, 10, 234, -43, 3, 4, 2, 3, 0);
    points = PixelFunctions.getPixelAsPolygons(emptyRaster, 1);
    point = points.get(11);
    geom = point.geom;
    expected = "POLYGON ((241 -32, 244 -29, 246 -25, 243 -28, 241 -32))";
    assertEquals(expected, geom.toString());
  }

  @Test
  public void testPixelAsCentroid() throws FactoryException, TransformException {
    GridCoverage2D emptyRaster = RasterConstructors.makeEmptyRaster(1, 12, 13, 134, -53, 9);
    String actual = Functions.asWKT(PixelFunctions.getPixelAsCentroid(emptyRaster, 3, 3));
    String expected = "POINT (156.5 -75.5)";
    assertEquals(expected, actual);

    // Testing with skewed raster
    emptyRaster = RasterConstructors.makeEmptyRaster(1, 12, 13, 240, -193, 2, 1.5, 3, 2, 0);
    actual = Functions.asWKT(PixelFunctions.getPixelAsCentroid(emptyRaster, 3, 3));
    expected = "POINT (252.5 -184.25)";
    assertEquals(expected, actual);
  }

  @Test
  public void testPixelAsCentroids() throws FactoryException, TransformException {
    GridCoverage2D emptyRaster = RasterConstructors.makeEmptyRaster(1, 12, 13, 134, -53, 9);
    List<PixelRecord> points = PixelFunctions.getPixelAsCentroids(emptyRaster, 1);
    String expected = "POINT (156.5 -75.5)";
    PixelRecord point = points.get(26);
    Geometry geom = point.geom;
    assertEquals(expected, geom.toString());

    // Testing with skewed raster
    emptyRaster = RasterConstructors.makeEmptyRaster(1, 12, 13, 240, -193, 2, 1.5, 3, 2, 0);
    points = PixelFunctions.getPixelAsCentroids(emptyRaster, 1);
    expected = "POINT (252.5 -184.25)";
    point = points.get(26);
    geom = point.geom;
    assertEquals(expected, geom.toString());
  }

  @Test
  public void testPixelAsPointUpperLeft() throws FactoryException, TransformException {
    GridCoverage2D emptyRaster = RasterConstructors.makeEmptyRaster(1, 5, 10, 123, -230, 8);
    Geometry actualPoint = PixelFunctions.getPixelAsPoint(emptyRaster, 1, 1);
    Coordinate coordinates = actualPoint.getCoordinate();
    assertEquals(123, coordinates.x, 1e-9);
    assertEquals(-230, coordinates.y, 1e-9);
    assertEquals(0, actualPoint.getSRID());
  }

  @Test
  public void testPixelAsPointMiddle() throws FactoryException, TransformException {
    GridCoverage2D emptyRaster = RasterConstructors.makeEmptyRaster(2, 5, 10, 123, -230, 8);
    Geometry actualPoint = PixelFunctions.getPixelAsPoint(emptyRaster, 3, 5);
    Coordinate coordinates = actualPoint.getCoordinate();
    assertEquals(139, coordinates.x, 1e-9);
    assertEquals(-262, coordinates.y, 1e-9);
    assertEquals(0, actualPoint.getSRID());
  }

  @Test
  public void testPixelAsPointCustomSRIDPlanar() throws FactoryException, TransformException {
    int srid = 3857;
    GridCoverage2D emptyRaster =
        RasterConstructors.makeEmptyRaster(1, 5, 5, -123, 54, 5, 5, 0, 0, srid);
    Geometry actualPoint = PixelFunctions.getPixelAsPoint(emptyRaster, 1, 1);
    Coordinate coordinates = actualPoint.getCoordinate();
    assertEquals(-123, coordinates.x, 1e-9);
    assertEquals(54, coordinates.y, 1e-9);
    assertEquals(srid, actualPoint.getSRID());
  }

  @Test
  public void testPixelAsPointSRIDSpherical() throws FactoryException, TransformException {
    int srid = 4326;
    GridCoverage2D emptyRaster =
        RasterConstructors.makeEmptyRaster(1, 5, 10, -123, 54, 5, -10, 0, 0, srid);
    Geometry actualPoint = PixelFunctions.getPixelAsPoint(emptyRaster, 2, 3);
    Coordinate coordinates = actualPoint.getCoordinate();
    assertEquals(-118, coordinates.x, 1e-9);
    assertEquals(34, coordinates.y, 1e-9);
    assertEquals(srid, actualPoint.getSRID());
  }

  @Test
  public void testPixelAsPointOutOfBounds() throws FactoryException, TransformException {
    // Out of the grid the coordinate extrapolates along the geotransform rather
    // than raising, matching getPixelAsCentroid and getPixelAsPolygon. The
    // anchor is the sibling itself: the point is the upper-left corner of the
    // footprint getPixelAsPolygon already returns for the same coordinate, so
    // the three cannot drift apart again without this failing.
    GridCoverage2D emptyRaster = RasterConstructors.makeEmptyRaster(2, 5, 10, 123, -230, 8);
    Geometry actualPoint = PixelFunctions.getPixelAsPoint(emptyRaster, 6, 1);
    Coordinate actual = actualPoint.getCoordinate();

    Coordinate polygonCorner =
        PixelFunctions.getPixelAsPolygon(emptyRaster, 6, 1).getCoordinates()[0];
    assertEquals(polygonCorner.x, actual.x, 1e-9);
    assertEquals(polygonCorner.y, actual.y, 1e-9);

    // Column 6 is the first column past the 5-pixel width; its upper-left corner
    // lies on the right edge (123 + 5 * 8), while the y stays on the top row.
    assertEquals(163, actual.x, 1e-9);
    assertEquals(-230, actual.y, 1e-9);
  }

  @Test
  public void testValueAtAPointOnARasterWhoseCrsHasNoEpsgCode() throws Exception {
    // The SRID of this raster is 0, and the raster has a CRS: a point is moved into it. A point
    // without an SRID is in EPSG:4326, as it is for a raster in an EPSG CRS.
    GridCoverage2D grid = numberedGridWithoutACrs();
    GridCoverage2D raster = RasterEditors.setCrs(grid, CRS_WITHOUT_EPSG_CODE);
    String[] wkts = {
      "POINT (-95.995 39.004)", "POINT (-95.9999 39.0001)", "POINT (-95.989 39.0085)"
    };
    for (int srid : new int[] {4326, 0}) {
      List<Geometry> points = new ArrayList<>();
      List<Double> expected = new ArrayList<>();
      for (String wkt : wkts) {
        Geometry point = Constructors.geomFromWKT(wkt, srid);
        Double value = PixelFunctions.value(grid, movedByHand(point, raster), 1);
        assertNotNull(wkt, value);
        assertEquals(wkt + " with the SRID " + srid, value, PixelFunctions.value(raster, point, 1));
        points.add(point);
        expected.add(value);
      }
      assertEquals(wkts.length, new HashSet<>(expected).size());
      assertEquals(expected, PixelFunctions.values(raster, points, 1));
    }
  }

  @Test
  public void testPixelAsPointAtIntegerMinValue() throws FactoryException, TransformException {
    // colX - 1 must not wrap Integer.MIN_VALUE to Integer.MAX_VALUE, which would
    // put the point on the wrong side of the raster. Grid coordinate -2147483649
    // times the pixel size 8 is exact in double.
    GridCoverage2D emptyRaster = RasterConstructors.makeEmptyRaster(2, 5, 10, 123, -230, 8);
    Coordinate col =
        PixelFunctions.getPixelAsPoint(emptyRaster, Integer.MIN_VALUE, 1).getCoordinate();
    assertEquals(123 - 2147483649.0 * 8, col.x, 0);
    assertEquals(-230, col.y, 0);

    Coordinate row =
        PixelFunctions.getPixelAsPoint(emptyRaster, 1, Integer.MIN_VALUE).getCoordinate();
    assertEquals(123, row.x, 0);
    assertEquals(-230 + 2147483649.0 * 8, row.y, 0);
  }

  @Test
  public void testPixelAsPointFromRasterFile()
      throws IOException, TransformException, FactoryException {
    GridCoverage2D raster = rasterFromGeoTiff(resourceFolder + "raster/test1.tiff");
    Geometry actualPoint = PixelFunctions.getPixelAsPoint(raster, 1, 1);
    Coordinate coordinate = actualPoint.getCoordinate();
    double expectedX = -13095817.809482181;
    double expectedY = 4021262.7487925636;
    assertEquals(expectedX, coordinate.getX(), 0.2d);
    assertEquals(expectedY, coordinate.getY(), 0.2d);
  }

  @Test
  public void testPixelAsPointSkewedRaster() throws FactoryException, TransformException {
    // Testing with skewed raster
    GridCoverage2D emptyRaster =
        RasterConstructors.makeEmptyRaster(1, 12, 13, 240, -193, 2, 1.5, 3, 2, 0);
    String actual = Functions.asWKT(PixelFunctions.getPixelAsPoint(emptyRaster, 3, 3));
    String expected = "POINT (250 -186)";
    assertEquals(expected, actual);
  }

  @Test
  public void testPixelAsPointsOutputSize() throws FactoryException, TransformException {
    GridCoverage2D raster = RasterConstructors.makeEmptyRaster(1, 5, 10, 123, -230, 8);
    List<PixelRecord> points = PixelFunctions.getPixelAsPoints(raster, 1);
    assertEquals(50, points.size());
  }

  @Test
  public void testPixelAsPointsValues() throws FactoryException, TransformException {
    GridCoverage2D emptyRaster = RasterConstructors.makeEmptyRaster(1, 5, 10, 123, -230, 8);
    List<PixelRecord> points = PixelFunctions.getPixelAsPoints(emptyRaster, 1);

    PixelRecord point1 = points.get(0);
    Geometry geom1 = point1.geom;
    assertEquals(123, geom1.getCoordinate().x, FP_TOLERANCE);
    assertEquals(-230, geom1.getCoordinate().y, FP_TOLERANCE);
    assertEquals(0.0, point1.value, FP_TOLERANCE);

    PixelRecord point2 = points.get(22);
    Geometry geom2 = point2.geom;
    assertEquals(139, geom2.getCoordinate().x, FP_TOLERANCE);
    assertEquals(-262, geom2.getCoordinate().y, FP_TOLERANCE);
    assertEquals(0.0, point2.value, FP_TOLERANCE);
  }

  @Test
  public void testPixelAsPointsCustomSRIDPlanar() throws FactoryException, TransformException {
    int srid = 3857;
    GridCoverage2D emptyRaster =
        RasterConstructors.makeEmptyRaster(1, 5, 5, -123, 54, 5, 5, 0, 0, srid);
    List<PixelRecord> points = PixelFunctions.getPixelAsPoints(emptyRaster, 1);
    PixelRecord point1 = points.get(0);
    Geometry geom1 = point1.geom;
    assertEquals(-123, geom1.getCoordinate().x, FP_TOLERANCE);
    assertEquals(54, geom1.getCoordinate().y, FP_TOLERANCE);
    assertEquals(srid, geom1.getSRID());
  }

  @Test
  public void testPixelAsPointsSRIDSpherical() throws FactoryException, TransformException {
    int srid = 4326;
    GridCoverage2D emptyRaster =
        RasterConstructors.makeEmptyRaster(1, 5, 10, -123, 54, 5, -10, 0, 0, srid);
    List<PixelRecord> points = PixelFunctions.getPixelAsPoints(emptyRaster, 1);

    PixelRecord point1 = points.get(11);
    Geometry geom1 = point1.geom;
    assertEquals(-118, geom1.getCoordinate().x, FP_TOLERANCE);
    assertEquals(34, geom1.getCoordinate().y, FP_TOLERANCE);
    assertEquals(srid, geom1.getSRID());
  }

  @Test
  public void testPixelAsPointsFromRasterFile()
      throws IOException, TransformException, FactoryException {
    GridCoverage2D raster = rasterFromGeoTiff(resourceFolder + "raster/test1.tiff");
    List<PixelRecord> points = PixelFunctions.getPixelAsPoints(raster, 1);
    PixelRecord firstPoint = points.get(0);
    Geometry firstGeom = firstPoint.geom;

    double expectedX = -1.3095817809482181E7;
    double expectedY = 4021262.7487925636;
    double val = 0.0;

    assertEquals(expectedX, firstGeom.getCoordinate().x, FP_TOLERANCE);
    assertEquals(expectedY, firstGeom.getCoordinate().y, FP_TOLERANCE);
    assertEquals(val, firstPoint.value, FP_TOLERANCE);
  }

  @Test
  public void testPixelAsPointsSkewedRaster() throws FactoryException, TransformException {
    // Testing with skewed raster
    GridCoverage2D emptyRaster =
        RasterConstructors.makeEmptyRaster(1, 12, 13, 240, -193, 2, 1.5, 3, 2, 0);
    List<PixelRecord> points = PixelFunctions.getPixelAsPoints(emptyRaster, 1);

    PixelRecord point1 = points.get(26);
    Geometry geom1 = point1.geom;
    String expected = "POINT (250 -186)";
    assertEquals(expected, geom1.toString());
  }

  @Test
  public void values() throws TransformException, FactoryException {
    // The function 'value' is implemented using 'values'.
    // These test only cover bits not already covered by tests for 'value'
    List<Geometry> points =
        Arrays.asList(new Geometry[] {point(378923, 4072346), point(378924, 4072346)});
    List<Double> values = PixelFunctions.values(oneBandRaster, points, 1);
    assertEquals(2, values.size());
    assertTrue(values.stream().allMatch(Objects::nonNull));

    values =
        PixelFunctions.values(
            oneBandRaster, Arrays.asList(new Geometry[] {point(378923, 4072346), null}), 1);
    assertEquals(2, values.size());
    assertNull("Null geometries should return null values.", values.get(1));
  }

  @Test
  public void valuesImplicitTransform()
      throws TransformException, FactoryException, IOException, ParseException {
    GridCoverage2D raster =
        rasterFromGeoTiff(resourceFolder + "raster_geotiff_color/FAA_UTM18N_NAD83.tif");

    List<Geometry> points =
        Arrays.asList(
            Constructors.geomFromWKT("POINT (-77.9146 37.8916)", 4326),
            Constructors.geomFromWKT("POINT (-78.0059 37.9142)", 0));

    List<Double> values = PixelFunctions.values(raster, points, 1);
    assertEquals(2, values.size());
    assertTrue(values.stream().allMatch(Objects::nonNull));

    values =
        PixelFunctions.values(
            raster,
            Arrays.asList(Constructors.geomFromWKT("POINT (-77.9146 37.8916)", 4326), null),
            1);
    assertEquals(2, values.size());
    assertNull("Null geometries should return null values.", values.get(1));
  }

  @Test
  public void valuesWithGridCoords() throws TransformException {
    int[] xCoordinates = {2, 1};
    int[] yCoordinates = {1, 2};

    List<Double> values = PixelFunctions.values(oneBandRaster, xCoordinates, yCoordinates, 1);
    assertEquals(2, values.size());
    assertTrue(values.stream().allMatch(Objects::nonNull));
  }

  private Point point(double x, double y) {
    return new GeometryFactory().createPoint(new Coordinate(x, y));
  }
}
