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

import static org.apache.sedona.common.raster.RasterBandEditors.rasterUnion;
import static org.apache.sedona.common.utils.RasterUtils.flipVerticallyPixelSpace;
import static org.junit.Assert.*;

import java.io.IOException;
import java.text.DecimalFormat;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.function.Function;
import java.util.stream.Collectors;
import org.apache.sedona.common.Constructors;
import org.apache.sedona.common.FunctionsGeoTools;
import org.apache.sedona.common.raster.serde.Serde;
import org.apache.sedona.common.utils.RasterUtils;
import org.geotools.api.referencing.FactoryException;
import org.geotools.api.referencing.operation.MathTransform;
import org.geotools.api.referencing.operation.TransformException;
import org.geotools.coverage.grid.GridCoverage2D;
import org.geotools.geometry.jts.JTS;
import org.geotools.referencing.CRS;
import org.geotools.referencing.crs.DefaultGeographicCRS;
import org.geotools.referencing.operation.projection.MapProjection;
import org.junit.Test;
import org.locationtech.jts.geom.Coordinate;
import org.locationtech.jts.geom.Geometry;
import org.locationtech.jts.io.ParseException;

public class RasterBandEditorsTest extends RasterTestBase {

  @Test
  public void testSetBandNoDataValueWithRaster() throws IOException {
    GridCoverage2D raster = rasterFromGeoTiff(resourceFolder + "raster/test1.tiff");
    GridCoverage2D grid = RasterBandEditors.setBandNoDataValue(raster, 1, 3d);
    double actual = RasterBandAccessors.getBandNoDataValue(grid);
    double expected = 3;
    assertEquals(expected, actual, 0.1d);
    assert (Arrays.equals(MapAlgebra.bandAsArray(raster, 1), MapAlgebra.bandAsArray(grid, 1)));

    grid = RasterBandEditors.setBandNoDataValue(raster, -999d);
    actual = RasterBandAccessors.getBandNoDataValue(grid);
    expected = -999;
    assertEquals(expected, actual, 0.1d);
    assert (Arrays.equals(MapAlgebra.bandAsArray(raster, 1), MapAlgebra.bandAsArray(grid, 1)));
  }

  @Test
  public void testSetBandNoDataValueWithNull() throws IOException {
    GridCoverage2D raster =
        rasterFromGeoTiff(resourceFolder + "raster/raster_with_no_data/test5.tiff");
    GridCoverage2D grid = RasterBandEditors.setBandNoDataValue(raster, 1, null);
    String actual = Arrays.toString(grid.getSampleDimensions());
    String expected = "[RenderedSampleDimension[\"PALETTE_INDEX\"]]";
    assertEquals(expected, actual);
  }

  @Test
  public void testSetBandNoDataValueWithNullOnSecondBand() throws FactoryException {
    // The clear must consult the target band's no-data value, not band 1's: band 1 has
    // none here, which used to short-circuit the removal on band 2.
    GridCoverage2D raster = RasterConstructors.makeEmptyRaster(2, 20, 20, 0, 0, 8, 8, 0.1, 0.1, 0);
    GridCoverage2D grid = RasterBandEditors.setBandNoDataValue(raster, 2, 444d);
    assertEquals(444, (double) RasterBandAccessors.getBandNoDataValue(grid, 2), 0.1d);

    grid = RasterBandEditors.setBandNoDataValue(grid, 2, null);
    assertNull(RasterBandAccessors.getBandNoDataValue(grid, 2));
    assertNull(RasterBandAccessors.getBandNoDataValue(grid, 1));
  }

  @Test
  public void testReplaceBandNoDataValueRequiresExistingNoData() throws FactoryException {
    GridCoverage2D raster = RasterConstructors.makeEmptyRaster(1, "d", 2, 1, 0, 1, 1, -1, 0, 0, 0);
    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class,
            () -> RasterBandEditors.replaceBandNoDataValue(raster, 1, -9999.0));
    assertTrue(e.getMessage().contains("no no-data value to replace"));
  }

  @Test
  public void testReplaceBandNoDataValueMatchesSignedZero() throws FactoryException {
    // A -0.0 pixel reads as no-data under a 0.0 no-data value, so it is carried over too.
    GridCoverage2D raster =
        RasterConstructors.makeNonEmptyRaster(
            1, "d", 3, 1, 0, 1, 1, -1, 0, 0, 0, new double[][] {{-0.0, 0.0, 1.5}});
    raster = RasterBandEditors.setBandNoDataValue(raster, 1, 0.0);
    GridCoverage2D result = RasterBandEditors.replaceBandNoDataValue(raster, 1, -9999.0);
    assertArrayEquals(new double[] {-9999.0, -9999.0, 1.5}, MapAlgebra.bandAsArray(result, 1), 0);
    assertEquals(-9999.0, RasterBandAccessors.getBandNoDataValue(result, 1), 0);
  }

  @Test
  public void testGetSummaryStats() throws IOException {
    GridCoverage2D raster =
        rasterFromGeoTiff(resourceFolder + "raster/raster_with_no_data/test5.tiff");
    raster = RasterBandEditors.replaceBandNoDataValue(raster, 1, 10.0);

    // Test single output
    double resultSummary = RasterBandAccessors.getSummaryStats(raster, "count", 1, false);
    assertEquals(1036800, (int) resultSummary);

    resultSummary = RasterBandAccessors.getSummaryStats(raster, "sum", 1, false);
    assertEquals(207319567, (int) resultSummary);

    resultSummary = RasterBandAccessors.getSummaryStats(raster, "mean", 1, false);
    assertEquals(199, (int) resultSummary);

    resultSummary = RasterBandAccessors.getSummaryStats(raster, "stddev", 1, false);
    assertEquals(92, (int) resultSummary);

    resultSummary = RasterBandAccessors.getSummaryStats(raster, "min", 1, false);
    assertEquals(1, (int) resultSummary);

    resultSummary = RasterBandAccessors.getSummaryStats(raster, "max", 1, false);
    assertEquals(255, (int) resultSummary);
  }

  @Test
  public void testReplaceBandNoDataValueRaster() throws IOException {
    GridCoverage2D raster =
        rasterFromGeoTiff(resourceFolder + "raster/raster_with_no_data/test5.tiff");
    double[] originalSummary = RasterBandAccessors.getSummaryStatsAll(raster, 1, false);
    int sumOG = (int) originalSummary[1];

    assertEquals(206233487, sumOG);
    GridCoverage2D resultRaster = RasterBandEditors.replaceBandNoDataValue(raster, 1, 10.0);
    double[] resultSummary = RasterBandAccessors.getSummaryStatsAll(resultRaster, 1, false);
    int sumActual = (int) resultSummary[1];

    // 108608 is the total no-data values in the raster
    // 10.0 is the new no-data value
    int sumExpected = sumOG + (10 * 108608);
    assertEquals(sumExpected, sumActual);

    // Not replacing previous no-data value
    resultRaster = RasterBandEditors.setBandNoDataValue(raster, 1, 10.0);
    resultSummary = RasterBandAccessors.getSummaryStatsAll(resultRaster, 1, false);
    sumActual = (int) resultSummary[1];
    assertEquals(sumOG, sumActual);
  }

  @Test
  public void testReplaceBandNoDataValue() throws FactoryException {
    GridCoverage2D raster = RasterConstructors.makeEmptyRaster(1, "d", 10, 20, 10, 20, 1);
    double[] band1 = new double[200];
    DecimalFormat df = new DecimalFormat("0.00");
    for (int i = 0; i < band1.length; i++) {
      if (i % 3 == 0) {
        band1[i] = 15;
        continue;
      }
      band1[i] = Double.parseDouble(df.format(Math.random() * 10));
    }
    raster = MapAlgebra.addBandFromArray(raster, band1, 1);
    // setting the noData property
    raster = RasterBandEditors.setBandNoDataValue(raster, 1, 15.0);

    // invoking replace option.
    GridCoverage2D result = RasterBandEditors.replaceBandNoDataValue(raster, 1, 20.0);
    double[] resultBand = MapAlgebra.bandAsArray(result, 1);

    Map<Double, Long> resultMap =
        Arrays.stream(resultBand)
            .boxed()
            .collect(Collectors.groupingBy(Function.identity(), Collectors.counting()));

    Map<Double, Long> actualMap =
        Arrays.stream(band1)
            .boxed()
            .collect(Collectors.groupingBy(Function.identity(), Collectors.counting()));

    assertEquals(actualMap.get(15.0), resultMap.get(20.0));
  }

  @Test
  public void testReplaceBandNoDataValuePreservesOtherBands() throws FactoryException {
    double[][] originalBands = {{1, 5, 3, 4}, {11, 5, 13, 14}, {21, 22, 5, 24}};
    double[][] replacedBands = {{1, 99, 3, 4}, {11, 5, 99, 14}, {21, 22, 5, 99}};
    double[] noDataValues = {5, 13, 24};
    for (String dataType : new String[] {"b", "us", "s", "i", "f", "d"}) {
      GridCoverage2D raster =
          RasterConstructors.makeNonEmptyRaster(
              3, dataType, 2, 2, 10, 20, 2, -3, 0.25, 0.5, 4326, originalBands);
      for (int band = 1; band <= 3; band++) {
        raster = RasterBandEditors.setBandNoDataValue(raster, band, noDataValues[band - 1]);
      }

      for (int targetBand = 1; targetBand <= 3; targetBand++) {
        GridCoverage2D result = RasterBandEditors.replaceBandNoDataValue(raster, targetBand, 99.0);
        assertEquals(raster.getGridGeometry(), result.getGridGeometry());
        assertEquals(
            raster.getRenderedImage().getSampleModel().getDataType(),
            result.getRenderedImage().getSampleModel().getDataType());
        for (int band = 1; band <= 3; band++) {
          String context = dataType + ", replacing band " + targetBand + ", checking band " + band;
          assertArrayEquals(
              context,
              band == targetBand ? replacedBands[band - 1] : originalBands[band - 1],
              MapAlgebra.bandAsArray(result, band),
              0);
          assertEquals(
              context,
              band == targetBand ? 99.0 : noDataValues[band - 1],
              RasterBandAccessors.getBandNoDataValue(result, band),
              0);
          // Replacing pixels in the result must not mutate the input raster.
          assertArrayEquals(
              context, originalBands[band - 1], MapAlgebra.bandAsArray(raster, band), 0);
          assertEquals(
              noDataValues[band - 1], RasterBandAccessors.getBandNoDataValue(raster, band), 0);
        }
      }
    }
  }

  @Test
  public void testSetBandNoDataValueWithEmptyRaster() throws FactoryException {
    GridCoverage2D emptyRaster =
        RasterConstructors.makeEmptyRaster(1, 20, 20, 0, 0, 8, 8, 0.1, 0.1, 4326);
    GridCoverage2D grid = RasterBandEditors.setBandNoDataValue(emptyRaster, 1, 999d);
    double actual = RasterBandAccessors.getBandNoDataValue(grid);
    double expected = 999;
    assertEquals(expected, actual, 0.1d);

    grid = RasterBandEditors.setBandNoDataValue(emptyRaster, -444.444);
    actual = RasterBandAccessors.getBandNoDataValue(grid);
    expected = -444.444;
    assertEquals(expected, actual, 0.0001d);
  }

  @Test
  public void testSetBandNoDataValueWithEmptyRasterMultipleBand() throws FactoryException {
    GridCoverage2D emptyRaster =
        RasterConstructors.makeEmptyRaster(2, 20, 20, 0, 0, 8, 8, 0.1, 0.1, 0);
    GridCoverage2D grid = RasterBandEditors.setBandNoDataValue(emptyRaster, -9999d);
    grid = RasterBandEditors.setBandNoDataValue(grid, 2, 444d);
    assertEquals(-9999, (double) RasterBandAccessors.getBandNoDataValue(grid), 0.1d);
    assertEquals(444, (double) RasterBandAccessors.getBandNoDataValue(grid, 2), 0.1d);
  }

  @Test
  public void testClipWithGeometryTransform()
      throws FactoryException, IOException, ParseException, TransformException {
    GridCoverage2D raster =
        rasterFromGeoTiff(resourceFolder + "raster_geotiff_color/FAA_UTM18N_NAD83.tif");

    GridCoverage2D raster_bottom_up = flipVerticallyPixelSpace(raster);

    String polygon =
        "POLYGON ((-8682522.873537656 4572703.890837922, -8673439.664183248 4572993.532747675, -8673155.57366801 4563873.2099182755, -8701890.325907696 4562931.7093397, -8682522.873537656 4572703.890837922))";
    Geometry geom = Constructors.geomFromWKT(polygon, 3857);

    GridCoverage2D clippedRaster = RasterBandEditors.clip(raster, 1, geom, false, 200, false);
    double[] clippedMetadata =
        Arrays.stream(RasterAccessors.metadata(clippedRaster), 0, 9).toArray();
    double[] originalMetadata = Arrays.stream(RasterAccessors.metadata(raster), 0, 9).toArray();
    assertArrayEquals(originalMetadata, clippedMetadata, 0.01d);

    List<Geometry> points = new ArrayList<>();
    points.add(Constructors.geomFromWKT("POINT(223802 4.21769e+06)", 26918));
    points.add(Constructors.geomFromWKT("POINT(224759 4.20453e+06)", 26918));
    points.add(Constructors.geomFromWKT("POINT(237201 4.20429e+06)", 26918));
    points.add(Constructors.geomFromWKT("POINT(237919 4.20357e+06)", 26918));
    points.add(Constructors.geomFromWKT("POINT(254668 4.21769e+06)", 26918));
    Double[] actualValues = PixelFunctions.values(clippedRaster, points, 1).toArray(new Double[0]);
    Double[] expectedValues = new Double[] {null, null, 0.0, 0.0, null};
    assertTrue(Arrays.equals(expectedValues, actualValues));

    // Test for bottom-up raster
    clippedRaster = RasterBandEditors.clip(raster_bottom_up, 1, geom, false, 200, false);
    clippedMetadata = Arrays.stream(RasterAccessors.metadata(clippedRaster), 0, 9).toArray();
    originalMetadata = Arrays.stream(RasterAccessors.metadata(raster_bottom_up), 0, 9).toArray();
    assertArrayEquals(originalMetadata, clippedMetadata, 0.01d);

    // Making sure orientation is preserved
    assertEquals(
        RasterAccessors.metadata(raster_bottom_up)[5],
        RasterAccessors.metadata(clippedRaster)[5],
        0.0);

    points = new ArrayList<>();
    points.add(Constructors.geomFromWKT("POINT(223802 4.21769e+06)", 26918));
    points.add(Constructors.geomFromWKT("POINT(224759 4.20453e+06)", 26918));
    points.add(Constructors.geomFromWKT("POINT(237201 4.20429e+06)", 26918));
    points.add(Constructors.geomFromWKT("POINT(237919 4.20357e+06)", 26918));
    points.add(Constructors.geomFromWKT("POINT(254668 4.21769e+06)", 26918));
    actualValues = PixelFunctions.values(clippedRaster, points, 1).toArray(new Double[0]);
    assertTrue(Arrays.equals(expectedValues, actualValues));
  }

  @Test
  public void testClip_smallAOI() throws FactoryException, TransformException, ParseException {
    // Test for AOI geometries smaller than a pixel
    GridCoverage2D raster =
        RasterConstructors.makeEmptyRaster(1, "F", 4, 4, 401805.039562261, 2095852.150947876, 30);

    raster = RasterEditors.setSrid(raster, 5070);
    double[] bandValues_top_down = {1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16};
    raster = MapAlgebra.addBandFromArray(raster, bandValues_top_down, 1);

    GridCoverage2D raster_bottom_up = flipVerticallyPixelSpace(raster);

    String polygon =
        "POLYGON ((401866.1071465613 2095803.8989834636, 401850.9983055725 2095803.1375789386, 401850.039562261 2095822.150947876, 401865.14840359957 2095822.9124532426, 401880.2572475523 2095823.6738547424, 401881.2159852499 2095804.6604855175, 401866.1071465613 2095803.8989834636))";
    Geometry geom = Constructors.geomFromWKT(polygon, 5070);

    GridCoverage2D clippedRaster = RasterBandEditors.clip(raster, 1, geom, false, 0, true);
    double bandNoDataValue = RasterBandAccessors.getBandNoDataValue(clippedRaster);
    double expectedBandNoDataValue = 0.0;
    double[] actualValues = MapAlgebra.bandAsArray(clippedRaster, 1);
    double[] expectedValues = {0.0, 0.0, 0.0, 7.0};

    assertEquals(expectedBandNoDataValue, bandNoDataValue, FP_TOLERANCE);
    assertTrue(Arrays.equals(expectedValues, actualValues));

    // Test for bottom-up raster
    clippedRaster = RasterBandEditors.clip(raster_bottom_up, 1, geom, false, 0, true);
    bandNoDataValue = RasterBandAccessors.getBandNoDataValue(clippedRaster);
    actualValues = MapAlgebra.bandAsArray(clippedRaster, 1);

    // Making sure orientation is preserved
    assertEquals(
        RasterAccessors.metadata(raster_bottom_up)[5],
        RasterAccessors.metadata(clippedRaster)[5],
        0.0);

    expectedValues = new double[] {0.0, 7.0, 0.0, 0.0};
    assertEquals(expectedBandNoDataValue, bandNoDataValue, FP_TOLERANCE);
    assertTrue(Arrays.equals(expectedValues, actualValues));

    // Test for geometry in different CRS
    Geometry geomTransformed = FunctionsGeoTools.transform(geom, "EPSG:5070", "EPSG:4326");

    clippedRaster = RasterBandEditors.clip(raster, 1, geomTransformed, false, 0, true);
    bandNoDataValue = RasterBandAccessors.getBandNoDataValue(clippedRaster);
    expectedBandNoDataValue = 0.0;
    actualValues = MapAlgebra.bandAsArray(clippedRaster, 1);
    expectedValues = new double[] {0.0, 0.0, 0.0, 7.0};

    assertEquals(expectedBandNoDataValue, bandNoDataValue, FP_TOLERANCE);
    assertTrue(Arrays.equals(expectedValues, actualValues));

    // Test for bottom-up raster
    clippedRaster = RasterBandEditors.clip(raster_bottom_up, 1, geom, false, 0, true);
    bandNoDataValue = RasterBandAccessors.getBandNoDataValue(clippedRaster);
    actualValues = MapAlgebra.bandAsArray(clippedRaster, 1);

    // Making sure orientation is preserved
    assertEquals(
        RasterAccessors.metadata(raster_bottom_up)[5],
        RasterAccessors.metadata(clippedRaster)[5],
        0.0);

    expectedValues = new double[] {0.0, 7.0, 0.0, 0.0};
    assertEquals(expectedBandNoDataValue, bandNoDataValue, FP_TOLERANCE);
    assertTrue(Arrays.equals(expectedValues, actualValues));
  }

  @Test
  public void testClipEdgeCase()
      throws FactoryException, TransformException, ParseException, IOException {
    GridCoverage2D raster =
        rasterFromGeoTiff(resourceFolder + "rasterization/test_rasterization.tiff");
    String polygon =
        "POLYGON ((-112.33284156960647 35.2847218363903, -111.83787460663726 32.58335532290123, -110.70619885787484 32.647569129204015, -110.29612639967809 30.671467842387234, -108.19258739561617 31.285215692431052, -107.96086869190255 34.366572252095835, -108.22326988847186 35.68843747308277, -110.52624509609558 35.31045505826484, -112.33284156960647 35.2847218363903))";
    Geometry geom = Constructors.geomFromWKT(polygon, RasterAccessors.srid(raster));
    GridCoverage2D clippedRaster = RasterBandEditors.clip(raster, 1, geom, true, 0, true);

    double bandNoDataValue = RasterBandAccessors.getBandNoDataValue(clippedRaster);
    double expectedBandNoDataValue = 0.0;
    double[] actualValues = MapAlgebra.bandAsArray(clippedRaster, 1);
    double[] expectedValues = {
      12.0, 13.0, 14.0, 15.0, 16.0, 0.0, 22.0, 23.0, 24.0, 25.0, 26.0, 27.0, 32.0, 33.0, 34.0, 35.0,
      36.0, 37.0, 0.0, 43.0, 44.0, 45.0, 46.0, 47.0, 0.0, 0.0, 54.0, 55.0, 56.0, 0.0, 0.0, 0.0,
      64.0, 65.0, 0.0, 0.0
    };

    assertEquals(expectedBandNoDataValue, bandNoDataValue, FP_TOLERANCE);
    assertArrayEquals(expectedValues, actualValues, 0.0);
  }

  @Test
  public void testClipWithClippedGeometryWithHole()
      throws FactoryException, TransformException, ParseException, IOException {
    GridCoverage2D raster =
        rasterFromGeoTiff(resourceFolder + "rasterization/test_rasterization.tiff");
    String polygon =
        "POLYGON ((-116.974798 27.410563, -113.10645 25.244469, -110.249147 27.566499, -110.205189 28.420171, -111.392068 29.036741, -109.28206 29.420242, -107.831429 28.49744, -108.446848 27.566499, -107.391844 25.720509, -102.995994 24.08636, -99.479314 27.722214, -112.183321 32.063743, -116.974798 27.410563))";
    Geometry geom = Constructors.geomFromWKT(polygon, 4326);
    GridCoverage2D clippedRaster = RasterBandEditors.clip(raster, 1, geom, true, 0, true);

    double bandNoDataValue = RasterBandAccessors.getBandNoDataValue(clippedRaster);
    double expectedBandNoDataValue = 0.0;
    double[] actualValues = MapAlgebra.bandAsArray(clippedRaster, 1);
    // The allTouched boundary now selects pixel (row 1, col 5) -> value 56, which the geometry
    // edge crosses; this matches GDAL/rasterio all_touched=True on this raster and geometry.
    double[] expectedValues = {
      0.0, 42.0, 43.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 51.0, 52.0, 53.0, 54.0, 55.0, 56.0, 0.0,
      0.0, 0.0, 0.0, 61.0, 62.0, 63.0, 64.0, 65.0, 66.0, 67.0, 68.0, 0.0, 0.0, 71.0, 72.0, 73.0,
      74.0, 75.0, 76.0, 77.0, 78.0, 79.0, 80.0, 81.0, 82.0, 83.0, 84.0, 0.0, 86.0, 87.0, 88.0, 89.0,
      90.0, 91.0, 92.0, 93.0, 94.0, 0.0, 96.0, 97.0, 98.0, 99.0, 100.0
    };

    assertEquals(expectedBandNoDataValue, bandNoDataValue, FP_TOLERANCE);
    assertArrayEquals(expectedValues, actualValues, 0.0);

    // Test for bottom-up raster
    GridCoverage2D raster_bottom_up = flipVerticallyPixelSpace(raster);
    clippedRaster = RasterBandEditors.clip(raster_bottom_up, 1, geom, true, 0, true);

    bandNoDataValue = RasterBandAccessors.getBandNoDataValue(clippedRaster);
    expectedBandNoDataValue = 0.0;
    actualValues = MapAlgebra.bandAsArray(clippedRaster, 1);
    expectedValues =
        new double[] {
          91.0, 92.0, 93.0, 94.0, 0.0, 96.0, 97.0, 98.0, 99.0, 100.0, 81.0, 82.0, 83.0, 84.0, 0.0,
          86.0, 87.0, 88.0, 89.0, 90.0, 71.0, 72.0, 73.0, 74.0, 75.0, 76.0, 77.0, 78.0, 79.0, 80.0,
          61.0, 62.0, 63.0, 64.0, 65.0, 66.0, 67.0, 68.0, 0.0, 0.0, 51.0, 52.0, 53.0, 54.0, 55.0,
          56.0, 0.0, 0.0, 0.0, 0.0, 0.0, 42.0, 43.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0
        };

    assertEquals(expectedBandNoDataValue, bandNoDataValue, FP_TOLERANCE);
    assertArrayEquals(expectedValues, actualValues, 0.0);
  }

  @Test
  public void testClip()
      throws IOException, FactoryException, TransformException, ParseException,
          ClassNotFoundException {
    GridCoverage2D raster =
        rasterFromGeoTiff(resourceFolder + "raster_geotiff_color/FAA_UTM18N_NAD83.tif");
    GridCoverage2D raster_bottom_up = flipVerticallyPixelSpace(raster);

    String polygon =
        "POLYGON ((236722 4204770, 243900 4204770, 243900 4197590, 221170 4197590, 236722 4204770))";
    Geometry geom = Constructors.geomFromWKT(polygon, RasterAccessors.srid(raster));

    // Testing red band without crop
    GridCoverage2D clippedRaster = RasterBandEditors.clip(raster, 1, geom, false, 200, false);

    double[] clippedMetadata = RasterAccessors.metadata(clippedRaster);
    double[] originalMetadata = RasterAccessors.metadata(raster);
    assertArrayEquals(
        Arrays.stream(originalMetadata, 0, 9).toArray(),
        Arrays.stream(clippedMetadata, 0, 9).toArray(),
        0.01d);

    assertEquals(1, clippedMetadata[9], FP_TOLERANCE);

    String actual = String.valueOf(clippedRaster.getSampleDimensions()[0]);
    String expected =
        "RenderedSampleDimension(\"RED_BAND\":[200.0 ... 200.0])\n  ‣ Category(\"No data\":[200...200])\n";
    assertEquals(expected, actual);

    List<Geometry> points = new ArrayList<>();
    points.add(Constructors.geomFromWKT("POINT(223802 4.21769e+06)", 26918));
    points.add(Constructors.geomFromWKT("POINT(224759 4.20453e+06)", 26918));
    points.add(Constructors.geomFromWKT("POINT(237201 4.20429e+06)", 26918));
    points.add(Constructors.geomFromWKT("POINT(237919 4.20357e+06)", 26918));
    points.add(Constructors.geomFromWKT("POINT(254668 4.21769e+06)", 26918));
    Double[] actualValues = PixelFunctions.values(clippedRaster, points, 1).toArray(new Double[0]);
    Double[] expectedValues = new Double[] {null, null, 0.0, 0.0, null};
    assertTrue(Arrays.equals(expectedValues, actualValues));

    // Testing green band with crop
    GridCoverage2D croppedRaster = RasterBandEditors.clip(raster, 2, geom, false, 200, true);

    assertEquals(0, croppedRaster.getRenderedImage().getMinX());
    assertEquals(0, croppedRaster.getRenderedImage().getMinY());
    GridCoverage2D croppedRaster2 = Serde.deserialize(Serde.serialize(croppedRaster));
    assertSameCoverage(croppedRaster, croppedRaster2);
    points = new ArrayList<>();
    points.add(Constructors.geomFromWKT("POINT(236842 4.20465e+06)", 26918));
    points.add(Constructors.geomFromWKT("POINT(236961 4.20453e+06)", 26918));
    points.add(Constructors.geomFromWKT("POINT(237201 4.20429e+06)", 26918));
    points.add(Constructors.geomFromWKT("POINT(237919 4.20357e+06)", 26918));
    points.add(Constructors.geomFromWKT("POINT(223802 4.20465e+06)", 26918));

    actual = String.valueOf(croppedRaster.getSampleDimensions()[0]);
    expected =
        "RenderedSampleDimension(\"GREEN_BAND\":[200.0 ... 200.0])\n"
            + "  ‣ Category(\"No data\":[200...200])\n";
    assertEquals(expected, actual);

    double[] croppedMetadata = RasterAccessors.metadata(clippedRaster);
    originalMetadata = RasterAccessors.metadata(raster);
    assertArrayEquals(
        Arrays.stream(originalMetadata, 0, 9).toArray(),
        Arrays.stream(croppedMetadata, 0, 9).toArray(),
        0.01d);

    assertEquals(1, croppedMetadata[9], FP_TOLERANCE);

    actualValues = PixelFunctions.values(croppedRaster, points, 1).toArray(new Double[0]);
    expectedValues = new Double[] {85.0, 85.0, 127.0, 212.0, null};
    assertArrayEquals(expectedValues, actualValues);

    // Test for bottom-up raster
    // Testing red band without crop
    clippedRaster = RasterBandEditors.clip(raster_bottom_up, 1, geom, false, 200, false);

    clippedMetadata = RasterAccessors.metadata(clippedRaster);
    originalMetadata = RasterAccessors.metadata(raster_bottom_up);
    assertArrayEquals(
        Arrays.stream(originalMetadata, 0, 9).toArray(),
        Arrays.stream(clippedMetadata, 0, 9).toArray(),
        0.01d);
    assertEquals(1, clippedMetadata[9], FP_TOLERANCE);
    actual = String.valueOf(clippedRaster.getSampleDimensions()[0]);
    expected =
        "RenderedSampleDimension(\"RED_BAND\":[200.0 ... 200.0])\n  ‣ Category(\"No data\":[200...200])\n";
    assertEquals(expected, actual);

    points = new ArrayList<>();
    points.add(Constructors.geomFromWKT("POINT(223802 4.21769e+06)", 26918));
    points.add(Constructors.geomFromWKT("POINT(224759 4.20453e+06)", 26918));
    points.add(Constructors.geomFromWKT("POINT(237201 4.20429e+06)", 26918));
    points.add(Constructors.geomFromWKT("POINT(237919 4.20357e+06)", 26918));
    points.add(Constructors.geomFromWKT("POINT(254668 4.21769e+06)", 26918));

    actualValues = PixelFunctions.values(clippedRaster, points, 1).toArray(new Double[0]);
    expectedValues = new Double[] {null, null, 0.0, 0.0, null};
    assertTrue(Arrays.equals(expectedValues, actualValues));

    // Testing green band with crop
    croppedRaster = RasterBandEditors.clip(raster_bottom_up, 2, geom, false, 200, true);
    assertEquals(0, croppedRaster.getRenderedImage().getMinX());
    assertEquals(0, croppedRaster.getRenderedImage().getMinY());
    croppedRaster2 = Serde.deserialize(Serde.serialize(croppedRaster));
    assertSameCoverage(croppedRaster, croppedRaster2);

    points = new ArrayList<>();
    points.add(Constructors.geomFromWKT("POINT(236842 4.20465e+06)", 26918));
    points.add(Constructors.geomFromWKT("POINT(236961 4.20453e+06)", 26918));
    points.add(Constructors.geomFromWKT("POINT(237201 4.20429e+06)", 26918));
    points.add(Constructors.geomFromWKT("POINT(237919 4.20357e+06)", 26918));
    points.add(Constructors.geomFromWKT("POINT(223802 4.20465e+06)", 26918));

    actual = String.valueOf(croppedRaster.getSampleDimensions()[0]);
    expected =
        "RenderedSampleDimension(\"GREEN_BAND\":[200.0 ... 200.0])\n"
            + "  ‣ Category(\"No data\":[200...200])\n";
    assertEquals(expected, actual);
  }

  @Test
  public void testClipLenient()
      throws FactoryException, IOException, ParseException, TransformException {
    GridCoverage2D raster =
        rasterFromGeoTiff(resourceFolder + "raster_geotiff_color/FAA_UTM18N_NAD83.tif");
    GridCoverage2D raster_bottom_up = flipVerticallyPixelSpace(raster);

    // Construct a polygon that does not intersect with the raster
    Geometry nonIntersectingGeom =
        Constructors.geomFromWKT(
            "POLYGON ((-78.22106647832458748 37.76411511479908967, -78.20183062098976734 37.72863564460374874, -78.18088490966962922 37.76753482276972562, -78.22106647832458748 37.76411511479908967))",
            0);

    // Throws an exception in non-lenient mode
    // Throws "Geometry does not intersect Raster." instead - emitted by Rasterization.rasterize()
    // Should Rasterization.rasterize() have a lenient mode as well?
    assertThrows(
        IllegalArgumentException.class,
        () -> RasterBandEditors.clip(raster, 1, nonIntersectingGeom, false, 200, false, false));

    // Returns null in lenient mode
    GridCoverage2D result =
        RasterBandEditors.clip(raster, 1, nonIntersectingGeom, false, 200, false);
    assertNull(result);
    raster.dispose(true);

    // Test for bottom-up raster
    assertThrows(
        IllegalArgumentException.class,
        () ->
            RasterBandEditors.clip(
                raster_bottom_up, 1, nonIntersectingGeom, false, 200, false, false));

    result = RasterBandEditors.clip(raster_bottom_up, 1, nonIntersectingGeom, false, 200, false);
    assertNull(result);
    raster_bottom_up.dispose(true);
  }

  @Test
  public void testClipLenientBesideTheCurvedEdgeOfAProjectedRaster()
      throws FactoryException, TransformException, ParseException {
    // The edges of a UTM raster are curved in WGS84, and the quadrilateral through its four
    // corners has straight edges there. A point given in WGS84 between the two is inside that
    // quadrilateral and outside the raster. RS_Clip once tested a geometry in another CRS than
    // the raster's in WGS84 first, so this point passed, and the rasterizer, which works in the
    // raster's CRS, rejected it with an exception that the lenient mode is there to avoid.
    // RS_ZonalStats, which projects the geometry before it tests it, answered null.
    GridCoverage2D raster =
        RasterConstructors.makeEmptyRaster(
            1, "d", 100, 100, 200000, 5100000, 1000, -1000, 0, 0, 32610);
    Geometry beside =
        Constructors.geomFromWKT("POINT (-125.55588033744766 45.12484364516547)", 4326);
    assertFalse(RasterPredicates.rsIntersects(raster, beside));
    Geometry projected = FunctionsGeoTools.transform(beside, "EPSG:4326", "EPSG:32610");
    assertFalse(GeometryFunctions.convexHull(raster).intersects(projected));

    for (boolean crop : new boolean[] {false, true}) {
      assertNull(RasterBandEditors.clip(raster, 1, beside, false, -9999, crop, true));
      IllegalArgumentException rejected =
          assertThrows(
              IllegalArgumentException.class,
              () -> RasterBandEditors.clip(raster, 1, beside, false, -9999, crop, false));
      assertEquals("Geometry does not intersect Raster.", rejected.getMessage());
    }
    assertNull(RasterBandAccessors.getZonalStats(raster, beside, 1, "count", false, false, true));

    // A point inside the raster is clipped as before.
    Geometry inside =
        FunctionsGeoTools.transform(
            Constructors.geomFromWKT("POINT (250500 5050500)", 32610), "EPSG:32610", "EPSG:4326");
    inside.setSRID(4326);
    assertNotNull(RasterBandEditors.clip(raster, 1, inside, false, -9999, false, true));
  }

  @Test
  public void testClipOfATileSelectsWhatTheClipOfItsParentSelects()
      throws FactoryException, TransformException, ParseException {
    // A line of 100 km in UTM zone 10 and a raster in longitude and latitude. RS_Clip moves the
    // two ends of the line into the raster's CRS and selects the pixels on the straight line
    // between them. The line itself is a curve there, 190 m north of that straight line. The
    // raster has pixels of 174 m. Its lower half has the straight line in the middle of its first
    // row and the curve above it, in the upper half. Clipped on its own, the lower half has the
    // pixels it has when the whole raster is clipped.
    Geometry line = Constructors.geomFromWKT("LINESTRING (450000 5000000, 550000 5000000)", 32610);
    double latitude =
        FunctionsGeoTools.transform(line, "EPSG:32610", "EPSG:4326").getCoordinates()[0].y;
    int width = 256;
    double pixel = 0.4 / width;
    double top = latitude + 0.5 * pixel;
    double[] ones = new double[width * 512];
    Arrays.fill(ones, 1);
    GridCoverage2D parent =
        RasterConstructors.makeNonEmptyRaster(
            1,
            "d",
            width,
            512,
            -123.2,
            top + 256 * pixel,
            pixel,
            -pixel,
            0,
            0,
            4326,
            new double[][] {ones});
    GridCoverage2D tile =
        RasterConstructors.makeNonEmptyRaster(
            1,
            "d",
            width,
            256,
            -123.2,
            top,
            pixel,
            -pixel,
            0,
            0,
            4326,
            new double[][] {Arrays.copyOf(ones, width * 256)});

    for (boolean allTouched : new boolean[] {false, true}) {
      GridCoverage2D ofParent =
          RasterBandEditors.clip(parent, 1, line, allTouched, -9999, false, true);
      GridCoverage2D ofTile = RasterBandEditors.clip(tile, 1, line, allTouched, -9999, false, true);
      assertNotNull(ofTile);
      double[] lowerHalf =
          Arrays.copyOfRange(MapAlgebra.bandAsArray(ofParent, 1), width * 256, width * 512);
      assertArrayEquals(lowerHalf, MapAlgebra.bandAsArray(ofTile, 1), 0);
      assertEquals(width, Arrays.stream(lowerHalf).filter(value -> value == 1).count());
    }
  }

  @Test
  public void testClipOfATileWithAGeometryThatReachesFarFromIt()
      throws FactoryException, TransformException, ParseException {
    // A line along the latitude of 45 degrees and a raster of UTM zone 10 with pixels of 10 m.
    // RS_Clip selects the pixels on the straight line between the two ends of the line, in the
    // 18th row from the bottom of the tile. The line itself is a curve there, 175 m south of that
    // straight line: 2 m below the tile, in the one row more that the parent has. A geometry that
    // has this line and reaches Carolina as well, which UTM zone 10 has no coordinates for, selects
    // the same pixels of the tile, whether the tile is clipped on its own or with its parent.
    double ofTheLine =
        FunctionsGeoTools.transform(
                Constructors.geomFromWKT("POINT (-123 45)", 4326), "EPSG:4326", "EPSG:32610")
            .getCoordinate()
            .y;
    int width = 256;
    double pixel = 10;
    double top = ofTheLine + 2 + 256 * pixel;
    double[] ones = new double[width * 257];
    Arrays.fill(ones, 1);
    GridCoverage2D parent =
        RasterConstructors.makeNonEmptyRaster(
            1,
            "d",
            width,
            257,
            500000 - 128 * pixel,
            top,
            pixel,
            -pixel,
            0,
            0,
            32610,
            new double[][] {ones});
    GridCoverage2D tile =
        RasterConstructors.makeNonEmptyRaster(
            1,
            "d",
            width,
            256,
            500000 - 128 * pixel,
            top,
            pixel,
            -pixel,
            0,
            0,
            32610,
            new double[][] {Arrays.copyOf(ones, width * 256)});
    String[] geometries = {
      "LINESTRING (-123.6 45, -122.4 45)",
      "MULTILINESTRING ((-123.6 45, -122.4 45), (-80 35, -79 35.5))",
      "MULTILINESTRING ((-80 35, -79 35.5), (-123.6 45, -122.4 45))",
      "LINESTRING (-123.6 45, -122.4 45, -79 35.5)",
      "LINESTRING (-79 35.5, -123.6 45, -122.4 45)"
    };

    // Spark runs without JVM assertions, and GeoTools then gives a place far from a UTM zone
    // coordinates that mean nothing, where it throws with them.
    boolean skipped = MapProjection.SKIP_SANITY_CHECKS;
    MapProjection.SKIP_SANITY_CHECKS = true;
    try {
      for (String wkt : geometries) {
        Geometry geometry = Constructors.geomFromWKT(wkt, 4326);
        for (boolean allTouched : new boolean[] {false, true}) {
          GridCoverage2D ofParent =
              RasterBandEditors.clip(parent, 1, geometry, allTouched, -9999, false, true);
          GridCoverage2D ofTile =
              RasterBandEditors.clip(tile, 1, geometry, allTouched, -9999, false, true);
          assertNotNull(wkt, ofTile);
          double[] rowsOfTheTile = Arrays.copyOf(MapAlgebra.bandAsArray(ofParent, 1), width * 256);
          assertArrayEquals(wkt, rowsOfTheTile, MapAlgebra.bandAsArray(ofTile, 1), 0);
          assertEquals(wkt, width, Arrays.stream(rowsOfTheTile).filter(v -> v == 1).count());
        }
      }
    } finally {
      MapProjection.SKIP_SANITY_CHECKS = skipped;
    }
  }

  /** How many pixels of a clipped raster of ones were selected. */
  private static long selected(GridCoverage2D clipped) {
    return clipped == null
        ? 0
        : Arrays.stream(MapAlgebra.bandAsArray(clipped, 1)).filter(value -> value == 1).count();
  }

  private static GridCoverage2D rasterOfOnes(
      int width, int height, double upperLeftX, double upperLeftY, double pixel, int srid)
      throws FactoryException {
    double[] ones = new double[width * height];
    Arrays.fill(ones, 1);
    return RasterConstructors.makeNonEmptyRaster(
        1,
        "d",
        width,
        height,
        upperLeftX,
        upperLeftY,
        pixel,
        -pixel,
        0,
        0,
        srid,
        new double[][] {ones});
  }

  @Test
  public void testClipWithAWindowAsWideAsTheWorld()
      throws FactoryException, TransformException, ParseException {
    // Windows in longitude and latitude from 180 degrees west to 180 degrees east, and a tile of
    // 1,500 km in Web Mercator with a tile of its upper half. In Web Mercator such a window is as
    // wide as the world, and RS_Clip selects every pixel of a raster in it. The two longitudes of
    // its corners are the two ends of that world, and are one meridian on the globe: a window is
    // not tested as what is between them on the globe, which is nothing.
    GridCoverage2D tile = rasterOfOnes(100, 100, -13500000, 5500000, 15000, 3857);
    GridCoverage2D upperHalf = rasterOfOnes(100, 50, -13500000, 5500000, 15000, 3857);
    for (String wkt :
        new String[] {
          "POLYGON ((-180 -85, 180 -85, 180 85, -180 85, -180 -85))",
          "POLYGON ((-180 -60, 0 -60, 180 -60, 180 80, 0 80, -180 80, -180 -60))",
          "POLYGON ((-179 -85, 179 -85, 179 85, -179 85, -179 -85))"
        }) {
      Geometry window = Constructors.geomFromWKT(wkt, 4326);
      for (boolean allTouched : new boolean[] {false, true}) {
        assertEquals(
            wkt,
            10000,
            selected(RasterBandEditors.clip(tile, 1, window, allTouched, -9999, false)));
        assertEquals(
            wkt,
            5000,
            selected(RasterBandEditors.clip(upperHalf, 1, window, allTouched, -9999, false)));
      }
    }
    // A line along a parallel around the world selects the row of pixels it is in, in the tile
    // and in its upper half alike.
    Geometry parallel = Constructors.geomFromWKT("LINESTRING (-180 43, 180 43)", 4326);
    GridCoverage2D ofTheTile = RasterBandEditors.clip(tile, 1, parallel, false, -9999, false, true);
    GridCoverage2D ofTheHalf =
        RasterBandEditors.clip(upperHalf, 1, parallel, false, -9999, false, true);
    assertEquals(100, selected(ofTheTile));
    assertArrayEquals(
        Arrays.copyOf(MapAlgebra.bandAsArray(ofTheTile, 1), 5000),
        MapAlgebra.bandAsArray(ofTheHalf, 1),
        0);
  }

  @Test
  public void testClipWithAGeometryTheRastersCrsHasNoPlaceFor()
      throws FactoryException, TransformException, ParseException {
    // A tile of 2.56 km in UTM zone 10. That zone has no coordinates for Ukraine, Georgia in the
    // United States or Arabia. GeoTools reports that only when JVM assertions are enabled, which
    // they are in a test and are not in Spark, where it returns coordinates that mean nothing: the
    // triangle between the three places has the tile inside it there. RS_Clip selects nothing for
    // it. A window from 170 to 60 degrees west has no corner in the zone either, and is around the
    // tile: every pixel is selected.
    GridCoverage2D tile = rasterOfOnes(256, 256, 500000, 4060000, 10, 32610);
    Geometry elsewhere =
        Constructors.geomFromWKT(
            "POLYGON ((38.38 49.18, -82.37 32.24, 42.41 19.39, 38.38 49.18))", 4326);
    Geometry around =
        Constructors.geomFromWKT("POLYGON ((-170 10, -60 10, -60 70, -170 70, -170 10))", 4326);
    boolean skipped = MapProjection.SKIP_SANITY_CHECKS;
    for (boolean skip : new boolean[] {true, skipped}) {
      MapProjection.SKIP_SANITY_CHECKS = skip;
      try {
        for (boolean allTouched : new boolean[] {false, true}) {
          assertNull(RasterBandEditors.clip(tile, 1, elsewhere, allTouched, -9999, false, true));
          assertThrows(
              IllegalArgumentException.class,
              () -> RasterBandEditors.clip(tile, 1, elsewhere, false, -9999, false, false));
        }
        if (skip) {
          assertEquals(
              256 * 256, selected(RasterBandEditors.clip(tile, 1, around, false, -9999, false)));
        }
      } finally {
        MapProjection.SKIP_SANITY_CHECKS = skipped;
      }
    }
  }

  @Test
  public void testClipWithAPolygonBesideOneTheRastersCrsHasNoPlaceFor()
      throws FactoryException, TransformException, ParseException {
    // The tile and the triangle of the test above, and a square in the tile. The triangle has no
    // part where UTM zone 10 has places, so a multipolygon of the two selects what the square
    // selects on its own. It once selected every pixel of the tile.
    GridCoverage2D tile = rasterOfOnes(256, 256, 500000, 4060000, 10, 32610);
    Geometry square =
        FunctionsGeoTools.transform(
            Constructors.geomFromWKT(
                "POLYGON ((499000 4058000, 501000 4058000, 501000 4059000, 499000 4059000, 499000 4058000))",
                32610),
            "EPSG:32610",
            "EPSG:4326");
    square.setSRID(4326);
    Geometry both =
        Constructors.geomFromWKT(
            "MULTIPOLYGON ("
                + square.toText().substring("POLYGON ".length())
                + ", ((38.38 49.18, -82.37 32.24, 42.41 19.39, 38.38 49.18)))",
            4326);
    boolean skipped = MapProjection.SKIP_SANITY_CHECKS;
    for (boolean skip : new boolean[] {true, skipped}) {
      MapProjection.SKIP_SANITY_CHECKS = skip;
      try {
        for (boolean allTouched : new boolean[] {false, true}) {
          double[] ofTheSquare =
              MapAlgebra.bandAsArray(
                  RasterBandEditors.clip(tile, 1, square, allTouched, -9999, false), 1);
          assertArrayEquals(
              ofTheSquare,
              MapAlgebra.bandAsArray(
                  RasterBandEditors.clip(tile, 1, both, allTouched, -9999, false), 1),
              0);
        }
        assertEquals(
            100 * 100, selected(RasterBandEditors.clip(tile, 1, both, false, -9999, false)));
      } finally {
        MapProjection.SKIP_SANITY_CHECKS = skipped;
      }
    }
  }

  @Test
  public void testClipOfTilesWithAPolygonWiderThanTheRastersCrs()
      throws FactoryException, TransformException, ParseException {
    // A coarse outline of Canada and two rasters of UTM zone 10 with pixels of 1 km, one in
    // British Columbia and one north of the zone, where it is 600 km wide. The zone has no places
    // for the vertices east of about 104 degrees west, and the polygon is cut to where it has
    // them. Each tile of 64 by 64 pixels selects what its raster selects in it. Tiles of the
    // northern raster inside the polygon in the zone once had no vertex or side of it and
    // returned null, where the raster selected every pixel of them.
    Geometry canada =
        Constructors.geomFromWKT(
            "POLYGON ((-141 60, -141 69.6, -95 72, -62 82, -60 60, -52 47, -67 45, -83 42, -95 49,"
                + " -123 49, -130 54, -141 60))",
            4326);
    boolean skipped = MapProjection.SKIP_SANITY_CHECKS;
    for (boolean skip : new boolean[] {true, skipped}) {
      MapProjection.SKIP_SANITY_CHECKS = skip;
      try {
        for (double[] corner : new double[][] {{300000, 5900000}, {836000, 8372000}}) {
          GridCoverage2D raster = rasterOfOnes(512, 512, corner[0], corner[1], 1000, 32610);
          GridCoverage2D ofTheRaster =
              RasterBandEditors.clip(raster, 1, canada, false, -9999, false);
          assertTrue(selected(ofTheRaster) > 0);
          double[] band = MapAlgebra.bandAsArray(ofTheRaster, 1);
          for (int row = 0; row < 512; row += 64) {
            for (int column = 0; column < 512; column += 64) {
              GridCoverage2D tile =
                  rasterOfOnes(
                      64, 64, corner[0] + column * 1000, corner[1] - row * 1000, 1000, 32610);
              GridCoverage2D ofTheTile =
                  RasterBandEditors.clip(tile, 1, canada, false, -9999, false);
              double[] inTheRaster = new double[64 * 64];
              for (int r = 0; r < 64; r++) {
                System.arraycopy(band, (row + r) * 512 + column, inTheRaster, r * 64, 64);
              }
              if (ofTheTile == null) {
                assertEquals(
                    "tile " + row + " " + column,
                    0,
                    Arrays.stream(inTheRaster).filter(v -> v == 1).count());
              } else {
                assertArrayEquals(
                    "tile " + row + " " + column,
                    inTheRaster,
                    MapAlgebra.bandAsArray(ofTheTile, 1),
                    0);
              }
            }
          }
        }
      } finally {
        MapProjection.SKIP_SANITY_CHECKS = skipped;
      }
    }
  }

  @Test
  public void testClipWithAPolygonPastTheAntimeridian()
      throws FactoryException, TransformException, ParseException {
    // A polygon from 175 degrees east to 185, and a raster of UTM zone 1 across the antimeridian.
    // A longitude past 180 is the place a turn of longitude away, which UTM zone 1 has: the polygon
    // selects what it selects when its vertices are given in UTM zone 1. With a vertex at 130
    // degrees east as well, which the zone has no place for, the polygon is cut to where the zone
    // has places, around the globe as they are, and keeps its part past 180 degrees.
    GridCoverage2D raster = rasterOfOnes(200, 200, 200000, 6200000, 1000, 32601);
    Geometry polygon =
        Constructors.geomFromWKT("POLYGON ((175 54, 185 54, 185 56.5, 175 56.5, 175 54))", 4326);
    Geometry inTheZone = FunctionsGeoTools.transform(polygon, "EPSG:4326", "EPSG:32601");
    inTheZone.setSRID(32601);
    double[] ofTheZone =
        MapAlgebra.bandAsArray(
            RasterBandEditors.clip(raster, 1, inTheZone, false, -9999, false), 1);
    assertTrue(Arrays.stream(ofTheZone).filter(v -> v == 1).count() > 0);
    Geometry withAFarVertex =
        Constructors.geomFromWKT(
            "POLYGON ((175 54, 185 54, 185 56.5, 175 56.5, 130 55, 175 54))", 4326);
    for (Geometry geometry : new Geometry[] {polygon, withAFarVertex}) {
      assertArrayEquals(
          geometry.toText(),
          ofTheZone,
          MapAlgebra.bandAsArray(
              RasterBandEditors.clip(raster, 1, geometry, false, -9999, false), 1),
          0);
    }
  }

  @Test
  public void testClipWithAProjectedGeometryAcrossTheAntimeridian()
      throws FactoryException, TransformException, ParseException {
    // A track of 80 km in UTM zone 60 from 179.5 degrees east to 179.5 degrees west. Its side is
    // short, and in longitude and latitude it crosses the antimeridian: it selects nothing in
    // Oregon or France, and in UTM zone 1 it selects what it selects when it is given there.
    Geometry track =
        FunctionsGeoTools.transform(
            Constructors.geomFromWKT("LINESTRING (179.5 44, -179.5 44)", 4326),
            "EPSG:4326",
            "EPSG:32660");
    track.setSRID(32660);
    for (int zone : new int[] {32610, 32631}) {
      // Where the straight line from 179.5 degrees east to 179.5 degrees west the other way
      // round would select pixels.
      GridCoverage2D tile = rasterOfOnes(100, 100, 499500, 4931565, 10, zone);
      assertNull(RasterBandEditors.clip(tile, 1, track, false, -9999, false, true));
    }
    GridCoverage2D acrossTheAntimeridian = rasterOfOnes(200, 40, 150000, 4900000, 1000, 32601);
    Geometry inZoneOne = FunctionsGeoTools.transform(track, "EPSG:32660", "EPSG:32601");
    inZoneOne.setSRID(32601);
    double[] ofZoneOne =
        MapAlgebra.bandAsArray(
            RasterBandEditors.clip(acrossTheAntimeridian, 1, inZoneOne, false, -9999, false), 1);
    assertTrue(Arrays.stream(ofZoneOne).filter(v -> v == 1).count() > 0);
    assertArrayEquals(
        ofZoneOne,
        MapAlgebra.bandAsArray(
            RasterBandEditors.clip(acrossTheAntimeridian, 1, track, false, -9999, false), 1),
        0);

    // A Web Mercator polygon from 100 degrees west to 100 degrees east, with sides wider than
    // half of all longitudes. It does not cross the antimeridian: it selects nothing in Oregon
    // and every pixel of a tile in France.
    Geometry wide =
        FunctionsGeoTools.transform(
            Constructors.geomFromWKT("POLYGON ((-100 40, 100 40, 100 50, -100 50, -100 40))", 4326),
            "EPSG:4326",
            "EPSG:3857");
    wide.setSRID(3857);
    GridCoverage2D inOregon = rasterOfOnes(100, 100, 500000, 5000000, 10, 32610);
    GridCoverage2D inFrance = rasterOfOnes(100, 100, 500000, 5000000, 10, 32631);
    assertNull(RasterBandEditors.clip(inOregon, 1, wide, false, -9999, false, true));
    assertEquals(
        100 * 100, selected(RasterBandEditors.clip(inFrance, 1, wide, false, -9999, false)));

    // One from 180 degrees west to 180 degrees east, whose south and north sides start and end on
    // the same meridian: it selects every pixel of both tiles.
    Geometry aroundTheWorld =
        FunctionsGeoTools.transform(
            Constructors.geomFromWKT("POLYGON ((-180 40, 180 40, 180 50, -180 50, -180 40))", 4326),
            "EPSG:4326",
            "EPSG:3857");
    aroundTheWorld.setSRID(3857);
    for (GridCoverage2D tile : new GridCoverage2D[] {inOregon, inFrance}) {
      assertEquals(
          100 * 100,
          selected(RasterBandEditors.clip(tile, 1, aroundTheWorld, false, -9999, false)));
    }
  }

  @Test
  public void testClipWithAProjectedPolygonAroundThePole()
      throws FactoryException, TransformException, ParseException {
    // A polygon of NSIDC's polar stereographic projection around the north pole, with vertices
    // on the latitude of 75 degrees, and two tiles of UTM zone 33 at 15 degrees east. Most of the
    // vertices are far from the zone, and the polygon is cut to where the zone has places, around
    // the pole as it is: it selects every pixel of the tile at 78.5 degrees north, inside it, and
    // nothing of the tile at 70 degrees north, outside it.
    StringBuilder ring = new StringBuilder("POLYGON ((");
    for (int longitude = 0; longitude <= 360; longitude += 15) {
      ring.append(longitude == 360 ? 0 : longitude > 180 ? longitude - 360 : longitude)
          .append(" 75")
          .append(longitude == 360 ? "))" : ", ");
    }
    Geometry aroundThePole =
        FunctionsGeoTools.transform(
            Constructors.geomFromWKT(ring.toString(), 4326), "EPSG:4326", "EPSG:3413");
    aroundThePole.setSRID(3413);
    double north =
        FunctionsGeoTools.transform(
                Constructors.geomFromWKT("POINT (15 78.5)", 4326), "EPSG:4326", "EPSG:32633")
            .getCoordinate()
            .y;
    double south =
        FunctionsGeoTools.transform(
                Constructors.geomFromWKT("POINT (15 70)", 4326), "EPSG:4326", "EPSG:32633")
            .getCoordinate()
            .y;
    GridCoverage2D inside = rasterOfOnes(100, 100, 495000, north + 5000, 100, 32633);
    GridCoverage2D outside = rasterOfOnes(100, 100, 495000, south + 5000, 100, 32633);
    boolean skipped = MapProjection.SKIP_SANITY_CHECKS;
    for (boolean skip : new boolean[] {true, skipped}) {
      MapProjection.SKIP_SANITY_CHECKS = skip;
      try {
        assertEquals(
            100 * 100,
            selected(RasterBandEditors.clip(inside, 1, aroundThePole, false, -9999, false)));
        assertNull(RasterBandEditors.clip(outside, 1, aroundThePole, false, -9999, false, true));
      } finally {
        MapProjection.SKIP_SANITY_CHECKS = skipped;
      }
    }
  }

  @Test
  public void testClipOfCrossingLinesWithAPartTheRastersCrsHasNoPlaceFor()
      throws FactoryException, TransformException, ParseException {
    // Two crossing lines in a tile of UTM zone 10, and the same lines with a segment in Carolina,
    // which the zone has no place for. Only the segment is cut away: the two lines keep their
    // vertices and select the same pixels. Cut with them, they were split where they cross.
    GridCoverage2D tile = rasterOfOnes(32, 32, 500000, 4060000, 10, 32610);
    Geometry lines =
        FunctionsGeoTools.transform(
            Constructors.geomFromWKT(
                "MULTILINESTRING ((500181 4059712, 500190 4059970), (500032 4059694, 500225 4059997))",
                32610),
            "EPSG:32610",
            "EPSG:4326");
    lines.setSRID(4326);
    String text = lines.toText();
    Geometry withCarolina =
        Constructors.geomFromWKT(
            text.substring(0, text.length() - 1) + ", (-80 35, -79 35.5))", 4326);
    boolean skipped = MapProjection.SKIP_SANITY_CHECKS;
    for (boolean skip : new boolean[] {true, skipped}) {
      MapProjection.SKIP_SANITY_CHECKS = skip;
      try {
        for (boolean allTouched : new boolean[] {false, true}) {
          double[] ofTheLines =
              MapAlgebra.bandAsArray(
                  RasterBandEditors.clip(tile, 1, lines, allTouched, -9999, false), 1);
          assertArrayEquals(
              ofTheLines,
              MapAlgebra.bandAsArray(
                  RasterBandEditors.clip(tile, 1, withCarolina, allTouched, -9999, false), 1),
              0);
        }
      } finally {
        MapProjection.SKIP_SANITY_CHECKS = skipped;
      }
    }
  }

  @Test
  public void testClipBurnsAGeometryInTheRastersCrsAsItIs()
      throws FactoryException, ParseException {
    // A geometry without an SRID is in longitude and latitude, as is a raster without a CRS. Such
    // a geometry is burned on a raster in WGS84 as it is, without a copy.
    GridCoverage2D inWGS84 = rasterOfOnes(256, 256, -100, 40, 0.001, 4326);
    GridCoverage2D withoutACrs = rasterOfOnes(256, 256, -100, 40, 0.001, 0);
    for (int srid : new int[] {0, 4326}) {
      Geometry geometry =
          Constructors.geomFromWKT(
              "POLYGON ((-99.9 39.9, -99.8 39.9, -99.8 39.8, -99.9 39.9))", srid);
      assertSame(geometry, Rasterization.inRasterCRS(inWGS84, geometry));
      assertSame(geometry, Rasterization.inRasterCRS(withoutACrs, geometry));
    }
  }

  /** A point of one CRS in another. */
  private static Coordinate moved(double x, double y, int from, int to)
      throws FactoryException, TransformException, ParseException {
    return FunctionsGeoTools.transform(
            Constructors.geomFromWKT("POINT (" + x + " " + y + ")", from),
            "EPSG:" + from,
            "EPSG:" + to)
        .getCoordinate();
  }

  @Test
  public void testClipWithAStraightPolarTrackAndSwath()
      throws FactoryException, TransformException, ParseException {
    // A straight track of 3,000 km in NSIDC's polar stereographic projection, across the parallel
    // of 77.36 degrees north at 15 degrees east, and a swath of 200 km along it. Their ends are
    // far from UTM zone 33, and they are cut to where the zone has places along their sides as
    // they are in their own CRS: the track selects pixels of tiles around its middle and 200 km
    // from it either way, and none of a raster south of it; the swath selects every pixel of those
    // tiles, and none of a tile 300 km towards the pole.
    Coordinate middle = moved(15, 77.36, 4326, 3413);
    double distance = Math.hypot(middle.x, middle.y);
    double alongX = -middle.y / distance;
    double alongY = middle.x / distance;
    double acrossX = middle.x / distance;
    double acrossY = middle.y / distance;
    double half = 1500000;
    double width = 100000;
    Geometry track =
        Constructors.geomFromWKT(
            String.format(
                "LINESTRING (%f %f, %f %f)",
                middle.x - half * alongX,
                middle.y - half * alongY,
                middle.x + half * alongX,
                middle.y + half * alongY),
            3413);
    StringBuilder corners = new StringBuilder();
    double[][] signs = {{-1, -1}, {1, -1}, {1, 1}, {-1, 1}, {-1, -1}};
    for (double[] sign : signs) {
      corners.append(corners.length() == 0 ? "" : ", ");
      corners.append(
          String.format(
              "%f %f",
              middle.x + sign[0] * half * alongX + sign[1] * width * acrossX,
              middle.y + sign[0] * half * alongY + sign[1] * width * acrossY));
    }
    Geometry swath = Constructors.geomFromWKT("POLYGON ((" + corners + "))", 3413);
    Coordinate inTheZone = moved(15, 77.36, 4326, 32633);
    GridCoverage2D south =
        rasterOfOnes(100, 100, inTheZone.x - 50000, inTheZone.y - 1000000, 1000, 32633);
    GridCoverage2D towardsThePole =
        rasterOfOnes(100, 100, inTheZone.x - 5000, inTheZone.y + 305000, 100, 32633);
    boolean skipped = MapProjection.SKIP_SANITY_CHECKS;
    for (boolean skip : new boolean[] {true, skipped}) {
      MapProjection.SKIP_SANITY_CHECKS = skip;
      try {
        // Tiles around the middle and 200 km from it either way along the track.
        for (double along : new double[] {-200000, 0, 200000}) {
          Coordinate onTheTrack =
              moved(middle.x + along * alongX, middle.y + along * alongY, 3413, 32633);
          GridCoverage2D tile =
              rasterOfOnes(100, 100, onTheTrack.x - 5000, onTheTrack.y + 5000, 100, 32633);
          assertTrue(
              "track " + along,
              selected(RasterBandEditors.clip(tile, 1, track, false, -9999, false)) > 0);
          assertEquals(
              "swath " + along,
              100 * 100,
              selected(RasterBandEditors.clip(tile, 1, swath, false, -9999, false)));
        }
        assertNull(RasterBandEditors.clip(south, 1, track, false, -9999, false, true));
        assertNull(RasterBandEditors.clip(towardsThePole, 1, swath, false, -9999, false, true));
      } finally {
        MapProjection.SKIP_SANITY_CHECKS = skipped;
      }
    }
  }

  @Test
  public void testClipWithAGeometryInLongitudeLatitudeAndHeight()
      throws FactoryException, TransformException, ParseException {
    // GPS coordinates in EPSG:4979, with a height. GeoTools moves them into a raster's CRS, and
    // has no way back from longitude and latitude alone: they select what the same coordinates
    // in EPSG:4326 select.
    GridCoverage2D tile = rasterOfOnes(256, 256, 500000, 4060000, 10, 32610);
    GridCoverage2D far = rasterOfOnes(256, 256, 500000, 5060000, 10, 32610);
    Coordinate p = moved(500500, 4059500, 32610, 4326);
    Coordinate q = moved(501500, 4059000, 32610, 4326);
    Coordinate s = moved(501000, 4058500, 32610, 4326);
    String[] wkts = {
      String.format("POINT Z (%s %s 120)", p.x, p.y),
      String.format("LINESTRING Z (%s %s 120, %s %s 130)", p.x, p.y, q.x, q.y),
      String.format(
          "POLYGON Z ((%s %s 120, %s %s 130, %s %s 125, %s %s 120))",
          p.x, p.y, q.x, q.y, s.x, s.y, p.x, p.y)
    };
    for (String wkt : wkts) {
      Geometry gps = Constructors.geomFromWKT(wkt, 4979);
      for (boolean allTouched : new boolean[] {false, true}) {
        double[] inLonLat =
            MapAlgebra.bandAsArray(
                RasterBandEditors.clip(
                    tile, 1, Constructors.geomFromWKT(wkt, 4326), allTouched, -9999, false),
                1);
        assertTrue(wkt, Arrays.stream(inLonLat).filter(v -> v == 1).count() > 0);
        assertArrayEquals(
            wkt,
            inLonLat,
            MapAlgebra.bandAsArray(
                RasterBandEditors.clip(tile, 1, gps, allTouched, -9999, false), 1),
            0);
      }
      assertNull(wkt, RasterBandEditors.clip(far, 1, gps, false, -9999, false, true));
    }
  }

  @Test
  public void testClipOfATrackThatCrossesItselfAndGoesOnFarAway()
      throws FactoryException, TransformException, ParseException {
    // A track that crosses itself in a tile of UTM zone 10 and leaves it to the east, and the same
    // track going on to Carolina, which the zone has no place for. Only the side to Carolina is
    // cut: the track keeps its vertices in the zone, is not split where it crosses itself, and
    // selects the same pixels of the tile.
    GridCoverage2D tile = rasterOfOnes(32, 32, 500000, 4060000, 10, 32610);
    double[][] vertices = {
      {500050, 4059700},
      {500250, 4059950},
      {500250, 4059700},
      {500050, 4059950},
      {500120, 4059760},
      {501000, 4059840}
    };
    StringBuilder track = new StringBuilder();
    for (double[] vertex : vertices) {
      Coordinate c = moved(vertex[0], vertex[1], 32610, 4326);
      track.append(track.length() == 0 ? "" : ", ").append(c.x).append(' ').append(c.y);
    }
    Geometry alone = Constructors.geomFromWKT("LINESTRING (" + track + ")", 4326);
    Geometry onToCarolina = Constructors.geomFromWKT("LINESTRING (" + track + ", -80 35)", 4326);
    assertFalse(alone.isSimple());
    boolean skipped = MapProjection.SKIP_SANITY_CHECKS;
    for (boolean skip : new boolean[] {true, skipped}) {
      MapProjection.SKIP_SANITY_CHECKS = skip;
      try {
        for (boolean allTouched : new boolean[] {false, true}) {
          double[] ofTheTrack =
              MapAlgebra.bandAsArray(
                  RasterBandEditors.clip(tile, 1, alone, allTouched, -9999, false), 1);
          assertArrayEquals(
              ofTheTrack,
              MapAlgebra.bandAsArray(
                  RasterBandEditors.clip(tile, 1, onToCarolina, allTouched, -9999, false), 1),
              0);
        }
      } finally {
        MapProjection.SKIP_SANITY_CHECKS = skipped;
      }
    }
  }

  @Test
  public void testClipNearTheHorizonOfAProjection()
      throws FactoryException, ParseException, TransformException {
    // A tile of an orthographic projection centred at 0.5 degrees east, next to its horizon at
    // 90.5 degrees east. A point at 90.2 degrees east and a line from there to 90.4 are places of
    // the projection, in a cell of one degree that is not all of them: they select pixels.
    GridCoverage2D tile =
        RasterEditors.setCrs(
            rasterOfOnes(100, 100, 6370000, 5000, 100, 32610),
            "+proj=ortho +lat_0=0 +lon_0=0.5 +x_0=0 +y_0=0 +datum=WGS84 +units=m +no_defs");
    Geometry point = Constructors.geomFromWKT("POINT (90.2 0.01)", 4326);
    Geometry line = Constructors.geomFromWKT("LINESTRING (90.2 0.01, 90.4 0.02)", 4326);
    assertEquals(1, selected(RasterBandEditors.clip(tile, 1, point, false, -9999, false)));
    assertTrue(selected(RasterBandEditors.clip(tile, 1, line, false, -9999, false)) > 1);
  }

  @Test
  public void testClipWithAProjectedPolygonWithAHoleAcrossTheAntimeridian()
      throws FactoryException, TransformException, ParseException {
    // A polygon of NSIDC's polar stereographic projection from 170 degrees east to 170 degrees
    // west with a hole across the antimeridian, written from each vertex of the hole, and tiles
    // of UTM zone 1 in the polygon and in the hole. The hole is where it is, whichever vertex it
    // starts from.
    String shell = "170 66, 180 66, -170 66, -170 74, 180 74, 170 74, 170 66";
    String[] hole = {"175 69", "-175 69", "-175 71", "175 71"};
    Coordinate inThePolygon = moved(180, 67.5, 4326, 32601);
    Coordinate inTheHole = moved(180, 70, 4326, 32601);
    GridCoverage2D polygonTile =
        rasterOfOnes(100, 100, inThePolygon.x - 5000, inThePolygon.y + 5000, 100, 32601);
    GridCoverage2D holeTile =
        rasterOfOnes(100, 100, inTheHole.x - 5000, inTheHole.y + 5000, 100, 32601);
    for (int start = 0; start < hole.length; start++) {
      StringBuilder ring = new StringBuilder();
      for (int i = 0; i <= hole.length; i++) {
        ring.append(i == 0 ? "" : ", ").append(hole[(start + i) % hole.length]);
      }
      Geometry polar =
          FunctionsGeoTools.transform(
              Constructors.geomFromWKT("POLYGON ((" + shell + "), (" + ring + "))", 4326),
              "EPSG:4326",
              "EPSG:3413");
      polar.setSRID(3413);
      for (boolean allTouched : new boolean[] {false, true}) {
        assertEquals(
            ring.toString(),
            100 * 100,
            selected(RasterBandEditors.clip(polygonTile, 1, polar, allTouched, -9999, false)));
        assertNull(
            ring.toString(),
            RasterBandEditors.clip(holeTile, 1, polar, allTouched, -9999, false, true));
      }
    }
  }

  @Test
  public void testClipWithPointsAroundTheWorld()
      throws FactoryException, TransformException, ParseException {
    // Points all over the world and one in a tile of UTM zone 10: the one selects its pixel, and
    // the others, which the zone mostly has no place for, nothing.
    GridCoverage2D tile = rasterOfOnes(256, 256, 500000, 4060000, 10, 32610);
    Coordinate inTheTile = moved(500505, 4059505, 32610, 4326);
    java.util.Random random = new java.util.Random(256);
    StringBuilder points = new StringBuilder(inTheTile.x + " " + inTheTile.y);
    for (int i = 0; i < 255; i++) {
      points
          .append(", ")
          .append(random.nextDouble() * 360 - 180)
          .append(' ')
          .append(random.nextDouble() * 160 - 80);
    }
    Geometry observations = Constructors.geomFromWKT("MULTIPOINT (" + points + ")", 4326);
    assertEquals(1, selected(RasterBandEditors.clip(tile, 1, observations, false, -9999, false)));
  }

  @Test
  public void testClipOfALineWithAVertexOnItFarAway()
      throws FactoryException, TransformException, ParseException {
    // A line along the parallel of 49 degrees north from 123.05 to 95.2 degrees west, and the same
    // line with one more vertex on it at 100 degrees west, which UTM zone 10 has no place for.
    // Tiles of 10 m around the parallel near 122.75 degrees west: the vertex far away changes no
    // pixel of them.
    Geometry line = Constructors.geomFromWKT("LINESTRING (-123.05 49, -95.2 49)", 4326);
    Geometry withAVertex =
        Constructors.geomFromWKT("LINESTRING (-123.05 49, -100 49, -95.2 49)", 4326);
    for (int k = 0; k < 8; k++) {
      Coordinate onTheParallel = moved(-122.75 + k * 0.014, 49, 4326, 32610);
      GridCoverage2D tile =
          rasterOfOnes(
              100,
              100,
              Math.floor(onTheParallel.x / 10) * 10 - 500,
              Math.floor(onTheParallel.y / 10) * 10 + 500,
              10,
              32610);
      for (boolean allTouched : new boolean[] {false, true}) {
        double[] ofTheLine =
            MapAlgebra.bandAsArray(
                RasterBandEditors.clip(tile, 1, line, allTouched, -9999, false), 1);
        assertEquals(
            100, Arrays.stream(ofTheLine).filter(v -> v == 1).count(), allTouched ? 50 : 0);
        assertArrayEquals(
            ofTheLine,
            MapAlgebra.bandAsArray(
                RasterBandEditors.clip(tile, 1, withAVertex, allTouched, -9999, false), 1),
            0);
      }
    }
  }

  @Test
  public void testClipOfALineFollowsItsSideWithinAFractionOfAPixel()
      throws FactoryException, TransformException, ParseException {
    // The line along the parallel of 49 degrees north leaves UTM zone 10, and its part in the zone
    // follows the parallel. On a raster of 1 m pixels, it is within a sixteenth of a pixel of the
    // parallel, where a straight side between points a quarter of a degree apart was 5 m away.
    Geometry line = Constructors.geomFromWKT("LINESTRING (-123.05 49, -95.2 49)", 4326);
    Coordinate near = moved(-122.75, 49, 4326, 32610);
    GridCoverage2D raster =
        rasterOfOnes(1000, 100, Math.floor(near.x) - 500, Math.floor(near.y) + 50, 1, 32610);
    Geometry burned = Rasterization.inRasterCRS(raster, line);
    for (double longitude = -122.754; longitude <= -122.746; longitude += 0.001) {
      Coordinate onTheParallel = moved(longitude, 49, 4326, 32610);
      Geometry across =
          Constructors.geomFromWKT(
              String.format(
                  "LINESTRING (%s %s, %s %s)",
                  onTheParallel.x, onTheParallel.y - 100, onTheParallel.x, onTheParallel.y + 100),
              32610);
      Coordinate onTheLine = burned.intersection(across).getCoordinate();
      assertEquals(String.valueOf(longitude), onTheParallel.y, onTheLine.y, 1.0 / 16);
    }
  }

  @Test
  public void testClipOfALineIsWithinAFractionOfAPixelAlongAWholePiece()
      throws FactoryException, TransformException, ParseException {
    // The line along the parallel of 45 degrees north from 123.126 to 70 degrees west leaves UTM
    // zone 10. A piece of it from its start to 123 degrees west has the line of the grid at 123.125
    // degrees west between its ends, a thousandth of a degree from its start, where the straight
    // side is close to the parallel. On 1 m pixels along that piece, the line burned is within a
    // sixteenth of a pixel of the parallel.
    Geometry line = Constructors.geomFromWKT("LINESTRING (-123.126 45, -70 45)", 4326);
    Coordinate near = moved(-123.063, 45, 4326, 32610);
    GridCoverage2D raster =
        rasterOfOnes(1000, 100, Math.floor(near.x) - 500, Math.floor(near.y) + 50, 1, 32610);
    Geometry burned = Rasterization.inRasterCRS(raster, line);
    for (double longitude = -123.12; longitude <= -123.005; longitude += 0.005) {
      Coordinate onTheParallel = moved(longitude, 45, 4326, 32610);
      Geometry across =
          Constructors.geomFromWKT(
              String.format(
                  "LINESTRING (%s %s, %s %s)",
                  onTheParallel.x, onTheParallel.y - 100, onTheParallel.x, onTheParallel.y + 100),
              32610);
      Coordinate onTheLine = burned.intersection(across).getCoordinate();
      assertEquals(String.valueOf(longitude), onTheParallel.y, onTheLine.y, 1.0 / 16);
    }
  }

  @Test
  public void testClipAcrossTheHorizonOfAnObliqueProjection()
      throws FactoryException, TransformException, ParseException {
    // An orthographic projection centred at 0.5 degrees east and 30 degrees north, whose horizon in
    // longitude and latitude bends away from its centre from 90 degrees of longitude away. A
    // rectangle of 2 by 4 degrees across the horizon at each degree from 90.5 to 100.5 degrees of
    // longitude away, on either side, is cut where the projection has places, and selects pixels
    // of a tile of 1 km pixels a degree and a half inside the horizon.
    String ortho = "+proj=ortho +lat_0=30 +lon_0=0.5 +x_0=0 +y_0=0 +datum=WGS84 +units=m +no_defs";
    MathTransform into =
        CRS.findMathTransform(
            DefaultGeographicCRS.WGS84,
            RasterEditors.setCrs(rasterOfOnes(1, 1, 0, 0, 1, 32610), ortho)
                .getCoordinateReferenceSystem(),
            true);
    for (double away = 90.5; away <= 100.5; away++) {
      for (int side : new int[] {-1, 1}) {
        double longitude = 0.5 + side * away;
        double horizon = Math.toDegrees(Math.atan(-Math.sqrt(3) * Math.cos(Math.toRadians(away))));
        Geometry rectangle =
            Constructors.geomFromWKT(
                String.format(
                    "POLYGON ((%s %s, %s %s, %s %s, %s %s, %s %s))",
                    longitude - 1,
                    horizon - 1.5,
                    longitude + 1,
                    horizon - 1.5,
                    longitude + 1,
                    horizon + 2.5,
                    longitude - 1,
                    horizon + 2.5,
                    longitude - 1,
                    horizon - 1.5),
                4326);
        double[] inside = {longitude, horizon + 1.5};
        into.transform(inside, 0, inside, 0, 1);
        GridCoverage2D tile =
            RasterEditors.setCrs(
                rasterOfOnes(20, 20, inside[0] - 10000, inside[1] + 10000, 1000, 32610), ortho);
        assertTrue(
            String.valueOf(longitude),
            selected(RasterBandEditors.clip(tile, 1, rectangle, false, -9999, false)) > 0);
      }
    }
  }

  @Test
  public void testClipNearAPoleOnTheHorizonOfAProjection()
      throws FactoryException, TransformException, ParseException {
    // An orthographic projection centred on the equator, whose horizon goes through both poles
    // along the meridians of 89.75 degrees west and 90.25 degrees east. A rectangle near each
    // pole, from a fifth of a degree of longitude beyond the horizon to a degree inside it,
    // between 89.9375 and 89.9583 degrees of latitude, is cut where the projection has places,
    // and keeps its part inside the horizon.
    GridCoverage2D raster =
        RasterEditors.setCrs(
            rasterOfOnes(1, 1, 0, 0, 1, 32610),
            "+proj=ortho +lat_0=0 +lon_0=0.25 +x_0=0 +y_0=0 +datum=WGS84 +units=m +no_defs");
    for (double horizon : new double[] {-89.75, 90.25}) {
      for (int pole : new int[] {-1, 1}) {
        double inward = horizon < 0 ? 1 : -1;
        double west = Math.min(horizon - 0.2 * inward, horizon + inward);
        double east = Math.max(horizon - 0.2 * inward, horizon + inward);
        double south = Math.min(pole * 89.9375, pole * 89.9583);
        double north = Math.max(pole * 89.9375, pole * 89.9583);
        Geometry rectangle =
            Constructors.geomFromWKT(
                String.format(
                    "POLYGON ((%s %s, %s %s, %s %s, %s %s, %s %s))",
                    west, south, east, south, east, north, west, north, west, south),
                4326);
        assertFalse(rectangle.toText(), Rasterization.inRasterCRS(raster, rectangle).isEmpty());
      }
    }
  }

  @Test
  public void testClipWithAProjectedPolygonAroundThePoleFromEachVertex()
      throws FactoryException, TransformException, ParseException {
    // A square of NSIDC's polar stereographic projection around the north pole, without a hole,
    // written from each of its vertices, and tiles of 400 pixels in it at 78 degrees north in UTM
    // zone 33, at 75 degrees north in UTM zone 10 and at 80 degrees north in UTM zone 60.
    String[] square = {
      "-2000000 -2000000", "2000000 -2000000", "2000000 2000000", "-2000000 2000000"
    };
    Coordinate at78 = moved(15, 78, 4326, 32633);
    Coordinate at75 = moved(-123, 75, 4326, 32610);
    Coordinate at80 = moved(177, 80, 4326, 32660);
    GridCoverage2D[] tiles = {
      rasterOfOnes(20, 20, at78.x - 1000, at78.y + 1000, 100, 32633),
      rasterOfOnes(20, 20, at75.x - 1000, at75.y + 1000, 100, 32610),
      rasterOfOnes(20, 20, at80.x - 1000, at80.y + 1000, 100, 32660)
    };
    for (int start = 0; start < square.length; start++) {
      StringBuilder ring = new StringBuilder();
      for (int i = 0; i <= square.length; i++) {
        ring.append(i == 0 ? "" : ", ").append(square[(start + i) % square.length]);
      }
      Geometry polygon = Constructors.geomFromWKT("POLYGON ((" + ring + "))", 3413);
      for (GridCoverage2D tile : tiles) {
        assertEquals(
            ring.toString(),
            400,
            selected(RasterBandEditors.clip(tile, 1, polygon, false, -9999, false)));
      }
    }
  }

  @Test
  public void testClipOfAPolygonAcrossTheHorizonOfAProjection()
      throws FactoryException, ParseException, TransformException {
    // A tile of 5 m pixels of the orthographic projection, just inside its horizon at 90.5
    // degrees east. A rectangle from 90.1 to 90.4 degrees east selects pixels of it; the same
    // rectangle up to 92 degrees east, across the horizon, is cut where the projection has places
    // and selects those pixels as well, and the ones east of them.
    double x = 6378137 * Math.sin(Math.toRadians(89.75));
    GridCoverage2D tile =
        RasterEditors.setCrs(
            rasterOfOnes(100, 100, Math.floor(x) - 250, 250, 5, 32610),
            "+proj=ortho +lat_0=0 +lon_0=0.5 +x_0=0 +y_0=0 +datum=WGS84 +units=m +no_defs");
    Geometry inside =
        Constructors.geomFromWKT(
            "POLYGON ((90.1 -0.01, 90.4 -0.01, 90.4 0.01, 90.1 0.01, 90.1 -0.01))", 4326);
    Geometry across =
        Constructors.geomFromWKT(
            "POLYGON ((90.1 -0.01, 92 -0.01, 92 0.01, 90.1 0.01, 90.1 -0.01))", 4326);
    double[] ofInside =
        MapAlgebra.bandAsArray(RasterBandEditors.clip(tile, 1, inside, false, -9999, false), 1);
    double[] ofAcross =
        MapAlgebra.bandAsArray(RasterBandEditors.clip(tile, 1, across, false, -9999, false), 1);
    long selectedInside = 0;
    for (int i = 0; i < ofInside.length; i++) {
      if (ofInside[i] == 1) {
        selectedInside++;
        assertEquals(1, ofAcross[i], 0);
      }
    }
    assertTrue(selectedInside > 0);
    assertTrue(Arrays.stream(ofAcross).filter(v -> v == 1).count() > selectedInside);
  }

  @Test
  public void testClipWithAProjectedPolygonAndHoleAroundThePole()
      throws FactoryException, TransformException, ParseException {
    // A square of NSIDC's polar stereographic projection around the north pole, with a square hole
    // around the pole as well, written from each vertex of the hole, and tiles of UTM zone 33 at 78
    // degrees north, in the polygon, and at 88 degrees north, in the hole, and one in Oregon.
    String shell = "-2000000 -2000000, 2000000 -2000000, 2000000 2000000, -2000000 2000000";
    String[] hole = {"-500000 -500000", "500000 -500000", "500000 500000", "-500000 500000"};
    Coordinate at78 = moved(15, 78, 4326, 32633);
    Coordinate at88 = moved(15, 88, 4326, 32633);
    GridCoverage2D inThePolygon = rasterOfOnes(8, 8, at78.x - 400, at78.y + 400, 100, 32633);
    GridCoverage2D inTheHole = rasterOfOnes(8, 8, at88.x - 400, at88.y + 400, 100, 32633);
    GridCoverage2D inOregon = rasterOfOnes(8, 8, 500000, 5000000, 100, 32610);
    for (int start = 0; start < hole.length; start++) {
      StringBuilder ring = new StringBuilder();
      for (int i = 0; i <= hole.length; i++) {
        ring.append(i == 0 ? "" : ", ").append(hole[(start + i) % hole.length]);
      }
      Geometry polygon =
          Constructors.geomFromWKT(
              "POLYGON ((" + shell + ", -2000000 -2000000), (" + ring + "))", 3413);
      assertEquals(
          ring.toString(),
          64,
          selected(RasterBandEditors.clip(inThePolygon, 1, polygon, false, -9999, false)));
      assertNull(
          ring.toString(),
          RasterBandEditors.clip(inTheHole, 1, polygon, false, -9999, false, true));
      assertNull(
          ring.toString(), RasterBandEditors.clip(inOregon, 1, polygon, false, -9999, false, true));
    }
  }

  @Test
  public void testClipWithAProjectedPolygonAroundAPoleWithASlot()
      throws FactoryException, TransformException, ParseException {
    // Squares of NSIDC's polar stereographic projections around the north pole and the south
    // pole, with a slot 400 km wide from a side to 500 km from the pole, written from each vertex.
    // The slot's sides reach 1,000 km out of the square, to its points farthest from the pole, and
    // the meridians of those points and of the vertices beside them cross the slot's end on their
    // way to the pole. Tiles of UTM in the slot select nothing, and tiles beside it and beyond its
    // end every pixel.
    String[] square = {
      "-2000000 -2000000", "-400000 -2000000", "-200000 -3000000", "-200000 -500000",
      "200000 -500000", "200000 -3000000", "400000 -2000000", "2000000 -2000000",
      "2000000 2000000", "-2000000 2000000"
    };
    int[] crs = {3413, 3031};
    // Of each pole, where the tiles are: two in the slot, then two in the polygon.
    double[][][] places = {
      {{-60, 84}, {-30, 84}, {-60, 80}, {-45, 87}},
      {{-165, -84}, {165, -84}, {-165, -80}, {177, -87}}
    };
    for (int pole = 0; pole < crs.length; pole++) {
      GridCoverage2D[] tiles = new GridCoverage2D[4];
      for (int i = 0; i < tiles.length; i++) {
        double[] place = places[pole][i];
        int utm = (place[1] > 0 ? 32600 : 32700) + (int) Math.floor((place[0] + 180) / 6) + 1;
        Coordinate at = moved(place[0], place[1], 4326, utm);
        tiles[i] = rasterOfOnes(8, 8, at.x - 400, at.y + 400, 100, utm);
      }
      for (int start = 0; start < square.length; start++) {
        StringBuilder ring = new StringBuilder();
        for (int i = 0; i <= square.length; i++) {
          ring.append(i == 0 ? "" : ", ").append(square[(start + i) % square.length]);
        }
        Geometry polygon = Constructors.geomFromWKT("POLYGON ((" + ring + "))", crs[pole]);
        for (int i = 0; i < tiles.length; i++) {
          GridCoverage2D clipped =
              RasterBandEditors.clip(tiles[i], 1, polygon, false, -9999, false, true);
          if (i < 2) {
            assertNull(crs[pole] + ": " + ring, clipped);
          } else {
            assertEquals(crs[pole] + ": " + ring, 64, selected(clipped));
          }
        }
      }
    }
  }

  @Test
  public void testClipWithAProjectedPolygonWhoseSidesCrossOnceMoved()
      throws FactoryException, TransformException, ParseException {
    // A rectangle of Web Mercator from about 135 to 94 degrees west and 35 to 55 degrees north:
    // with two strips 100 m apart in Washington as holes, with a slot 100 m wide, and with one hole
    // that has such a slot. A point halfway along one side of each pair makes that side curve in
    // longitude and latitude, where the other is straight, so the two cross there, and RS_Clip
    // throws, in lenient mode as well, naming the two CRSs. Without that point the two sides do
    // not cross, and a tile of UTM zone 10 far from them selects all of its pixels.
    String rectangle =
        "-15000000 4200000, -10500000 4200000, -10500000 7300000, -15000000 7300000, "
            + "-15000000 4200000";
    String[] polygons = {
      "POLYGON (("
          + rectangle
          + "), (-13800000 5780000, -13635000 5985000, -13470000 6190000, -13470000 6180000, "
          + "-13800000 5770000, -13800000 5780000), (-13800000 5780100, -13800000 5790100, "
          + "-13470000 6200100, -13470000 6190100, -13800000 5780100))",
      "POLYGON ((-13140000 7300000, -13470000 6540000, -13800000 5780000, -13800100 5780000, "
          + "-13140100 7300000, -15000000 7300000, -15000000 4200000, -10500000 4200000, "
          + "-10500000 7300000, -13140000 7300000))",
      "POLYGON (("
          + rectangle
          + "), (-13800000 5780000, -13668000 5944000, -13536000 6108000, -13536000 6108100, "
          + "-13800000 5780100, -13800000 5790000, -13470000 6200000, -13470000 6180000, "
          + "-13800000 5770000, -13800000 5780000))"
    };
    String[] halfway = {"-13635000 5985000, ", "-13470000 6540000, ", "-13668000 5944000, "};
    Coordinate at40 = moved(-122.5, 40, 4326, 32610);
    GridCoverage2D far = rasterOfOnes(16, 16, at40.x, at40.y, 100, 32610);
    for (int i = 0; i < polygons.length; i++) {
      Geometry polygon = Constructors.geomFromWKT(polygons[i], 3857);
      RuntimeException e =
          assertThrows(
              polygons[i],
              RuntimeException.class,
              () -> RasterBandEditors.clip(far, 1, polygon, false, -9999, false, true));
      assertTrue(e.getMessage(), e.getMessage().contains("from EPSG:3857"));
      assertTrue(e.getMessage(), e.getMessage().contains("WGS 84 / UTM zone 10N"));
      Geometry without = Constructors.geomFromWKT(polygons[i].replace(halfway[i], ""), 3857);
      assertEquals(
          polygons[i], 256, selected(RasterBandEditors.clip(far, 1, without, false, -9999, false)));
    }
  }

  @Test
  public void testClipOfARasterInACrsWithoutAnEpsgCode()
      throws FactoryException, TransformException, ParseException {
    // A tile in a transverse Mercator projection that is given as a PROJ string and has no EPSG
    // code. The rasterizer moves a geometry into such a CRS itself, when it burns it. A square of
    // 128 by 128 pixels of the tile, given in longitude and latitude and in UTM zone 10, selects
    // those pixels: its corners are burned where they are in the tile's CRS, with straight sides
    // between them. A square beside the tile selects nothing.
    GridCoverage2D tile =
        RasterEditors.setCrs(
            rasterOfOnes(256, 256, 500000, 4060000, 10, 32610),
            "+proj=tmerc +lat_0=0 +lon_0=-123.5 +k=0.9996 +x_0=500000 +y_0=0 +datum=WGS84 +units=m +no_defs");
    assertEquals(0, RasterAccessors.srid(tile));
    MathTransform toWGS84 =
        CRS.findMathTransform(
            tile.getCoordinateReferenceSystem(), DefaultGeographicCRS.WGS84, true);
    Geometry inTheTile =
        JTS.transform(
            Constructors.geomFromWKT(
                "POLYGON ((500640 4058080, 501920 4058080, 501920 4059360, 500640 4059360, 500640 4058080))",
                0),
            toWGS84);
    Geometry beside =
        JTS.transform(
            Constructors.geomFromWKT(
                "POLYGON ((510640 4058080, 511920 4058080, 511920 4059360, 510640 4059360, 510640 4058080))",
                0),
            toWGS84);
    inTheTile.setSRID(4326);
    beside.setSRID(4326);
    for (Geometry geometry :
        new Geometry[] {
          inTheTile, FunctionsGeoTools.transform(inTheTile, "EPSG:4326", "EPSG:32610")
        }) {
      for (boolean allTouched : new boolean[] {false, true}) {
        GridCoverage2D clipped =
            RasterBandEditors.clip(tile, 1, geometry, allTouched, -9999, false, true);
        assertNotNull(clipped);
        double[] band = MapAlgebra.bandAsArray(clipped, 1);
        long inTheSquare = 0;
        for (int row = 64; row < 192; row++) {
          for (int column = 64; column < 192; column++) {
            inTheSquare += band[row * 256 + column] == 1 ? 1 : 0;
          }
        }
        assertEquals(128 * 128, inTheSquare);
        // With every pixel that the square touches, a row or a column more on each side at most.
        assertTrue(selected(clipped) <= 130 * 130);
      }
    }
    assertNull(RasterBandEditors.clip(tile, 1, beside, false, -9999, false, true));
  }

  @Test
  public void testRasterUnion() throws FactoryException {
    double[][] rasterData1 =
        new double[][] {
          {
            13, 80, 49, 15, 4, 46, 47, 94, 58, 37, 6, 22, 98, 26, 78, 66, 86, 79, 5, 65, 7, 12, 89,
            67
          },
          {
            37, 4, 5, 15, 60, 83, 24, 19, 23, 87, 98, 89, 59, 71, 42, 46, 0, 80, 27, 73, 66, 100,
            78, 64
          },
          {
            73, 39, 50, 13, 45, 21, 87, 38, 63, 22, 44, 6, 8, 24, 19, 10, 89, 3, 48, 28, 0, 71, 59,
            11
          }
        };
    GridCoverage2D raster1 =
        RasterConstructors.makeNonEmptyRaster(3, "i", 4, 6, 1, -1, 1, -1, 0, 0, 0, rasterData1);

    double[][] rasterData2 =
        new double[][] {
          {
            35, 68, 56, 87, 49, 20, 73, 90, 45, 96, 52, 98, 2, 82, 88, 74, 77, 60, 5, 61, 81, 32, 9,
            15
          },
          {
            55, 49, 72, 10, 63, 94, 100, 83, 61, 47, 20, 15, 34, 46, 52, 11, 23, 98, 70, 67, 18, 39,
            53, 91
          }
        };
    GridCoverage2D raster2 =
        RasterConstructors.makeNonEmptyRaster(2, "d", 4, 6, 1, -1, 1, -1, 0, 0, 0, rasterData2);

    GridCoverage2D result = rasterUnion(raster1, raster2);
    int actualNumBands = RasterAccessors.numBands(result);
    int expectedNumBands = 5;
    assertEquals(expectedNumBands, actualNumBands);

    double[] actualBandValues = MapAlgebra.bandAsArray(result, 5);
    double[] expectedBandValues = MapAlgebra.bandAsArray(raster2, 2);
    assertArrayEquals(expectedBandValues, actualBandValues, 0.1d);

    double[] actualMetadata = Arrays.stream(RasterAccessors.metadata(result), 0, 9).toArray();
    double[] expectedMetadata = Arrays.stream(RasterAccessors.metadata(raster2), 0, 9).toArray();
    assertArrayEquals(expectedMetadata, actualMetadata, 0.1d);

    result = rasterUnion(raster1, raster2, raster1);
    actualNumBands = RasterAccessors.numBands(result);
    expectedNumBands = 8;
    assertEquals(expectedNumBands, actualNumBands);

    actualBandValues = MapAlgebra.bandAsArray(result, 7);
    expectedBandValues = MapAlgebra.bandAsArray(raster1, 2);
    assertArrayEquals(expectedBandValues, actualBandValues, 0.1d);

    actualMetadata = Arrays.stream(RasterAccessors.metadata(result), 0, 9).toArray();
    expectedMetadata = Arrays.stream(RasterAccessors.metadata(raster2), 0, 9).toArray();
    assertArrayEquals(expectedMetadata, actualMetadata, 0.1d);

    result = rasterUnion(raster1, raster2, raster1, raster2);
    actualNumBands = RasterAccessors.numBands(result);
    expectedNumBands = 10;
    assertEquals(expectedNumBands, actualNumBands);

    actualBandValues = MapAlgebra.bandAsArray(result, 9);
    expectedBandValues = MapAlgebra.bandAsArray(raster2, 1);
    assertArrayEquals(expectedBandValues, actualBandValues, 0.1d);

    actualMetadata = Arrays.stream(RasterAccessors.metadata(result), 0, 9).toArray();
    expectedMetadata = Arrays.stream(RasterAccessors.metadata(raster2), 0, 9).toArray();
    assertArrayEquals(expectedMetadata, actualMetadata, 0.1d);

    result = rasterUnion(raster1, raster2, raster1, raster2, raster1);
    actualNumBands = RasterAccessors.numBands(result);
    expectedNumBands = 13;
    assertEquals(expectedNumBands, actualNumBands);

    actualBandValues = MapAlgebra.bandAsArray(result, 13);
    expectedBandValues = MapAlgebra.bandAsArray(raster1, 3);
    assertArrayEquals(expectedBandValues, actualBandValues, 0.1d);

    actualMetadata = Arrays.stream(RasterAccessors.metadata(result), 0, 9).toArray();
    expectedMetadata = Arrays.stream(RasterAccessors.metadata(raster2), 0, 9).toArray();
    assertArrayEquals(expectedMetadata, actualMetadata, 0.1d);

    result = rasterUnion(raster1, raster2, raster1, raster2, raster1, raster2);
    actualNumBands = RasterAccessors.numBands(result);
    expectedNumBands = 15;
    assertEquals(expectedNumBands, actualNumBands);

    actualBandValues = MapAlgebra.bandAsArray(result, 14);
    expectedBandValues = MapAlgebra.bandAsArray(raster2, 1);
    assertArrayEquals(expectedBandValues, actualBandValues, 0.1d);

    actualMetadata = Arrays.stream(RasterAccessors.metadata(result), 0, 9).toArray();
    expectedMetadata = Arrays.stream(RasterAccessors.metadata(raster2), 0, 9).toArray();
    assertArrayEquals(expectedMetadata, actualMetadata, 0.1d);
  }

  @Test
  public void testAddBandWithEmptyRaster() throws FactoryException {
    double[][] rasterData1 =
        new double[][] {
          {
            13, 80, 49, 15, 4, 46, 47, 94, 58, 37, 6, 22, 98, 26, 78, 66, 86, 79, 5, 65, 7, 12, 89,
            67
          },
          {
            37, 4, 5, 15, 60, 83, 24, 19, 23, 87, 98, 89, 59, 71, 42, 46, 0, 80, 27, 73, 66, 100,
            78, 64
          },
          {
            73, 39, 50, 13, 45, 21, 87, 38, 63, 22, 44, 6, 8, 24, 19, 10, 89, 3, 48, 28, 0, 71, 59,
            11
          }
        };
    GridCoverage2D toRaster =
        RasterConstructors.makeNonEmptyRaster(3, "i", 4, 6, 1, -1, 1, 1, 0, 0, 0, rasterData1);

    // fromRaster's data type is Double to test the preservation of data type
    double[][] rasterData2 =
        new double[][] {
          {
            35, 68, 56, 87, 49, 20, 73, 90, 45, 96, 52, 98, 2, 82, 88, 74, 77, 60, 5, 61, 81, 32, 9,
            15
          },
          {
            55, 49, 72, 10, 63, 94, 100, 83, 61, 47, 20, 15, 34, 46, 52, 11, 23, 98, 70, 67, 18, 39,
            53, 91
          }
        };
    GridCoverage2D fromRaster =
        RasterConstructors.makeNonEmptyRaster(2, "d", 4, 6, 10, -10, 1, -1, 0, 0, 0, rasterData2);

    // test 4 parameter variant
    testAddBand4Param(fromRaster, toRaster);

    // test 3 parameter variant
    testAddBand3Param(fromRaster, toRaster);

    // test 2 parameter variant
    testAddBand2Param(fromRaster, toRaster);
  }

  public static void testAddBand4Param(GridCoverage2D fromRaster, GridCoverage2D toRaster)
      throws FactoryException {
    GridCoverage2D actualRaster = RasterBandEditors.addBand(toRaster, fromRaster, 1, 4);

    // test numBands
    int actualNumBands = RasterAccessors.numBands(actualRaster);
    int expectedNumBands = 4;
    assertEquals(expectedNumBands, actualNumBands);

    // test data type preservation
    String actualDataType = RasterBandAccessors.getBandType(actualRaster);
    String expectedDataType = "SIGNED_32BITS";
    assertEquals(expectedDataType, actualDataType);

    // test new band values in the resultant raster
    double[] actualBandValues = MapAlgebra.bandAsArray(actualRaster, 4);
    double[] expectedBandValues = MapAlgebra.bandAsArray(fromRaster, 1);
    assertArrayEquals(expectedBandValues, actualBandValues, 0.1d);

    // test preservation of original raster
    // remove last index as that's number of bands, and they wouldn't be equal
    double[] actualMetadata = Arrays.stream(RasterAccessors.metadata(actualRaster), 0, 9).toArray();
    double[] expectedMetadata = Arrays.stream(RasterAccessors.metadata(toRaster), 0, 9).toArray();
    assertArrayEquals(expectedMetadata, actualMetadata, 0.1d);
  }

  public static void testAddBand3Param(GridCoverage2D fromRaster, GridCoverage2D toRaster)
      throws FactoryException {
    GridCoverage2D actualRaster = RasterBandEditors.addBand(toRaster, fromRaster, 2);

    // test numBands
    int actualNumBands = RasterAccessors.numBands(actualRaster);
    int expectedNumBands = 4;
    assertEquals(expectedNumBands, actualNumBands);

    // test data type preservation
    String actualDataType = RasterBandAccessors.getBandType(actualRaster);
    String expectedDataType = "SIGNED_32BITS";
    assertEquals(expectedDataType, actualDataType);

    // test new band values in the resultant raster
    double[] actualBandValues = MapAlgebra.bandAsArray(actualRaster, 4);
    double[] expectedBandValues = MapAlgebra.bandAsArray(fromRaster, 2);
    assertArrayEquals(expectedBandValues, actualBandValues, 0.1d);

    // test preservation of original raster
    // remove last index as that's number of bands, and they wouldn't be equal
    double[] actualMetadata = Arrays.stream(RasterAccessors.metadata(actualRaster), 0, 9).toArray();
    double[] expectedMetadata = Arrays.stream(RasterAccessors.metadata(toRaster), 0, 9).toArray();
    assertArrayEquals(expectedMetadata, actualMetadata, 0.1d);
  }

  public static void testAddBand2Param(GridCoverage2D fromRaster, GridCoverage2D toRaster)
      throws FactoryException {
    GridCoverage2D actualRaster = RasterBandEditors.addBand(toRaster, fromRaster);

    // test numBands
    int actualNumBands = RasterAccessors.numBands(actualRaster);
    int expectedNumBands = 4;
    assertEquals(expectedNumBands, actualNumBands);

    // test data type preservation
    String actualDataType = RasterBandAccessors.getBandType(actualRaster);
    String expectedDataType = "SIGNED_32BITS";
    assertEquals(expectedDataType, actualDataType);

    // test new band values in the resultant raster
    double[] actualBandValues = MapAlgebra.bandAsArray(actualRaster, 4);
    double[] expectedBandValues = MapAlgebra.bandAsArray(fromRaster, 1);
    assertArrayEquals(expectedBandValues, actualBandValues, 0.1d);

    // test preservation of original raster
    // remove last index as that's number of bands, and they wouldn't be equal
    double[] actualMetadata = Arrays.stream(RasterAccessors.metadata(actualRaster), 0, 9).toArray();
    double[] expectedMetadata = Arrays.stream(RasterAccessors.metadata(toRaster), 0, 9).toArray();
    assertArrayEquals(expectedMetadata, actualMetadata, 0.1d);
  }

  @Test
  public void testSetBandNoDataValueNaN() throws FactoryException {
    GridCoverage2D empty = RasterConstructors.makeEmptyRaster(1, "F", 2, 2, 0, 0, 1);
    GridCoverage2D raster =
        MapAlgebra.addBandFromArray(empty, new double[] {1, Double.NaN, 3, 4}, 1, null);
    assertNull(RasterBandAccessors.getBandNoDataValue(raster, 1));

    GridCoverage2D withNaN = RasterBandEditors.setBandNoDataValue(raster, 1, Double.NaN);
    Double noDataValue = RasterBandAccessors.getBandNoDataValue(withNaN, 1);
    assertNotNull(noDataValue);
    assertTrue(Double.isNaN(noDataValue));
    assertEquals(3, RasterBandAccessors.getCount(withNaN, 1, true));

    // Setting the same NaN nodata value again is a no-op.
    assertSame(withNaN, RasterBandEditors.setBandNoDataValue(withNaN, 1, Double.NaN));

    // Replacing NaN nodata pixels with a new sentinel rewrites the NaN pixels.
    GridCoverage2D replaced = RasterBandEditors.replaceBandNoDataValue(withNaN, 1, -9999.0);
    assertEquals(-9999.0, RasterBandAccessors.getBandNoDataValue(replaced, 1), 0);
    double[] pixels =
        RasterUtils.getRaster(replaced.getRenderedImage())
            .getSamples(0, 0, 2, 2, 0, (double[]) null);
    assertArrayEquals(new double[] {1, -9999, 3, 4}, pixels, 0);
    assertEquals(3, RasterBandAccessors.getCount(replaced, 1, true));

    // Replacing a numeric nodata value with NaN rewrites those pixels to NaN.
    GridCoverage2D backToNaN = RasterBandEditors.replaceBandNoDataValue(replaced, 1, Double.NaN);
    assertTrue(Double.isNaN(RasterBandAccessors.getBandNoDataValue(backToNaN, 1)));
    pixels =
        RasterUtils.getRaster(backToNaN.getRenderedImage())
            .getSamples(0, 0, 2, 2, 0, (double[]) null);
    assertEquals(1, pixels[0], 0);
    assertTrue(Double.isNaN(pixels[1]));

    // Passing null removes the NaN nodata value.
    GridCoverage2D removed = RasterBandEditors.setBandNoDataValue(withNaN, 1, null);
    assertNull(RasterBandAccessors.getBandNoDataValue(removed, 1));

    // NaN cannot be stored in an integral band, whatever its width.
    for (String pixelType : new String[] {"B", "S", "US", "I"}) {
      GridCoverage2D integral = RasterConstructors.makeEmptyRaster(1, pixelType, 2, 2, 0, 0, 1);
      assertThrows(
          IllegalArgumentException.class,
          () -> RasterBandEditors.setBandNoDataValue(integral, 1, Double.NaN));
      assertNull(RasterBandAccessors.getBandNoDataValue(integral, 1));
    }
  }

  @Test
  public void testReplaceBandNoDataValueKeepsOtherBands() throws FactoryException {
    GridCoverage2D raster =
        RasterConstructors.makeNonEmptyRaster(
            2,
            "f",
            2,
            2,
            0,
            0,
            1,
            -1,
            0,
            0,
            4326,
            new double[][] {{1, Double.NaN, 3, 4}, {10, 20, 30, 40}});
    raster = RasterBandEditors.setBandNoDataValue(raster, 1, Double.NaN);

    GridCoverage2D replaced = RasterBandEditors.replaceBandNoDataValue(raster, 1, -9999.0);
    assertEquals(-9999.0, RasterBandAccessors.getBandNoDataValue(replaced, 1), 0);
    assertArrayEquals(new double[] {1, -9999, 3, 4}, MapAlgebra.bandAsArray(replaced, 1), 0);
    // The band that was not touched keeps its pixels
    assertArrayEquals(new double[] {10, 20, 30, 40}, MapAlgebra.bandAsArray(replaced, 2), 0);
    assertNull(RasterBandAccessors.getBandNoDataValue(replaced, 2));
  }
}
