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

import static org.apache.sedona.common.utils.RasterUtils.flipVerticallyPixelSpace;
import static org.junit.Assert.*;

import com.sun.media.imageioimpl.common.BogusColorSpace;
import java.awt.Point;
import java.awt.Rectangle;
import java.awt.Transparency;
import java.awt.image.BandedSampleModel;
import java.awt.image.BufferedImage;
import java.awt.image.ColorModel;
import java.awt.image.ComponentColorModel;
import java.awt.image.DataBuffer;
import java.awt.image.WritableRaster;
import java.io.IOException;
import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Random;
import org.apache.commons.math3.stat.descriptive.DescriptiveStatistics;
import org.apache.sedona.common.Constructors;
import org.apache.sedona.common.utils.RasterUtils;
import org.geotools.api.referencing.FactoryException;
import org.geotools.api.referencing.datum.PixelInCell;
import org.geotools.coverage.GridSampleDimension;
import org.geotools.coverage.grid.GridCoverage2D;
import org.geotools.coverage.grid.GridEnvelope2D;
import org.geotools.coverage.grid.GridGeometry2D;
import org.geotools.referencing.crs.DefaultEngineeringCRS;
import org.geotools.referencing.operation.transform.AffineTransform2D;
import org.junit.Test;
import org.locationtech.jts.geom.Coordinate;
import org.locationtech.jts.geom.Envelope;
import org.locationtech.jts.geom.Geometry;
import org.locationtech.jts.geom.GeometryFactory;
import org.locationtech.jts.geom.Polygon;
import org.locationtech.jts.io.ParseException;

public class RasterBandAccessorsTest extends RasterTestBase {

  @Test
  public void testBandNoDataValueCustomBand() throws FactoryException {
    int width = 5, height = 10;
    GridCoverage2D emptyRaster =
        RasterConstructors.makeEmptyRaster(1, width, height, 53, 51, 1, 1, 0, 0, 4326);
    double[] values = new double[width * height];
    for (int i = 0; i < values.length; i++) {
      values[i] = i + 1;
    }
    emptyRaster = MapAlgebra.addBandFromArray(emptyRaster, values, 2, 1d);
    assertNotNull(RasterBandAccessors.getBandNoDataValue(emptyRaster, 2));
    assertEquals(1, RasterBandAccessors.getBandNoDataValue(emptyRaster, 2), 1e-9);
    assertNull(RasterBandAccessors.getBandNoDataValue(emptyRaster));
  }

  @Test
  public void testBandNoDataValueDefaultBand() throws FactoryException {
    int width = 5, height = 10;
    GridCoverage2D emptyRaster =
        RasterConstructors.makeEmptyRaster(1, width, height, 53, 51, 1, 1, 0, 0, 4326);
    double[] values = new double[width * height];
    for (int i = 0; i < values.length; i++) {
      values[i] = i + 1;
    }
    emptyRaster = MapAlgebra.addBandFromArray(emptyRaster, values, 1, 1d);
    assertNotNull(RasterBandAccessors.getBandNoDataValue(emptyRaster));
    assertEquals(1, RasterBandAccessors.getBandNoDataValue(emptyRaster), 1e-9);
  }

  @Test
  public void testBandNoDataValueDefaultNoData() throws FactoryException {
    int width = 5, height = 10;
    GridCoverage2D emptyRaster =
        RasterConstructors.makeEmptyRaster(1, "I", width, height, 53, 51, 1, 1, 0, 0, 0);
    double[] values = new double[width * height];
    for (int i = 0; i < values.length; i++) {
      values[i] = i + 1;
    }
    assertNull(RasterBandAccessors.getBandNoDataValue(emptyRaster, 1));
  }

  @Test
  public void testBandNoDataValueIllegalBand() throws FactoryException, IOException {
    GridCoverage2D raster =
        rasterFromGeoTiff(resourceFolder + "raster/raster_with_no_data/test5.tiff");
    IllegalArgumentException exception =
        assertThrows(
            IllegalArgumentException.class,
            () -> RasterBandAccessors.getBandNoDataValue(raster, 2));
    assertEquals("Provided band index 2 is not present in the raster", exception.getMessage());
  }

  @Test
  public void testZonalStatsIntersectingNoPixelData() throws FactoryException, ParseException {
    double[][] pixelsValues =
        new double[][] {
          new double[] {
            3, 7, 5, 40, 61, 70, 60, 80, 27, 55, 35, 44, 21, 36, 53, 54, 86, 28, 45, 24, 99, 22, 18,
            98, 10
          }
        };
    GridCoverage2D raster =
        RasterConstructors.makeNonEmptyRaster(1, "", 5, 5, 1, -1, 1, -1, 0, 0, 0, pixelsValues);
    Geometry extent =
        Constructors.geomFromWKT(
            "POLYGON ((5.822754 -6.620957, 6.965332 -6.620957, 6.965332 -5.834616, 5.822754 -5.834616, 5.822754 -6.620957))",
            0);

    Double actualZonalStats = RasterBandAccessors.getZonalStats(raster, extent, "mode");
    assertNull(actualZonalStats);

    String actualZonalStatsAll =
        Arrays.toString(RasterBandAccessors.getZonalStatsAll(raster, extent));
    String expectedZonalStatsAll = "[0.0, null, null, null, null, null, null, null, null]";
    assertEquals(expectedZonalStatsAll, actualZonalStatsAll);
  }

  @Test
  public void testZonalStatsForVerticalLineBug() throws Exception {
    String wkt =
        "POLYGON ((989675.3 221207.04013636176, 989675.3 221109.675, 989435.2175433404 221109.675, 989433.6550697018 221110.53743814293, 989419.3 221118.46099022447, 989419.3 221137.08165200218, 989449.9606422258 221192.9473339209, 989465.7613533186 221221.73707975633, 989508.9887178271 221300.49928501665, 989630.3976442496 221232.27312269452, 989639.3630089872 221227.23492283348, 989675.3 221207.04013636176))";

    Geometry geom = Constructors.geomFromWKT(wkt, 2263);

    GridCoverage2D raster =
        RasterConstructors.makeEmptyRaster(1, 256, 256, 989419.3, 221365.675, 1, -1, 0, 0, 2263);

    Double actual = RasterBandAccessors.getZonalStats(raster, geom, 1, "mean", true);
    Double expected = 0.0;
    assertEquals(expected, actual, FP_TOLERANCE);
  }

  @Test
  public void testZonalStats() throws FactoryException, ParseException, IOException {
    GridCoverage2D raster =
        rasterFromGeoTiff(resourceFolder + "raster_geotiff_color/FAA_UTM18N_NAD83.tif");
    GridCoverage2D raster_bottom_up = flipVerticallyPixelSpace(raster);
    String polygon =
        "POLYGON ((236722 4204770, 243900 4204770, 243900 4197590, 221170 4197590, 236722 4204770))";
    Geometry geom = Constructors.geomFromWKT(polygon, RasterAccessors.srid(raster));

    double actual = RasterBandAccessors.getZonalStats(raster, geom, 1, "sum", false, false);
    double expected = 1.0795427E7;
    assertEquals(expected, actual, 0d);

    actual = RasterBandAccessors.getZonalStats(raster, geom, 2, "mean", false, false);
    expected = 220.7711988936036;
    assertEquals(expected, actual, FP_TOLERANCE);

    actual = RasterBandAccessors.getZonalStats(raster, geom, 1, "count");
    expected = 185104.0;
    assertEquals(expected, actual, 0.1d);

    actual = RasterBandAccessors.getZonalStats(raster, geom, 3, "variance", false, false);
    expected = 13553.040611690152;
    assertEquals(expected, actual, FP_TOLERANCE);

    actual = RasterBandAccessors.getZonalStats(raster, geom, "max");
    expected = 255.0;
    assertEquals(expected, actual, 1E-1);

    actual = RasterBandAccessors.getZonalStats(raster, geom, 1, "min", false, false);
    expected = 0.0;
    assertEquals(expected, actual, 1E-1);

    actual = RasterBandAccessors.getZonalStats(raster, geom, 1, "sd", false, false);
    expected = 92.3801832204387;
    assertEquals(expected, actual, FP_TOLERANCE);

    geom =
        Constructors.geomFromWKT(
            "POLYGON ((-77.96672569800863073 37.91971182746296876, -77.9688630154902711 37.89620133516485367, -77.93936803424354309 37.90517806858776595, -77.96672569800863073 37.91971182746296876))",
            0);
    Double statValue =
        RasterBandAccessors.getZonalStats(raster, geom, 1, "sum", false, false, true);
    assertNotNull(statValue);

    Geometry nonIntersectingGeom =
        Constructors.geomFromWKT(
            "POLYGON ((-78.22106647832458748 37.76411511479908967, -78.20183062098976734 37.72863564460374874, -78.18088490966962922 37.76753482276972562, -78.22106647832458748 37.76411511479908967))",
            0);
    statValue =
        RasterBandAccessors.getZonalStats(
            raster, nonIntersectingGeom, 1, "sum", false, false, true);
    assertNull(statValue);
    assertThrows(
        IllegalArgumentException.class,
        () ->
            RasterBandAccessors.getZonalStats(
                raster, nonIntersectingGeom, 1, "sum", false, false, false));

    // Test bottom-up raster case
    geom = Constructors.geomFromWKT(polygon, RasterAccessors.srid(raster));
    actual = RasterBandAccessors.getZonalStats(raster_bottom_up, geom, 1, "sum", false, false);
    assertEquals(1.0795427E7, actual, 0d);

    actual = RasterBandAccessors.getZonalStats(raster_bottom_up, geom, 2, "mean", false, false);
    expected = 220.7711988936036;
    assertEquals(expected, actual, FP_TOLERANCE);
  }

  @Test
  public void testZonalStatsOnARasterWhoseCrsHasNoEpsgCode() throws Exception {
    // The SRID of this raster is 0, so no SRID says of a zone that it is in the raster's CRS once
    // it is moved there. A zone without an SRID is in EPSG:4326, as it is for a raster in an EPSG
    // CRS.
    GridCoverage2D grid = numberedGridWithoutACrs();
    GridCoverage2D raster = RasterEditors.setCrs(grid, CRS_WITHOUT_EPSG_CODE);
    assertEquals(0, RasterAccessors.srid(raster));
    String wkt =
        "POLYGON ((-95.998 39.002, -95.992 39.002, -95.992 39.007, -95.998 39.007, -95.998 39.002))";
    Geometry moved = movedByHand(Constructors.geomFromWKT(wkt, 4326), raster);
    assertEquals(2860d, RasterBandAccessors.getZonalStats(grid, moved, 1, "count"), 0d);

    for (int srid : new int[] {4326, 0}) {
      Geometry zone = Constructors.geomFromWKT(wkt, srid);
      for (String stat : new String[] {"count", "sum", "min", "max"}) {
        Double expected = RasterBandAccessors.getZonalStats(grid, moved, 1, stat);
        String label = stat + " of a zone with the SRID " + srid;
        assertEquals(label, expected, RasterBandAccessors.getZonalStats(raster, zone, 1, stat));
        // A zone on the raster is not rejected where a zone beside it is.
        assertEquals(
            label,
            expected,
            RasterBandAccessors.getZonalStats(raster, zone, 1, stat, false, true, false));
      }
      assertArrayEquals(
          RasterBandAccessors.getZonalStatsAll(grid, moved, 1, false, true, true),
          RasterBandAccessors.getZonalStatsAll(raster, zone, 1, false, true, true));
    }
  }

  @Test
  public void testZonalStatsWithMultiPolygonAndAllNoDataValues()
      throws IOException, ParseException, FactoryException {
    GridCoverage2D raster = rasterFromGeoTiff(resourceFolder + "allNoData.tiff");
    String polygon =
        "SRID=2263;MULTIPOLYGON (((994691.8668410989 222732.55147949007, 994838.9964562772 222657.33114599282, 994835.8129632992 222651.32007158513, 994866.5497303953 222635.3891649635, 994894.9626119346 222620.6621292782, 994897.9281735104 222627.20212832885, 994912.1027229384 222619.95519748307, 994956.740641462 222597.13404523468, 994906.6541878665 222501.29768674026, 994887.6889911637 222465.0093761085, 994837.7340744453 222492.35408672754, 994853.625535307 222529.50849369404, 994840.917607888 222537.65418126856, 994854.5478470477 222563.6338512456, 994741.1935887854 222632.66443061878, 994738.9934715481 222626.82248078822, 994702.4691429745 222651.24039529508, 994697.0023239915 222639.56843077522, 994678.9672543779 222648.3079601465, 994685.5799214249 222666.9009330018, 994665.0506513546 222677.4596114837, 994659.5075353233 222666.0714385335, 994632.9559455585 222677.04472308207, 994638.4121639903 222687.65317858435, 994591.4049194932 222709.53064703743, 994586.6935214218 222697.38903859386, 994616.2676593014 222684.09473134452, 994605.3813627969 222665.16367271703, 994622.8224811119 222657.34304865566, 994607.9605241728 222623.97575110715, 994564.0366535546 222648.86690007558, 994557.0215804322 222635.22727109503, 994598.6762462581 222611.8864745539, 994575.6274241732 222565.97242495706, 994491.2032010661 222611.58729253453, 994505.0971421576 222638.26311996125, 994514.7620293793 222656.81908144747, 994546.3321385295 222717.43209184796, 994583.15469286 222788.13068275736, 994691.8668410989 222732.55147949007)), ((994694.3583764347 222594.7954121792, 994682.9462650565 222576.25757348718, 994714.7318199909 222557.2271746981, 994731.0831743629 222587.97634928412, 994751.7483152337 222576.00672128247, 994733.293978232 222547.9483216761, 994757.1527337709 222535.40880340294, 994776.7344568828 222568.78807561978, 994798.9932181359 222556.2664852004, 994773.956981773 222512.28235275837, 994787.2044639152 222504.6640554264, 994803.0287520508 222535.95262718352, 994833.2445882489 222519.60684072823, 994816.8991777989 222489.39134959964, 994882.542139174 222455.1610012155, 994860.12053293 222412.2592701621, 994588.1726443635 222559.1938735171, 994614.5758814359 222614.37291736386, 994649.5364776199 222593.17272477841, 994663.1308743045 222615.95305783482, 994694.3583764347 222594.7954121792)))";
    Geometry geom = Constructors.geomFromEWKT(polygon);

    Double actual = RasterBandAccessors.getZonalStats(raster, geom, 1, "count", false, false);
    double expected = 20470.0;
    assertEquals(expected, actual, 0d);

    actual = RasterBandAccessors.getZonalStats(raster, geom, 1, "sum", false, false);
    expected = 0;
    assertEquals(expected, actual, 0d);

    actual = RasterBandAccessors.getZonalStats(raster, geom, 1, "mean", false, true);
    assertNull(actual);
  }

  @Test
  public void testZonalStatsWithNoData() throws IOException, FactoryException, ParseException {
    GridCoverage2D raster =
        rasterFromGeoTiff(resourceFolder + "raster/raster_with_no_data/test5.tiff");
    GridCoverage2D raster_bottom_up = flipVerticallyPixelSpace(raster);
    String polygon =
        "POLYGON((-167.750000 87.750000, -155.250000 87.750000, -155.250000 40.250000, -180.250000 40.250000, -167.750000 87.750000))";
    // Testing implicit CRS transformation
    Geometry geom = Constructors.geomFromWKT(polygon, 0);

    double actual = RasterBandAccessors.getZonalStats(raster, geom, 1, "sum", false, true);
    double expected = 3229013.0;
    assertEquals(expected, actual, 0d);

    actual = RasterBandAccessors.getZonalStats(raster, geom, 1, "mean", false, true);
    expected = 226.61330619692416;
    assertEquals(expected, actual, FP_TOLERANCE);

    actual = RasterBandAccessors.getZonalStats(raster, geom, 1, "count");
    expected = 14249.0;
    assertEquals(expected, actual, 0.1d);

    actual = RasterBandAccessors.getZonalStats(raster, geom, "variance");
    expected = 5596.966403503485;
    assertEquals(expected, actual, FP_TOLERANCE);

    actual = RasterBandAccessors.getZonalStats(raster, geom, "max");
    expected = 255.0;
    assertEquals(expected, actual, 1E-1);

    actual = RasterBandAccessors.getZonalStats(raster, geom, 1, "min", false, true);
    expected = 1.0;
    assertEquals(expected, actual, 1E-1);

    actual = RasterBandAccessors.getZonalStats(raster, geom, 1, "sd", false, true);
    expected = 74.81287592054916;
    assertEquals(expected, actual, FP_TOLERANCE);

    // Test bottom-up raster case
    actual = RasterBandAccessors.getZonalStats(raster_bottom_up, geom, 1, "sum", false, true);
    expected = 3229013.0;
    assertEquals(expected, actual, 0d);

    actual = RasterBandAccessors.getZonalStats(raster_bottom_up, geom, 1, "mean", false, true);
    expected = 226.61330619692416;
    assertEquals(expected, actual, FP_TOLERANCE);
  }

  // Test ZonalStats with floating point arithmetic causing scan line intersection falling outside
  // raster extent by 5e-13
  // After clipping to raster extent, Rasterization.computeScanlineIntersections() computes
  // xIntercept on clipped edge (along raster edge) to be 256.0000000000005 (outside raster bounds),
  // causing incorrect behavior.
  // This was fixed by removing unnecessary within-raster-bounds-check on clipped polygon.
  @Test
  public void testZonalStatsEdgeCase() throws ParseException, FactoryException {
    GridCoverage2D raster =
        RasterConstructors.makeEmptyRaster(
            1,
            "D",
            256,
            256,
            -5.235834032390009,
            56.37583344383,
            8.3333333E-4,
            -8.3333333E-4,
            0,
            0,
            4326);
    String wkt =
        "MULTIPOLYGON (((-5.07766 56.18581, -5.07762 56.18626, -5.07603 56.18822, -5.07587 56.18853, -5.07538 56.18902, -5.07542 56.18923, -5.07477 56.18982, -5.07446 56.19031, -5.07449 56.19056, -5.074 56.19147, -5.07343 56.19197, -5.07286 56.19344, -5.0725 56.1942, -5.07165 56.19497, -5.07135 56.19551, -5.07119 56.19614, -5.07075 56.1966, -5.07063 56.19698, -5.0686 56.19829, -5.06785 56.19884, -5.06733 56.19944, -5.06622 56.20057, -5.06515 56.20131, -5.06378 56.20241, -5.06313 56.20271, -5.06182 56.20353, -5.06141 56.20396, -5.06096 56.20416, -5.0608 56.20442, -5.06022 56.20496, -5.06048 56.20558, -5.06112 56.20626, -5.06155 56.2066, -5.06095 56.20706, -5.06057 56.20751, -5.06014 56.2076, -5.05914 56.20832, -5.0583 56.20868, -5.05725 56.20963, -5.05627 56.21018, -5.05563 56.21046, -5.05516 56.21092, -5.05472 56.21098, -5.05429 56.2112, -5.05144 56.2124, -5.05114 56.21268, -5.05022 56.21299, -5.04974 56.21321, -5.04936 56.21325, -5.04905 56.21344, -5.04827 56.21364, -5.04731 56.21412, -5.04704 56.21441, -5.04661 56.21446, -5.04609 56.21475, -5.04582 56.21503, -5.04532 56.21524, -5.04506 56.21548, -5.04465 56.21559, -5.04411 56.21596, -5.04408 56.21614, -5.0432 56.21646, -5.04284 56.21697, -5.04203 56.21756, -5.04132 56.21779, -5.04079 56.21826, -5.03856 56.21919, -5.03797 56.21967, -5.03712 56.2201, -5.03662 56.22044, -5.03616 56.22091, -5.03597 56.22095, -5.03498 56.22166, -5.03441 56.22196, -5.03417 56.22189, -5.03357 56.22223, -5.03309 56.22271, -5.03252 56.22295, -5.03219 56.22326, -5.03141 56.22328, -5.03101 56.22339, -5.03009 56.22378, -5.02842 56.22406, -5.02764 56.22436, -5.02689 56.22475, -5.02638 56.22509, -5.02558 56.2252, -5.02498 56.22543, -5.02437 56.22555, -5.02336 56.22608, -5.02277 56.22631, -5.02223 56.2264, -5.02151 56.22668, -5.02095 56.22713, -5.01921 56.22715, -5.01882 56.22731, -5.01853 56.22725, -5.01807 56.22745, -5.01702 56.22774, -5.01643 56.22783, -5.01592 56.22812, -5.015 56.22824, -5.01399 56.22846, -5.01387 56.22861, -5.01332 56.22884, -5.0127 56.22891, -5.01182 56.22917, -5.00943 56.22968, -5.00718 56.23031, -5.00611 56.23088, -5.00589 56.2313, -5.00555 56.23131, -5.00501 56.23116, -5.00425 56.23105, -5.0034 56.23126, -5.0028 56.23129, -5.00211 56.23141, -4.99647 56.22941, -4.99597 56.22921, -4.99337 56.22778, -4.99305 56.22758, -4.99144 56.22716, -4.9882 56.22646, -4.98733 56.22631, -4.98634 56.22626, -4.98503 56.22633, -4.98428 56.22645, -4.98319 56.22675, -4.98213 56.2272, -4.98259 56.22693, -5.06091 56.18059, -5.07702 56.18592, -5.07766 56.18581)))";
    Geometry geom = Constructors.geomFromWKT(wkt, 4326);

    double actual = RasterBandAccessors.getZonalStats(raster, geom, 1, "count", false);
    assertEquals(1738.0, actual, 0d);

    actual = RasterBandAccessors.getZonalStats(raster, geom, 1, "count", true);
    // Matches GDAL/rasterio all_touched=True on this raster and geometry.
    assertEquals(1842.0, actual, 0d);
  }

  @Test
  public void testRasterization1() throws FactoryException, ParseException, IOException {
    GridCoverage2D raster = rasterFromGeoTiff(resourceFolder + "raster/test7.tiff");
    String wkt =
        "POLYGON ((-0.897979307443705 52.22640443968169, -0.897982946766236 52.22638696176784, -0.89799206869722 52.22637025568977, -0.898006322680796 52.22635496345145, -0.89802516094114 52.22634167272326, -0.898047859533683 52.2263308942584, -0.898073546166002 52.22632304226535, -0.898101233719275 52.22631841849023, -0.898129858182076 52.22631720062118, -0.89815831953887 52.22631943546002, -0.898185524042003 52.2263250371237, -0.898210426242843 52.22633379034471, -0.898232069167008 52.22634535874342, -0.898249621089847 52.22635929775475, -0.89826240749905 52.22637507171224, -0.898269937016031 52.22639207443311, -0.898271920279954 52.226409652513254, -0.898268281068583 52.226427130437145, -0.898259159228442 52.226443836537406, -0.89824490530156 52.226459128806695, -0.898226067055136 52.22647241956989, -0.898203368431614 52.226483198068486, -0.898177681728134 52.22649105008885, -0.898149994074354 52.226495673880706, -0.898121369497 52.22649689175339, -0.898092908029046 52.22649465690451, -0.898065703435071 52.22648905521864, -0.898040801177534 52.226480301966674, -0.898019158239452 52.226468733532954, -0.898001606347591 52.2264547944879, -0.897988820009547 52.22643902050307, -0.897981290593075 52.22642201776546, -0.897979307443705 52.22640443968169))";
    Geometry geom = Constructors.geomFromWKT(wkt, 4326);

    double[] actual =
        Arrays.stream(RasterBandAccessors.getZonalStatsAll(raster, geom, 1, false, false))
            .mapToDouble(Double::doubleValue)
            .toArray();

    double[] expected = new double[] {14.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0};
    assertArrayEquals(expected, actual, FP_TOLERANCE);
  }

  @Test
  public void testRasterization2() throws FactoryException, ParseException, IOException {
    GridCoverage2D raster =
        rasterFromGeoTiff(resourceFolder + "raster_geotiff_color/FAA_UTM18N_NAD83.tif");

    Geometry geom =
        Constructors.geomFromWKT(
            "POLYGON ((223494.02395197155 4217428.006125106, 223479.8395471539 4217398.373656692, 223505.34101226972 4217373.172295491, 223535.14466627932 4217360.826244754, 223565.4369792635 4217365.465341343, 223601.56141698774 4217373.684776339, 223638.23068926093 4217400.554304458, 223640.98980568675 4217424.9074383825, 223639.6956443374 4217443.73089679, 223617.52307020774 4217455.706515524, 223608.8979089979 4217478.55688384, 223580.76530214178 4217483.17859071, 223544.9615263639 4217484.393749003, 223510.7077988318 4217474.333149947, 223494.02395197155 4217428.006125106))",
            26918);

    double[] actual =
        Arrays.stream(RasterBandAccessors.getZonalStatsAll(raster, geom, 1, false, true))
            .mapToDouble(Double::doubleValue)
            .toArray();

    double[] expected = new double[] {7.0, 1785.0, 255.0, 255.0, 255.0, 0.0, 0.0, 255.0, 255.0};
    assertArrayEquals(expected, actual, FP_TOLERANCE);
  }

  @Test
  public void testRasterization3() throws FactoryException, ParseException, IOException {
    GridCoverage2D raster = rasterFromGeoTiff(resourceFolder + "raster/test8.tiff");

    Geometry geom =
        Constructors.geomFromWKT(
            "POLYGON((0.719049156542861 52.250273602713776,0.71904724344863 52.2502560225192,0.71903977906225 52.250239009194175,0.719027050241651 52.250223216550275,0.719009546152358 52.25020925148843,0.718987939468514 52.25019765067622,0.718963060522109 52.25018885992432,0.718935865393908 52.25018321705467,0.718907399172285 52.25018093891829,0.718878755791851 52.250182113062095,0.71885103599512 52.250186694364565,0.718825305032585 52.250194506769795,0.718802551726619 52.25020525005296,0.718783650472204 52.25021851135763,0.718769327634697 52.25023378106131,0.718760133635908 52.25025047235962,0.718756421801201 52.25026794381658,0.718758334780629 52.250285524014515,0.718765799065996 52.25030253735607,0.718778527814752 52.250318330027135,0.718796031872307 52.25033229512267,0.718817638569352 52.25034389596996,0.718842517571885 52.250352686752976,0.718869712790598 52.25035832964506,0.718898179123338 52.25036060779177,0.718926822618574 52.25035943364462,0.718954542516319 52.25035485232562,0.718980273550699 52.25034703989321,0.719003026888402 52.25033629657635,0.719021928129617 52.2503230352366,0.719036250910994 52.2503077655018,0.719045444819272 52.25029107418108,0.719049156542861 52.250273602713776))",
            4326);
    double[] actual =
        Arrays.stream(RasterBandAccessors.getZonalStatsAll(raster, geom, 1, true, true))
            .mapToDouble(Double::doubleValue)
            .toArray();

    double[] expected = new double[] {2.0, 10.0, 5.0, 5.0, 5.0, 0.0, 0.0, 5.0, 5.0};
    assertArrayEquals(expected, actual, FP_TOLERANCE);
  }

  @Test
  public void testZonalStatsAll() throws IOException, FactoryException, ParseException {
    GridCoverage2D raster =
        rasterFromGeoTiff(resourceFolder + "raster_geotiff_color/FAA_UTM18N_NAD83.tif");
    String polygon =
        "POLYGON ((-8673439.6642 4572993.5327, -8673155.5737 4563873.2099, -8701890.3259 4562931.7093, -8682522.8735 4572703.8908, -8673439.6642 4572993.5327))";
    Geometry geom = Constructors.geomFromWKT(polygon, 3857);

    double[] actual =
        Arrays.stream(RasterBandAccessors.getZonalStatsAll(raster, geom, 1, false, false, false))
            .mapToDouble(Double::doubleValue)
            .toArray();
    double[] expected =
        new double[] {
          185104.0,
          1.0795427E7,
          58.32087367104147,
          0.0,
          0.0,
          92.3801832204387,
          8534.098251841822,
          0.0,
          255.0
        };
    assertArrayEquals(expected, actual, FP_TOLERANCE);

    geom =
        Constructors.geomFromWKT(
            "POLYGON ((-77.96672569800863073 37.91971182746296876, -77.9688630154902711 37.89620133516485367, -77.93936803424354309 37.90517806858776595, -77.96672569800863073 37.91971182746296876))",
            0);
    actual =
        Arrays.stream(RasterBandAccessors.getZonalStatsAll(raster, geom, 1, false, false, false))
            .mapToDouble(Double::doubleValue)
            .toArray();
    assertNotNull(actual);

    Geometry nonIntersectingGeom =
        Constructors.geomFromWKT(
            "POLYGON ((-78.22106647832458748 37.76411511479908967, -78.20183062098976734 37.72863564460374874, -78.18088490966962922 37.76753482276972562, -78.22106647832458748 37.76411511479908967))",
            0);
    Double[] actualNull =
        RasterBandAccessors.getZonalStatsAll(raster, nonIntersectingGeom, 1, false, false, true);
    assertNull(actualNull);
    assertThrows(
        IllegalArgumentException.class,
        () ->
            RasterBandAccessors.getZonalStatsAll(
                raster, nonIntersectingGeom, 1, false, false, false));
  }

  @Test
  public void testZonalStatsAllWithNoData() throws IOException, FactoryException, ParseException {
    GridCoverage2D raster =
        rasterFromGeoTiff(resourceFolder + "raster/raster_with_no_data/test5.tiff");
    String polygon =
        "POLYGON((-167.750000 87.750000, -155.250000 87.750000, -155.250000 40.250000, -180.250000 40.250000, -167.750000 87.750000))";
    Geometry geom = Constructors.geomFromWKT(polygon, RasterAccessors.srid(raster));

    double[] actual =
        Arrays.stream(RasterBandAccessors.getZonalStatsAll(raster, geom, 1, false, true))
            .mapToDouble(Double::doubleValue)
            .toArray();
    double[] expected =
        new double[] {
          14249.0,
          3229013.0,
          226.61330619692416,
          255.0,
          255.0,
          74.81287592054916,
          5596.966403503485,
          1.0,
          255.0
        };

    assertArrayEquals(expected, actual, FP_TOLERANCE);
  }

  @Test
  public void testZonalStatsAllWithEmptyRaster() throws FactoryException, ParseException {
    GridCoverage2D raster = RasterConstructors.makeEmptyRaster(1, 6, 6, 1, -1, 1, -1, 0, 0, 4326);
    double[] bandValue =
        new double[] {
          0, 0, 0, 0, 0, 0, 0, 1, 0, 3, 9, 0, 0, 5, 6, 0, 8, 0, 0, 4, 11, 11, 12, 0, 0, 13, 0, 15,
          16, 0, 0, 0, 0, 0, 0, 0
        };
    raster = MapAlgebra.addBandFromArray(raster, bandValue, 1);
    raster = RasterBandEditors.setBandNoDataValue(raster, 1, 0d);
    // Testing implicit CRS transformation
    Geometry geom = Constructors.geomFromWKT("POLYGON((2 -2, 2 -6, 6 -6, 6 -2, 2 -2))", 0);

    double[] actual =
        Arrays.stream(RasterBandAccessors.getZonalStatsAll(raster, geom, 1, false, true))
            .mapToDouble(Double::doubleValue)
            .toArray();
    double[] expected = new double[] {13.0, 114.0, 8.7692, 9.0, 11.0, 4.7285, 22.3589, 1.0, 16.0};
    assertArrayEquals(expected, actual, FP_TOLERANCE);
  }

  @Test
  public void testSummaryStatsAllWithAllNoData() throws FactoryException {
    GridCoverage2D emptyRaster = RasterConstructors.makeEmptyRaster(1, 5, 5, 0, 0, 1, -1, 0, 0, 0);
    double[] values =
        new double[] {0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0};
    emptyRaster = MapAlgebra.addBandFromArray(emptyRaster, values, 1, 0d);
    double[] actual = RasterBandAccessors.getSummaryStatsAll(emptyRaster);
    double[] expected = {0.0, 0.0, Double.NaN, Double.NaN, Double.NaN, Double.NaN};
    assertArrayEquals(expected, actual, FP_TOLERANCE);
  }

  @Test
  public void testSummaryStats() throws FactoryException, IOException {
    GridCoverage2D emptyRaster = RasterConstructors.makeEmptyRaster(2, 5, 5, 0, 0, 1, -1, 0, 0, 0);
    double[] values1 =
        new double[] {
          1, 2, 0, 0, 0, 0, 7, 8, 0, 10, 11, 0, 0, 0, 0, 16, 17, 0, 19, 20, 21, 0, 23, 24, 25
        };
    double[] values2 =
        new double[] {
          0, 0, 28, 29, 0, 0, 0, 33, 34, 35, 36, 37, 38, 0, 0, 0, 0, 43, 44, 45, 46, 47, 48, 49, 50
        };
    emptyRaster = MapAlgebra.addBandFromArray(emptyRaster, values1, 1, 0d);
    emptyRaster = MapAlgebra.addBandFromArray(emptyRaster, values2, 2, 0d);

    GridCoverage2D raster =
        rasterFromGeoTiff(resourceFolder + "raster/raster_with_no_data/test5.tiff");

    double actual = RasterBandAccessors.getSummaryStats(emptyRaster, "count", 2, true);
    double expected = 16.0;
    assertEquals(expected, actual, FP_TOLERANCE);

    actual = RasterBandAccessors.getSummaryStats(emptyRaster, "sum", 2, true);
    expected = 642.0;
    assertEquals(expected, actual, FP_TOLERANCE);

    actual = RasterBandAccessors.getSummaryStats(emptyRaster, "mean", 2, true);
    expected = 40.125;
    assertEquals(expected, actual, FP_TOLERANCE);

    actual = RasterBandAccessors.getSummaryStats(emptyRaster, "stddev", 2, true);
    expected = 6.9988838395847095;
    assertEquals(expected, actual, FP_TOLERANCE);

    actual = RasterBandAccessors.getSummaryStats(emptyRaster, "min", 2, true);
    expected = 28.0;
    assertEquals(expected, actual, FP_TOLERANCE);

    actual = RasterBandAccessors.getSummaryStats(emptyRaster, "max", 2, true);
    expected = 50.0;
    assertEquals(expected, actual, FP_TOLERANCE);

    actual = RasterBandAccessors.getSummaryStats(raster, "count", 1, false);
    expected = 1036800.0;
    assertEquals(expected, actual, FP_TOLERANCE);

    actual = RasterBandAccessors.getSummaryStats(raster, "sum", 1, false);
    expected = 2.06233487E8;
    assertEquals(expected, actual, FP_TOLERANCE);

    actual = RasterBandAccessors.getSummaryStats(raster, "mean", 1, false);
    expected = 198.91347125792052;
    assertEquals(expected, actual, FP_TOLERANCE);

    actual = RasterBandAccessors.getSummaryStats(raster, "stddev", 1, false);
    expected = 95.09054096111336;
    assertEquals(expected, actual, FP_TOLERANCE);

    actual = RasterBandAccessors.getSummaryStats(raster, "min", 1, false);
    expected = 0.0;
    assertEquals(expected, actual, FP_TOLERANCE);
  }

  @Test
  public void testSummaryStatsAllWithEmptyRaster() throws FactoryException {
    GridCoverage2D emptyRaster = RasterConstructors.makeEmptyRaster(2, 5, 5, 0, 0, 1, -1, 0, 0, 0);
    double[] values1 =
        new double[] {
          1, 2, 0, 0, 0, 0, 7, 8, 0, 10, 11, 0, 0, 0, 0, 16, 17, 0, 19, 20, 21, 0, 23, 24, 25
        };
    double[] values2 =
        new double[] {
          0, 0, 28, 29, 0, 0, 0, 33, 34, 35, 36, 37, 38, 0, 0, 0, 0, 43, 44, 45, 46, 47, 48, 49, 50
        };
    emptyRaster = MapAlgebra.addBandFromArray(emptyRaster, values1, 1, 0d);
    emptyRaster = MapAlgebra.addBandFromArray(emptyRaster, values2, 2, 0d);
    double[] actual = RasterBandAccessors.getSummaryStatsAll(emptyRaster, 1, false);
    double[] expected = {25.0, 204.0, 8.1600, 9.2765, 0.0, 25.0};
    assertArrayEquals(expected, actual, FP_TOLERANCE);

    actual = RasterBandAccessors.getSummaryStatsAll(emptyRaster, 2);
    expected = new double[] {16.0, 642.0, 40.125, 6.9988838395847095, 28.0, 50.0};
    assertArrayEquals(expected, actual, FP_TOLERANCE);

    actual = RasterBandAccessors.getSummaryStatsAll(emptyRaster);
    expected = new double[] {14.0, 204.0, 14.5714, 7.7617, 1.0, 25.0};
    assertArrayEquals(expected, actual, FP_TOLERANCE);
  }

  @Test
  public void testSummaryStatsAllWithRaster() throws IOException {
    GridCoverage2D raster =
        rasterFromGeoTiff(resourceFolder + "raster/raster_with_no_data/test5.tiff");
    double[] actual = RasterBandAccessors.getSummaryStatsAll(raster, 1, false);
    double[] expected = {1036800.0, 2.06233487E8, 198.9134, 95.0905, 0.0, 255.0};
    assertArrayEquals(expected, actual, FP_TOLERANCE);

    actual = RasterBandAccessors.getSummaryStatsAll(raster, 1);
    expected = new double[] {928192.0, 2.06233487E8, 222.1883, 70.2055, 1.0, 255.0};
    assertArrayEquals(expected, actual, FP_TOLERANCE);

    actual = RasterBandAccessors.getSummaryStatsAll(raster);
    assertArrayEquals(expected, actual, FP_TOLERANCE);
  }

  @Test
  public void testCountWithEmptyRaster() throws FactoryException {
    // With each parameter and excludeNoDataValue as true
    GridCoverage2D emptyRaster = RasterConstructors.makeEmptyRaster(2, 5, 5, 0, 0, 1, -1, 0, 0, 0);
    double[] values1 =
        new double[] {0, 0, 0, 5, 0, 0, 1, 0, 1, 0, 2, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1, 1, 0};
    double[] values2 =
        new double[] {0, 0, 0, 6, 0, 0, 0, 0, 1, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0, 0, 1, 0, 0, 0, 0};
    emptyRaster = MapAlgebra.addBandFromArray(emptyRaster, values1, 1, 0d);
    emptyRaster = MapAlgebra.addBandFromArray(emptyRaster, values2, 2, 0d);
    long actual = RasterBandAccessors.getCount(emptyRaster, 1, false);
    long expected = 25;
    assertEquals(expected, actual);

    // with just band parameter
    actual = RasterBandAccessors.getCount(emptyRaster, 2);
    expected = 4;
    assertEquals(expected, actual);

    // with no parameters except raster
    actual = RasterBandAccessors.getCount(emptyRaster);
    expected = 6;
    assertEquals(expected, actual);
  }

  @Test
  public void testCountWithEmptySkewedRaster() throws FactoryException {
    GridCoverage2D emptyRaster =
        RasterConstructors.makeEmptyRaster(2, 5, 5, 23, -25, 1, -1, 2, 2, 0);
    double[] values1 =
        new double[] {0, 0, 0, 3, 4, 6, 0, 3, 2, 0, 0, 0, 0, 3, 4, 5, 0, 0, 0, 0, 0, 2, 2, 0, 0};
    double[] values2 =
        new double[] {0, 0, 0, 0, 3, 2, 5, 6, 0, 0, 3, 2, 0, 0, 2, 3, 0, 0, 0, 0, 0, 3, 4, 4, 3};
    emptyRaster = MapAlgebra.addBandFromArray(emptyRaster, values1, 1, 0d);
    emptyRaster = MapAlgebra.addBandFromArray(emptyRaster, values2, 2, 0d);
    long actual = RasterBandAccessors.getCount(emptyRaster, 2, false);
    long expected = 25;
    assertEquals(expected, actual);

    // without excludeNoDataValue flag
    actual = RasterBandAccessors.getCount(emptyRaster, 1);
    expected = 10;
    assertEquals(expected, actual);

    // just with raster
    actual = RasterBandAccessors.getCount(emptyRaster);
    expected = 10;
    assertEquals(expected, actual);
  }

  @Test
  public void testCountWithRaster() throws IOException {
    GridCoverage2D raster =
        rasterFromGeoTiff(resourceFolder + "raster/raster_with_no_data/test5.tiff");
    long actual = RasterBandAccessors.getCount(raster, 1, false);
    long expected = 1036800;
    assertEquals(expected, actual);

    actual = RasterBandAccessors.getCount(raster, 1);
    expected = 928192;
    assertEquals(expected, actual);

    actual = RasterBandAccessors.getCount(raster);
    expected = 928192;
    assertEquals(expected, actual);
  }

  @Test
  public void testGetBand() throws FactoryException {
    GridCoverage2D emptyRaster =
        RasterConstructors.makeEmptyRaster(4, 5, 5, 3, -215, 2, -2, 2, 2, 0);
    double[] values1 =
        new double[] {
          16, 0, 24, 33, 43, 49, 64, 0, 76, 77, 79, 89, 0, 116, 118, 125, 135, 0, 157, 190, 215,
          229, 241, 248, 249
        };
    emptyRaster = MapAlgebra.addBandFromArray(emptyRaster, values1, 3, 0d);
    GridCoverage2D resultRaster = RasterBandAccessors.getBand(emptyRaster, new int[] {3, 3, 3});
    int actual = RasterAccessors.numBands(resultRaster);
    int expected = 3;
    assertEquals(expected, actual);

    double[] actualMetadata = Arrays.stream(RasterAccessors.metadata(resultRaster), 0, 9).toArray();
    double[] expectedMetadata =
        Arrays.stream(RasterAccessors.metadata(emptyRaster), 0, 9).toArray();
    assertArrayEquals(expectedMetadata, actualMetadata, 0.1d);

    double[] actualBandValues = MapAlgebra.bandAsArray(resultRaster, 3);
    double[] expectedBandValues = MapAlgebra.bandAsArray(emptyRaster, 3);
    assertArrayEquals(expectedBandValues, actualBandValues, 0.1d);
  }

  @Test
  public void testGetBandWithDataTypes() throws FactoryException, IOException {
    GridCoverage2D emptyRaster =
        RasterConstructors.makeEmptyRaster(4, "d", 5, 5, 3, -215, 2, -2, 2, 2, 0);
    double[] values1 =
        new double[] {
          16, 0, 24, 33, 43, 49, 64, 0, 76, 77, 79, 89, 0, 116, 118, 125, 135, 0, 157, 190, 215,
          229, 241, 248, 249
        };
    emptyRaster = MapAlgebra.addBandFromArray(emptyRaster, values1, 1, 0d);
    String actual = RasterBandAccessors.getBandType(emptyRaster, 1);
    String expected = "REAL_64BITS";
    assertEquals(expected, actual);

    GridCoverage2D raster =
        rasterFromGeoTiff(resourceFolder + "raster_geotiff_color/FAA_UTM18N_NAD83.tif");
    raster = RasterBandAccessors.getBand(raster, new int[] {2, 1, 3});
    for (int i = 1; i <= RasterAccessors.numBands(raster); i++) {
      actual = RasterBandAccessors.getBandType(raster, i);
      expected = "UNSIGNED_8BITS";
      assertEquals(expected, actual);
    }
  }

  @Test
  public void testGetBandWithRaster() throws IOException, FactoryException {
    GridCoverage2D raster =
        rasterFromGeoTiff(resourceFolder + "raster_geotiff_color/FAA_UTM18N_NAD83.tif");
    GridCoverage2D resultRaster = RasterBandAccessors.getBand(raster, new int[] {1, 2, 2, 2, 1});
    int actual = RasterAccessors.numBands(resultRaster);
    int expected = 5;
    assertEquals(actual, expected);

    double[] actualMetadata = Arrays.stream(RasterAccessors.metadata(resultRaster), 0, 9).toArray();
    double[] expectedMetadata = Arrays.stream(RasterAccessors.metadata(raster), 0, 9).toArray();
    assertArrayEquals(expectedMetadata, actualMetadata, 0.1d);

    double[] actualBandValues = MapAlgebra.bandAsArray(raster, 2);
    double[] expectedBandValues = MapAlgebra.bandAsArray(resultRaster, 2);
    assertArrayEquals(expectedBandValues, actualBandValues, 0.1d);
  }

  @Test
  public void testBandPixelType() throws FactoryException {
    double[] values = new double[] {1.2, 1.1, 32.2, 43.2};

    // create double raster
    GridCoverage2D emptyRaster =
        RasterConstructors.makeEmptyRaster(2, "D", 2, 2, 53, 51, 1, 1, 0, 0, 0);
    emptyRaster = MapAlgebra.addBandFromArray(emptyRaster, values, 1, 0.0);
    assertEquals("REAL_64BITS", RasterBandAccessors.getBandType(emptyRaster));
    assertEquals("REAL_64BITS", RasterBandAccessors.getBandType(emptyRaster, 2));
    double[] bandValues = MapAlgebra.bandAsArray(emptyRaster, 1);
    double[] expectedBandValuesD = new double[] {1.2, 1.1, 32.2, 43.2};
    for (int i = 0; i < bandValues.length; i++) {
      assertEquals(expectedBandValuesD[i], bandValues[i], 1e-9);
    }
    // create float raster
    emptyRaster = RasterConstructors.makeEmptyRaster(2, "F", 2, 2, 53, 51, 1, 1, 0, 0, 0);
    emptyRaster = MapAlgebra.addBandFromArray(emptyRaster, values, 1, 0.0);
    assertEquals("REAL_32BITS", RasterBandAccessors.getBandType(emptyRaster));
    assertEquals("REAL_32BITS", RasterBandAccessors.getBandType(emptyRaster, 2));
    bandValues = MapAlgebra.bandAsArray(emptyRaster, 1);
    float[] expectedBandValuesF = new float[] {1.2f, 1.1f, 32.2f, 43.2f};
    for (int i = 0; i < bandValues.length; i++) {
      assertEquals(expectedBandValuesF[i], bandValues[i], 1e-9);
    }

    // create integer raster
    emptyRaster = RasterConstructors.makeEmptyRaster(2, "I", 2, 2, 53, 51, 1, 1, 0, 0, 0);
    emptyRaster = MapAlgebra.addBandFromArray(emptyRaster, values, 1, 0.0);
    assertEquals("SIGNED_32BITS", RasterBandAccessors.getBandType(emptyRaster));
    assertEquals("SIGNED_32BITS", RasterBandAccessors.getBandType(emptyRaster, 2));
    bandValues = MapAlgebra.bandAsArray(emptyRaster, 1);
    int[] expectedBandValuesI = new int[] {1, 1, 32, 43};
    for (int i = 0; i < bandValues.length; i++) {
      assertEquals(expectedBandValuesI[i], bandValues[i], 1e-9);
    }

    // create byte raster
    emptyRaster = RasterConstructors.makeEmptyRaster(2, "B", 2, 2, 53, 51, 1, 1, 0, 0, 0);
    emptyRaster = MapAlgebra.addBandFromArray(emptyRaster, values, 1, 0.0);
    bandValues = MapAlgebra.bandAsArray(emptyRaster, 1);
    assertEquals("UNSIGNED_8BITS", RasterBandAccessors.getBandType(emptyRaster));
    assertEquals("UNSIGNED_8BITS", RasterBandAccessors.getBandType(emptyRaster, 2));
    byte[] expectedBandValuesB = new byte[] {1, 1, 32, 43};
    for (int i = 0; i < bandValues.length; i++) {
      assertEquals(expectedBandValuesB[i], bandValues[i], 1e-9);
    }

    // create short raster
    emptyRaster = RasterConstructors.makeEmptyRaster(2, "S", 2, 2, 53, 51, 1, 1, 0, 0, 0);
    emptyRaster = MapAlgebra.addBandFromArray(emptyRaster, values, 1, 0.0);
    assertEquals("SIGNED_16BITS", RasterBandAccessors.getBandType(emptyRaster));
    assertEquals("SIGNED_16BITS", RasterBandAccessors.getBandType(emptyRaster, 2));
    bandValues = MapAlgebra.bandAsArray(emptyRaster, 1);
    short[] expectedBandValuesS = new short[] {1, 1, 32, 43};
    for (int i = 0; i < bandValues.length; i++) {
      assertEquals(expectedBandValuesS[i], bandValues[i], 1e-9);
    }

    // create unsigned short raster
    values = new double[] {-1.2, 1.1, -32.2, 43.2};
    emptyRaster = RasterConstructors.makeEmptyRaster(2, "US", 2, 2, 53, 51, 1, 1, 0, 0, 0);
    emptyRaster = MapAlgebra.addBandFromArray(emptyRaster, values, 1, 0.0);
    assertEquals("UNSIGNED_16BITS", RasterBandAccessors.getBandType(emptyRaster));
    assertEquals("UNSIGNED_16BITS", RasterBandAccessors.getBandType(emptyRaster, 2));
    bandValues = MapAlgebra.bandAsArray(emptyRaster, 1);

    short[] expectedBandValuesUS = new short[] {-1, 1, -32, 43};
    for (int i = 0; i < bandValues.length; i++) {
      assertEquals(
          Short.toUnsignedInt(expectedBandValuesUS[i]),
          Short.toUnsignedInt((short) bandValues[i]),
          1e-9);
    }
  }

  @Test
  public void testBandPixelTypeIllegalBand() throws FactoryException {
    GridCoverage2D emptyRaster =
        RasterConstructors.makeEmptyRaster(2, "US", 2, 2, 53, 51, 1, 1, 0, 0, 0);
    IllegalArgumentException exception =
        assertThrows(
            IllegalArgumentException.class, () -> RasterBandAccessors.getBandType(emptyRaster, 5));
    assertEquals("Provided band index 5 is not present in the raster", exception.getMessage());
  }

  @Test
  public void testBandIsNoData() throws FactoryException {
    String[] dataTypes = new String[] {"B", "S", "US", "I", "F", "D"};
    int width = 3;
    int height = 3;
    double noDataValue = 5.0;
    double[] band1 = new double[width * height];
    double[] band2 = new double[width * height];
    Arrays.fill(band1, noDataValue);
    for (int k = 0; k < band2.length; k++) {
      band2[k] = k;
    }
    for (String dataType : dataTypes) {
      GridCoverage2D raster = RasterConstructors.makeEmptyRaster(2, dataType, 3, 3, 0, 0, 1);
      raster = MapAlgebra.addBandFromArray(raster, band1, 1, null);
      raster = MapAlgebra.addBandFromArray(raster, band2, 2, null);

      // Currently raster does not have a nodata value, isBandNoData always returns false
      assertFalse(RasterBandAccessors.bandIsNoData(raster, 1));
      assertFalse(RasterBandAccessors.bandIsNoData(raster, 2));

      // Set nodata value for both bands, now band 1 is filled with nodata values
      raster = RasterBandEditors.setBandNoDataValue(raster, 1, noDataValue);
      raster = RasterBandEditors.setBandNoDataValue(raster, 2, noDataValue);
      assertTrue(RasterBandAccessors.bandIsNoData(raster, 1));
      assertFalse(RasterBandAccessors.bandIsNoData(raster, 2));
    }
  }

  @Test
  public void testNaNNoDataValueStats() throws ParseException, FactoryException {
    // Same layout as a GDAL float raster with GDAL_NODATA=nan: two NaN pixels among 1..14 and 7.5
    double[] values = {Double.NaN, 1, 2, 3, 4, Double.NaN, 6, 7, 8, 9, 10, 11, 12, 13, 14, 7.5};
    GridCoverage2D raster =
        RasterBandEditors.setBandNoDataValue(
            RasterConstructors.makeNonEmptyRaster(
                1, "f", 4, 4, 0, 4, 1, -1, 0, 0, 4326, new double[][] {values}),
            1,
            Double.NaN);
    Double noDataValue = RasterBandAccessors.getBandNoDataValue(raster);
    assertNotNull(noDataValue);
    assertTrue(Double.isNaN(noDataValue));

    // The NaN pixels are nodata and must be excluded from the count.
    assertEquals(14, RasterBandAccessors.getCount(raster, 1, true));
    assertEquals(16, RasterBandAccessors.getCount(raster, 1, false));

    // 14 valid pixels: 1..14 without 5, plus 7.5, so the sum is 107.5.
    double[] stats = RasterBandAccessors.getSummaryStatsAll(raster, 1, true);
    assertEquals(14, stats[0], 0);
    assertEquals(107.5, stats[1], 1e-9);
    assertEquals(107.5 / 14, stats[2], 1e-9);
    assertEquals(1.0, stats[4], 1e-9);
    assertEquals(14.0, stats[5], 1e-9);
    // Keeping nodata pixels pollutes the statistics with NaN.
    double[] statsWithNoData = RasterBandAccessors.getSummaryStatsAll(raster, 1, false);
    assertEquals(16, statsWithNoData[0], 0);
    assertTrue(Double.isNaN(statsWithNoData[2]));

    assertFalse(RasterBandAccessors.bandIsNoData(raster, 1));

    Geometry roi = Constructors.geomFromWKT("POLYGON ((0 0, 4 0, 4 4, 0 4, 0 0))", 4326);
    assertEquals(
        14.0, RasterBandAccessors.getZonalStats(raster, roi, 1, "count", false, true), 1e-9);
    assertEquals(
        107.5 / 14, RasterBandAccessors.getZonalStats(raster, roi, 1, "mean", false, true), 1e-9);

    // A float band holding only NaN with a NaN nodata value is entirely nodata.
    GridCoverage2D empty = RasterConstructors.makeEmptyRaster(1, "F", 2, 2, 0, 0, 1);
    double[] allNaN = new double[4];
    Arrays.fill(allNaN, Double.NaN);
    GridCoverage2D allNoData = MapAlgebra.addBandFromArray(empty, allNaN, 1, Double.NaN);
    assertTrue(Double.isNaN(RasterBandAccessors.getBandNoDataValue(allNoData, 1)));
    assertTrue(RasterBandAccessors.bandIsNoData(allNoData, 1));
  }

  @Test
  public void testCountWithSignedZeroNoData() throws FactoryException {
    // -0.0 and 0.0 are the same nodata value, as everywhere else in the nodata helpers
    GridCoverage2D raster =
        RasterBandEditors.setBandNoDataValue(
            RasterConstructors.makeNonEmptyRaster(
                1, "f", 2, 2, 0, 0, 1, -1, 0, 0, 4326, new double[][] {{-0.0, 1, 0.0, 3}}),
            1,
            0.0);
    assertEquals(2, RasterBandAccessors.getCount(raster, 1, true));
    assertEquals(4, RasterBandAccessors.getCount(raster, 1, false));
  }

  @Test
  public void testZonalStatsTakeOnlyTheWindowOfTheGeometry() throws Exception {
    // The polygon selects 11 columns and 9 rows of a raster of 1200 x 900 pixels. Only that window
    // of the band has to be gone through, however large the raster is.
    int width = 1200, height = 900;
    RecordingRaster band = new RecordingRaster(width, height);
    for (int y = 0; y < height; y++) {
      for (int x = 0; x < width; x++) {
        band.setSample(x, y, 0, 1 + x + 1000d * y);
      }
    }
    ColorModel colorModel =
        new ComponentColorModel(
            new BogusColorSpace(1),
            new int[] {Double.SIZE},
            false,
            true,
            Transparency.OPAQUE,
            DataBuffer.TYPE_DOUBLE);
    // A north-up raster of unit pixels with its upper-left corner at (0, 0).
    GridGeometry2D gridGeometry =
        new GridGeometry2D(
            new GridEnvelope2D(0, 0, width, height),
            PixelInCell.CELL_CORNER,
            new AffineTransform2D(1, 0, 0, -1, 0, 0),
            DefaultEngineeringCRS.GENERIC_2D,
            null);
    GridCoverage2D raster =
        RasterUtils.create(
            new BufferedImage(colorModel, band, false, null),
            gridGeometry,
            new GridSampleDimension[] {new GridSampleDimension("band_0")},
            null);
    Geometry polygon =
        Constructors.geomFromWKT(
            "POLYGON ((600.2 -400.2, 610.7 -400.2, 610.7 -408.9, 600.2 -408.9, 600.2 -400.2))", 0);
    band.reads.clear();

    Double[] stats = RasterBandAccessors.getZonalStatsAll(raster, polygon, 1, false, true, false);

    double sum = 0;
    for (int y = 400; y < 409; y++) {
      for (int x = 600; x < 611; x++) {
        sum += 1 + x + 1000d * y;
      }
    }
    assertEquals(99, stats[0], 0d);
    assertEquals(sum, stats[1], 0d);
    assertFalse(band.reads.isEmpty());
    Rectangle window = new Rectangle(600, 400, 11, 9);
    for (Rectangle read : band.reads) {
      assertTrue("read " + read + ", outside " + window, window.contains(read));
    }
  }

  @Test
  public void testZonalStatsOfAGeometryThatBurnsManySpans() throws Exception {
    // The pixels of a geometry are kept as spans, and the mask is as large as they reach. Spans
    // that would take more memory than a mask of the whole raster are given up for such a mask.
    // The statistics are the same either way.
    int width = 20, height = 20;
    double[] cells = new double[width * height];
    for (int i = 0; i < cells.length; i++) {
      cells[i] = i + 1;
    }
    GridCoverage2D raster =
        RasterConstructors.makeNonEmptyRaster(
            1, "d", width, height, 0, 20, 1, -1, 0, 0, 0, new double[][] {cells});
    GeometryFactory factory = new GeometryFactory();
    // One point in each cell of the columns 5, 8 and 11, rows 2 to 17: 48 spans of one pixel.
    List<Coordinate> many = new ArrayList<>();
    for (int row = 2; row < 18; row++) {
      for (int col = 5; col < 12; col += 3) {
        many.add(new Coordinate(col + 0.5, 20 - row - 0.5));
      }
    }
    Geometry manyPoints = factory.createMultiPointFromCoords(many.toArray(new Coordinate[0]));
    Geometry fewPoints =
        factory.createMultiPointFromCoords(many.subList(0, 6).toArray(new Coordinate[0]));

    Rasterization.Selection few = Rasterization.select(fewPoints, raster, false);
    assertEquals(
        new Rectangle(5, 2, 7, 2),
        new Rectangle(few.x, few.y, few.mask.getWidth(), few.mask.getHeight()));
    Rasterization.Selection whole = Rasterization.select(manyPoints, raster, false);
    assertEquals(
        new Rectangle(0, 0, width, height),
        new Rectangle(whole.x, whole.y, whole.mask.getWidth(), whole.mask.getHeight()));

    assertStatsOfTheFullExtentMask(raster, fewPoints, cells);
    assertStatsOfTheFullExtentMask(raster, manyPoints, cells);
    Double[] stats =
        RasterBandAccessors.getZonalStatsAll(raster, manyPoints, 1, false, false, false);
    assertEquals(48, stats[0], 0d);
  }

  @Test
  public void testZonalStatsAreThoseOfThePixelsOfTheFullExtentMask() throws Exception {
    // Whatever window of the raster is read, the statistics are those of the pixels that
    // RS_AsRaster burns for the geometry at the raster's full extent, taken in row order.
    GeometryFactory factory = new GeometryFactory();
    Random random = new Random(2409);
    List<Object[]> rasters = new ArrayList<>();
    for (double[] grid :
        new double[][] {
          {37, 29, 10.5, 80.25, 0.5, -0.25, 0},
          {37, 29, 10.5, 73, 0.5, 0.25, 0},
          {30, 30, -123, 48, 1.0 / 3600, -1.0 / 3600, 4326},
          // Pixel sizes that are not binary fractions: a coordinate on a grid line of these,
          // divided
          // by the pixel size in floating point, can come out on either side of the line's index.
          {40, 30, 0, 0, 0.1, -0.1, 0},
          {40, 30, 0, 0, 0.1, 0.1, 0},
          // Northings of ten million and more, where the fill rounds the rows an edge spans.
          {40, 30, 500000, 11000000, 10, -10, 3857}
        }) {
      int width = (int) grid[0], height = (int) grid[1];
      double[] cells = new double[width * height];
      for (int i = 0; i < cells.length; i++) {
        cells[i] = (i * 7919L) % 211;
      }
      GridCoverage2D raster =
          RasterConstructors.makeNonEmptyRaster(
              1,
              "d",
              width,
              height,
              grid[2],
              grid[3],
              grid[4],
              grid[5],
              0,
              0,
              (int) grid[6],
              new double[][] {cells});
      rasters.add(new Object[] {RasterBandEditors.setBandNoDataValue(raster, 1, 3.0), cells});
    }
    // A raster whose grid range and image start at (2, 2): the cells 2..7 of a 10x10 raster.
    double[] source = new double[100];
    for (int i = 0; i < source.length; i++) {
      source[i] = i + 1;
    }
    GridCoverage2D whole =
        RasterConstructors.makeNonEmptyRaster(
            1, "d", 10, 10, 0, 10, 1, -1, 0, 0, 0, new double[][] {source});
    double[] cropped = new double[36];
    for (int row = 0; row < 6; row++) {
      for (int col = 0; col < 6; col++) {
        cropped[row * 6 + col] = source[(row + 2) * 10 + col + 2];
      }
    }
    for (boolean byEnvelope : new boolean[] {false, true}) {
      rasters.add(new Object[] {RasterizationTest.geotoolsCrop(whole, byEnvelope), cropped});
    }

    int compared = 0, empty = 0, outside = 0;
    for (Object[] entry : rasters) {
      GridCoverage2D raster = (GridCoverage2D) entry[0];
      double[] cells = (double[]) entry[1];
      Double noData = RasterBandAccessors.getBandNoDataValue(raster, 1);
      Envelope extent = GeometryFunctions.convexHull(raster).getEnvelopeInternal();
      double[] metadata = RasterAccessors.metadata(raster);
      for (int i = 0; i < 400; i++) {
        Geometry geom = randomGeometry(factory, random, extent, metadata[4], Math.abs(metadata[5]));
        geom.setSRID((int) metadata[8]);
        for (boolean allTouched : new boolean[] {false, true}) {
          for (boolean excludeNoData : new boolean[] {false, true}) {
            Double[] stats =
                RasterBandAccessors.getZonalStatsAll(
                    raster, geom, 1, allTouched, excludeNoData, true);
            if (stats == null) {
              assertFalse(geom.toText(), Rasterization.intersects(raster, geom));
              outside++;
              continue;
            }
            double[] mask =
                MapAlgebra.bandAsArray(
                    RasterConstructors.asRasterWithRasterExtent(
                        geom, raster, "d", allTouched, 1, null),
                    1);
            assertEquals(cells.length, mask.length);
            DescriptiveStatistics expected = new DescriptiveStatistics();
            for (int k = 0; k < mask.length; k++) {
              if (mask[k] != 0 && !(excludeNoData && noData != null && cells[k] == noData)) {
                expected.addValue(cells[k]);
              }
            }
            String label = geom.toText() + " allTouched=" + allTouched;
            assertEquals(label, expected.getN(), stats[0], 0d);
            if (expected.getN() == 0) {
              assertNull(label, stats[1]);
              empty++;
            } else {
              assertEquals(label, expected.getSum(), stats[1], 0d);
              assertEquals(label, expected.getMean(), stats[2], 0d);
              assertEquals(label, expected.getPercentile(50), stats[3], 0d);
              assertEquals(label, expected.getMin(), stats[7], 0d);
              assertEquals(label, expected.getMax(), stats[8], 0d);
            }
            compared++;
          }
        }
      }
    }
    assertTrue("compared: " + compared, compared > 5000);
    assertTrue("with no pixel: " + empty, empty > 50);
    assertTrue("outside the raster: " + outside, outside > 50);
  }

  @Test
  public void testZonalStatsWhereTheFillBurnsAPixelBesideThePolygon() throws Exception {
    // The right edge of this polygon lies on a column line of the raster, and one of its vertices
    // on the centre line of a pixel row. The fill then burns a pixel in the column after the
    // polygon. The statistics have to be those of the pixels the full-extent mask holds, with
    // that pixel as long as the mask has it.
    GridCoverage2D raster = rasterFromGeoTiff(resourceFolder + "raster/test1.tiff");
    Geometry polygon =
        Constructors.geomFromWKT(
            "POLYGON ((-13060268.29632965 4019852.3408444976, -13060340.62494237"
                + " 4020430.9697462684, -13060015.146185124 4020611.7912780717,"
                + " -13059653.503121518 4020611.7912780717, -13059653.503121518"
                + " 4020177.8196017435, -13060268.29632965 4019852.3408444976))",
            RasterAccessors.srid(raster));
    assertStatsOfTheFullExtentMask(raster, polygon, MapAlgebra.bandAsArray(raster, 1));
  }

  @Test
  public void testZonalStatsWhereTheFillBurnsAPixelBeforeThePolygon() throws Exception {
    // The left edge of each triangle lies on a column line of a raster with pixels of 0.1, and its
    // lower end on the centre line of a pixel row. The fill burns the pixel that end falls in, by
    // the floor of x / 0.1 in floating point. 0.3 / 0.1 is 2.9999999999999996, so for the triangle
    // at 0.3 that is the pixel in the column before the triangle. The statistics have to be those
    // of the pixels the full-extent mask holds, with that pixel as long as the mask has it.
    int width = 110, height = 24;
    double[] cells = new double[width * height];
    for (int i = 0; i < cells.length; i++) {
      cells[i] = i + 1;
    }
    GridCoverage2D raster =
        RasterConstructors.makeNonEmptyRaster(
            1, "d", width, height, 0, 0, 0.1, -0.1, 0, 0, 0, new double[][] {cells});
    GeometryFactory factory = new GeometryFactory();
    for (int column = 1; column <= 100; column++) {
      int row = 2 + column % 18;
      Coordinate tip = new Coordinate(column / 10d, -(row + 0.5) / 10);
      Coordinate top = new Coordinate(column / 10d, -row / 10d);
      Coordinate right = new Coordinate((column + 1) / 10d, -row / 10d);
      Geometry triangle = factory.createPolygon(new Coordinate[] {tip, top, right, tip});
      assertStatsOfTheFullExtentMask(raster, triangle, cells);
    }
  }

  @Test
  public void testZonalStatsWhereTheFillBurnsRowsBeyondThePolygon() throws Exception {
    // A northing of ten million or more is written with an exponent, 10999960 as 1.099996E7, and
    // the fill then rounds the rows an edge spans to tens of rows. This square of 4 by 4 pixels is
    // burned over the ten rows from the raster's top. The statistics have to be those of the pixels
    // the full-extent mask holds, with those rows as long as the mask has them.
    int width = 16, height = 16;
    double[] cells = new double[width * height];
    for (int i = 0; i < cells.length; i++) {
      cells[i] = i + 1;
    }
    Geometry square =
        Constructors.geomFromWKT(
            "POLYGON ((40 10999960, 80 10999960, 80 10999920, 40 10999920, 40 10999960))", 3857);
    for (boolean bottomUp : new boolean[] {false, true}) {
      GridCoverage2D raster =
          RasterConstructors.makeNonEmptyRaster(
              1,
              "d",
              width,
              height,
              0,
              bottomUp ? 11000000 - 10 * height : 11000000,
              10,
              bottomUp ? 10 : -10,
              0,
              0,
              3857,
              new double[][] {cells});
      assertStatsOfTheFullExtentMask(raster, square, cells);
    }
  }

  @Test
  public void testZonalStatsOnAGridWithPixelsNearTheSpacingOfDoubles() throws Exception {
    // Doubles are 0.125 apart at 1e15 and the row lines of this raster 0.15, so written as doubles
    // the two lines of a row are 0.125 or 0.25 apart. A window measured between two such lines can
    // come out a row higher than it is, and in the raster's last row it would then reach beyond
    // the raster. The window is counted in whole pixels instead.
    double top = 1e15;
    double[] cells = {1, 2, 3, 4, 5, 6, 7, 8, 9};
    GridCoverage2D raster =
        RasterConstructors.makeNonEmptyRaster(
            1, "d", 3, 3, 0, top, 1, -0.15, 0, 0, 0, new double[][] {cells});
    GeometryFactory factory = new GeometryFactory();
    // Every double between the raster's top and bottom edges.
    int points = 0;
    for (double y = Math.nextDown(top); y > top - 0.45; y = Math.nextDown(y)) {
      assertStatsOfTheFullExtentMask(raster, factory.createPoint(new Coordinate(1.5, y)), cells);
      points++;
    }
    assertEquals(3, points);

    Geometry inTheLastRow = Constructors.geomFromWKT("POINT (1 999999999999999.6)", 0);
    Double[] stats =
        RasterBandAccessors.getZonalStatsAll(raster, inTheLastRow, 1, false, false, false);
    assertEquals(1, stats[0], 0d);
    assertEquals(8, stats[1], 0d);
  }

  /**
   * Asserts that the count and the sum of a geometry's zonal statistics are those of the pixels
   * that RS_AsRaster burns for it at the raster's full extent, with and without allTouched.
   *
   * @param cells the raster's first band, in row order
   */
  private static void assertStatsOfTheFullExtentMask(
      GridCoverage2D raster, Geometry geom, double[] cells) throws FactoryException {
    for (boolean allTouched : new boolean[] {false, true}) {
      double[] mask =
          MapAlgebra.bandAsArray(
              RasterConstructors.asRasterWithRasterExtent(geom, raster, "d", allTouched, 1, null),
              1);
      int count = 0;
      double sum = 0;
      for (int k = 0; k < mask.length; k++) {
        if (mask[k] != 0) {
          count++;
          sum += cells[k];
        }
      }
      Double[] stats =
          RasterBandAccessors.getZonalStatsAll(raster, geom, 1, allTouched, false, false);
      String label = geom.toText() + " allTouched=" + allTouched;
      assertEquals(label, count, stats[0], 0d);
      if (count == 0) {
        assertNull(label, stats[1]);
      } else {
        assertEquals(label, sum, stats[1], 0d);
      }
    }
  }

  /**
   * A point, a line or a polygon in and around an extent, half of them with their coordinates on
   * the grid lines of the pixel size given or halfway between two of them, where the pixel centres
   * are.
   */
  private static Geometry randomGeometry(
      GeometryFactory factory, Random random, Envelope extent, double pixelX, double pixelY) {
    boolean onGrid = random.nextBoolean();
    int vertices = 1 + random.nextInt(4);
    Coordinate[] coords = new Coordinate[vertices];
    // Geometries are a few pixels across, so that many of them lie beside the raster.
    double centreX = extent.getMinX() + (random.nextDouble() * 1.3 - 0.15) * extent.getWidth();
    double centreY = extent.getMinY() + (random.nextDouble() * 1.3 - 0.15) * extent.getHeight();
    for (int i = 0; i < vertices; i++) {
      double x = centreX + (random.nextDouble() - 0.5) * 12 * pixelX;
      double y = centreY + (random.nextDouble() - 0.5) * 12 * pixelY;
      if (onGrid) {
        x =
            halfPixelsFrom(
                extent.getMinX(), Math.round((x - extent.getMinX()) / pixelX * 2), pixelX);
        y =
            halfPixelsFrom(
                extent.getMinY(), Math.round((y - extent.getMinY()) / pixelY * 2), pixelY);
      }
      coords[i] = new Coordinate(x, y);
    }
    if (vertices == 1) {
      return factory.createPoint(coords[0]);
    }
    if (vertices == 2 || random.nextBoolean()) {
      return factory.createLineString(coords);
    }
    Geometry hull = factory.createMultiPointFromCoords(coords).convexHull();
    return hull instanceof Polygon ? hull : factory.createLineString(coords);
  }

  /**
   * The coordinate a number of half pixels from an origin, as the decimal number it is: 0.3 for six
   * half pixels of 0.1 from 0, where 0 + 6 * 0.05 in floating point is 0.30000000000000004.
   */
  private static double halfPixelsFrom(double origin, long halfPixels, double pixel) {
    return BigDecimal.valueOf(halfPixels)
        .multiply(BigDecimal.valueOf(pixel))
        .divide(BigDecimal.valueOf(2))
        .add(BigDecimal.valueOf(origin))
        .doubleValue();
  }

  /** A band of doubles in memory that records every region whose samples are taken from it. */
  private static final class RecordingRaster extends WritableRaster {
    final List<Rectangle> reads = new ArrayList<>();

    RecordingRaster(int width, int height) {
      super(new BandedSampleModel(DataBuffer.TYPE_DOUBLE, width, height, 1), new Point(0, 0));
    }

    @Override
    public double[] getSamples(int x, int y, int w, int h, int b, double[] dArray) {
      reads.add(new Rectangle(x, y, w, h));
      return super.getSamples(x, y, w, h, b, dArray);
    }
  }
}
