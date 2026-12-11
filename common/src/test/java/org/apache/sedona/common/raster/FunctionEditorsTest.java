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
import java.util.Arrays;
import org.apache.sedona.common.Constructors;
import org.geotools.api.referencing.FactoryException;
import org.geotools.api.referencing.operation.TransformException;
import org.geotools.coverage.grid.GridCoverage2D;
import org.junit.Test;
import org.locationtech.jts.geom.Geometry;
import org.locationtech.jts.io.ParseException;

public class FunctionEditorsTest extends RasterTestBase {

  @Test
  public void testSetValuesWithEmptyRaster()
      throws FactoryException, ParseException, TransformException {
    GridCoverage2D emptyRaster = RasterConstructors.makeEmptyRaster(1, 5, 5, 0, 0, 1, -1, 0, 0, 0);
    double[] values =
        new double[] {1, 1, 1, 0, 0, 0, 1, 2, 3, 3, 5, 6, 7, 0, 0, 3, 0, 0, 3, 0, 0, 0, 0, 0, 0};
    emptyRaster = MapAlgebra.addBandFromArray(emptyRaster, values, 1, 0d);
    double[] newValues = new double[] {11, 12, 13, 14, 15, 16, 17, 18, 19};
    GridCoverage2D raster =
        PixelFunctionEditors.setValues(emptyRaster, 1, 2, 2, 3, 3, newValues, true);
    double[] actual = MapAlgebra.bandAsArray(raster, 1);
    double[] expected =
        new double[] {
          1.0, 1.0, 1.0, 0.0, 0.0, 0.0, 11.0, 12.0, 13.0, 3.0, 5.0, 14.0, 15.0, 0.0, 0.0, 3.0, 0.0,
          0.0, 19.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0
        };
    assertArrayEquals(actual, expected, 0.0);

    raster = PixelFunctionEditors.setValues(emptyRaster, 1, 2, 2, 3, 3, newValues);
    actual = MapAlgebra.bandAsArray(raster, 1);
    expected =
        new double[] {
          1.0, 1.0, 1.0, 0.0, 0.0, 0.0, 11.0, 12.0, 13.0, 3.0, 5.0, 14.0, 15.0, 16.0, 0.0, 3.0,
          17.0, 18.0, 19.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0
        };
    assertArrayEquals(actual, expected, 0.0);

    // Test Rasterization with GeometryCollection
    emptyRaster = RasterConstructors.makeEmptyRaster(1, 10, 10, 0, 0, 1, -1, 0, 0, 0);
    String polygon =
        "GEOMETRYCOLLECTION(POINT(1.5 -4.5), POINT(2 -2), MULTIPOINT((4 -4), (6 -6)), LINESTRING(1 -1, 8 -1), MULTILINESTRING((2 -8, 7 -8), (3 -6, 5 -6)), POLYGON((3 -3, 5 -3, 5 -5, 3 -5, 3 -3)), MULTIPOLYGON(((6 -2, 8 -2, 8 -4, 6 -4, 6 -2)),((1 -7, 2 -7, 2 -9, 1 -9, 1 -7))))";
    Geometry geom = Constructors.geomFromWKT(polygon, 0);
    GridCoverage2D result = PixelFunctionEditors.setValues(emptyRaster, 1, geom, 10, false, false);
    actual = MapAlgebra.bandAsArray(result, 1);
    // Without allTouched a line burns the cells its ends are in and the integer line between
    // them, and an end on a grid line is in the cell after it. The three lines end on the column
    // lines x = 8, x = 7 and x = 5 and burn the cell after that line as well, as in GDAL
    // (GH-3322).
    expected =
        new double[] {
          0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 10.0, 10.0, 10.0, 10.0, 10.0, 10.0,
          10.0, 10.0, 0.0, 0.0, 0.0, 10.0, 0.0, 0.0, 0.0, 10.0, 10.0, 0.0, 0.0, 0.0, 0.0, 0.0, 10.0,
          10.0, 0.0, 10.0, 10.0, 0.0, 0.0, 0.0, 10.0, 0.0, 10.0, 10.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0,
          0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 10.0, 10.0, 10.0, 10.0, 0.0,
          0.0, 0.0, 0.0, 10.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 10.0, 10.0, 10.0, 10.0,
          10.0, 10.0, 10.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0
        };
    assertArrayEquals(actual, expected, 0.0);

    // Test Rasterization on Polygons with holes
    polygon =
        "POLYGON ((2.5 -2.5, 7.5 -2.5, 7.5 -7.5, 2.5 -7.5, 2.5 -2.5), (4 -4, 6 -4, 6 -6, 4 -6, 4 -4))";
    geom = Constructors.geomFromWKT(polygon, 0);
    result = PixelFunctionEditors.setValues(emptyRaster, 1, geom, 10, false, false);
    actual = MapAlgebra.bandAsArray(result, 1);
    expected =
        new double[] {
          0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0,
          0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 10.0, 10.0, 10.0,
          10.0, 10.0, 10.0, 0.0, 0.0, 0.0, 0.0, 10.0, 10.0, 0.0, 0.0, 10.0, 10.0, 0.0, 0.0, 0.0,
          0.0, 10.0, 10.0, 0.0, 0.0, 10.0, 10.0, 0.0, 0.0, 0.0, 0.0, 10.0, 10.0, 10.0, 10.0, 10.0,
          10.0, 0.0, 0.0, 0.0, 0.0, 10.0, 10.0, 10.0, 10.0, 10.0, 10.0, 0.0, 0.0, 0.0, 0.0, 0.0,
          0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0
        };
    assertArrayEquals(actual, expected, 0.0);
  }

  @Test
  public void testSetValuesWithGeomInRaster()
      throws IOException, ParseException, FactoryException, TransformException {
    GridCoverage2D raster =
        rasterFromGeoTiff(resourceFolder + "raster_geotiff_color/FAA_UTM18N_NAD83.tif");
    String polygon =
        "POLYGON ((236722 4204770, 243900 4204770, 243900 4197590, 236722 4197590, 236722 4204770))";
    Geometry geom = Constructors.geomFromWKT(polygon, 26918);

    GridCoverage2D result = PixelFunctionEditors.setValues(raster, 1, geom, 10, true, false);

    // The polygon's upper-left corner (236722, 4204770) is in pixel (548, 549) of this raster: row
    // 549 starts at y = 4204771.0155. With allTouched that pixel is set, and the pixel above it,
    // which the polygon does not reach, keeps its value.
    Geometry point = Constructors.geomFromWKT("POINT (236698.272 4204770.5)", 26918);
    double actual = PixelFunctions.value(result, point, 1);
    double expected = 10.0;
    assertEquals(expected, actual, 0d);
    point = Constructors.geomFromWKT("POINT (236698.272 4204794.5)", 26918);
    assertEquals(
        PixelFunctions.value(raster, point, 1), PixelFunctions.value(result, point, 1), 0d);

    result = PixelFunctionEditors.setValues(raster, 1, geom, 10, false);

    point = Constructors.geomFromWKT("POINT (243700 4197797)", 26918);
    actual = PixelFunctions.value(result, point, 1);
    expected = 10.0;
    assertEquals(expected, actual, 0d);

    point = Constructors.geomFromWKT("POINT (240311 4202806)", 26918);
    actual = PixelFunctions.value(result, point, 1);
    assertEquals(expected, actual, 0d);

    point = Constructors.geomFromWKT("POINT (241800 4199660)", 26918);
    actual = PixelFunctions.value(result, point, 1);
    assertEquals(expected, actual, 0d);
  }

  @Test
  public void testSetValuesWithGeomOnDecimalGrid()
      throws ParseException, FactoryException, TransformException {
    // The geometry is rasterized onto a mask cropped to it, and the mask is placed on the raster
    // at the cell its origin falls in. The origin is on a grid line of the raster, and the cell
    // index of a coordinate on a grid line, computed in floating point, can come out just short of
    // it: 2.999999999999999 for row line 3 of this raster. The mask then lands one row early.
    GridCoverage2D raster =
        RasterConstructors.makeEmptyRaster(1, "d", 6, 6, 0, 0.7, 1, -0.1, 0, 0, 4326);
    Geometry line = Constructors.geomFromWKT("LINESTRING (1.5 0.35, 4.5 0.35)", 4326);
    double[] expected = new double[36];
    Arrays.fill(expected, 3 * 6 + 1, 3 * 6 + 5, 10);
    for (boolean allTouched : new boolean[] {false, true}) {
      GridCoverage2D result =
          PixelFunctionEditors.setValues(raster, 1, line, 10, allTouched, false);
      assertArrayEquals(expected, MapAlgebra.bandAsArray(result, 1), 0d);
    }
  }

  @Test
  public void testSetValuesWithRasterNoSRID()
      throws IOException, ParseException, FactoryException, TransformException {
    GridCoverage2D raster =
        rasterFromGeoTiff(resourceFolder + "raster_geotiff_color/FAA_UTM18N_NAD83.tif");
    String polygon =
        "POLYGON ((-77.9148 37.9545, -77.9123 37.8898, -77.9938 37.8878, -77.9964 37.9524, -77.9148 37.9545))";
    Geometry geom = Constructors.geomFromWKT(polygon, 0);

    GridCoverage2D result = PixelFunctionEditors.setValues(raster, 1, geom, 10, true, false);

    Geometry point = Constructors.geomFromWKT("POINT (-77.9146 37.8916)", 0);
    double actual = PixelFunctions.value(result, point, 1);
    double expected = 10.0;
    assertEquals(expected, actual, 0d);

    result = PixelFunctionEditors.setValues(raster, 1, geom, 10, false);

    point = Constructors.geomFromWKT("POINT (-77.9146 37.8916)", 0);
    actual = PixelFunctions.value(result, point, 1);
    expected = 10.0;
    assertEquals(expected, actual, 0d);

    point = Constructors.geomFromWKT("POINT (-77.9549 37.9357)", 0);
    actual = PixelFunctions.value(result, point, 1);
    assertEquals(expected, actual, 0d);
  }

  @Test
  public void testSetValuesWithGeomOnARasterWhoseCrsHasNoEpsgCode() throws Exception {
    // The SRID of this raster is 0, and the raster has a CRS: the geometry is moved into it, and
    // the raster keeps it. A geometry without an SRID is in EPSG:4326, as it is for a raster in an
    // EPSG CRS.
    GridCoverage2D grid = numberedGridWithoutACrs();
    GridCoverage2D raster = RasterEditors.setCrs(grid, CRS_WITHOUT_EPSG_CODE);
    String wkt =
        "POLYGON ((-95.998 39.002, -95.992 39.002, -95.992 39.007, -95.998 39.007, -95.998 39.002))";
    Geometry moved = movedByHand(Constructors.geomFromWKT(wkt, 4326), raster);
    double[] expected =
        MapAlgebra.bandAsArray(PixelFunctionEditors.setValues(grid, 1, moved, -7, false, false), 1);
    assertEquals(2860, Arrays.stream(expected).filter(value -> value == -7).count());

    for (int srid : new int[] {4326, 0}) {
      GridCoverage2D result =
          PixelFunctionEditors.setValues(
              raster, 1, Constructors.geomFromWKT(wkt, srid), -7, false, false);
      assertArrayEquals("SRID " + srid, expected, MapAlgebra.bandAsArray(result, 1), 0d);
      assertEquals(0, RasterAccessors.srid(result));
      assertEquals(RasterAccessors.crs(raster, "wkt1"), RasterAccessors.crs(result, "wkt1"));
    }
  }

  @Test
  public void testSetValuesLeavesARasterWithoutACrsWithoutOne() throws Exception {
    GridCoverage2D grid = numberedGridWithoutACrs();
    Geometry polygon =
        Constructors.geomFromWKT("POLYGON ((200 200, 700 200, 700 800, 200 800, 200 200))", 0);
    GridCoverage2D result = PixelFunctionEditors.setValues(grid, 1, polygon, -7, false, false);
    double[] values = MapAlgebra.bandAsArray(result, 1);
    assertEquals(3000, Arrays.stream(values).filter(value -> value == -7).count());
    assertEquals(0, RasterAccessors.srid(result));
    assertEquals("0", RasterAccessors.crs(result));
  }

  @Test
  public void testSetValuesWithRaster()
      throws IOException, FactoryException, ParseException, TransformException {
    GridCoverage2D raster =
        rasterFromGeoTiff(resourceFolder + "raster_geotiff_color/FAA_UTM18N_NAD83.tif");
    String polygon =
        "POLYGON ((-8682522.873537656 4572703.890837922, -8673439.664183248 4572993.532747675, -8673155.57366801 4563873.2099182755, -8701890.325907696 4562931.7093397, -8682522.873537656 4572703.890837922))";
    Geometry geom = Constructors.geomFromWKT(polygon, 3857);

    GridCoverage2D result = PixelFunctionEditors.setValues(raster, 1, geom, 10, true, false);

    Geometry point = Constructors.geomFromWKT("POINT (243700 4197797)", 26918);
    double actual = PixelFunctions.value(result, point, 1);
    double expected = 10.0;
    assertEquals(expected, actual, 0d);
    result = PixelFunctionEditors.setValues(raster, 1, geom, 10, false);

    point = Constructors.geomFromWKT("POINT (243700 4197797)", 26918);
    actual = PixelFunctions.value(result, point, 1);
    expected = 10.0;
    assertEquals(expected, actual, 0d);

    point = Constructors.geomFromWKT("POINT (235749.0869 4200557.7397)", 26918);
    actual = PixelFunctions.value(result, point, 1);
    assertEquals(expected, actual, 0d);

    point = Constructors.geomFromWKT("POINT (240311 4202806)", 26918);
    actual = PixelFunctions.value(result, point, 1);
    assertEquals(expected, actual, 0d);

    point = Constructors.geomFromWKT("POINT (223670 4197650)", 26918);
    actual = PixelFunctions.value(result, point, 1);
    assertEquals(expected, actual, 0d);

    point = Constructors.geomFromWKT("POINT (243850 4197640)", 26918);
    actual = PixelFunctions.value(result, point, 1);
    assertEquals(expected, actual, 0d);
  }

  @Test
  public void testSetValuesGeomVariant()
      throws FactoryException, ParseException, TransformException {
    GridCoverage2D emptyRaster = RasterConstructors.makeEmptyRaster(1, 4, 6, 1, -1, 1, -1, 0, 0, 0);
    double[] values =
        new double[] {0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0};
    emptyRaster = MapAlgebra.addBandFromArray(emptyRaster, values, 1);
    Geometry geom =
        Constructors.geomFromWKT("LINESTRING(1 -1, 1 -4, 2 -2, 3 -3, 4 -4, 5 -4, 6 -6)", 0);
    GridCoverage2D raster = PixelFunctionEditors.setValues(emptyRaster, 1, geom, 4235, false);
    double[] actual = MapAlgebra.bandAsArray(raster, 1);
    // Every vertex of this polyline lands exactly on a pixel corner, and is in the pixel after the
    // corner. Without allTouched each segment burns the integer line between the pixels of its two
    // ends, as GDAL does (GH-3322): (0, 3), the pixel of the vertex (1 -4), is one of them, and
    // so is (1, 2), which the segment from (1 -4) to (2 -2) does not pass through.
    double[] expected =
        new double[] {
          4235.0, 0.0, 0.0, 0.0, 4235.0, 4235.0, 0.0, 0.0, 4235.0, 4235.0, 4235.0, 0.0, 4235.0, 0.0,
          0.0, 4235.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0
        };
    assertArrayEquals(expected, actual, 0.1d);

    // Point on the raster's right edge (x = 5 on a raster spanning x 1..5). Under GDAL's half-open
    // rule a cell does not contain its right edge, so the point covers no pixel and the raster is
    // left unchanged, as with rasterio all_touched=True.
    geom = Constructors.geomFromWKT("POINT(5 -5)", 0);
    raster = PixelFunctionEditors.setValues(emptyRaster, 1, geom, 35);
    actual = MapAlgebra.bandAsArray(raster, 1);
    expected =
        new double[] {
          0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0,
          0.0, 0.0, 0.0, 0.0, 0.0, 0.0
        };
    assertArrayEquals(expected, actual, 0.1d);

    // MultiPoint: each point burns the one half-open cell containing it, as in GDAL. (2 -2) and
    // (3 -3) sit on grid corners and (2 -1) on the top edge, so each burns the cell right of and
    // below it; (4 -7) lies on the bottom edge and burns nothing.
    geom = Constructors.geomFromWKT("MULTIPOINT((2 -2), (2 -1), (3 -3), (4 -7))", 0);
    raster = PixelFunctionEditors.setValues(emptyRaster, 1, geom, 400, false);
    actual = MapAlgebra.bandAsArray(raster, 1);
    expected =
        new double[] {
          0.0, 400.0, 0.0, 0.0, 0.0, 400.0, 0.0, 0.0, 0.0, 0.0, 400.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0,
          0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0
        };
    assertArrayEquals(expected, actual, 0.1d);

    // Polygon. In pixels it is the triangle (0, 0), (5, 5), (3, 0), and the raster ends at x = 4.
    // The centre of pixel (3, 2), at (3.5, 2.5), is inside it: the right edge crosses that row's
    // centre line at x = 4. That intercept is at the raster's edge and used to be dropped, which
    // left the pixel out (GH-3595).
    geom = Constructors.geomFromWKT("POLYGON((1 -1, 3 -3, 6 -6, 4 -1, 1 -1))", 0);
    raster = PixelFunctionEditors.setValues(emptyRaster, 1, geom, 255, false);
    actual = MapAlgebra.bandAsArray(raster, 1);
    expected =
        new double[] {
          255.0, 255.0, 255.0, 0.0, 0.0, 255.0, 255.0, 255.0, 0.0, 0.0, 255.0, 255.0, 0.0, 0.0, 0.0,
          255.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0
        };
    assertArrayEquals(expected, actual, 0.1d);

    // Polygon bigger than raster
    geom = Constructors.geomFromWKT("POLYGON((-1 1, 3 4, 4 -4, 5 -5, 9 -9, -1 1))", 0);
    raster = PixelFunctionEditors.setValues(emptyRaster, 1, geom, 56);
    actual = MapAlgebra.bandAsArray(raster, 1);
    expected =
        new double[] {
          56.0, 56.0, 56.0, 0.0, 0.0, 56.0, 56.0, 0.0, 0.0, 0.0, 56.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0,
          0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0
        };
    assertArrayEquals(expected, actual, 0.1d);
  }

  @Test
  public void testSetValueWithEmptyRaster() throws FactoryException {
    GridCoverage2D emptyRaster = RasterConstructors.makeEmptyRaster(1, 5, 5, 0, 0, 1, -1, 0, 0, 0);
    double[] values =
        new double[] {1, 1, 1, 0, 0, 0, 1, 2, 3, 3, 5, 6, 7, 0, 0, 3, 0, 0, 3, 0, 0, 0, 0, 0, 0};
    emptyRaster = MapAlgebra.addBandFromArray(emptyRaster, values, 1, 0d);
    double newValue = 1777;
    GridCoverage2D raster = PixelFunctionEditors.setValue(emptyRaster, 1, 2, 2, newValue);
    double[] actual = MapAlgebra.bandAsArray(raster, 1);
    double[] expected =
        new double[] {
          1.0, 1.0, 1.0, 0.0, 0.0, 0.0, 1777.0, 2.0, 3.0, 3.0, 5.0, 6.0, 7.0, 0.0, 0.0, 3.0, 0.0,
          0.0, 3.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0
        };
    assertArrayEquals(expected, actual, 0.1d);

    newValue = 8723;
    raster = PixelFunctionEditors.setValue(emptyRaster, 2, 2, newValue);
    actual = MapAlgebra.bandAsArray(raster, 1);
    expected =
        new double[] {
          1.0, 1.0, 1.0, 0.0, 0.0, 0.0, 8723.0, 2.0, 3.0, 3.0, 5.0, 6.0, 7.0, 0.0, 0.0, 3.0, 0.0,
          0.0, 3.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0
        };
    assertArrayEquals(expected, actual, 0.1d);
  }
}
