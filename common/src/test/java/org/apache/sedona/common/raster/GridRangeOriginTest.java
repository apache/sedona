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

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;

import java.awt.Rectangle;
import java.io.IOException;
import org.apache.sedona.common.Functions;
import org.apache.sedona.common.raster.serde.Serde;
import org.geotools.api.parameter.ParameterValueGroup;
import org.geotools.api.referencing.FactoryException;
import org.geotools.api.referencing.operation.TransformException;
import org.geotools.coverage.grid.GridCoverage2D;
import org.geotools.coverage.processing.operation.Crop;
import org.geotools.geometry.GeneralBounds;
import org.geotools.geometry.jts.JTS;
import org.geotools.geometry.jts.ReferencedEnvelope;
import org.junit.Test;
import org.locationtech.jts.geom.Geometry;
import org.locationtech.jts.io.ParseException;
import org.locationtech.jts.io.WKTReader;

public class GridRangeOriginTest extends RasterTestBase {

  /**
   * The cells 2..7 of both axes of a 10x10 unit raster: the square from (2, 2) to (8, 8). A
   * GeoTools crop keeps the source grid-to-world transform and starts the range at the first cell
   * it keeps, here [2..7, 2..7].
   */
  private static GridCoverage2D geotoolsCrop(boolean byEnvelope) {
    double[][] values = new double[1][100];
    for (int i = 0; i < 100; i++) {
      values[0][i] = i + 1;
    }
    GridCoverage2D whole =
        RasterConstructors.makeNonEmptyRaster(1, "d", 10, 10, 0, 10, 1, -1, 0, 0, 0, values);
    Crop crop = new Crop();
    ParameterValueGroup parameters = crop.getParameters();
    parameters.parameter("Source").setValue(whole);
    ReferencedEnvelope region =
        new ReferencedEnvelope(2.25, 7.75, 2.25, 7.75, whole.getCoordinateReferenceSystem2D());
    if (byEnvelope) {
      parameters.parameter(Crop.PARAMNAME_ENVELOPE).setValue(new GeneralBounds(region));
    } else {
      parameters.parameter(Crop.PARAMNAME_ROI).setValue(JTS.toGeometry(region));
    }
    GridCoverage2D raster = (GridCoverage2D) crop.doOperation(parameters, null);
    assertEquals(new Rectangle(2, 2, 6, 6), raster.getGridGeometry().getGridRange2D());
    return raster;
  }

  @Test
  public void testLargePixelCoordinatesRoundTripWithGridOffset() throws TransformException {
    GridCoverage2D raster = geotoolsCrop(true);
    int pixel = Integer.MAX_VALUE;
    double x = RasterAccessors.getWorldCoordX(raster, pixel, pixel);
    double y = RasterAccessors.getWorldCoordY(raster, pixel, pixel);
    assertEquals(2d + (pixel - 1d), x, 0d);
    assertEquals(8d - (pixel - 1d), y, 0d);
    assertEquals(pixel, RasterAccessors.getGridCoordX(raster, x, y));
    assertEquals(pixel, RasterAccessors.getGridCoordY(raster, x, y));
  }

  @Test
  public void testFunctionsOnARasterWhoseGridRangeDoesNotStartAtZero()
      throws FactoryException, TransformException, ParseException, IOException,
          ClassNotFoundException {
    Geometry polygon = new WKTReader().read("POLYGON ((3 3, 6 3, 6 6, 3 6, 3 3))");
    // First row of the crop is source row 2, columns 2..7: 23, 24, 25, 26, 27, 28.
    double[] expectedBand = {
      23, 24, 25, 26, 27, 28,
      33, 34, 35, 36, 37, 38,
      43, 44, 45, 46, 47, 48,
      53, 54, 55, 56, 57, 58,
      63, 64, 65, 66, 67, 68,
      73, 74, 75, 76, 77, 78
    };
    for (boolean byEnvelope : new boolean[] {true, false}) {
      GridCoverage2D raster = geotoolsCrop(byEnvelope);
      String label = byEnvelope ? "envelope" : "roi";

      double[] meta = RasterAccessors.metadata(raster);
      assertEquals(label, 2, meta[0], 0d);
      assertEquals(label, 8, meta[1], 0d);
      assertEquals(label, 6, meta[2], 0d);
      assertEquals(label, 6, meta[3], 0d);
      assertEquals(label, 2, RasterAccessors.getUpperLeftX(raster), 0d);
      assertEquals(label, 8, RasterAccessors.getUpperLeftY(raster), 0d);

      assertEquals(
          label, "POINT (2 8)", Functions.asWKT(PixelFunctions.getPixelAsPoint(raster, 1, 1)));

      double[] band = MapAlgebra.bandAsArray(raster, 1);
      assertArrayEquals(label, expectedBand, band, 0d);

      GridCoverage2D roundTrip = Serde.deserialize(Serde.serialize(raster));
      assertEquals(label, new Rectangle(2, 2, 6, 6), roundTrip.getGridGeometry().getGridRange2D());
      assertArrayEquals(label, expectedBand, MapAlgebra.bandAsArray(roundTrip, 1), 0d);

      assertEquals(
          34d, PixelFunctions.value(raster, new WKTReader().read("POINT (3.5 6.5)"), 1), 0d);

      GridCoverage2D clipped = RasterBandEditors.clip(raster, 1, polygon, false, 0, true, true);
      assertNotNull(label, clipped);
      GridCoverage2D clippedUncropped =
          RasterBandEditors.clip(raster, 1, polygon, false, 0, false, true);
      assertNotNull(label, clippedUncropped);
      assertEquals(label, 6, RasterAccessors.getWidth(clippedUncropped));
      assertEquals(label, 6, RasterAccessors.getHeight(clippedUncropped));

      GridCoverage2D updated =
          PixelFunctionEditors.setValues(raster, 1, polygon, 500, false, false);
      assertEquals(
          500d, PixelFunctions.value(updated, new WKTReader().read("POINT (4.5 4.5)"), 1), 0d);
      assertEquals(
          34d, PixelFunctions.value(updated, new WKTReader().read("POINT (3.5 6.5)"), 1), 0d);
    }
  }
}
