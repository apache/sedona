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

import java.awt.*;
import java.awt.image.BufferedImage;
import java.awt.image.WritableRaster;
import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import javax.media.jai.RasterFactory;
import org.geotools.api.geometry.Bounds;
import org.geotools.api.geometry.Position;
import org.geotools.api.parameter.GeneralParameterValue;
import org.geotools.api.referencing.FactoryException;
import org.geotools.api.referencing.crs.CoordinateReferenceSystem;
import org.geotools.api.referencing.operation.TransformException;
import org.geotools.coverage.grid.GridCoordinates2D;
import org.geotools.coverage.grid.GridCoverage2D;
import org.geotools.coverage.grid.GridCoverageFactory;
import org.geotools.gce.geotiff.GeoTiffReader;
import org.geotools.gce.geotiff.GeoTiffWriter;
import org.geotools.geometry.Position2D;
import org.geotools.geometry.jts.JTS;
import org.geotools.geometry.jts.ReferencedEnvelope;
import org.geotools.referencing.CRS;
import org.geotools.referencing.crs.DefaultGeographicCRS;
import org.junit.Assert;
import org.junit.Before;
import org.locationtech.jts.geom.Geometry;

public class RasterTestBase {
  String arc =
      "NCOLS 2\nNROWS 2\nXLLCORNER 378922\nYLLCORNER 4072345\nCELLSIZE 30\nNODATA_VALUE 0\n0 1 2 3\n";

  protected static final String resourceFolder =
      System.getProperty("user.dir") + "/../spark/common/src/test/resources/";

  protected static final double FP_TOLERANCE = 1E-4;

  /**
   * A Lambert conformal conic CRS that no EPSG code stands for. A raster in it has a CRS, and its
   * SRID is 0 as the SRID of a raster without a CRS is.
   */
  protected static final String CRS_WITHOUT_EPSG_CODE =
      "+proj=lcc +lat_1=33 +lat_2=45 +lat_0=39 +lon_0=-96 +x_0=0 +y_0=0 +datum=WGS84 +units=m +no_defs";

  /**
   * A raster without a CRS of 100 by 100 pixels of size 10, with its lower left corner at (0, 0).
   * Its pixels are numbered from 1, row by row. In {@link #CRS_WITHOUT_EPSG_CODE} it is a square
   * kilometre from 96 degrees west and 39 degrees north.
   */
  protected static GridCoverage2D numberedGridWithoutACrs() throws FactoryException {
    double[] numbers = new double[100 * 100];
    for (int i = 0; i < numbers.length; i++) {
      numbers[i] = i + 1;
    }
    return RasterConstructors.makeNonEmptyRaster(
        1, "d", 100, 100, 0, 1000, 10, -10, 0, 0, 0, new double[][] {numbers});
  }

  /**
   * A geometry given in longitude and latitude as it is in the CRS of a raster, without an SRID.
   * GeoTools moves it here, and none of the raster functions has a part in it, so that it is what
   * to compare them with on the same grid without a CRS.
   */
  protected static Geometry movedByHand(Geometry lonLat, GridCoverage2D raster)
      throws FactoryException, TransformException {
    Geometry moved =
        JTS.transform(
            lonLat,
            CRS.findMathTransform(
                DefaultGeographicCRS.WGS84, raster.getCoordinateReferenceSystem(), true));
    moved.setSRID(0);
    return moved;
  }

  protected GridCoverage2D oneBandRaster;
  protected GridCoverage2D multiBandRaster;
  byte[] geoTiff;
  byte[] testNc;
  String ncFile = resourceFolder + "raster/netcdf/test.nc";

  @Before
  public void setup() throws IOException {
    oneBandRaster = RasterConstructors.fromArcInfoAsciiGrid(arc.getBytes(StandardCharsets.UTF_8));
    multiBandRaster = createMultibandRaster();
    ByteArrayOutputStream bos = new ByteArrayOutputStream();
    new GeoTiffWriter(bos).write(multiBandRaster, new GeneralParameterValue[] {});
    geoTiff = bos.toByteArray();
    File file = new File(ncFile);
    testNc = Files.readAllBytes(file.toPath());
  }

  GridCoverage2D createEmptyRaster(int numBands) throws FactoryException {
    int widthInPixel = 4;
    int heightInPixel = 5;
    double upperLeftX = 101;
    double upperLeftY = 102;
    double cellSize = 2;
    return RasterConstructors.makeEmptyRaster(
        numBands, widthInPixel, heightInPixel, upperLeftX, upperLeftY, cellSize);
  }

  GridCoverage2D createRandomRaster(
      int dataBufferType,
      int widthInPixel,
      int heightInPixel,
      double upperLeftX,
      double upperLeftY,
      double pixelSize,
      int numBand,
      String crsCode) {
    WritableRaster raster =
        RasterFactory.createBandedRaster(
            dataBufferType, widthInPixel, heightInPixel, numBand, null);
    for (int b = 0; b < numBand; b++) {
      for (int y = 0; y < heightInPixel; y++) {
        for (int x = 0; x < widthInPixel; x++) {
          double value = Math.random() * 255;
          raster.setSample(x, y, b, value);
        }
      }
    }
    CoordinateReferenceSystem crs = null;
    if (crsCode != null && !crsCode.isEmpty()) {
      try {
        crs = CRS.decode(crsCode, true);
      } catch (FactoryException e) {
        throw new RuntimeException(e);
      }
    }
    double x1 = upperLeftX;
    double x2 = upperLeftX + widthInPixel * pixelSize;
    double y1 = upperLeftY - heightInPixel * pixelSize;
    double y2 = upperLeftY;
    ReferencedEnvelope referencedEnvelope = new ReferencedEnvelope(x1, x2, y1, y2, crs);
    GridCoverageFactory factory = new GridCoverageFactory();
    return factory.create("random-raster", raster, referencedEnvelope);
  }

  GridCoverage2D createMultibandRaster() throws IOException {
    GridCoverageFactory factory = new GridCoverageFactory();
    BufferedImage image = new BufferedImage(10, 10, BufferedImage.TYPE_INT_ARGB);
    for (int i = 0; i < image.getHeight(); i++) {
      for (int j = 0; j < image.getWidth(); j++) {
        int color = i + j;
        image.setRGB(i, j, new Color(color, color, color).getRGB());
      }
    }
    return factory.create(
        "test", image, ReferencedEnvelope.rect(0, 0, 10, 10, DefaultGeographicCRS.WGS84));
  }

  protected void assertSameCoverage(GridCoverage2D expected, GridCoverage2D actual) {
    assertSameCoverage(expected, actual, 10);
  }

  protected void assertSameCoverage(GridCoverage2D expected, GridCoverage2D actual, int density) {
    Assert.assertEquals(expected.getNumSampleDimensions(), actual.getNumSampleDimensions());
    Bounds expectedEnvelope = expected.getEnvelope();
    Bounds actualEnvelope = actual.getEnvelope();
    assertSameBounds(expectedEnvelope, actualEnvelope, 1e-6);
    CoordinateReferenceSystem expectedCrs = expected.getCoordinateReferenceSystem();
    CoordinateReferenceSystem actualCrs = actual.getCoordinateReferenceSystem();
    Assert.assertTrue(CRS.equalsIgnoreMetadata(expectedCrs, actualCrs));
    assertSameValues(expected, actual, density);
  }

  protected void assertSameBounds(Bounds expected, Bounds actual, double epsilon) {
    Assert.assertEquals(expected.getMinimum(0), actual.getMinimum(0), epsilon);
    Assert.assertEquals(expected.getMinimum(1), actual.getMinimum(1), epsilon);
    Assert.assertEquals(expected.getMaximum(0), actual.getMaximum(0), epsilon);
    Assert.assertEquals(expected.getMaximum(1), actual.getMaximum(1), epsilon);
  }

  protected void assertSameValues(GridCoverage2D expected, GridCoverage2D actual, int density) {
    Bounds expectedEnvelope = expected.getEnvelope();
    double x0 = expectedEnvelope.getMinimum(0);
    double y0 = expectedEnvelope.getMinimum(1);
    double xStep = (expectedEnvelope.getMaximum(0) - x0) / density;
    double yStep = (expectedEnvelope.getMaximum(1) - y0) / density;
    double[] expectedValues = new double[expected.getNumSampleDimensions()];
    double[] actualValues = new double[expected.getNumSampleDimensions()];
    int sampledPoints = 0;
    for (int i = 0; i < density; i++) {
      for (int j = 0; j < density; j++) {
        double x = x0 + j * xStep;
        double y = y0 + i * yStep;
        Position position = new Position2D(x, y);
        try {
          GridCoordinates2D gridPosition = expected.getGridGeometry().worldToGrid(position);
          if (Double.isNaN(gridPosition.getX()) || Double.isNaN(gridPosition.getY())) {
            // This position is outside the coverage
            continue;
          }
          expected.evaluate(position, expectedValues);
          actual.evaluate(position, actualValues);
          Assert.assertEquals(expectedValues.length, actualValues.length);
          for (int k = 0; k < expectedValues.length; k++) {
            Assert.assertEquals(expectedValues[k], actualValues[k], 1e-6);
          }
          sampledPoints += 1;
        } catch (TransformException e) {
          throw new RuntimeException("Failed to convert world coordinate to grid coordinate", e);
        }
      }
    }
    Assert.assertTrue(sampledPoints > density * density / 2);
  }

  GridCoverage2D rasterFromGeoTiff(String filePath) throws IOException {
    File geoTiffFile = new File(filePath);
    GridCoverage2D raster = new GeoTiffReader(geoTiffFile).read(null);
    return raster;
  }
}
