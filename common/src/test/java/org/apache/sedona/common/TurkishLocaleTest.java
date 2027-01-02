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
package org.apache.sedona.common;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;

import java.util.Locale;
import org.apache.sedona.common.raster.RasterBandAccessors;
import org.apache.sedona.common.raster.RasterConstructors;
import org.apache.sedona.common.utils.RasterUtils;
import org.geotools.coverage.grid.GridCoverage2D;
import org.junit.Test;
import org.locationtech.jts.geom.Geometry;

public class TurkishLocaleTest {

  private static final Locale TURKISH = Locale.forLanguageTag("tr-TR");

  private static void runWithTurkishLocale(ThrowingRunnable action) throws Exception {
    Locale original = Locale.getDefault();
    try {
      Locale.setDefault(TURKISH);
      action.run();
    } finally {
      Locale.setDefault(original);
    }
  }

  @FunctionalInterface
  private interface ThrowingRunnable {
    void run() throws Exception;
  }

  @Test
  public void testBufferSingleSidedRightUnderTurkishLocale() throws Exception {
    Geometry line = Constructors.geomFromWKT("LINESTRING (0 0, 10 0)", 0);
    Geometry expectedRight = Functions.buffer(line, 1.0, false, "side=right");

    runWithTurkishLocale(
        () -> {
          Geometry actualRight = Functions.buffer(line, 1.0, false, "SIDE=RIGHT");
          assertTrue(expectedRight.equalsExact(actualRight, 1e-6));
        });
  }

  @Test
  public void testAsGeoJsonUnderTurkishLocale() throws Exception {
    Geometry point = Constructors.geomFromWKT("POINT (1 2)", 0);

    runWithTurkishLocale(
        () -> {
          String simple = Functions.asGeoJson(point, "SIMPLE");
          assertNotNull(simple);
          assertTrue(simple.contains("\"Point\""));

          String fc = Functions.asGeoJson(point, "FEATURECOLLECTION");
          assertNotNull(fc);
          assertTrue(fc.contains("\"FeatureCollection\""));
        });
  }

  @Test
  public void testZonalStatsMinUnderTurkishLocale() throws Exception {
    GridCoverage2D raster =
        RasterConstructors.makeNonEmptyRaster(
            1, "d", 2, 2, 0, 2, 1, -1, 0, 0, 0, new double[][] {{10.0, 20.0, 30.0, 40.0}});
    Geometry roi = Constructors.geomFromWKT("POLYGON ((0 0, 2 0, 2 2, 0 2, 0 0))", 0);

    runWithTurkishLocale(
        () -> {
          Double min = RasterBandAccessors.getZonalStats(raster, roi, 1, "MIN", true, true, true);
          assertEquals(Double.valueOf(10.0), min);
        });
  }

  @Test
  public void testRasterGetDataTypeCodeUnderTurkishLocale() throws Exception {
    runWithTurkishLocale(
        () -> {
          assertEquals(3, RasterUtils.getDataTypeCode("i"));
          assertEquals(3, RasterUtils.getDataTypeCode("signed_32bits"));
          assertEquals(0, RasterUtils.getDataTypeCode("unsigned_8bits"));
        });
  }
}
