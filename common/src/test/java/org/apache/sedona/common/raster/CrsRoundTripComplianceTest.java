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

import com.google.gson.Gson;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.geotools.api.referencing.FactoryException;
import org.geotools.coverage.grid.GridCoverage2D;
import org.junit.Test;

/**
 * Round-trip compliance tests for RS_SetCRS and RS_CRS across representative EPSG codes.
 *
 * <p>For each EPSG code and each format (PROJ, PROJJSON, WKT1, WKT2), this test:
 *
 * <ol>
 *   <li>Creates a raster with that CRS via RS_SetCRS("EPSG:xxxx")
 *   <li>Exports the CRS via RS_CRS(raster, format)
 *   <li>Re-imports the exported string via RS_SetCRS(exportedString)
 *   <li>Re-exports via RS_CRS(raster2, format) and verifies the exported string is identical
 * </ol>
 */
public class CrsRoundTripComplianceTest extends RasterTestBase {

  private static final Pattern WKT1_PROJECTION_PATTERN =
      Pattern.compile("PROJECTION\\[\"([^\"]+)\"");
  private static final Pattern WKT1_AUTHORITY_PATTERN =
      Pattern.compile("AUTHORITY\\[\"EPSG\",\\s*\"(\\d+)\"\\]");

  // ---------------------------------------------------------------------------
  // PROJ format round-trip tests
  // ---------------------------------------------------------------------------

  @Test
  public void testProjRoundTrip_Geographic_4326() throws FactoryException {
    assertProjRoundTrip(4326);
  }

  @Test
  public void testProjRoundTrip_Geographic_NAD83_4269() throws FactoryException {
    assertProjRoundTrip(4269);
  }

  @Test
  public void testProjRoundTrip_TransverseMercator_32617() throws FactoryException {
    assertProjRoundTrip(32617);
  }

  @Test
  public void testProjRoundTrip_PseudoMercator_3857() throws FactoryException {
    assertProjRoundTrip(3857);
  }

  @Test
  public void testProjRoundTrip_Mercator1SP_3395() throws FactoryException {
    assertProjRoundTrip(3395);
  }

  @Test
  public void testProjRoundTrip_LambertConformalConic2SP_2154() throws FactoryException {
    assertProjRoundTrip(2154);
  }

  @Test
  public void testProjRoundTrip_LambertAzimuthalEqualArea_Spherical_2163() throws FactoryException {
    assertProjRoundTrip(2163);
  }

  @Test
  public void testProjRoundTrip_AlbersEqualArea_5070() throws FactoryException {
    assertProjRoundTrip(5070);
  }

  @Test
  public void testProjRoundTrip_ObliqueStereographic_28992() throws FactoryException {
    assertProjRoundTrip(28992);
  }

  @Test
  public void testProjRoundTrip_PolarStereographicB_3031() throws FactoryException {
    assertProjRoundTrip(3031);
  }

  @Test
  public void testProjRoundTrip_LambertAzimuthalEqualArea_3035() throws FactoryException {
    assertProjRoundTrip(3035);
  }

  @Test
  public void testProjRoundTrip_Mercator1SP_Spherical_3785() throws FactoryException {
    assertProjRoundTrip(3785);
  }

  @Test
  public void testProjRoundTrip_EquidistantCylindrical_4087() throws FactoryException {
    assertProjRoundTrip(4087);
  }

  @Test
  public void testProjRoundTrip_PolarStereographicA_32661() throws FactoryException {
    assertProjRoundTrip(32661);
  }

  @Test
  public void testProjRoundTrip_TransverseMercator_OSGB_27700() throws FactoryException {
    assertProjRoundTrip(27700);
  }

  @Test
  public void testProjRoundTrip_AlbersEqualArea_Australian_3577() throws FactoryException {
    assertProjRoundTrip(3577);
  }

  @Test
  public void testProjRoundTrip_LambertConformalConic2SP_Vicgrid_3111() throws FactoryException {
    assertProjRoundTrip(3111);
  }

  @Test
  public void testProjRoundTrip_PolarStereographicB_NSIDC_3413() throws FactoryException {
    assertProjRoundTrip(3413);
  }

  @Test
  public void testProjRoundTrip_LambertAzimuthalEqualArea_EASE_6931() throws FactoryException {
    assertProjRoundTrip(6931);
  }

  // ---------------------------------------------------------------------------
  // PROJJSON format round-trip tests
  // ---------------------------------------------------------------------------

  @Test
  public void testProjJsonRoundTrip_Geographic_4326() throws FactoryException {
    assertProjJsonRoundTrip(4326);
  }

  @Test
  public void testProjJsonRoundTrip_Geographic_NAD83_4269() throws FactoryException {
    assertProjJsonRoundTrip(4269);
  }

  @Test
  public void testProjJsonRoundTrip_Geographic_NAD27_4267() throws FactoryException {
    assertProjJsonRoundTrip(4267);
  }

  @Test
  public void testProjJsonRoundTrip_TransverseMercator_32617() throws FactoryException {
    assertProjJsonRoundTrip(32617);
  }

  @Test
  public void testProjJsonRoundTrip_TransverseMercator_NAD27_26711() throws FactoryException {
    assertProjJsonRoundTrip(26711);
  }

  @Test
  public void testProjJsonRoundTrip_PseudoMercator_3857() throws FactoryException {
    assertProjJsonRoundTrip(3857);
  }

  @Test
  public void testProjJsonRoundTrip_Mercator1SP_3395() throws FactoryException {
    assertProjJsonRoundTrip(3395);
  }

  @Test
  public void testProjJsonRoundTrip_LambertConformalConic2SP_2154() throws FactoryException {
    assertProjJsonRoundTrip(2154);
  }

  @Test
  public void testProjJsonRoundTrip_AlbersEqualArea_5070() throws FactoryException {
    assertProjJsonRoundTrip(5070);
  }

  @Test
  public void testProjJsonRoundTrip_ObliqueStereographic_28992() throws FactoryException {
    assertProjJsonRoundTrip(28992);
  }

  @Test
  public void testProjJsonRoundTrip_PolarStereographicB_3031() throws FactoryException {
    assertProjJsonRoundTrip(3031);
  }

  @Test
  public void testProjJsonRoundTrip_LambertAzimuthalEqualArea_3035() throws FactoryException {
    assertProjJsonRoundTrip(3035);
  }

  @Test
  public void testProjJsonRoundTrip_EquidistantCylindrical_4087() throws FactoryException {
    assertProjJsonRoundTrip(4087);
  }

  @Test
  public void testProjJsonRoundTrip_PolarStereographicA_32661() throws FactoryException {
    assertProjJsonRoundTrip(32661);
  }

  @Test
  public void testProjJsonRoundTrip_TransverseMercator_OSGB_27700() throws FactoryException {
    assertProjJsonRoundTrip(27700);
  }

  @Test
  public void testProjJsonRoundTrip_AlbersEqualArea_Australian_3577() throws FactoryException {
    assertProjJsonRoundTrip(3577);
  }

  @Test
  public void testProjJsonRoundTrip_LambertConformalConic2SP_Vicgrid_3111()
      throws FactoryException {
    assertProjJsonRoundTrip(3111);
  }

  @Test
  public void testProjJsonRoundTrip_PolarStereographicB_NSIDC_3413() throws FactoryException {
    assertProjJsonRoundTrip(3413);
  }

  @Test
  public void testProjJsonRoundTrip_LambertAzimuthalEqualArea_EASE_6931() throws FactoryException {
    assertProjJsonRoundTrip(6931);
  }

  // ---------------------------------------------------------------------------
  // WKT1 format round-trip tests
  // WKT1 includes AUTHORITY["EPSG","xxxx"] so SRID is always preserved.
  // ---------------------------------------------------------------------------

  @Test
  public void testWkt1RoundTrip_Geographic_4326() throws FactoryException {
    assertWkt1RoundTrip(4326);
  }

  @Test
  public void testWkt1RoundTrip_Geographic_NAD83_4269() throws FactoryException {
    assertWkt1RoundTrip(4269);
  }

  @Test
  public void testWkt1RoundTrip_TransverseMercator_32617() throws FactoryException {
    assertWkt1RoundTrip(32617);
  }

  @Test
  public void testWkt1RoundTrip_PseudoMercator_3857() throws FactoryException {
    assertWkt1RoundTrip(3857);
  }

  @Test
  public void testWkt1RoundTrip_Mercator1SP_3395() throws FactoryException {
    assertWkt1RoundTrip(3395);
  }

  @Test
  public void testWkt1RoundTrip_LambertConformalConic2SP_2154() throws FactoryException {
    assertWkt1RoundTrip(2154);
  }

  @Test
  public void testWkt1RoundTrip_LambertAzimuthalEqualArea_Spherical_2163() throws FactoryException {
    assertWkt1RoundTrip(2163);
  }

  @Test
  public void testWkt1RoundTrip_AlbersEqualArea_5070() throws FactoryException {
    assertWkt1RoundTrip(5070);
  }

  @Test
  public void testWkt1RoundTrip_ObliqueStereographic_28992() throws FactoryException {
    assertWkt1RoundTrip(28992);
  }

  @Test
  public void testWkt1RoundTrip_PolarStereographicB_3031() throws FactoryException {
    assertWkt1RoundTrip(3031);
  }

  @Test
  public void testWkt1RoundTrip_LambertAzimuthalEqualArea_3035() throws FactoryException {
    assertWkt1RoundTrip(3035);
  }

  @Test
  public void testWkt1RoundTrip_Mercator1SP_Spherical_3785() throws FactoryException {
    assertWkt1RoundTrip(3785);
  }

  @Test
  public void testWkt1RoundTrip_EquidistantCylindrical_4087() throws FactoryException {
    assertWkt1RoundTrip(4087);
  }

  @Test
  public void testWkt1RoundTrip_PolarStereographicA_32661() throws FactoryException {
    assertWkt1RoundTrip(32661);
  }

  @Test
  public void testWkt1RoundTrip_TransverseMercator_OSGB_27700() throws FactoryException {
    assertWkt1RoundTrip(27700);
  }

  @Test
  public void testWkt1RoundTrip_AlbersEqualArea_Australian_3577() throws FactoryException {
    assertWkt1RoundTrip(3577);
  }

  @Test
  public void testWkt1RoundTrip_LambertConformalConic2SP_Vicgrid_3111() throws FactoryException {
    assertWkt1RoundTrip(3111);
  }

  @Test
  public void testWkt1RoundTrip_PolarStereographicB_NSIDC_3413() throws FactoryException {
    assertWkt1RoundTrip(3413);
  }

  @Test
  public void testWkt1RoundTrip_LambertAzimuthalEqualArea_EASE_6931() throws FactoryException {
    assertWkt1RoundTrip(6931);
  }

  @Test
  public void testWkt1RoundTrip_Krovak_2065() throws FactoryException {
    // Krovak fails for PROJ/PROJJSON export but WKT1 is GeoTools-native, so it works
    assertWkt1RoundTrip(2065);
  }

  @Test
  public void testWkt1RoundTrip_HotineObliqueMercator_2056() throws FactoryException {
    // Hotine Oblique Mercator fails for PROJ/PROJJSON export but works for WKT1
    assertWkt1RoundTrip(2056);
  }

  // ---------------------------------------------------------------------------
  // WKT2 format round-trip tests
  // WKT2 goes through proj4sedona for both export and import.
  // ---------------------------------------------------------------------------

  @Test
  public void testWkt2RoundTrip_Geographic_4326() throws FactoryException {
    assertWkt2RoundTrip(4326);
  }

  @Test
  public void testWkt2RoundTrip_Geographic_NAD83_4269() throws FactoryException {
    assertWkt2RoundTrip(4269);
  }

  @Test
  public void testWkt2RoundTrip_Geographic_NAD27_4267() throws FactoryException {
    assertWkt2RoundTrip(4267);
  }

  @Test
  public void testWkt2RoundTrip_TransverseMercator_32617() throws FactoryException {
    assertWkt2RoundTrip(32617);
  }

  @Test
  public void testWkt2RoundTrip_TransverseMercator_NAD27_26711() throws FactoryException {
    assertWkt2RoundTrip(26711);
  }

  @Test
  public void testWkt2RoundTrip_PseudoMercator_3857() throws FactoryException {
    assertWkt2RoundTrip(3857);
  }

  @Test
  public void testWkt2RoundTrip_Mercator1SP_3395() throws FactoryException {
    assertWkt2RoundTrip(3395);
  }

  @Test
  public void testWkt2RoundTrip_LambertConformalConic2SP_2154() throws FactoryException {
    assertWkt2RoundTrip(2154);
  }

  @Test
  public void testWkt2RoundTrip_LambertAzimuthalEqualArea_Spherical_2163() throws FactoryException {
    assertWkt2RoundTrip(2163);
  }

  @Test
  public void testWkt2RoundTrip_AlbersEqualArea_5070() throws FactoryException {
    assertWkt2RoundTrip(5070);
  }

  @Test
  public void testWkt2RoundTrip_PolarStereographicB_3031() throws FactoryException {
    assertWkt2RoundTrip(3031);
  }

  @Test
  public void testWkt2RoundTrip_LambertAzimuthalEqualArea_3035() throws FactoryException {
    assertWkt2RoundTrip(3035);
  }

  @Test
  public void testWkt2RoundTrip_Mercator1SP_Spherical_3785() throws FactoryException {
    assertWkt2RoundTrip(3785);
  }

  @Test
  public void testWkt2RoundTrip_EquidistantCylindrical_4087() throws FactoryException {
    assertWkt2RoundTrip(4087);
  }

  @Test
  public void testWkt2RoundTrip_TransverseMercator_OSGB_27700() throws FactoryException {
    assertWkt2RoundTrip(27700);
  }

  @Test
  public void testWkt2RoundTrip_AlbersEqualArea_Australian_3577() throws FactoryException {
    assertWkt2RoundTrip(3577);
  }

  @Test
  public void testWkt2RoundTrip_LambertConformalConic2SP_Vicgrid_3111() throws FactoryException {
    assertWkt2RoundTrip(3111);
  }

  @Test
  public void testWkt2RoundTrip_PolarStereographicB_NSIDC_3413() throws FactoryException {
    assertWkt2RoundTrip(3413);
  }

  @Test
  public void testWkt2RoundTrip_PolarStereographicA_32661() throws FactoryException {
    assertWkt2RoundTrip(32661);
  }

  @Test
  public void testWkt2RoundTrip_LambertAzimuthalEqualArea_EASE_6931() throws FactoryException {
    assertWkt2RoundTrip(6931);
  }

  @Test
  public void testWkt2RoundTrip_ObliqueStereographic_28992() throws FactoryException {
    assertWkt2RoundTrip(28992);
  }

  // ---------------------------------------------------------------------------
  // Spherical datum coverage
  // ---------------------------------------------------------------------------

  @Test
  public void testProjJsonRoundTrip_LambertAzimuthalEqualArea_Spherical_2163()
      throws FactoryException {
    assertProjJsonRoundTrip(2163);
  }

  @Test
  public void testProjJsonRoundTrip_Mercator1SP_Spherical_3785() throws FactoryException {
    assertProjJsonRoundTrip(3785);
  }

  // ---------------------------------------------------------------------------
  // Additional projection coverage
  // ---------------------------------------------------------------------------

  @Test
  public void testSetCrs_LambertCylindricalEqualArea_6933() throws FactoryException {
    // EPSG:6933 setCrs works; WKT1 may not contain AUTHORITY so we just verify it's parseable
    GridCoverage2D baseRaster = RasterConstructors.makeEmptyRaster(1, 4, 4, 0, 0, 1);
    GridCoverage2D result = RasterEditors.setCrs(baseRaster, "EPSG:6933");
    String wkt1 = RasterAccessors.crs(result, "wkt1");
    assertNotNull("EPSG:6933 should produce valid WKT1", wkt1);
    assertTrue("WKT1 should contain PROJCS", wkt1.contains("PROJCS"));
  }

  // proj4sedona 0.1.0 added Krovak variants and Hotine Oblique Mercator PROJ-string
  // serialization; these CRSs now export and round-trip, so the former
  // "export must fail" assertions have become positive round-trip checks.
  @Test
  public void testProjRoundTrip_Krovak_2065() throws FactoryException {
    assertProjRoundTrip(2065);
  }

  @Test
  public void testProjRoundTrip_HotineObliqueMercator_2056() throws FactoryException {
    assertProjRoundTrip(2056);
  }

  // ---------------------------------------------------------------------------
  // Helper methods
  // ---------------------------------------------------------------------------

  /**
   * Assert a full PROJ format round trip: EPSG → RS_CRS("proj") → RS_SetCRS → RS_CRS("proj") →
   * RS_SetCRS → RS_CRS("proj"). The first export from EPSG may carry extra metadata, so we verify
   * idempotency: the second and third exports (from PROJ string input) must be identical.
   */
  private void assertProjRoundTrip(int epsg) throws FactoryException {
    GridCoverage2D baseRaster = RasterConstructors.makeEmptyRaster(1, 4, 4, 0, 0, 1);
    GridCoverage2D raster1 = RasterEditors.setCrs(baseRaster, "EPSG:" + epsg);

    // First export from EPSG
    String export1 = RasterAccessors.crs(raster1, "proj");
    assertNotNull("EPSG:" + epsg + " export to PROJ should not be null", export1);

    // Re-import from PROJ string and re-export
    GridCoverage2D raster2 = RasterEditors.setCrs(baseRaster, export1);
    String export2 = RasterAccessors.crs(raster2, "proj");
    assertNotNull("EPSG:" + epsg + " second export to PROJ should not be null", export2);

    // Third round-trip to verify idempotency
    GridCoverage2D raster3 = RasterEditors.setCrs(baseRaster, export2);
    String export3 = RasterAccessors.crs(raster3, "proj");
    assertNotNull("EPSG:" + epsg + " third export to PROJ should not be null", export3);

    assertEquals(
        "EPSG:" + epsg + " PROJ string should be stable after round trip (export2 == export3)",
        export2,
        export3);
  }

  /**
   * Assert a full PROJJSON format round trip: EPSG → RS_CRS("projjson") → RS_SetCRS →
   * RS_CRS("projjson") → RS_SetCRS → RS_CRS("projjson"). The first export from EPSG may carry extra
   * metadata (e.g., datum names), so we verify idempotency: the second and third exports (from
   * PROJJSON string input) must be identical.
   */
  private void assertProjJsonRoundTrip(int epsg) throws FactoryException {
    GridCoverage2D baseRaster = RasterConstructors.makeEmptyRaster(1, 4, 4, 0, 0, 1);
    GridCoverage2D raster1 = RasterEditors.setCrs(baseRaster, "EPSG:" + epsg);

    // First export from EPSG
    String export1 = RasterAccessors.crs(raster1, "projjson");
    assertNotNull("EPSG:" + epsg + " export to PROJJSON should not be null", export1);
    assertEquals(
        "EPSG:" + epsg + " default CRS export should equal explicit PROJJSON",
        export1,
        RasterAccessors.crs(raster1));

    // Re-import from PROJJSON string and re-export
    GridCoverage2D raster2 = RasterEditors.setCrs(baseRaster, export1);
    String export2 = RasterAccessors.crs(raster2, "projjson");
    assertNotNull("EPSG:" + epsg + " second export to PROJJSON should not be null", export2);

    // Third round-trip to verify idempotency
    GridCoverage2D raster3 = RasterEditors.setCrs(baseRaster, export2);
    String export3 = RasterAccessors.crs(raster3, "projjson");
    assertNotNull("EPSG:" + epsg + " third export to PROJJSON should not be null", export3);

    assertEquals(
        "EPSG:" + epsg + " PROJJSON string should be stable after round trip (export2 == export3)",
        export2,
        export3);
  }

  /**
   * Assert a full WKT2 format round trip: EPSG → RS_CRS("wkt2") → RS_SetCRS → RS_CRS("wkt2") →
   * RS_SetCRS → RS_CRS("wkt2"). The first export from EPSG may carry extra metadata, so we verify
   * idempotency: the second and third exports (from WKT2 string input) must be identical.
   */
  private void assertWkt2RoundTrip(int epsg) throws FactoryException {
    GridCoverage2D baseRaster = RasterConstructors.makeEmptyRaster(1, 4, 4, 0, 0, 1);
    GridCoverage2D raster1 = RasterEditors.setCrs(baseRaster, "EPSG:" + epsg);

    // First export from EPSG
    String export1 = RasterAccessors.crs(raster1, "wkt2");
    assertNotNull("EPSG:" + epsg + " export to WKT2 should not be null", export1);

    // Re-import from WKT2 string and re-export
    GridCoverage2D raster2 = RasterEditors.setCrs(baseRaster, export1);
    String export2 = RasterAccessors.crs(raster2, "wkt2");
    assertNotNull("EPSG:" + epsg + " second export to WKT2 should not be null", export2);

    // Third round-trip to verify idempotency
    GridCoverage2D raster3 = RasterEditors.setCrs(baseRaster, export2);
    String export3 = RasterAccessors.crs(raster3, "wkt2");
    assertNotNull("EPSG:" + epsg + " third export to WKT2 should not be null", export3);

    assertEquals(
        "EPSG:" + epsg + " WKT2 string should be stable after round trip (export2 == export3)",
        export2,
        export3);
  }

  /**
   * Assert a full WKT1 format round trip: EPSG → RS_CRS("wkt1") → RS_SetCRS → RS_CRS("wkt1"). WKT1
   * includes AUTHORITY["EPSG","xxxx"] so SRID is always preserved.
   */
  private void assertWkt1RoundTrip(int epsg) throws FactoryException {
    GridCoverage2D baseRaster = RasterConstructors.makeEmptyRaster(1, 4, 4, 0, 0, 1);
    GridCoverage2D raster1 = RasterEditors.setCrs(baseRaster, "EPSG:" + epsg);

    // Export to WKT1
    String exported = RasterAccessors.crs(raster1, "wkt1");
    assertNotNull("EPSG:" + epsg + " export to WKT1 should not be null", exported);

    // Verify AUTHORITY clause is present with correct EPSG code
    String topAuthority = extractTopLevelAuthority(exported);
    assertEquals(
        "EPSG:" + epsg + " WKT1 should contain top-level AUTHORITY",
        String.valueOf(epsg),
        topAuthority);

    String projNameBefore = extractWkt1ProjectionName(exported);

    // Re-import and re-export
    GridCoverage2D raster2 = RasterEditors.setCrs(baseRaster, exported);
    String reExported = RasterAccessors.crs(raster2, "wkt1");
    assertNotNull("EPSG:" + epsg + " re-export to WKT1 should not be null", reExported);

    String projNameAfter = extractWkt1ProjectionName(reExported);
    assertEquals(
        "EPSG:" + epsg + " projection name should be stable after WKT1 round trip",
        projNameBefore,
        projNameAfter);

    // WKT1 always preserves SRID via AUTHORITY clause
    int sridAfter = RasterAccessors.srid(raster2);
    assertEquals(
        "EPSG:" + epsg + " SRID should be preserved after WKT1 round trip", epsg, sridAfter);
  }

  // ---------------------------------------------------------------------------
  // Extraction helpers
  // ---------------------------------------------------------------------------

  /**
   * Extract PROJECTION name from WKT1, or "Geographic" for GEOGCS without PROJECTION. Handles both
   * PROJECTION["name"] and PROJECTION["name", AUTHORITY[...]].
   */
  private String extractWkt1ProjectionName(String wkt1) {
    Matcher m = WKT1_PROJECTION_PATTERN.matcher(wkt1);
    if (m.find()) {
      return m.group(1);
    }
    // Geographic CRS has no PROJECTION element
    if (wkt1.startsWith("GEOGCS[")) {
      return "Geographic";
    }
    fail(
        "WKT1 should contain PROJECTION or be GEOGCS: "
            + wkt1.substring(0, Math.min(80, wkt1.length())));
    return null;
  }

  /**
   * Extract the top-level AUTHORITY EPSG code from WKT1. The top-level AUTHORITY is the last one in
   * the string (at the outermost nesting level).
   */
  private String extractTopLevelAuthority(String wkt1) {
    // Find the last AUTHORITY["EPSG","xxxx"] — that's the top-level one
    Matcher m = WKT1_AUTHORITY_PATTERN.matcher(wkt1);
    String lastCode = null;
    while (m.find()) {
      lastCode = m.group(1);
    }
    assertNotNull("WKT1 should contain AUTHORITY[\"EPSG\",\"xxxx\"]", lastCode);
    return lastCode;
  }

  // ---------------------------------------------------------------------------
  // Local CRS tests
  // ---------------------------------------------------------------------------

  private static final String SITE_GRID =
      "LOCAL_CS[\"site grid\", LOCAL_DATUM[\"site datum\", 0], UNIT[\"metre\", 1], "
          + "AXIS[\"x\", EAST], AXIS[\"y\", NORTH]]";

  @Test
  public void testLocalCrsIsAnEngineeringCrs() throws FactoryException {
    GridCoverage2D raster = rasterIn(SITE_GRID);
    Map<?, ?> json = new Gson().fromJson(RasterAccessors.crs(raster), Map.class);
    assertEquals("EngineeringCRS", json.get("type"));
    assertEquals("site grid", json.get("name"));
    assertEquals("site datum", ((Map<?, ?>) json.get("datum")).get("name"));
    assertEquals("Cartesian", ((Map<?, ?>) json.get("coordinate_system")).get("subtype"));
    assertEquals(
        "ENGCRS[\"site grid\",EDATUM[\"site datum\"],CS[Cartesian,2],"
            + "AXIS[\"x\",east,ORDER[1],LENGTHUNIT[\"metre\",1.0]],"
            + "AXIS[\"y\",north,ORDER[2],LENGTHUNIT[\"metre\",1.0]]]",
        RasterAccessors.crs(raster, "wkt2"));
  }

  @Test
  public void testLocalCrsHasNoProjString() throws FactoryException {
    GridCoverage2D raster = rasterIn(SITE_GRID);
    for (String format : new String[] {"proj", "proj4"}) {
      IllegalArgumentException e =
          assertThrows(IllegalArgumentException.class, () -> RasterAccessors.crs(raster, format));
      assertTrue(e.getMessage(), e.getMessage().contains("local CRS"));
    }
    IllegalArgumentException e =
        assertThrows(IllegalArgumentException.class, () -> RasterAccessors.crs(raster, "foo"));
    assertTrue(e.getMessage(), e.getMessage().contains("Unsupported CRS format"));
  }

  @Test
  public void testLocalCrsRoundTrip() throws FactoryException {
    String[] definitions = {
      SITE_GRID,
      "LOCAL_CS[\"in feet\", LOCAL_DATUM[\"d\", 0], UNIT[\"foot\", 0.3048], "
          + "AXIS[\"x\", EAST], AXIS[\"y\", NORTH]]",
      "LOCAL_CS[\"in US feet\", LOCAL_DATUM[\"d\", 0], UNIT[\"US survey foot\", 0.3048006096012192], "
          + "AXIS[\"x\", EAST], AXIS[\"y\", NORTH]]",
      "LOCAL_CS[\"in rods\", LOCAL_DATUM[\"d\", 0], UNIT[\"rod\", 5.0292], "
          + "AXIS[\"x\", EAST], AXIS[\"y\", NORTH]]",
      "LOCAL_CS[\"A & B, [c]\", LOCAL_DATUM[\"d\", 0], UNIT[\"metre\", 1], "
          + "AXIS[\"column\", COLUMN_POSITIVE], AXIS[\"row\", ROW_NEGATIVE]]",
      "LOCAL_CS[\"turned\", LOCAL_DATUM[\"d\", 0], UNIT[\"metre\", 1], "
          + "AXIS[\"a\", NORTH_EAST], AXIS[\"b\", OTHER]]",
      "LOCAL_CS[\"with codes\", LOCAL_DATUM[\"d\", 0, AUTHORITY[\"EPSG\", \"9315\"]], "
          + "UNIT[\"metre\", 1], AXIS[\"x\", EAST], AXIS[\"y\", NORTH], "
          + "AUTHORITY[\"EPSG\", \"5800\"]]"
    };
    for (String definition : definitions) {
      GridCoverage2D raster = rasterIn(definition);
      String wkt1 = RasterAccessors.crs(raster, "wkt1");
      for (String format : new String[] {"projjson", "wkt2", "wkt1"}) {
        GridCoverage2D copy = RasterEditors.setCrs(raster, RasterAccessors.crs(raster, format));
        assertEquals(format, wkt1, RasterAccessors.crs(copy, "wkt1"));
        assertTrue(format, RasterPredicates.rsIntersects(raster, copy));
      }
    }
  }

  @Test
  public void testReadEngineeringCrsOfOtherWriters() throws FactoryException {
    String expected = RasterAccessors.crs(rasterIn(SITE_GRID), "wkt1");
    String[] definitions = {
      // One unit after the axes, and the long keywords
      "EngineeringCRS[\"site grid\", EngineeringDatum[\"site datum\"], CS[Cartesian, 2], "
          + "AXIS[\"x\", east], AXIS[\"y\", north], LENGTHUNIT[\"metre\", 1]]",
      // The unit by its name only
      "{\"type\": \"EngineeringCRS\", \"name\": \"site grid\", "
          + "\"datum\": {\"type\": \"EngineeringDatum\", \"name\": \"site datum\"}, "
          + "\"coordinate_system\": {\"subtype\": \"Cartesian\", \"axis\": ["
          + "{\"name\": \"x\", \"abbreviation\": \"x\", \"direction\": \"east\", \"unit\": \"metre\"}, "
          + "{\"name\": \"y\", \"abbreviation\": \"y\", \"direction\": \"north\", \"unit\": \"metre\"}]}}"
    };
    for (String definition : definitions) {
      assertEquals(expected, RasterAccessors.crs(rasterIn(definition), "wkt1"));
    }
    // A code is a number in most writers
    String withCode =
        "ENGCRS[\"site grid\",EDATUM[\"site datum\"],CS[Cartesian,2],AXIS[\"x\",east],"
            + "AXIS[\"y\",north],LENGTHUNIT[\"metre\",1],ID[\"EPSG\",5800]]";
    assertTrue(
        RasterAccessors.crs(rasterIn(withCode), "wkt1").contains("AUTHORITY[\"EPSG\",\"5800\"]"));
  }

  @Test
  public void testEngineeringCrsThatALocalCsCannotHold() {
    String[] definitions = {
      // Two units
      "ENGCRS[\"g\",EDATUM[\"d\"],CS[Cartesian,2],AXIS[\"x\",east,LENGTHUNIT[\"metre\",1]],"
          + "AXIS[\"y\",north,LENGTHUNIT[\"foot\",0.3048]]]",
      // An angle
      "ENGCRS[\"g\",EDATUM[\"d\"],CS[polar,2],AXIS[\"r\",east,LENGTHUNIT[\"metre\",1]],"
          + "AXIS[\"t\",north,ANGLEUNIT[\"degree\",0.0174532925199433]]]",
      // No axes
      "ENGCRS[\"g\",EDATUM[\"d\"]]",
      "{\"type\": \"EngineeringCRS\", \"name\": \"local grid\"}"
    };
    for (String definition : definitions) {
      assertThrows(definition, IllegalArgumentException.class, () -> rasterIn(definition));
    }
  }

  private static GridCoverage2D rasterIn(String crs) throws FactoryException {
    return RasterEditors.setCrs(
        RasterConstructors.makeEmptyRaster(1, "B", 10, 10, 0, 10, 1, -1, 0, 0, 0), crs);
  }
}
