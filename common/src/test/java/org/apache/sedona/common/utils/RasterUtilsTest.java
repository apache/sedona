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
package org.apache.sedona.common.utils;

import static org.apache.sedona.common.Functions.setSRID;
import static org.apache.sedona.common.raster.GeometryFunctions.envelope;
import static org.apache.sedona.common.raster.PixelFunctions.value;
import static org.apache.sedona.common.raster.PixelFunctions.values;
import static org.geotools.filter.function.StaticGeometry.geomFromWKT;
import static org.junit.Assert.assertEquals;

import java.awt.Color;
import java.util.Arrays;
import java.util.List;
import org.apache.sedona.common.raster.MapAlgebra;
import org.apache.sedona.common.raster.RasterAccessors;
import org.apache.sedona.common.raster.RasterConstructors;
import org.apache.sedona.common.raster.RasterEditors;
import org.apache.sedona.common.raster.serde.CRSSerializer;
import org.apache.sedona.common.raster.serde.Serde;
import org.geotools.api.coverage.SampleDimensionType;
import org.geotools.api.referencing.FactoryException;
import org.geotools.api.referencing.operation.TransformException;
import org.geotools.coverage.Category;
import org.geotools.coverage.GridSampleDimension;
import org.geotools.coverage.grid.GridCoverage2D;
import org.geotools.util.NumberRange;
import org.junit.Assert;
import org.junit.Test;
import org.locationtech.jts.geom.Geometry;

public class RasterUtilsTest {
  @Test
  public void testTransformToRasterCRSUsesMatchingIdentifierFastPath() throws FactoryException {
    GridCoverage2D raster = RasterConstructors.makeEmptyRaster(1, 5, 5, 0, 5, 1, -1, 0, 0, 4326);
    for (int srid : new int[] {0, -1}) {
      Geometry geometry = setSRID(geomFromWKT("POINT (1 1)"), srid);

      Geometry transformed = RasterUtils.transformToRasterCRS(raster, geometry);

      Assert.assertSame(geometry, transformed);
      Assert.assertEquals(srid, transformed.getSRID());
    }
  }

  @Test
  public void testTransformToRasterCRSTreatsNegativeSRIDAsWGS84() throws FactoryException {
    GridCoverage2D raster = RasterConstructors.makeEmptyRaster(1, 5, 5, 0, 5, 1, -1, 0, 0, 3857);
    Geometry geometry = setSRID(geomFromWKT("POINT (2 1)"), -1);

    Geometry transformed = RasterUtils.transformToRasterCRS(raster, geometry);

    Assert.assertEquals(3857, transformed.getSRID());
    Assert.assertEquals(222638.9816, transformed.getCoordinate().x, 0.0001);
    Assert.assertEquals(111325.1429, transformed.getCoordinate().y, 0.0001);
  }

  @Test
  public void testHasCRS() throws Exception {
    // A raster without a CRS: made without an SRID, or with its SRID set to 0. It stays one when
    // it is stored.
    GridCoverage2D without = RasterConstructors.makeEmptyRaster(1, 10, 10, 0, 0, 1);
    GridCoverage2D inWGS84 = RasterConstructors.makeEmptyRaster(1, 10, 10, 0, 0, 1, -1, 0, 0, 4326);
    Assert.assertFalse(RasterUtils.hasCRS(null));
    Assert.assertFalse(hasCRS(without));
    Assert.assertFalse(hasCRS(Serde.deserialize(Serde.serialize(without))));
    Assert.assertFalse(hasCRS(RasterEditors.setSrid(inWGS84, 0)));

    Assert.assertTrue(hasCRS(inWGS84));
    // A CRS without an EPSG code: the SRID of the raster is 0, and it has a CRS.
    GridCoverage2D custom =
        RasterEditors.setCrs(
            without,
            "+proj=lcc +lat_1=33 +lat_2=45 +lat_0=39 +lon_0=-96 +x_0=0 +y_0=0 +datum=WGS84 +units=m +no_defs");
    assertEquals(0, RasterAccessors.srid(custom));
    Assert.assertTrue(hasCRS(custom));
    // A local CRS has no place on the globe, as no CRS has none, and it is a CRS.
    GridCoverage2D local =
        RasterEditors.setCrs(
            without,
            "LOCAL_CS[\"site grid\", LOCAL_DATUM[\"site datum\", 0], UNIT[\"metre\", 1], "
                + "AXIS[\"x\", EAST], AXIS[\"y\", NORTH]]");
    Assert.assertTrue(hasCRS(local));
    Assert.assertTrue(hasCRS(Serde.deserialize(Serde.serialize(local))));
    Assert.assertNotEquals("0", RasterAccessors.crs(local, "wkt1"));
  }

  @Test
  public void testHasCRSWhereTheRasterWasNotWritten() throws Exception {
    // The serializer keeps the CRS object it wrote, so a raster read back by the JVM that wrote
    // it has that object. Any other JVM reads the WKT, in which the wildcard flag of GeoTools is
    // not written. An empty cache of the serializer is that other JVM.
    GridCoverage2D without = RasterConstructors.makeEmptyRaster(1, 10, 10, 0, 10, 1);
    byte[] stored = Serde.serialize(without);
    CRSSerializer.invalidateCache();
    GridCoverage2D read = Serde.deserialize(stored);
    Assert.assertFalse(hasCRS(read));
    assertEquals(0, RasterAccessors.srid(read));
    assertEquals("0", RasterAccessors.crs(read, "wkt1"));
    // and it stays without one where it is stored and read again
    byte[] storedAgain = Serde.serialize(read);
    CRSSerializer.invalidateCache();
    Assert.assertFalse(hasCRS(Serde.deserialize(storedAgain)));

    // The definition a raster without a CRS is stored with is no CRS wherever it comes from
    String definition =
        RasterConstructors.makeEmptyRaster(1, 10, 10, 0, 10, 1)
            .getCoordinateReferenceSystem()
            .toWKT();
    Assert.assertFalse(hasCRS(RasterEditors.setCrs(without, definition)));

    // A local CRS is a CRS there as well
    GridCoverage2D local =
        RasterEditors.setCrs(
            without,
            "LOCAL_CS[\"site grid\", LOCAL_DATUM[\"site datum\", 0], UNIT[\"metre\", 1], "
                + "AXIS[\"x\", EAST], AXIS[\"y\", NORTH]]");
    byte[] storedLocal = Serde.serialize(local);
    CRSSerializer.invalidateCache();
    Assert.assertTrue(hasCRS(Serde.deserialize(storedLocal)));
  }

  private static boolean hasCRS(GridCoverage2D raster) {
    return RasterUtils.hasCRS(raster.getCoordinateReferenceSystem());
  }

  @Test
  public void testNoDataValue() {
    GridSampleDimension band = new GridSampleDimension("test");
    Assert.assertTrue(Double.isNaN(RasterUtils.getNoDataValue(band)));
    band = RasterUtils.createSampleDimensionWithNoDataValue(band, 100);
    Assert.assertEquals(100, RasterUtils.getNoDataValue(band), 1e-9);
    Assert.assertEquals(100, band.getNoDataValues()[0], 1e-9);
    band = RasterUtils.createSampleDimensionWithNoDataValue("test", 200);
    Assert.assertEquals(200, RasterUtils.getNoDataValue(band), 1e-9);
    Assert.assertEquals(200, band.getNoDataValues()[0], 1e-9);
    band = RasterUtils.removeNoDataValue(band);
    Assert.assertTrue(Double.isNaN(RasterUtils.getNoDataValue(band)));
  }

  @Test
  public void testNoDataValueUsingComplexCategoryList() {
    Category[] categories = {
      new Category("C0", new Color(87, 154, 60, 255), 1),
      new Category("C1", new Color(0, 0, 255, 255), 2),
      new Category("C2", new Color(255, 255, 255, 255), 3),
      new Category(Category.NODATA.getName(), new Color(0, 0, 0, 0), 10),
      new Category("GrayScale", (Color) null, NumberRange.create(100, 200))
    };
    GridSampleDimension band = new GridSampleDimension("test", categories, null);
    Assert.assertEquals(10, RasterUtils.getNoDataValue(band), 1e-9);
    Assert.assertEquals(5, band.getCategories().size());

    // Remove no data value from this band removes the NODATA category
    GridSampleDimension band2 = RasterUtils.removeNoDataValue(band);
    Assert.assertTrue(Double.isNaN(RasterUtils.getNoDataValue(band2)));
    Assert.assertEquals(4, band2.getCategories().size());

    // Create a new band with no data value from band2 adds a NODATA category back
    GridSampleDimension band3 = RasterUtils.createSampleDimensionWithNoDataValue(band2, 20);
    Assert.assertEquals(20, RasterUtils.getNoDataValue(band3), 1e-9);
    Assert.assertEquals(5, band3.getCategories().size());

    // Create a new band with no data value from band replaces the NODATA category
    GridSampleDimension band4 = RasterUtils.createSampleDimensionWithNoDataValue(band, 20);
    Assert.assertEquals(20, RasterUtils.getNoDataValue(band4), 1e-9);
    Assert.assertEquals(5, band4.getCategories().size());

    // If the new no data value falls within the range of an existing qualitative category, the
    // category is replaced
    // with NODATA category.
    GridSampleDimension band5 = RasterUtils.createSampleDimensionWithNoDataValue(band, 1);
    Assert.assertEquals(1, RasterUtils.getNoDataValue(band5), 1e-9);
    Assert.assertEquals(4, band5.getCategories().size());
    Assert.assertEquals(Category.NODATA.getName(), band5.getCategory(1).getName());
    Assert.assertEquals("C1", band5.getCategory(2).getName().toString());
    Assert.assertEquals("C2", band5.getCategory(3).getName().toString());
    Assert.assertNull(band5.getCategory(10));
    Assert.assertEquals("GrayScale", band5.getCategory(100).getName().toString());

    // If the new no data value falls within the range of an existing quantitative category, the
    // category is split
    // into two categories.
    GridSampleDimension band6 = RasterUtils.createSampleDimensionWithNoDataValue(band, 150);
    Assert.assertEquals(150, RasterUtils.getNoDataValue(band6), 1e-9);
    Assert.assertEquals(6, band6.getCategories().size());
    Assert.assertEquals("GrayScale", band5.getCategory(100).getName().toString());
    Assert.assertEquals("GrayScale", band5.getCategory(149).getName().toString());
    Assert.assertEquals("GrayScale", band5.getCategory(151).getName().toString());
    Assert.assertEquals("GrayScale", band5.getCategory(200).getName().toString());
  }

  @Test
  public void testNoDataValueUsingQuantitativeCategory() {
    Category[] categories = {
      new Category(Category.NODATA.getName(), new Color(0, 0, 0, 0), 10),
      new Category("GrayScale", (Color) null, NumberRange.create(100, 200))
    };
    GridSampleDimension band = new GridSampleDimension("test", categories, null);

    GridSampleDimension band2 = RasterUtils.createSampleDimensionWithNoDataValue(band, 100);
    Assert.assertEquals(100, RasterUtils.getNoDataValue(band2), 1e-9);
    Assert.assertEquals(2, band2.getCategories().size());
    Assert.assertEquals("GrayScale", band2.getCategory(101).getName().toString());
    Assert.assertEquals("GrayScale", band2.getCategory(200).getName().toString());

    GridSampleDimension band3 = RasterUtils.createSampleDimensionWithNoDataValue(band, 200);
    Assert.assertEquals(200, RasterUtils.getNoDataValue(band3), 1e-9);
    Assert.assertEquals(2, band3.getCategories().size());
    Assert.assertEquals("GrayScale", band3.getCategory(100).getName().toString());
    Assert.assertEquals("GrayScale", band3.getCategory(199).getName().toString());
  }

  @Test
  public void testNoDataValueUsingFloatQuantitativeCategory() {
    Category[] categories = {
      new Category(Category.NODATA.getName(), new Color(0, 0, 0, 0), 10.0),
      new Category("GrayScale", (Color) null, NumberRange.create(100.0, 200.0))
    };
    GridSampleDimension band = new GridSampleDimension("test", categories, null);

    GridSampleDimension band2 = RasterUtils.createSampleDimensionWithNoDataValue(band, 100);
    Assert.assertEquals(100, RasterUtils.getNoDataValue(band2), 1e-9);
    Assert.assertEquals(2, band2.getCategories().size());
    Assert.assertEquals("GrayScale", band2.getCategory(100.001).getName().toString());
    Assert.assertEquals("GrayScale", band2.getCategory(200).getName().toString());

    GridSampleDimension band3 = RasterUtils.createSampleDimensionWithNoDataValue(band, 200);
    Assert.assertEquals(200, RasterUtils.getNoDataValue(band3), 1e-9);
    Assert.assertEquals(2, band3.getCategories().size());
    Assert.assertEquals("GrayScale", band3.getCategory(100).getName().toString());
    Assert.assertEquals("GrayScale", band3.getCategory(199.999).getName().toString());
  }

  @Test
  public void testFlipVerticallyPixelSpace() throws FactoryException, TransformException {
    GridCoverage2D raster_top_down =
        RasterConstructors.makeEmptyRaster(
            1, "F", 4, 4, 401805.039562261, 2095852.150947876, 30, -30, 0, 0, 5070);
    GridCoverage2D raster_bottom_up =
        RasterConstructors.makeEmptyRaster(
            1, "F", 4, 4, 401805.039562261, 2095732.150947876, 30, 30, 0, 0, 5070);

    double[] bandValues_top_down = {1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16};
    double[] bandValues_bottom_up = {13, 14, 15, 16, 9, 10, 11, 12, 5, 6, 7, 8, 1, 2, 3, 4};

    raster_top_down = MapAlgebra.addBandFromArray(raster_top_down, bandValues_top_down, 1);
    raster_bottom_up = MapAlgebra.addBandFromArray(raster_bottom_up, bandValues_bottom_up, 1);

    GridCoverage2D raster_flipped = RasterUtils.flipVerticallyPixelSpace(raster_bottom_up);

    double[] raster_bottom_up_metadata = RasterAccessors.metadata(raster_bottom_up);
    double[] raster_flipped_metadata = RasterAccessors.metadata(raster_flipped);

    assertEquals(-raster_bottom_up_metadata[5], raster_flipped_metadata[5], 0);
    assertEquals(envelope(raster_bottom_up), envelope(raster_flipped));

    List<Geometry> testGeometries =
        Arrays.asList(
            setSRID(geomFromWKT("POINT (401820.039562261 2095837.150947876)"), 5070),
            setSRID(geomFromWKT("POINT (401910.039562261 2095837.150947876)"), 5070),
            setSRID(geomFromWKT("POINT (401820.039562261 2095747.150947876)"), 5070),
            setSRID(geomFromWKT("POINT (401910.039562261 2095747.150947876)"), 5070));

    List<Double> values_bottom_up = values(raster_bottom_up, testGeometries);
    List<Double> values_flipped = values(raster_flipped, testGeometries);
    Assert.assertArrayEquals(values_bottom_up.toArray(), values_flipped.toArray());

    raster_flipped = RasterUtils.flipVerticallyPixelSpace(raster_top_down);

    double[] raster_top_down_metadata = RasterAccessors.metadata(raster_top_down);
    raster_flipped_metadata = RasterAccessors.metadata(raster_flipped);

    assertEquals(-raster_top_down_metadata[5], raster_flipped_metadata[5], 0);
    assertEquals(envelope(raster_top_down), envelope(raster_flipped));

    List<Double> values_top_down = values(raster_top_down, testGeometries);
    values_flipped = values(raster_flipped, testGeometries);
    Assert.assertArrayEquals(values_top_down.toArray(), values_flipped.toArray());
  }

  @Test
  public void testFlipVerticallyGridSpace() throws FactoryException, TransformException {
    GridCoverage2D raster_top_down =
        RasterConstructors.makeEmptyRaster(
            1, "F", 4, 4, 401805.039562261, 2095852.150947876, 30, -30, 0, 0, 5070);
    GridCoverage2D raster_bottom_up =
        RasterConstructors.makeEmptyRaster(
            1, "F", 4, 4, 401805.039562261, 2095732.150947876, 30, 30, 0, 0, 5070);

    double[] bandValues_top_down = {1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16};
    double[] bandValues_bottom_up = {13, 14, 15, 16, 9, 10, 11, 12, 5, 6, 7, 8, 1, 2, 3, 4};

    raster_top_down = MapAlgebra.addBandFromArray(raster_top_down, bandValues_top_down, 1);
    raster_bottom_up = MapAlgebra.addBandFromArray(raster_bottom_up, bandValues_bottom_up, 1);

    GridCoverage2D raster_flipped = RasterUtils.flipVerticallyGridSpace(raster_bottom_up);

    double[] raster_bottom_up_metadata = RasterAccessors.metadata(raster_bottom_up);
    double[] raster_flipped_metadata = RasterAccessors.metadata(raster_flipped);

    assertEquals(-raster_bottom_up_metadata[5], raster_flipped_metadata[5], 0);
    assertEquals(envelope(raster_bottom_up), envelope(raster_flipped));

    List<Geometry> testGeometries =
        Arrays.asList(
            setSRID(geomFromWKT("POINT (401820.039562261 2095837.150947876)"), 5070),
            setSRID(geomFromWKT("POINT (401910.039562261 2095837.150947876)"), 5070),
            setSRID(geomFromWKT("POINT (401820.039562261 2095747.150947876)"), 5070),
            setSRID(geomFromWKT("POINT (401910.039562261 2095747.150947876)"), 5070));

    List<Geometry> testGeometriesFlipped =
        Arrays.asList(
            setSRID(geomFromWKT("POINT (401820.039562261 2095747.150947876)"), 5070),
            setSRID(geomFromWKT("POINT (401910.039562261 2095747.150947876)"), 5070),
            setSRID(geomFromWKT("POINT (401820.039562261 2095837.150947876)"), 5070),
            setSRID(geomFromWKT("POINT (401910.039562261 2095837.150947876)"), 5070));

    for (int i = 0; i < testGeometries.size(); i++) {
      Double valueBottomUp = value(raster_bottom_up, testGeometries.get(i));
      Double valueFlipped = value(raster_flipped, testGeometriesFlipped.get(i));
      Assert.assertEquals(
          "Pixel values should match at corresponding positions",
          valueBottomUp,
          valueFlipped,
          1e-6f);
    }

    raster_flipped = RasterUtils.flipVerticallyGridSpace(raster_top_down);

    double[] raster_top_down_metadata = RasterAccessors.metadata(raster_top_down);
    raster_flipped_metadata = RasterAccessors.metadata(raster_flipped);

    assertEquals(-raster_top_down_metadata[5], raster_flipped_metadata[5], 0);
    assertEquals(envelope(raster_top_down), envelope(raster_flipped));

    for (int i = 0; i < testGeometries.size(); i++) {
      Double valueTopDown = value(raster_top_down, testGeometries.get(i));
      Double valueFlipped = value(raster_flipped, testGeometriesFlipped.get(i));
      Assert.assertEquals(
          "Pixel values should match at corresponding positions",
          valueTopDown,
          valueFlipped,
          1e-6f);
    }
  }

  @Test
  public void testCreateSampleDimensionWithNoDataValueReplacesRangeValuedNoData() {
    // A no data category can span a range rather than a single value. Replacing it has to
    // drop the whole category: splitting it around the new value used to leave no data-named
    // fragments behind, and getNoDataValue() reads the first of those, reporting the
    // fragment's minimum instead of the value that was asked for.
    Category nodataRange =
        new Category(
            Category.NODATA.getName(),
            new Color(0, 0, 0, 0),
            NumberRange.create(0, true, 10, true));
    Category data =
        new Category("data", new Color[] {Color.BLACK}, NumberRange.create(11, true, 100, true));
    GridSampleDimension dim =
        new GridSampleDimension("band", new Category[] {nodataRange, data}, 1.0, 0.0);
    assertEquals(0.0, RasterUtils.getNoDataValue(dim), 1e-9);

    GridSampleDimension replaced = RasterUtils.createSampleDimensionWithNoDataValue(dim, 5.0);
    assertEquals(5.0, RasterUtils.getNoDataValue(replaced), 1e-9);

    long nodataCategories =
        replaced.getCategories().stream()
            .filter(c -> c.getName().equals(Category.NODATA.getName()))
            .count();
    assertEquals("exactly one no data category should remain", 1, nodataCategories);
  }

  @Test
  public void testCreateSampleDimensionWithNoDataValuePreservesRangeAtItsMinimum() {
    Category nodataRange =
        new Category(
            Category.NODATA.getName(),
            new Color(0, 0, 0, 0),
            NumberRange.create(0, true, 10, true));
    Category data =
        new Category("data", new Color[] {Color.BLACK}, NumberRange.create(11, true, 100, true));
    GridSampleDimension dim =
        new GridSampleDimension("band", new Category[] {nodataRange, data}, 1.0, 0.0);

    GridSampleDimension replaced =
        RasterUtils.createSampleDimensionWithNoDataValue(
            dim, 0.0, SampleDimensionType.SIGNED_32BITS);

    Assert.assertSame(dim, replaced);
    Category noDataCategory =
        replaced.getCategories().stream()
            .filter(c -> c.getName().equals(Category.NODATA.getName()))
            .findFirst()
            .orElseThrow(AssertionError::new);
    assertEquals(0.0, noDataCategory.getRange().getMinimum(), 0.0);
    assertEquals(10.0, noDataCategory.getRange().getMaximum(), 0.0);
  }

  @Test
  public void testCreateSampleDimensionWithNoDataValueReplacesSingleValuedNoData() {
    GridSampleDimension dim = RasterUtils.createSampleDimensionWithNoDataValue("band", 0.0);
    assertEquals(0.0, RasterUtils.getNoDataValue(dim), 1e-9);
    GridSampleDimension replaced = RasterUtils.createSampleDimensionWithNoDataValue(dim, -9999.0);
    assertEquals(-9999.0, RasterUtils.getNoDataValue(replaced), 1e-9);
  }

  @Test
  public void testFractionalNoDataInsideRealValuedCategory() {
    // Splitting a real-valued data category around an interior no data value used to build
    // ranges with exclusive bounds touching the no data category, which GridSampleDimension
    // rejects as overlapping ("Ranges [v..MAX] and [v..v] overlap").
    Category data =
        new Category("data", new Color[] {Color.BLACK}, NumberRange.create(0.0, true, 100.0, true));
    GridSampleDimension dim = new GridSampleDimension("band", new Category[] {data}, 1.0, 0.0);

    GridSampleDimension replaced = RasterUtils.createSampleDimensionWithNoDataValue(dim, 5.5);
    assertEquals(5.5, RasterUtils.getNoDataValue(replaced), 1e-12);
    // Values on either side of the no data value are still categorized as data.
    Assert.assertNotNull(replaced.getCategory(5.0));
    Assert.assertNotNull(replaced.getCategory(6.0));
    Assert.assertEquals("data", replaced.getCategory(5.0).getName().toString());
    Assert.assertEquals("data", replaced.getCategory(6.0).getName().toString());
  }

  @Test
  public void testFractionalNoDataInsideIntegralCategoryWidensTheSplit() {
    // A byte-typed data category on a band whose pixels were widened to double: splitting
    // around 5.5 used to truncate the boundary to the category's integral class, leaving 5.0
    // uncategorized.
    Category data =
        new Category(
            "data", new Color[] {Color.BLACK}, NumberRange.create((byte) 0, true, (byte) 20, true));
    GridSampleDimension dim = new GridSampleDimension("band", new Category[] {data}, 1.0, 0.0);

    GridSampleDimension replaced =
        RasterUtils.createSampleDimensionWithNoDataValue(
            dim, 5.5, org.geotools.api.coverage.SampleDimensionType.REAL_64BITS);
    assertEquals(5.5, RasterUtils.getNoDataValue(replaced), 1e-12);
    Assert.assertNotNull(replaced.getCategory(5.0));
    Assert.assertEquals("data", replaced.getCategory(5.0).getName().toString());
  }

  @Test
  public void testFloatSplitPreservesReal32AndQuantitativeCategory() {
    Category data =
        new Category(
            "data", new Color[] {Color.BLACK}, NumberRange.create(0.0f, true, 200.0f, true), true);
    GridSampleDimension dim = new GridSampleDimension("band", new Category[] {data}, 1.0, 0.0);

    GridSampleDimension replaced =
        RasterUtils.createSampleDimensionWithNoDataValue(
            dim, 99.2, SampleDimensionType.REAL_32BITS);

    assertEquals(SampleDimensionType.REAL_32BITS, replaced.getSampleDimensionType());
    assertEquals((double) 99.2f, RasterUtils.getNoDataValue(replaced), 0.0);
    for (Category category : replaced.getCategories()) {
      assertEquals(Float.class, category.getRange().getElementClass());
      if (category.getName().toString().equals("data")) {
        Assert.assertTrue(category.isQuantitative());
      }
    }
  }

  @Test
  public void testRealSplitSkipsEmptyFragmentAtExclusiveLowerBound() {
    Category data =
        new Category(
            "data", new Color[] {Color.BLACK}, NumberRange.create(0.0, false, 1.0, true), true);
    GridSampleDimension dim = new GridSampleDimension("band", new Category[] {data}, 1.0, 0.0);

    GridSampleDimension replaced =
        RasterUtils.createSampleDimensionWithNoDataValue(
            dim, Double.MIN_VALUE, SampleDimensionType.REAL_64BITS);

    assertEquals(Category.NODATA.getName(), replaced.getCategory(Double.MIN_VALUE).getName());
    assertEquals("data", replaced.getCategory(Math.nextUp(Double.MIN_VALUE)).getName().toString());
    assertNoEmptyCategories(replaced);
  }

  @Test
  public void testRealSplitSkipsEmptyFragmentAtExclusiveUpperBound() {
    double noDataValue = Math.nextDown(1.0);
    Category data =
        new Category(
            "data", new Color[] {Color.BLACK}, NumberRange.create(0.0, true, 1.0, false), true);
    GridSampleDimension dim = new GridSampleDimension("band", new Category[] {data}, 1.0, 0.0);

    GridSampleDimension replaced =
        RasterUtils.createSampleDimensionWithNoDataValue(
            dim, noDataValue, SampleDimensionType.REAL_64BITS);

    assertEquals(Category.NODATA.getName(), replaced.getCategory(noDataValue).getName());
    assertEquals("data", replaced.getCategory(Math.nextDown(noDataValue)).getName().toString());
    assertNoEmptyCategories(replaced);
  }

  @Test
  public void testNoDataRebuildPreservesScaleAndOffset() {
    Category data = new Category("data", new Color[] {Color.BLACK}, NumberRange.create(0.0, 100.0));
    GridSampleDimension dim = new GridSampleDimension("band", new Category[] {data}, 2.0, 7.0);

    GridSampleDimension withNoData =
        RasterUtils.createSampleDimensionWithNoDataValue(
            dim, -9999.0, SampleDimensionType.REAL_64BITS);
    assertEquals(2.0, withNoData.getScale(), 0.0);
    assertEquals(7.0, withNoData.getOffset(), 0.0);

    GridSampleDimension withoutNoData = RasterUtils.removeNoDataValue(withNoData);
    assertEquals(2.0, withoutNoData.getScale(), 0.0);
    assertEquals(7.0, withoutNoData.getOffset(), 0.0);
  }

  private static void assertNoEmptyCategories(GridSampleDimension dimension) {
    for (Category category : dimension.getCategories()) {
      Assert.assertTrue(
          category.getRange().getMinimum(true) <= category.getRange().getMaximum(true));
    }
  }

  @Test
  public void testHasNoDataValueAndIsNoDataNaN() throws FactoryException {
    GridCoverage2D raster = RasterConstructors.makeEmptyRaster(1, "F", 2, 2, 0, 0, 1);
    GridSampleDimension band = raster.getSampleDimension(0);
    Assert.assertFalse(RasterUtils.hasNoDataValue(band));
    Assert.assertTrue(Double.isNaN(RasterUtils.getNoDataValue(band)));

    GridSampleDimension withNaN =
        RasterUtils.createSampleDimensionWithNoDataValue(band, Double.NaN);
    Assert.assertTrue(RasterUtils.hasNoDataValue(withNaN));
    Assert.assertTrue(Double.isNaN(RasterUtils.getNoDataValue(withNaN)));
    Assert.assertSame(
        withNaN, RasterUtils.createSampleDimensionWithNoDataValue(withNaN, Double.NaN));
    Assert.assertFalse(RasterUtils.hasNoDataValue(RasterUtils.removeNoDataValue(withNaN)));

    GridSampleDimension withZero = RasterUtils.createSampleDimensionWithNoDataValue(band, 0.0);
    Assert.assertTrue(RasterUtils.hasNoDataValue(withZero));
    assertEquals(0.0, RasterUtils.getNoDataValue(withZero), 0);

    // NaN and numeric nodata values can replace each other.
    assertEquals(
        0.0,
        RasterUtils.getNoDataValue(RasterUtils.createSampleDimensionWithNoDataValue(withNaN, 0.0)),
        0);
    Assert.assertTrue(
        Double.isNaN(
            RasterUtils.getNoDataValue(
                RasterUtils.createSampleDimensionWithNoDataValue(withZero, Double.NaN))));

    Assert.assertFalse(RasterUtils.isNoData(1.0, null));
    Assert.assertFalse(RasterUtils.isNoData(Double.NaN, null));
    Assert.assertTrue(RasterUtils.isNoData(Double.NaN, Double.NaN));
    Assert.assertFalse(RasterUtils.isNoData(1.0, Double.NaN));
    Assert.assertTrue(RasterUtils.isNoData(0.0, 0.0));
    Assert.assertTrue(RasterUtils.isNoData(-0.0, 0.0));
    Assert.assertFalse(RasterUtils.isNoData(Double.NaN, 0.0));
  }
}
