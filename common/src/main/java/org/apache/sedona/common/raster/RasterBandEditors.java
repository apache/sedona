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

import java.awt.geom.Point2D;
import java.awt.image.Raster;
import java.awt.image.RenderedImage;
import java.awt.image.WritableRaster;
import java.util.Collections;
import javax.media.jai.RasterFactory;
import org.apache.commons.lang3.ArrayUtils;
import org.apache.sedona.common.utils.RasterUtils;
import org.geotools.api.parameter.ParameterValueGroup;
import org.geotools.api.referencing.FactoryException;
import org.geotools.api.referencing.operation.TransformException;
import org.geotools.coverage.GridSampleDimension;
import org.geotools.coverage.grid.GridCoverage2D;
import org.geotools.coverage.processing.CannotCropException;
import org.geotools.coverage.processing.operation.Crop;
import org.locationtech.jts.geom.Geometry;

public class RasterBandEditors {
  /**
   * Adds no-data value to the raster. Only the band's metadata changes; pixel values are left as
   * they are. Use {@link #replaceBandNoDataValue} to carry the existing no-data pixels over to the
   * new value.
   *
   * @param raster Source raster to add no-data value
   * @param bandIndex Band index to add no-data value
   * @param noDataValue Value to set as no-data value, if null then remove existing no-data value
   * @return Raster with no-data value
   */
  public static GridCoverage2D setBandNoDataValue(
      GridCoverage2D raster, int bandIndex, Double noDataValue) {
    RasterUtils.ensureBand(raster, bandIndex);
    Double rasterNoData = RasterBandAccessors.getBandNoDataValue(raster, bandIndex);

    // Remove no-Data if it is null
    if (noDataValue == null) {
      // Consult the target band, not band 1: otherwise clearing band N is a no-op
      // whenever band 1 happens to have no no-data value.
      if (rasterNoData == null) {
        return raster;
      }
      GridSampleDimension[] sampleDimensions = raster.getSampleDimensions();
      sampleDimensions[bandIndex - 1] =
          RasterUtils.removeNoDataValue(sampleDimensions[bandIndex - 1]);
      return RasterUtils.clone(
          raster.getRenderedImage(), null, sampleDimensions, raster, null, true);
    }

    if (rasterNoData != null && rasterNoData.equals(noDataValue)) {
      return raster;
    }
    GridSampleDimension[] bands = raster.getSampleDimensions();
    bands[bandIndex - 1] =
        RasterUtils.createSampleDimensionWithNoDataValue(bands[bandIndex - 1], noDataValue);
    return RasterUtils.clone(raster.getRenderedImage(), null, bands, raster, null, true);
  }

  /**
   * Moves a band's no-data value to {@code noDataValue}, rewriting every pixel that holds the
   * current no-data value to the new one first. Pixels already equal to the new value also become
   * no-data. To preserve the same no-data mask, choose a value exactly representable in the band's
   * pixel type and absent from valid pixels. A pixel holds the current no-data value by {@link
   * RasterUtils#isNoData}: compared numerically, with any NaN matching a NaN no-data value.
   *
   * @param raster Source raster
   * @param bandIndex Band whose no-data value is replaced (1-based)
   * @param noDataValue The new no-data value
   * @return Raster with the band's no-data pixels and no-data value moved to {@code noDataValue}
   * @throws IllegalArgumentException if the band has no no-data value to replace
   */
  public static GridCoverage2D replaceBandNoDataValue(
      GridCoverage2D raster, int bandIndex, double noDataValue) {
    RasterUtils.ensureBand(raster, bandIndex);
    Double rasterNoData = RasterBandAccessors.getBandNoDataValue(raster, bandIndex);
    if (rasterNoData == null) {
      throw new IllegalArgumentException(
          String.format(
              "Band %d has no no-data value to replace; set one with RS_SetBandNoDataValue first",
              bandIndex));
    }
    if (rasterNoData.equals(noDataValue)) {
      return raster;
    }
    GridSampleDimension[] bands = raster.getSampleDimensions();
    bands[bandIndex - 1] =
        RasterUtils.createSampleDimensionWithNoDataValue(bands[bandIndex - 1], noDataValue);

    Raster rasterData = RasterUtils.getRaster(raster.getRenderedImage());
    int dataTypeCode = rasterData.getDataBuffer().getDataType();
    int numBands = RasterAccessors.numBands(raster);
    int height = RasterAccessors.getHeight(raster);
    int width = RasterAccessors.getWidth(raster);
    WritableRaster wr =
        RasterFactory.createBandedRaster(dataTypeCode, width, height, numBands, null);
    wr.setRect(rasterData);
    double[] bandData = rasterData.getSamples(0, 0, width, height, bandIndex - 1, (double[]) null);
    for (int i = 0; i < bandData.length; i++) {
      if (RasterUtils.isNoData(bandData[i], rasterNoData)) {
        bandData[i] = noDataValue;
      }
    }
    wr.setSamples(0, 0, width, height, bandIndex - 1, bandData);
    return RasterUtils.clone(wr, null, bands, raster, null, true);
  }

  /**
   * Adds no-data value to the raster.
   *
   * @param raster Source raster to add no-data value
   * @param noDataValue Value to set as no-data value, if null then remove existing no-data value
   * @return Raster with no-data value
   */
  public static GridCoverage2D setBandNoDataValue(GridCoverage2D raster, Double noDataValue) {
    return setBandNoDataValue(raster, 1, noDataValue);
  }

  /**
   * @param toRaster Raster to add the band
   * @param fromRaster Raster from the band will be copied
   * @param fromBand Index of Raster band that will be copied
   * @param toRasterIndex Index of Raster where the copied band will be changed
   * @return A raster with either replacing a band or adding a new band at the end the toRaster,
   *     with the specified band values extracted from the fromRaster at given band
   */
  public static GridCoverage2D addBand(
      GridCoverage2D toRaster, GridCoverage2D fromRaster, int fromBand, int toRasterIndex) {
    RasterUtils.ensureBand(fromRaster, fromBand);
    ensureBandAppend(toRaster, toRasterIndex);
    RasterUtils.isRasterSameShape(toRaster, fromRaster);

    int width = RasterAccessors.getWidth(toRaster), height = RasterAccessors.getHeight(toRaster);

    Raster rasterData = RasterUtils.getRaster(fromRaster.getRenderedImage());

    // get datatype of toRaster to preserve data type
    int dataTypeCode =
        RasterUtils.getRaster(toRaster.getRenderedImage()).getDataBuffer().getDataType();
    int numBands = RasterAccessors.numBands(toRaster);
    Double noDataValue = RasterBandAccessors.getBandNoDataValue(fromRaster, fromBand);

    if (RasterUtils.isDataTypeIntegral(dataTypeCode)) {
      int[] bandValues = rasterData.getSamples(0, 0, width, height, fromBand - 1, (int[]) null);
      if (numBands + 1 == toRasterIndex) {
        return RasterUtils.copyRasterAndAppendBand(toRaster, bandValues, noDataValue);
      } else {
        return RasterUtils.copyRasterAndReplaceBand(
            toRaster, fromBand, bandValues, noDataValue, false);
      }
    } else {
      double[] bandValues =
          rasterData.getSamples(0, 0, width, height, fromBand - 1, (double[]) null);
      if (numBands + 1 == toRasterIndex) {
        return RasterUtils.copyRasterAndAppendBand(toRaster, bandValues, noDataValue);
      } else {
        return RasterUtils.copyRasterAndReplaceBand(
            toRaster, fromBand, bandValues, noDataValue, false);
      }
    }
  }

  /**
   * The new band will be added to the end of the toRaster
   *
   * @param toRaster Raster to add the band
   * @param fromRaster Raster from the band will be copied
   * @param fromBand Index of Raster band that will be copied
   * @return A raster with either replacing a band or adding a new band at the end the toRaster,
   *     with the specified band values extracted from the fromRaster at given band
   */
  public static GridCoverage2D addBand(
      GridCoverage2D toRaster, GridCoverage2D fromRaster, int fromBand) {
    int endBand = RasterAccessors.numBands(toRaster) + 1;
    return addBand(toRaster, fromRaster, fromBand, endBand);
  }

  /**
   * Index of fromRaster will be taken as 1 and will be copied at the end of the toRaster
   *
   * @param toRaster Raster to add the band
   * @param fromRaster Raster from the band will be copied
   * @return A raster with either replacing a band or adding a new band at the end the toRaster,
   *     with the specified band values extracted from the fromRaster at given band
   */
  public static GridCoverage2D addBand(GridCoverage2D toRaster, GridCoverage2D fromRaster) {
    return addBand(toRaster, fromRaster, 1);
  }

  public static GridCoverage2D rasterUnion(
      GridCoverage2D raster1,
      GridCoverage2D raster2,
      GridCoverage2D raster3,
      GridCoverage2D raster4,
      GridCoverage2D raster5,
      GridCoverage2D raster6,
      GridCoverage2D raster7) {
    return rasterUnion(rasterUnion(raster1, raster2, raster3, raster4, raster5, raster6), raster7);
  }

  public static GridCoverage2D rasterUnion(
      GridCoverage2D raster1,
      GridCoverage2D raster2,
      GridCoverage2D raster3,
      GridCoverage2D raster4,
      GridCoverage2D raster5,
      GridCoverage2D raster6) {
    return rasterUnion(rasterUnion(raster1, raster2, raster3, raster4, raster5), raster6);
  }

  public static GridCoverage2D rasterUnion(
      GridCoverage2D raster1,
      GridCoverage2D raster2,
      GridCoverage2D raster3,
      GridCoverage2D raster4,
      GridCoverage2D raster5) {
    return rasterUnion(rasterUnion(raster1, raster2, raster3, raster4), raster5);
  }

  public static GridCoverage2D rasterUnion(
      GridCoverage2D raster1,
      GridCoverage2D raster2,
      GridCoverage2D raster3,
      GridCoverage2D raster4) {
    return rasterUnion(rasterUnion(raster1, raster2, raster3), raster4);
  }

  public static GridCoverage2D rasterUnion(
      GridCoverage2D raster1, GridCoverage2D raster2, GridCoverage2D raster3) {
    return rasterUnion(rasterUnion(raster1, raster2), raster3);
  }

  public static GridCoverage2D rasterUnion(GridCoverage2D raster1, GridCoverage2D raster2) {
    // Ensure both rasters have the same dimensions
    RasterUtils.isRasterSameShape(raster1, raster2);

    int numBands1 = RasterAccessors.numBands(raster1);
    int numBands2 = RasterAccessors.numBands(raster2);

    // Start with raster1 as the initial result
    GridCoverage2D result = raster1;

    // Append each band from raster2 to the result
    for (int bandIndex = 1; bandIndex <= numBands2; bandIndex++) {
      result = addBand(result, raster2, bandIndex);
    }

    return result;
  }

  /**
   * Check if the band index is either present or at the end of the raster
   *
   * @param raster Raster to check
   * @param band Band index to append to the raster
   */
  private static void ensureBandAppend(GridCoverage2D raster, int band) {
    if (band < 1 || band > RasterAccessors.numBands(raster) + 1) {
      throw new IllegalArgumentException(
          String.format("Provided band index %d is not present in the raster", band));
    }
  }

  public static GridCoverage2D crop(
      GridCoverage2D raster, double noDataValue, Geometry geomExtent, boolean lenient) {
    // Crop the raster
    // this will shrink the extent of the raster to the geometry
    Crop cropObject = new Crop();
    ParameterValueGroup parameters = cropObject.getParameters();
    parameters.parameter("Source").setValue(raster);
    parameters.parameter(Crop.PARAMNAME_DEST_NODATA).setValue(new double[] {noDataValue});
    parameters.parameter(Crop.PARAMNAME_ROI).setValue(geomExtent);

    // crop the raster to the geometry extent
    try {
      raster = (GridCoverage2D) cropObject.doOperation(parameters, null);
    } catch (CannotCropException e) {
      if (lenient) {
        return null;
      } else {
        throw e;
      }
    }

    RenderedImage image = raster.getRenderedImage();
    int minX = image.getMinX();
    int minY = image.getMinY();
    if (minX != 0 || minY != 0) {
      raster = RasterUtils.shiftRasterToZeroOrigin(raster, noDataValue);
    } else {
      raster =
          RasterUtils.clone(
              raster.getRenderedImage(),
              raster.getGridGeometry(),
              raster.getSampleDimensions(),
              raster,
              noDataValue,
              true);
    }

    return raster;
  }

  /**
   * Return a clipped raster with the specified ROI by the geometry
   *
   * @param raster Raster to clip
   * @param band Band number to perform clipping
   * @param geometry Specify ROI
   * @param allTouched Include all pixels touched by roi geometry
   * @param noDataValue no-Data value for empty cells
   * @param crop Specifies to keep the original extent or not
   * @param lenient Return null if the raster and geometry do not intersect when set to true,
   *     otherwise will throw an exception
   * @return A clip Raster with defined ROI by the geometry
   */
  public static GridCoverage2D clip(
      GridCoverage2D raster,
      int band,
      Geometry geometry,
      boolean allTouched,
      double noDataValue,
      boolean crop,
      boolean lenient)
      throws FactoryException, TransformException {

    // What the rasterizer burns is the geometry as it is in the raster's CRS: its vertices there,
    // and straight sides between them. So that is what is tested as well, on the footprint the
    // rasterizer decides it on. A tile of a raster is clipped where the raster is, then, and a
    // geometry that passes the test is not rejected below by an exception that the lenient mode is
    // there to avoid.
    //
    // The coordinates that a vertex gets in the raster's CRS mean nothing if that CRS has no place
    // for it: a triangle between three other continents can get a tile of a UTM zone inside them.
    // A geometry with such a vertex is taken for what it is in the raster's CRS all the same where
    // a vertex that is a place is in the raster, or a side between two such vertices reaches it.
    // Otherwise the two have to intersect in WGS84 as well, which is the test that RS_Clip has had
    // for every line and polygon. A geometry that cannot be moved into the raster's CRS at all has
    // that test alone, and selects nothing if it fails. The whole test is RS_Clip's own, see
    // Rasterization.reaches: RS_Intersects has no part in it.
    Geometry moved = null;
    Geometry burned = null;
    RuntimeException notMoved = null;
    try {
      moved = RasterUtils.setDefaultCRSAndTransform(raster, geometry).getRight();
      // The rasterizer moves a geometry into a CRS that has no EPSG code itself, in this way.
      burned = RasterUtils.transformToRasterCRS(raster, moved);
    } catch (RuntimeException e) {
      if (!(e.getCause() instanceof TransformException)) {
        throw e;
      }
      notMoved = e;
    }
    boolean intersects = Rasterization.reaches(raster, geometry, burned);
    if (intersects && notMoved != null) {
      throw notMoved;
    }
    if (!intersects) {
      if (lenient) {
        return null;
      }
      throw new IllegalArgumentException("Geometry does not intersect Raster.");
    }
    // Selecting the band from original raster
    RasterUtils.ensureBand(raster, band);
    geometry = moved;

    double[] rasterMetadata = RasterAccessors.metadata(raster);
    int rasterWidth = (int) rasterMetadata[2], rasterHeight = (int) rasterMetadata[3];
    Raster rasterData = RasterUtils.getRaster(raster.getRenderedImage());

    // create a new raster and set a default value that's the no-data value
    String bandType = RasterBandAccessors.getBandType(raster, band);
    int dataTypeCode = RasterUtils.getDataTypeCode(RasterBandAccessors.getBandType(raster, band));
    boolean isDataTypeIntegral = RasterUtils.isDataTypeIntegral(dataTypeCode);
    WritableRaster writableRaster =
        RasterFactory.createBandedRaster(dataTypeCode, rasterWidth, rasterHeight, 1, null);
    int sizeOfArray = rasterWidth * rasterHeight;
    if (isDataTypeIntegral) {
      int[] array =
          ArrayUtils.toPrimitive(
              Collections.nCopies(sizeOfArray, (int) noDataValue)
                  .toArray(new Integer[sizeOfArray]));
      writableRaster.setSamples(0, 0, rasterWidth, rasterHeight, 0, array);
    } else {
      double[] array =
          ArrayUtils.toPrimitive(
              Collections.nCopies(sizeOfArray, noDataValue).toArray(new Double[sizeOfArray]));
      writableRaster.setSamples(0, 0, rasterWidth, rasterHeight, 0, array);
    }

    // rasterize the geometry to iterate over the clipped raster. The mask is read as a
    // 0-background mask below (a pixel value of 0 marks "outside the geometry"), so pass an
    // explicit null noDataValue to keep that zero background. The noDataValue-less overloads would
    // instead inherit the reference band's nodata value and fill the background with it, which the
    // mask logic would then misread as covered pixels.
    GridCoverage2D maskRaster =
        RasterConstructors.asRaster(geometry, raster, bandType, allTouched, 150, null);
    if (maskRaster == null) {
      // The geometry only touches the raster's boundary and burns none of its pixels, so every
      // pixel is outside it: the clipped raster is all nodata, and there is nothing to crop it to.
      if (crop) {
        if (lenient) {
          return null;
        }
        throw new IllegalArgumentException("Geometry does not cover any pixel of the raster.");
      }
      return RasterUtils.clone(
          writableRaster,
          raster.getGridGeometry(),
          new GridSampleDimension[] {raster.getSampleDimension(band - 1)},
          raster,
          noDataValue,
          true);
    }
    Raster maskData = RasterUtils.getRaster(maskRaster.getRenderedImage());
    double[] maskMetadata = RasterAccessors.metadata(maskRaster);
    int maskWidth = (int) maskMetadata[2], maskHeight = (int) maskMetadata[3];

    // Calculate offset
    Point2D point = RasterUtils.getWorldCornerCoordinates(maskRaster, 1, 1);

    // Add half the pixel length to account for floating-point precision issues.
    // This adjustment increases the margin of error because the upper-left corner of a pixel
    // is very close to neighboring pixels. Without this adjustment, floating-point inaccuracies
    // can cause the calculated world coordinates to incorrectly fall into an adjacent pixel.
    // For example, the upperLeftY of a maskRaster pixel might be 243924.000000000001,
    // while the upperLeftY of the original raster pixel is 243924.000000000000.
    int[] rasterCoord =
        RasterUtils.getGridCoordinatesFromWorld(
            raster, point.getX() + (rasterMetadata[4] / 2), point.getY() + (rasterMetadata[5] / 2));
    double offsetX = rasterCoord[0];
    double offsetY = rasterCoord[1];

    for (int j = 0; j < maskHeight; j++) {
      for (int i = 0; i < maskWidth; i++) {
        // Calculate mapped raster index
        int x = (int) (i + offsetX), y = (int) (j + offsetY);

        // Check if the pixel in the maskRaster data is valid
        if (maskData.getPixel(i, j, (int[]) null)[0] == 0) {
          continue;
        }

        if (isDataTypeIntegral) {
          int[] pixelValue = rasterData.getPixel(x, y, (int[]) null);
          writableRaster.setPixel(x, y, new int[] {pixelValue[band - 1]});
        } else {
          double[] pixelValue = rasterData.getPixel(x, y, (double[]) null);
          writableRaster.setPixel(x, y, new double[] {pixelValue[band - 1]});
        }
      }
    }

    // Not cropped but clipped
    GridCoverage2D newRaster =
        RasterUtils.clone(
            writableRaster,
            raster.getGridGeometry(),
            new GridSampleDimension[] {raster.getSampleDimension(band - 1)},
            raster,
            noDataValue,
            true);

    if (crop) {
      Geometry maskRasterExtent = GeometryFunctions.envelope(maskRaster);
      return crop(newRaster, noDataValue, maskRasterExtent, lenient);
    }

    return newRaster;
  }

  /**
   * Return a clipped raster with the specified ROI by the geometry
   *
   * @param raster Raster to clip
   * @param band Band number to perform clipping
   * @param geometry Specify ROI
   * @param allTouched Include all pixels touched by roi geometry
   * @param noDataValue no-Data value for empty cells
   * @param crop Specifies to keep the original extent or not
   * @return A clip Raster with defined ROI by the geometry
   */
  public static GridCoverage2D clip(
      GridCoverage2D raster,
      int band,
      Geometry geometry,
      boolean allTouched,
      double noDataValue,
      boolean crop)
      throws FactoryException, TransformException {
    return clip(raster, band, geometry, allTouched, noDataValue, crop, true);
  }

  /**
   * Return a clipped raster with the specified ROI by the geometry.
   *
   * @param raster Raster to clip
   * @param band Band number to perform clipping
   * @param geometry Specify ROI
   * @param allTouched Include all pixels touched by roi geometry
   * @param noDataValue no-Data value for empty cells
   * @return A clip Raster with defined ROI by the geometry
   */
  public static GridCoverage2D clip(
      GridCoverage2D raster, int band, Geometry geometry, boolean allTouched, double noDataValue)
      throws FactoryException, TransformException {
    return clip(raster, band, geometry, allTouched, noDataValue, true);
  }

  /**
   * Return a clipped raster with the specified ROI by the geometry. No-data value will be taken as
   * the lowest possible value for the data type and crop will be `true`.
   *
   * @param raster Raster to clip
   * @param band Band number to perform clipping
   * @param geometry Specify ROI
   * @param allTouched Include all pixels touched by roi geometry
   * @return A clip Raster with defined ROI by the geometry
   */
  public static GridCoverage2D clip(
      GridCoverage2D raster, int band, Geometry geometry, boolean allTouched)
      throws FactoryException, TransformException {
    boolean isDataTypeIntegral =
        RasterUtils.isDataTypeIntegral(
            RasterUtils.getDataTypeCode(RasterBandAccessors.getBandType(raster, band)));

    double noDataValue;
    if (isDataTypeIntegral) {
      noDataValue = Integer.MIN_VALUE;
    } else {
      noDataValue = Double.MIN_VALUE;
    }
    return clip(raster, band, geometry, allTouched, noDataValue, true);
  }

  /**
   * Return a clipped raster with the specified ROI by the geometry. No-data value will be taken as
   * the lowest possible value for the data type and crop will be `true`.
   *
   * @param raster Raster to clip
   * @param band Band number to perform clipping
   * @param geometry Specify ROI
   * @return A clip Raster with defined ROI by the geometry
   */
  public static GridCoverage2D clip(GridCoverage2D raster, int band, Geometry geometry)
      throws FactoryException, TransformException {
    return clip(raster, band, geometry, false);
  }
}
