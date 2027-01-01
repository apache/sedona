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

import static org.apache.sedona.common.raster.MapAlgebra.addBandFromArray;
import static org.apache.sedona.common.raster.MapAlgebra.bandAsArray;

import java.awt.geom.Point2D;
import java.awt.image.*;
import java.util.Arrays;
import java.util.Map;
import java.util.Objects;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import javax.media.jai.Interpolation;
import javax.media.jai.RasterFactory;
import org.apache.sedona.common.FunctionsGeoTools;
import org.apache.sedona.common.utils.RasterInterpolate;
import org.apache.sedona.common.utils.RasterUtils;
import org.datasyslab.proj4sedona.core.Proj;
import org.geotools.api.coverage.grid.GridCoverage;
import org.geotools.api.coverage.grid.GridGeometry;
import org.geotools.api.metadata.spatial.PixelOrientation;
import org.geotools.api.referencing.FactoryException;
import org.geotools.api.referencing.crs.CRSFactory;
import org.geotools.api.referencing.crs.CoordinateReferenceSystem;
import org.geotools.api.referencing.datum.PixelInCell;
import org.geotools.api.referencing.operation.MathTransform;
import org.geotools.api.referencing.operation.MathTransform2D;
import org.geotools.api.referencing.operation.TransformException;
import org.geotools.coverage.CoverageFactoryFinder;
import org.geotools.coverage.GridSampleDimension;
import org.geotools.coverage.grid.GridCoverage2D;
import org.geotools.coverage.grid.GridCoverageFactory;
import org.geotools.coverage.grid.GridEnvelope2D;
import org.geotools.coverage.grid.GridGeometry2D;
import org.geotools.coverage.processing.Operations;
import org.geotools.geometry.jts.ReferencedEnvelope;
import org.geotools.referencing.CRS;
import org.geotools.referencing.ReferencingFactoryFinder;
import org.geotools.referencing.crs.DefaultEngineeringCRS;
import org.geotools.referencing.operation.transform.AffineTransform2D;
import org.geotools.util.factory.Hints;
import org.locationtech.jts.index.strtree.STRtree;

public class RasterEditors {

  /**
   * Changes the band pixel type of a specific band of a raster.
   *
   * @param raster The input raster.
   * @param dataType The desired data type of the pixel.
   * @return The modified raster with updated pixel type.
   */
  public static GridCoverage2D setPixelType(GridCoverage2D raster, String dataType) {
    int newDataType = RasterUtils.getDataTypeCode(dataType);

    // Extracting the original data
    RenderedImage originalImage = raster.getRenderedImage();
    Raster originalData = RasterUtils.getRaster(originalImage);

    int width = originalImage.getWidth();
    int height = originalImage.getHeight();
    int numBands = originalImage.getSampleModel().getNumBands();

    // Create a new writable raster with the specified data type
    WritableRaster modifiedRaster =
        RasterFactory.createBandedRaster(newDataType, width, height, numBands, null);

    // Populate modified raster and recreate sample dimensions
    GridSampleDimension[] sampleDimensions = raster.getSampleDimensions();
    for (int band = 0; band < numBands; band++) {
      double[] samples = originalData.getSamples(0, 0, width, height, band, (double[]) null);
      modifiedRaster.setSamples(0, 0, width, height, band, samples);
      if (RasterUtils.hasNoDataValue(sampleDimensions[band])) {
        double noDataValue = RasterUtils.getNoDataValue(sampleDimensions[band]);
        if (Double.isNaN(noDataValue) && RasterUtils.isDataTypeIntegral(newDataType)) {
          // The cast below would silently turn NaN into 0 and make every 0 pixel nodata.
          throw new IllegalArgumentException(
              String.format(
                  "Band %d has a NaN nodata value, which cannot be represented in pixel type "
                      + "'%s'; replace it first with RS_ReplaceBandNoDataValue(raster, %d, value)",
                  band + 1, dataType, band + 1));
        }
        sampleDimensions[band] =
            RasterUtils.createSampleDimensionWithNoDataValue(
                sampleDimensions[band], castRasterDataType(noDataValue, newDataType));
      }
    }

    // Clone the original GridCoverage2D with the modified raster
    return RasterUtils.clone(
        modifiedRaster, raster.getGridGeometry(), sampleDimensions, raster, null, true);
  }

  public static GridCoverage2D setSrid(GridCoverage2D raster, int srid) {
    CoordinateReferenceSystem crs;
    if (srid == 0) {
      crs = DefaultEngineeringCRS.GENERIC_2D;
    } else {
      crs = FunctionsGeoTools.sridToCRS(srid);
    }
    return replaceCrs(raster, crs);
  }

  /**
   * Sets the CRS of a raster using a CRS string. Accepts EPSG codes (e.g. "EPSG:4326"), WKT1, WKT2,
   * PROJ strings, and PROJJSON. '0', which RS_CRS returns for a raster without a CRS, leaves the
   * raster without one, as {@link #setSrid} does with 0.
   *
   * @param raster The input raster.
   * @param crsString The CRS definition string.
   * @return The raster with the new CRS.
   */
  public static GridCoverage2D setCrs(GridCoverage2D raster, String crsString) {
    if (crsString != null && RasterUtils.NO_CRS.equals(crsString.trim())) {
      return setSrid(raster, 0);
    }
    CoordinateReferenceSystem crs = parseCrsString(crsString);
    return replaceCrs(raster, crs);
  }

  /**
   * Parse a CRS string in any supported format into a GeoTools CoordinateReferenceSystem.
   *
   * <p>Parsing priority:
   *
   * <ol>
   *   <li>GeoTools CRS.decode — handles authority codes like EPSG:4326
   *   <li>GeoTools CRS.parseWKT — handles WKT1 strings
   *   <li>LocalCrsFormats — handles an engineering CRS in WKT2 or PROJJSON
   *   <li>proj4sedona — handles WKT2, PROJ strings, PROJJSON. If an EPSG authority can be resolved,
   *       uses CRS.decode for a lossless result. Otherwise falls back to WKT1 conversion.
   * </ol>
   *
   * @param crsString The CRS definition string.
   * @return The parsed CoordinateReferenceSystem.
   * @throws IllegalArgumentException if the CRS string cannot be parsed.
   */
  static CoordinateReferenceSystem parseCrsString(String crsString) {
    if (crsString == null || crsString.trim().isEmpty()) {
      throw new IllegalArgumentException(
          "CRS string must not be null or empty. "
              + "Supported formats: EPSG code (e.g. 'EPSG:4326'), WKT1, WKT2, PROJ string, PROJJSON.");
    }

    // Step 1: Try GeoTools CRS.decode (handles EPSG:xxxx, AUTO:xxxx, etc.)
    try {
      return CRS.decode(crsString, true);
    } catch (FactoryException e) {
      // Not an authority code, continue
    }

    // Step 2: Try GeoTools WKT parsing with longitude-first axis order (handles WKT1)
    Hints hints = new Hints(Hints.FORCE_LONGITUDE_FIRST_AXIS_ORDER, Boolean.TRUE);
    CRSFactory crsFactory = ReferencingFactoryFinder.getCRSFactory(hints);
    try {
      return crsFactory.createFromWKT(crsString);
    } catch (FactoryException e) {
      // Not WKT1, continue
    }

    // Step 3: An engineering CRS in WKT2 or PROJJSON, which proj4sedona does not parse
    String localCrs = LocalCrsFormats.toWkt1(crsString);
    if (localCrs != null) {
      try {
        return crsFactory.createFromWKT(localCrs);
      } catch (FactoryException e) {
        throw new IllegalArgumentException("Cannot parse CRS string. Input: " + crsString, e);
      }
    }

    // Step 4: Use proj4sedona (handles WKT2, PROJ, PROJJSON)
    Exception lastError = null;
    try {
      Proj proj = new Proj(crsString);

      // Try to resolve to an EPSG authority code for a lossless result
      String authority = proj.toEpsgCode();
      if (authority != null && !authority.isEmpty()) {
        try {
          return CRS.decode(authority, true);
        } catch (FactoryException ex) {
          // Authority code not recognized by GeoTools, fall through to WKT1
        }
      }

      // Fallback: convert to WKT1 via proj4sedona and parse with GeoTools.
      // proj4sedona may include parameters GeoTools doesn't expect (e.g. standard_parallel_1
      // for projections that don't use it). We handle this by trying several parse strategies:
      // 1. Raw WKT1 (proj4sedona's projection names may already be recognized by GeoTools)
      // 2. Normalized WKT1 (resolve projection names to canonical OGC names)
      // 3. Strip unexpected parameters iteratively
      String wkt1 = proj.toWkt1();
      if (wkt1 != null && !wkt1.isEmpty()) {

        // Strategy 1: Try raw WKT1 directly
        try {
          return crsFactory.createFromWKT(wkt1);
        } catch (FactoryException ex) {
          // Raw WKT1 failed, continue with normalization
        }

        // Strategy 2: Try with normalized projection name
        String normalizedWkt = CrsNormalization.normalizeWkt1ForGeoTools(wkt1);
        // Strategy 3: If parsing fails due to unexpected parameters, strip them iteratively.
        // proj4sedona sometimes includes parameters like standard_parallel_1 for projections
        // that don't use it. We parse the error message to identify and remove the offending
        // parameter, then retry.
        String currentWkt = normalizedWkt;
        for (int attempt = 0; attempt < 5; attempt++) {
          try {
            return crsFactory.createFromWKT(currentWkt);
          } catch (FactoryException ex) {
            lastError = ex;
            String msg = ex.getMessage();
            if (msg != null) {
              Matcher paramMatcher = UNEXPECTED_PARAM_PATTERN.matcher(msg);
              if (paramMatcher.find()) {
                String stripped = stripWktParameter(currentWkt, paramMatcher.group(1));
                if (stripped.equals(currentWkt)) {
                  break; // Strip was a no-op, give up
                }
                currentWkt = stripped;
                continue;
              }
            }
            break; // Different kind of error, give up
          }
        }
      }
    } catch (RuntimeException e) {
      lastError = e;
    }

    IllegalArgumentException error =
        new IllegalArgumentException(
            "Cannot parse CRS string. Supported formats: EPSG code (e.g. 'EPSG:4326'), "
                + "WKT1, WKT2, PROJ string, PROJJSON. Input: "
                + crsString);
    if (lastError != null) {
      error.addSuppressed(lastError);
    }
    throw error;
  }

  private static final Pattern UNEXPECTED_PARAM_PATTERN =
      Pattern.compile("Parameter \"([^\"]+)\" was not expected");

  /**
   * Strip a named PARAMETER from a WKT1 string. Used to remove parameters that proj4sedona includes
   * but GeoTools does not expect (e.g. standard_parallel_1 for Transverse Mercator).
   *
   * @param wkt The WKT1 string.
   * @param paramName The parameter name to strip (e.g. "standard_parallel_1").
   * @return The WKT1 string with the parameter removed.
   */
  private static String stripWktParameter(String wkt, String paramName) {
    // Remove ,PARAMETER["paramName",value] or PARAMETER["paramName",value],
    String escaped = Pattern.quote(paramName);
    Pattern pattern = Pattern.compile(",\\s*PARAMETER\\[\"" + escaped + "\",[^\\]]*\\]");
    String result = pattern.matcher(wkt).replaceAll("");
    if (result.equals(wkt)) {
      Pattern pattern2 = Pattern.compile("PARAMETER\\[\"" + escaped + "\",[^\\]]*\\]\\s*,?");
      result = pattern2.matcher(wkt).replaceAll("");
    }
    return result;
  }

  private static GridCoverage2D replaceCrs(GridCoverage2D raster, CoordinateReferenceSystem crs) {
    GridCoverageFactory gridCoverageFactory = CoverageFactoryFinder.getGridCoverageFactory(null);
    MathTransform2D transform = raster.getGridGeometry().getGridToCRS2D();
    Map<?, ?> properties = raster.getProperties();
    GridCoverage[] sources = raster.getSources().toArray(new GridCoverage[0]);
    return gridCoverageFactory.create(
        raster.getName().toString(),
        raster.getRenderedImage(),
        crs,
        transform,
        raster.getSampleDimensions(),
        sources,
        properties);
  }

  public static GridCoverage2D setGeoReference(
      GridCoverage2D raster, String geoRefCoords, String format) {
    String[] coords = geoRefCoords.split(" ");
    if (coords.length != 6) {
      return null;
    }

    double scaleX = Double.parseDouble(coords[0]);
    double skewY = Double.parseDouble(coords[1]);
    double skewX = Double.parseDouble(coords[2]);
    double scaleY = Double.parseDouble(coords[3]);
    double upperLeftX = Double.parseDouble(coords[4]);
    double upperLeftY = Double.parseDouble(coords[5]);
    AffineTransform2D affine;

    if (format.equalsIgnoreCase("GDAL")) {
      affine = new AffineTransform2D(scaleX, skewY, skewX, scaleY, upperLeftX, upperLeftY);
    } else if (format.equalsIgnoreCase("ESRI")) {
      upperLeftX = upperLeftX - (scaleX * 0.5);
      upperLeftY = upperLeftY - (scaleY * 0.5);
      affine = new AffineTransform2D(scaleX, skewY, skewX, scaleY, upperLeftX, upperLeftY);
    } else {
      throw new IllegalArgumentException(
          "Please select between the following formats GDAL and ESRI");
    }
    int height = RasterAccessors.getHeight(raster), width = RasterAccessors.getWidth(raster);

    GridGeometry2D gridGeometry2D =
        new GridGeometry2D(
            new GridEnvelope2D(0, 0, width, height),
            PixelOrientation.UPPER_LEFT,
            affine,
            raster.getCoordinateReferenceSystem(),
            null);
    return RasterUtils.clone(
        raster.getRenderedImage(),
        gridGeometry2D,
        raster.getSampleDimensions(),
        raster,
        null,
        true);
  }

  public static GridCoverage2D setGeoReference(GridCoverage2D raster, String geoRefCoords) {
    return setGeoReference(raster, geoRefCoords, "GDAL");
  }

  public static GridCoverage2D setGeoReference(
      GridCoverage2D raster,
      double upperLeftX,
      double upperLeftY,
      double scaleX,
      double scaleY,
      double skewX,
      double skewY) {
    String geoRedCoord =
        String.format("%f %f %f %f %f %f", scaleX, skewY, skewX, scaleY, upperLeftX, upperLeftY);
    return setGeoReference(raster, geoRedCoord, "GDAL");
  }

  public static GridCoverage2D resample(
      GridCoverage2D raster,
      double widthOrScale,
      double heightOrScale,
      double gridX,
      double gridY,
      boolean useScale,
      String algorithm)
      throws TransformException {
    // Validated before the no-op early return below, so an unknown algorithm
    // name errors even when the requested grid matches the source's.
    Interpolation resamplingAlgorithm = createInterpolationAlgorithm(algorithm);

    /*
     * Old Parameters
     */
    AffineTransform2D affine = RasterUtils.getGDALAffineTransform(raster);
    int originalWidth = RasterAccessors.getWidth(raster),
        originalHeight = RasterAccessors.getHeight(raster);
    double upperLeftX = affine.getTranslateX(), upperLeftY = affine.getTranslateY();
    double originalSkewX = affine.getShearX(), originalSkewY = affine.getShearY();
    double originalScaleX = affine.getScaleX(), originalScaleY = affine.getScaleY();
    CoordinateReferenceSystem crs = raster.getCoordinateReferenceSystem2D();

    /*
     * New Parameters
     */
    int newWidth = useScale ? originalWidth : (int) Math.floor(widthOrScale);
    int newHeight = useScale ? originalHeight : (int) Math.floor(heightOrScale);
    double newScaleX = useScale ? widthOrScale : originalScaleX;
    double newScaleY = useScale ? heightOrScale : originalScaleY;
    double newUpperLeftX = upperLeftX, newUpperLeftY = upperLeftY;

    if (noConfigChange(
        originalWidth,
        originalHeight,
        upperLeftX,
        upperLeftY,
        originalScaleX,
        originalScaleY,
        newWidth,
        newHeight,
        gridX,
        gridY,
        newScaleX,
        newScaleY,
        useScale)) {
      // no reconfiguration parameters provided
      return raster;
    }

    ReferencedEnvelope envelope2D = raster.getEnvelope2D();
    // process scale changes due to changes in widthOrScale and heightOrScale
    if (!useScale) {
      newScaleX = (Math.abs(envelope2D.getMaxX() - envelope2D.getMinX())) / newWidth;
      newScaleY =
          Math.signum(originalScaleY)
              * Math.abs(envelope2D.getMaxY() - envelope2D.getMinY())
              / newHeight;
    } else {
      // height and width cannot have floating point, ceil them to next greatest integer in that
      // case.
      newWidth =
          (int)
              Math.ceil(
                  Math.abs(envelope2D.getMaxX() - envelope2D.getMinX()) / Math.abs(newScaleX));
      newHeight =
          (int)
              Math.ceil(
                  Math.abs(envelope2D.getMaxY() - envelope2D.getMinY()) / Math.abs(newScaleY));
    }

    if (!approximateEquals(upperLeftX, gridX) || !approximateEquals(upperLeftY, gridY)) {
      // change upperLefts to gridX/Y to check if any warping is needed
      GridCoverage2D tempRaster =
          setGeoReference(raster, gridX, gridY, newScaleX, newScaleY, originalSkewX, originalSkewY);

      // check expected grid coordinates for old upperLefts
      int[] expectedCellCoordinates =
          RasterUtils.getGridCoordinatesFromWorld(tempRaster, upperLeftX, upperLeftY);

      // get expected world coordinates at the expected grid coordinates
      Point2D expectedGeoPoint =
          RasterUtils.getWorldCornerCoordinates(
              tempRaster, expectedCellCoordinates[0] + 1, expectedCellCoordinates[1] + 1);

      // check for shift
      if (!approximateEquals(expectedGeoPoint.getX(), upperLeftX)) {
        if (!useScale) {
          newScaleX = Math.abs(envelope2D.getMaxX() - expectedGeoPoint.getX()) / newWidth;
        } else {
          // width cannot have floating point, ceil it to next greatest integer in that case.
          newWidth =
              (int)
                  Math.ceil(
                      Math.abs(envelope2D.getMaxX() - expectedGeoPoint.getX())
                          / Math.abs(newScaleX));
        }
        newUpperLeftX = expectedGeoPoint.getX();
      }

      if (!approximateEquals(expectedGeoPoint.getY(), upperLeftY)) {
        if (!useScale) {
          newScaleY =
              Math.signum(newScaleY)
                  * Math.abs(envelope2D.getMinY() - expectedGeoPoint.getY())
                  / newHeight;
        } else {
          // height cannot have floating point, ceil it to next greatest integer in that case.
          newHeight =
              (int)
                  Math.ceil(
                      Math.abs(envelope2D.getMinY() - expectedGeoPoint.getY())
                          / Math.abs(newScaleY));
        }
        newUpperLeftY = expectedGeoPoint.getY();
      }
    }

    MathTransform transform =
        new AffineTransform2D(
            newScaleX, originalSkewY, originalSkewX, newScaleY, newUpperLeftX, newUpperLeftY);
    GridGeometry2D gridGeometry =
        new GridGeometry2D(
            new GridEnvelope2D(0, 0, newWidth, newHeight),
            PixelInCell.CELL_CORNER,
            transform,
            crs,
            null);
    GridCoverage2D newRaster;
    GridCoverage2D noDataValueMask;
    GridCoverage2D resampledNoDataValueMask;

    if ((!Objects.isNull(algorithm) && !algorithm.isEmpty())
        && (algorithm.equalsIgnoreCase("Bilinear") || algorithm.equalsIgnoreCase("Bicubic"))) {
      // Create and resample noDataValue mask
      noDataValueMask = RasterUtils.extractNoDataValueMask(raster);
      resampledNoDataValueMask =
          resample(
              noDataValueMask,
              widthOrScale,
              heightOrScale,
              gridX,
              -gridY,
              useScale,
              "NearestNeighbor");

      // Replace noDataValues with the median of their neighbors before resampling, filling the
      // holes as deep as the interpolation kernel reads (bicubic reads two pixels around each
      // sample) so no sentinel leaks into pixels the mask cannot restore.
      raster =
          RasterUtils.replaceNoDataValues(raster, algorithm.equalsIgnoreCase("Bicubic") ? 2 : 1);
      newRaster =
          (GridCoverage2D)
              Operations.DEFAULT.resample(raster, null, gridGeometry, resamplingAlgorithm);

      // Apply resampled noDataValue mask to resampled raster
      newRaster = RasterUtils.applyRasterMask(newRaster, resampledNoDataValueMask);
    } else {
      newRaster =
          (GridCoverage2D)
              Operations.DEFAULT.resample(raster, null, gridGeometry, resamplingAlgorithm);
    }
    return newRaster;
  }

  public static GridCoverage2D resample(
      GridCoverage2D raster,
      double widthOrScale,
      double heightOrScale,
      boolean useScale,
      String algorithm)
      throws TransformException {
    return resample(
        raster,
        widthOrScale,
        heightOrScale,
        RasterAccessors.getUpperLeftX(raster),
        RasterAccessors.getUpperLeftY(raster),
        useScale,
        algorithm);
  }

  public static GridCoverage2D resample(
      GridCoverage2D raster, GridCoverage2D referenceRaster, boolean useScale, String algorithm)
      throws FactoryException, TransformException {
    int srcSRID = RasterAccessors.srid(raster);
    int destSRID = RasterAccessors.srid(referenceRaster);
    // SRID 0 is no CRS, a CRS without an EPSG code or a local CRS, so compare the CRSs then.
    if (srcSRID != destSRID
        || (srcSRID == 0
            && !sameCRSWithoutSRID(
                raster.getCoordinateReferenceSystem(),
                referenceRaster.getCoordinateReferenceSystem()))) {
      throw new IllegalArgumentException(
          "Provided input raster and reference raster have different CRSs. To use the "
              + "coordinates as they are, remove the CRS of both rasters with "
              + "RS_SetCRS(raster, '0').");
    }
    double[] refRasterMetadata = RasterAccessors.metadata(referenceRaster);
    int newWidth = (int) refRasterMetadata[2];
    int newHeight = (int) refRasterMetadata[3];
    double gridX = refRasterMetadata[0];
    double gridY = refRasterMetadata[1];
    double newScaleX = refRasterMetadata[4];
    double newScaleY = refRasterMetadata[5];
    if (useScale) {
      return resample(raster, newScaleX, newScaleY, gridX, gridY, useScale, algorithm);
    }
    return resample(raster, newWidth, newHeight, gridX, gridY, useScale, algorithm);
  }

  /** Whether two CRSs without an EPSG code are the same CRS, or both are no CRS. */
  private static boolean sameCRSWithoutSRID(
      CoordinateReferenceSystem crs, CoordinateReferenceSystem otherCRS) throws FactoryException {
    if (!RasterUtils.hasCRS(crs) || !RasterUtils.hasCRS(otherCRS)) {
      return RasterUtils.hasCRS(crs) == RasterUtils.hasCRS(otherCRS);
    }
    boolean isLocal = RasterUtils.isLocalCRS(crs);
    boolean otherIsLocal = RasterUtils.isLocalCRS(otherCRS);
    if (isLocal || otherIsLocal) {
      // As in CRSSerializer: two sites with the same datum, unit and axes and another name are
      // equal for GeoTools where it ignores metadata, so compare local CRSs by their definition.
      return isLocal
          && otherIsLocal
          && RasterUtils.definitionOfLocalCRS(crs)
              .equals(RasterUtils.definitionOfLocalCRS(otherCRS));
    }
    if (CRS.equalsIgnoreMetadata(crs, otherCRS)) {
      return true;
    }
    // A CRS read back with an empty CRSSerializer cache is parsed again from its WKT, and GeoTools
    // can find it different from the original object. So also compare the WKT texts, and then the
    // CRSs parsed from them. The texts can differ in the name only, for example when a copy of the
    // CRS is set from RS_CRS(raster, 'proj'), because the copy is named by the new PROJ string.
    String wkt = RasterUtils.definitionOfLocalCRS(crs);
    String otherWkt = RasterUtils.definitionOfLocalCRS(otherCRS);
    return wkt.equals(otherWkt)
        || CRS.equalsIgnoreMetadata(CRS.parseWKT(wkt), CRS.parseWKT(otherWkt));
  }

  private static boolean approximateEquals(double a, double b) {
    double tolerance = 1E-6;
    return Math.abs(a - b) <= tolerance;
  }

  private static boolean noConfigChange(
      int oldWidth,
      int oldHeight,
      double oldUpperX,
      double oldUpperY,
      double originalScaleX,
      double originalScaleY,
      int newWidth,
      int newHeight,
      double newUpperX,
      double newUpperY,
      double newScaleX,
      double newScaleY,
      boolean useScale) {
    if (!useScale)
      return ((oldWidth == newWidth)
          && (oldHeight == newHeight)
          && (approximateEquals(oldUpperX, newUpperX))
          && (approximateEquals(oldUpperY, newUpperY)));
    return ((approximateEquals(originalScaleX, newScaleX))
        && (approximateEquals(originalScaleY, newScaleY))
        && (approximateEquals(oldUpperX, newUpperX))
        && (approximateEquals(oldUpperY, newUpperY)));
  }

  public static GridCoverage2D normalizeAll(GridCoverage2D rasterGeom) {
    return normalizeAll(rasterGeom, 0d, 255d, true, null, null, null);
  }

  public static GridCoverage2D normalizeAll(
      GridCoverage2D rasterGeom, double minLim, double maxLim) {
    return normalizeAll(rasterGeom, minLim, maxLim, true, null, null, null);
  }

  public static GridCoverage2D normalizeAll(
      GridCoverage2D rasterGeom, double minLim, double maxLim, boolean normalizeAcrossBands) {
    return normalizeAll(rasterGeom, minLim, maxLim, normalizeAcrossBands, null, null, null);
  }

  public static GridCoverage2D normalizeAll(
      GridCoverage2D rasterGeom,
      double minLim,
      double maxLim,
      boolean normalizeAcrossBands,
      Double noDataValue) {
    return normalizeAll(rasterGeom, minLim, maxLim, normalizeAcrossBands, noDataValue, null, null);
  }

  public static GridCoverage2D normalizeAll(
      GridCoverage2D rasterGeom,
      double minLim,
      double maxLim,
      Double noDataValue,
      Double minValue,
      Double maxValue) {
    return normalizeAll(rasterGeom, minLim, maxLim, true, noDataValue, minValue, maxValue);
  }

  /**
   * @param rasterGeom Raster to be normalized
   * @param minLim Lower limit of normalization range
   * @param maxLim Upper limit of normalization range
   * @param normalizeAcrossBands flag to determine the normalization method
   * @param noDataValue NoDataValue used in raster
   * @param minValue Minimum value in raster
   * @param maxValue Maximum value in raster
   * @return a raster with all values in all bands normalized between minLim and maxLim
   */
  public static GridCoverage2D normalizeAll(
      GridCoverage2D rasterGeom,
      double minLim,
      double maxLim,
      boolean normalizeAcrossBands,
      Double noDataValue,
      Double minValue,
      Double maxValue) {
    if (minLim > maxLim) {
      throw new IllegalArgumentException("minLim cannot be greater than maxLim");
    }

    int numBands = rasterGeom.getNumSampleDimensions();
    RenderedImage renderedImage = rasterGeom.getRenderedImage();
    int rasterDataType = renderedImage.getSampleModel().getDataType();

    double globalMin = minValue != null ? minValue : Double.MAX_VALUE;
    double globalMax = maxValue != null ? maxValue : -Double.MAX_VALUE;

    // Initialize arrays to store band-wise min and max values
    double[] minValues = new double[numBands];
    double[] maxValues = new double[numBands];
    Arrays.fill(minValues, Double.MAX_VALUE);
    Arrays.fill(maxValues, -Double.MAX_VALUE);

    // Trigger safe mode if noDataValue is null - noDataValue is set to maxLim and data values are
    // normalized to range [minLim, maxLim-1].
    // This is done to prevent setting valid data as noDataValue.
    double safetyTrigger = (noDataValue == null) ? 1 : 0;

    // Compute global min and max values across all bands if necessary and not provided
    if (minValue == null || maxValue == null) {
      for (int bandIndex = 0; bandIndex < numBands; bandIndex++) {
        double[] bandValues = bandAsArray(rasterGeom, bandIndex + 1);
        Double bandNoDataValue = RasterBandAccessors.getBandNoDataValue(rasterGeom, bandIndex + 1);

        if (noDataValue == null) {
          noDataValue = maxLim;
        }

        for (double val : bandValues) {
          if (!RasterUtils.isNoData(val, bandNoDataValue)) {
            if (normalizeAcrossBands) {
              globalMin = Math.min(globalMin, val);
              globalMax = Math.max(globalMax, val);
            } else {
              minValues[bandIndex] = Math.min(minValues[bandIndex], val);
              maxValues[bandIndex] = Math.max(maxValues[bandIndex], val);
            }
          }
        }
      }
    } else {
      globalMin = minValue;
      globalMax = maxValue;
    }

    // Normalize each band
    for (int bandIndex = 0; bandIndex < numBands; bandIndex++) {
      double[] bandValues = bandAsArray(rasterGeom, bandIndex + 1);
      Double bandNoDataValue = RasterBandAccessors.getBandNoDataValue(rasterGeom, bandIndex + 1);
      double currentMin =
          normalizeAcrossBands ? globalMin : (minValue != null ? minValue : minValues[bandIndex]);
      double currentMax =
          normalizeAcrossBands ? globalMax : (maxValue != null ? maxValue : maxValues[bandIndex]);

      if (Double.compare(currentMax, currentMin) == 0) {
        Arrays.fill(bandValues, minLim);
      } else {
        for (int i = 0; i < bandValues.length; i++) {
          if (!RasterUtils.isNoData(bandValues[i], bandNoDataValue)) {
            double normalizedValue =
                minLim
                    + ((bandValues[i] - currentMin) * (maxLim - safetyTrigger - minLim))
                        / (currentMax - currentMin);
            bandValues[i] = castRasterDataType(normalizedValue, rasterDataType);
          } else {
            bandValues[i] = noDataValue;
          }
        }
      }

      // Update the raster with the normalized band and noDataValue
      rasterGeom = addBandFromArray(rasterGeom, bandValues, bandIndex + 1);
      rasterGeom = RasterBandEditors.setBandNoDataValue(rasterGeom, bandIndex + 1, noDataValue);
    }

    return rasterGeom;
  }

  public static GridCoverage2D reprojectMatch(
      GridCoverage2D source, GridCoverage2D target, String interpolationAlgorithm) {
    Interpolation interp = createInterpolationAlgorithm(interpolationAlgorithm);
    CoordinateReferenceSystem crs = target.getCoordinateReferenceSystem();
    GridGeometry gridGeometry = target.getGridGeometry();
    GridCoverage2D result =
        (GridCoverage2D) Operations.DEFAULT.resample(source, crs, gridGeometry, interp);
    return RasterUtils.shiftRasterToZeroOrigin(result, null);
  }

  private static Interpolation createInterpolationAlgorithm(String algorithm) {
    if (Objects.isNull(algorithm) || algorithm.isEmpty()) {
      return Interpolation.getInstance(Interpolation.INTERP_NEAREST);
    }
    if (algorithm.equalsIgnoreCase("nearestneighbor")) {
      return Interpolation.getInstance(Interpolation.INTERP_NEAREST);
    } else if (algorithm.equalsIgnoreCase("bilinear")) {
      return Interpolation.getInstance(Interpolation.INTERP_BILINEAR);
    } else if (algorithm.equalsIgnoreCase("bicubic")) {
      return Interpolation.getInstance(Interpolation.INTERP_BICUBIC);
    }
    throw new IllegalArgumentException(
        "Invalid 'algorithm': '"
            + algorithm
            + "'. Expected one of: NearestNeighbor, Bilinear, Bicubic.");
  }

  private static double castRasterDataType(double value, int dataType) {
    switch (dataType) {
      case DataBuffer.TYPE_BYTE:
        // Cast to unsigned byte (0-255)
        double remainder = value % 256;
        double v = (remainder < 0) ? remainder + 256 : remainder;
        return (int) v;
      case DataBuffer.TYPE_SHORT:
        return (short) value;
      case DataBuffer.TYPE_INT:
        return (int) value;
      case DataBuffer.TYPE_USHORT:
        return (char) value;
      case DataBuffer.TYPE_FLOAT:
        return (float) value;
      case DataBuffer.TYPE_DOUBLE:
      default:
        return value;
    }
  }

  public static GridCoverage2D interpolate(GridCoverage2D inputRaster)
      throws IllegalArgumentException {
    return interpolate(inputRaster, 2.0, "fixed", null, null, null);
  }

  public static GridCoverage2D interpolate(GridCoverage2D inputRaster, Double power)
      throws IllegalArgumentException {
    return interpolate(inputRaster, power, "fixed", null, null, null);
  }

  public static GridCoverage2D interpolate(GridCoverage2D inputRaster, Double power, String mode)
      throws IllegalArgumentException {
    return interpolate(inputRaster, power, mode, null, null, null);
  }

  public static GridCoverage2D interpolate(
      GridCoverage2D inputRaster, Double power, String mode, Double numPointsOrRadius)
      throws IllegalArgumentException {
    return interpolate(inputRaster, power, mode, numPointsOrRadius, null, null);
  }

  public static GridCoverage2D interpolate(
      GridCoverage2D inputRaster,
      Double power,
      String mode,
      Double numPointsOrRadius,
      Double maxRadiusOrMinPoints)
      throws IllegalArgumentException {
    return interpolate(inputRaster, power, mode, numPointsOrRadius, maxRadiusOrMinPoints, null);
  }

  public static GridCoverage2D interpolate(
      GridCoverage2D inputRaster,
      Double power,
      String mode,
      Double numPointsOrRadius,
      Double maxRadiusOrMinPoints,
      Integer band)
      throws IllegalArgumentException {
    if (!mode.equalsIgnoreCase("variable") && !mode.equalsIgnoreCase("fixed")) {
      throw new IllegalArgumentException(
          "Invalid 'mode': '" + mode + "'. Expected one of: 'Variable', 'Fixed'.");
    }

    Raster rasterData = inputRaster.getRenderedImage().getData();
    WritableRaster raster =
        rasterData.createCompatibleWritableRaster(
            RasterAccessors.getWidth(inputRaster), RasterAccessors.getHeight(inputRaster));
    int width = raster.getWidth();
    int height = raster.getHeight();
    int numBands = raster.getNumBands();
    GridSampleDimension[] gridSampleDimensions = inputRaster.getSampleDimensions();

    if (band != null && (band < 1 || band > numBands)) {
      throw new IllegalArgumentException("Band index out of range.");
    }

    // Interpolation for each band
    for (int bandIndex = 0; bandIndex < numBands; bandIndex++) {
      if (band == null || bandIndex == band - 1) {
        // Generate STRtree
        STRtree strtree = RasterInterpolate.generateSTRtree(inputRaster, bandIndex);
        Double noDataValue = RasterUtils.getNoDataValue(inputRaster.getSampleDimension(bandIndex));
        int countNoDataValues = 0;

        // Skip band if STRtree is empty or has all valid data pixels
        if (strtree.isEmpty() || strtree.size() == width * height) {
          continue;
        }

        if (mode.equalsIgnoreCase("variable") && strtree.size() < numPointsOrRadius) {
          throw new IllegalArgumentException(
              "Parameter 'numPoints' is larger than no. of valid pixels in band "
                  + bandIndex
                  + ". Please choose an appropriate value");
        }

        // Perform interpolation
        for (int y = 0; y < height; y++) {
          for (int x = 0; x < width; x++) {
            double value = rasterData.getSampleDouble(x, y, bandIndex);
            if (Double.isNaN(value) || value == noDataValue) {
              countNoDataValues++;
              double interpolatedValue =
                  RasterInterpolate.interpolateIDW(
                      x,
                      y,
                      strtree,
                      width,
                      height,
                      power,
                      mode,
                      numPointsOrRadius,
                      maxRadiusOrMinPoints);
              interpolatedValue =
                  (Double.isNaN(interpolatedValue)) ? noDataValue : interpolatedValue;
              // Only decrement if interpolation actually succeeded (returned a valid value)
              if (!Double.isNaN(interpolatedValue)
                  && (Double.isNaN(noDataValue) || interpolatedValue != noDataValue)) {
                countNoDataValues--;
              }
              raster.setSample(x, y, bandIndex, interpolatedValue);
            } else {
              raster.setSample(x, y, bandIndex, value);
            }
          }
        }

        // If all noDataValues are interpolated, update band metadata (remove nodatavalue)
        if (countNoDataValues == 0) {
          gridSampleDimensions[bandIndex] =
              RasterUtils.removeNoDataValue(inputRaster.getSampleDimension(bandIndex));
        }
      } else {
        raster.setSamples(
            0,
            0,
            raster.getWidth(),
            raster.getHeight(),
            bandIndex,
            rasterData.getSamples(
                0, 0, raster.getWidth(), raster.getHeight(), bandIndex, (double[]) null));
      }
    }

    return RasterUtils.clone(
        raster, inputRaster.getGridGeometry(), gridSampleDimensions, inputRaster, null, true);
  }
}
