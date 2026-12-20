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

import java.util.HashSet;
import java.util.Locale;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;
import org.datasyslab.jts.geom.util.GeometryCopier;
import org.datasyslab.proj4sedona.Proj4;
import org.datasyslab.proj4sedona.common.ProjMath;
import org.datasyslab.proj4sedona.constants.Values;
import org.datasyslab.proj4sedona.core.Point;
import org.datasyslab.proj4sedona.defs.BuiltInCRSProvider;
import org.datasyslab.proj4sedona.defs.CRSResult;
import org.datasyslab.proj4sedona.defs.Defs;
import org.datasyslab.proj4sedona.defs.UrlCRSProvider;
import org.datasyslab.proj4sedona.parser.CRSSerializer;
import org.datasyslab.proj4sedona.projection.ProjectionParams;
import org.datasyslab.proj4sedona.transform.CheckSanity;
import org.datasyslab.proj4sedona.transform.Converter;
import org.locationtech.jts.geom.CoordinateSequence;
import org.locationtech.jts.geom.CoordinateSequenceFilter;
import org.locationtech.jts.geom.Geometry;
import org.locationtech.jts.geom.GeometryFactory;
import org.locationtech.jts.geom.PrecisionModel;

/**
 * CRS transformation functions using proj4sedona library.
 *
 * <p>This class provides coordinate reference system (CRS) transformation for vector geometries
 * using the proj4sedona library, which is a pure Java implementation without LGPL dependencies.
 *
 * <h2>Supported CRS Input Formats</h2>
 *
 * <ul>
 *   <li><b>EPSG code</b>: "EPSG:4326", "EPSG:3857"
 *   <li><b>WKT1</b>: OGC Well-Known Text format (PROJCS[...] or GEOGCS[...])
 *   <li><b>WKT2</b>: ISO 19162:2019 format (PROJCRS[...] or GEOGCRS[...])
 *   <li><b>PROJ string</b>: "+proj=longlat +datum=WGS84 +no_defs"
 *   <li><b>PROJJSON</b>: JSON representation of CRS ({"type": "GeographicCRS", ...})
 * </ul>
 *
 * <h2>NAD Grid Support</h2>
 *
 * <p>NAD grid files can be specified in PROJ strings using the +nadgrids parameter:
 *
 * <ul>
 *   <li><b>Local file</b>: "+nadgrids=/path/to/us_noaa_conus.tif"
 *   <li><b>HTTPS URL</b>: "+nadgrids=https://cdn.proj.org/us_noaa_conus.tif"
 * </ul>
 *
 * <p>A bare grid name such as "@us_noaa_conus.tif" is not downloaded; use the full PROJ CDN URL.
 * Grid files with @ prefix are optional - if not found, the transformation continues without the
 * grid and applies no datum shift. Without @ prefix, the grid is mandatory and an error is thrown
 * if not found. A point outside every loaded grid cannot be transformed.
 *
 * <p>NAD27 EPSG codes use the NAD27 datum, whose grids are not loaded unless given as above.
 * Without them, a transformation between NAD27 and another datum uses the EPSG:4267 Helmert shift
 * (-8,160,176), a few meters from the grid result in the contiguous US.
 *
 * @since 1.9.0
 */
public class FunctionsProj4 {

  private static final BuiltInCRSProvider BUILTIN = new BuiltInCRSProvider();
  private static final String WGS84 = BUILTIN.resolve("epsg", "4326").getDefinition();
  private static final String WEB_MERCATOR = BUILTIN.resolve("epsg", "3857").getDefinition();

  /** Name used for the registered URL CRS provider. */
  private static final String URL_CRS_PROVIDER_NAME = "sedona-url-crs";

  /**
   * Tracks the currently registered URL CRS provider config (baseUrl + "|" + pathTemplate + "|" +
   * format). Null means no provider registered yet. Uses AtomicReference for thread-safe lazy
   * initialization on executors.
   */
  private static final AtomicReference<String> registeredUrlCrsConfig = new AtomicReference<>(null);

  /**
   * Reset the URL CRS provider state. Package-private for testing only. Removes the provider from
   * Defs and clears the cached config key.
   */
  static void resetUrlCrsProviderForTest() {
    Defs.removeProvider(URL_CRS_PROVIDER_NAME);
    registeredUrlCrsConfig.set(null);
  }

  /**
   * Register a URL-based CRS provider with proj4sedona's Defs registry. This provider will be
   * consulted before the built-in provider when resolving EPSG codes.
   *
   * <p>This method is safe to call concurrently from multiple threads — it uses double-checked
   * locking so the fast path (already registered with the same config) is lock-free, and the
   * synchronized slow path executes at most once per JVM (or once per config change).
   *
   * @param baseUrl The base URL of the CRS definition server
   * @param pathTemplate The URL path template (e.g., "/{authority}/{code}.json")
   * @param format The expected response format: "projjson", "proj", "wkt1", or "wkt2"
   */
  public static void registerUrlCrsProvider(String baseUrl, String pathTemplate, String format) {
    if (baseUrl == null || baseUrl.isEmpty()) {
      return;
    }

    // Canonicalize format to avoid unnecessary re-registration for equivalent configs
    String canonicalFormat = parseCrsFormat(format).name().toLowerCase(Locale.ROOT);
    String configKey = baseUrl + "|" + pathTemplate + "|" + canonicalFormat;

    // Fast path (lock-free): already registered with the same config.
    // This handles 99.999%+ of calls with just a volatile read + String.equals().
    if (configKey.equals(registeredUrlCrsConfig.get())) {
      return;
    }

    // Slow path: synchronize to make the remove-register-set sequence atomic.
    // Only the first thread per JVM (or per config change) enters this block.
    synchronized (registeredUrlCrsConfig) {
      // Re-check after acquiring lock — another thread may have registered already
      String current = registeredUrlCrsConfig.get();
      if (configKey.equals(current)) {
        return;
      }

      // Remove existing provider if config changed
      if (current != null) {
        Defs.removeProvider(URL_CRS_PROVIDER_NAME);
      }

      CRSResult.Format crsFormat = parseCrsFormat(format);

      UrlCRSProvider provider =
          UrlCRSProvider.builder(URL_CRS_PROVIDER_NAME)
              .baseUrl(baseUrl)
              .pathTemplate(pathTemplate)
              .format(crsFormat)
              .build();

      // Priority 50: before built-in (100) and spatialreference.org (101)
      Defs.registerProvider(provider, 50);
      registeredUrlCrsConfig.set(configKey);
    }
  }

  /**
   * Parse the CRS format string from config to the CRSResult.Format enum.
   *
   * @param format Format string: "projjson", "proj", "wkt1", or "wkt2"
   * @return The corresponding CRSResult.Format
   */
  private static CRSResult.Format parseCrsFormat(String format) {
    if (format == null || format.isEmpty()) {
      return CRSResult.Format.PROJJSON;
    }
    switch (format.toLowerCase(Locale.ROOT)) {
      case "proj":
        return CRSResult.Format.PROJ4;
      case "wkt1":
        return CRSResult.Format.WKT1;
      case "wkt2":
        return CRSResult.Format.WKT2;
      case "projjson":
      default:
        return CRSResult.Format.PROJJSON;
    }
  }

  /**
   * Transform a geometry from the source CRS specified by the geometry's SRID to the target CRS.
   *
   * @param geometry The geometry to transform
   * @param targetCRS Target CRS definition (EPSG code, WKT, PROJ string, or PROJJSON)
   * @return The transformed geometry with SRID set to the target CRS EPSG code (if identifiable)
   * @throws IllegalArgumentException if source CRS cannot be determined from geometry SRID
   */
  public static Geometry transform(Geometry geometry, String targetCRS) {
    return transform(geometry, null, targetCRS);
  }

  /**
   * Transform a geometry from one CRS to another with lenient parameter.
   *
   * <p><b>Note:</b> The {@code lenient} parameter is accepted for API compatibility with GeoTools
   * but is ignored. proj4sedona always performs strict transformation.
   *
   * @param geometry The geometry to transform
   * @param sourceCRS Source CRS definition (EPSG code, WKT, PROJ string, or PROJJSON), or null to
   *     use geometry's SRID
   * @param targetCRS Target CRS definition (EPSG code, WKT, PROJ string, or PROJJSON)
   * @param lenient Ignored parameter, kept for API compatibility
   * @return The transformed geometry with SRID set to the target CRS EPSG code (if identifiable)
   * @throws IllegalArgumentException if source CRS is null and geometry has no SRID
   */
  public static Geometry transform(
      Geometry geometry, String sourceCRS, String targetCRS, boolean lenient) {
    // lenient parameter is ignored - proj4sedona doesn't support it
    return transform(geometry, sourceCRS, targetCRS);
  }

  /**
   * Transform a geometry from one CRS to another.
   *
   * @param geometry The geometry to transform
   * @param sourceCRS Source CRS definition (EPSG code, WKT, PROJ string, or PROJJSON), or null to
   *     use geometry's SRID
   * @param targetCRS Target CRS definition (EPSG code, WKT, PROJ string, or PROJJSON)
   * @return The transformed geometry with SRID set to the target CRS EPSG code (if identifiable)
   * @throws IllegalArgumentException if source CRS is null and geometry has no SRID, or if a
   *     coordinate cannot be transformed, for example a pole to EPSG:3857 or a point outside every
   *     loaded grid
   */
  public static Geometry transform(Geometry geometry, String sourceCRS, String targetCRS) {
    if (geometry == null) {
      return null;
    }

    // Determine source CRS
    String effectiveSourceCRS = sourceCRS;
    if (effectiveSourceCRS == null || effectiveSourceCRS.isEmpty()) {
      int srid = geometry.getSRID();
      if (srid != 0) {
        effectiveSourceCRS = "EPSG:" + srid;
      } else {
        throw new IllegalArgumentException(
            "Source CRS must be specified. No SRID found on geometry.");
      }
    }

    // Check if source and target are the same EPSG code
    Integer sourceSRID = extractEpsgCode(effectiveSourceCRS);
    Integer targetSRID = extractEpsgCode(targetCRS);

    if (sourceSRID != null && sourceSRID.equals(targetSRID)) {
      // Same CRS, just update SRID if needed
      if (geometry.getSRID() != targetSRID) {
        Geometry result = Functions.setSRID(geometry, targetSRID);
        result.setUserData(geometry.getUserData());
        return result;
      }
      return geometry;
    }

    Converter converter = Proj4.cachedConverter(effectiveSourceCRS, targetCRS);
    if (targetSRID == null) {
      try {
        targetSRID = extractEpsgCode(CRSSerializer.toEpsgCode(converter.getTo()));
      } catch (Exception e) {
        // Could not identify EPSG code, leave SRID as 0
      }
    }
    Geometry output = copyForProjection(geometry, targetSRID == null ? 0 : targetSRID);
    projectInPlace(output, converter, false);
    return output;
  }

  static Geometry transformForBuffer(
      Geometry geometry, String sourceCRS, String targetCRS, boolean inverse) {
    // BufferOp inherits its input factory and produces a new geometry. Give the working
    // copy the final SRID up front so the inverse projection can reuse the buffer.
    if (!inverse) {
      geometry = copyForProjection(geometry, geometry.getSRID() == 0 ? 4326 : geometry.getSRID());
    }
    projectInPlace(geometry, Proj4.cachedConverter(sourceCRS, targetCRS), true);
    return geometry;
  }

  private static Geometry copyForProjection(Geometry geometry, int srid) {
    // Copy directly into the target factory, preserving empty members and measured sequences.
    Geometry output =
        GeometryCopier.copy(geometry, new GeometryFactory(new PrecisionModel(), srid));
    output.setUserData(geometry.getUserData());
    return output;
  }

  private static boolean isWgs84Utm(ProjectionParams params) {
    return "utm".equals(params.projName) && Wgs84Utm.DEFINITIONS.contains(params.projStr);
  }

  private static void projectInPlace(Geometry geometry, Converter converter, boolean buffer) {
    // Check the resolved definitions, since providers can override even well-known EPSG codes.
    // Buffer projections already choose their algorithm based on the entire buffer extent.
    ProjectionParams from = converter.getFrom().getParams();
    ProjectionParams to = converter.getTo().getParams();
    boolean utmForward = !buffer && WGS84.equals(from.projStr) && isWgs84Utm(to);
    boolean utmInverse = !buffer && WGS84.equals(to.projStr) && isWgs84Utm(from);
    boolean forward =
        WGS84.equals(from.projStr)
            && (WEB_MERCATOR.equals(to.projStr) || (buffer && "utm".equals(to.projName)));
    boolean inverse =
        WGS84.equals(to.projStr)
            && (WEB_MERCATOR.equals(from.projStr) || (buffer && "utm".equals(from.projName)));
    geometry.apply(
        new CoordinateSequenceFilter() {
          private final Point point = new Point(0, 0);

          @Override
          public void filter(CoordinateSequence sequence, int i) {
            double z = sequence.getZ(i);
            point.x = sequence.getX(i);
            point.y = sequence.getY(i);
            point.z = Double.isNaN(z) ? 0 : z;
            Point result;
            if (utmForward) {
              result = Wgs84Utm.forward(point, converter);
            } else if (utmInverse) {
              result = Wgs84Utm.inverse(point, converter);
            } else if (forward) {
              CheckSanity.check(point);
              point.x *= Values.D2R;
              point.y *= Values.D2R;
              result = converter.getTo().forward(point);
            } else if (inverse) {
              CheckSanity.check(point);
              result = converter.getFrom().inverse(point);
            } else {
              result = converter.forward(point);
            }
            if (result == null) {
              throw new IllegalArgumentException(
                  "Cannot transform coordinate ("
                      + sequence.getX(i)
                      + ", "
                      + sequence.getY(i)
                      + ") from "
                      + converter.getFrom().getParams().srsCode
                      + " to "
                      + converter.getTo().getParams().srsCode
                      + ": the point may lie outside every loaded datum grid or outside the valid area of the projection");
            }
            sequence.setOrdinate(
                i, CoordinateSequence.X, inverse ? result.x * Values.R2D : result.x);
            sequence.setOrdinate(
                i, CoordinateSequence.Y, inverse ? result.y * Values.R2D : result.y);
            // M is never projected. In XYM, ordinate 2 is the measure, not a height.
            if (!Double.isNaN(z)) {
              sequence.setOrdinate(i, CoordinateSequence.Z, result.z);
            }
          }

          @Override
          public boolean isDone() {
            return false;
          }

          @Override
          public boolean isGeometryChanged() {
            return true;
          }
        });
  }

  private static final class Wgs84Utm {
    private static final double EDGE_DEGREES = 0.01;
    private static final double[] MERIDIAN = ProjMath.pjEnfn(Values.SRS_WGS84_ESQUARED);
    private static final double[] FOOTPOINT = footpointCoefficients();
    private static final Set<String> DEFINITIONS = new HashSet<>();

    static {
      for (int zone = 1; zone <= 60; zone++) {
        DEFINITIONS.add(BUILTIN.resolve("epsg", Integer.toString(32600 + zone)).getDefinition());
        DEFINITIONS.add(BUILTIN.resolve("epsg", Integer.toString(32700 + zone)).getDefinition());
      }
    }

    // Signed distance in degrees to the nearest limit of the nominal zone.
    private static double margin(double lon, double lat, ProjectionParams zone) {
      double longitudeMargin = 3 - Math.abs(lon - (6 * zone.zone - 183));
      double latitudeMargin =
          Boolean.TRUE.equals(zone.utmSouth) ? Math.min(-lat, 80 + lat) : Math.min(lat, 84 - lat);
      return Math.min(longitudeMargin, latitudeMargin);
    }

    // Reduce the series error to zero over the last 0.01 degree. A hard switch can
    // reverse the order of adjacent points at the boundary.
    private static void blend(Point extended, double x, double y, double margin) {
      double weight = margin / EDGE_DEGREES;
      extended.x += weight * (x - extended.x);
      extended.y += weight * (y - extended.y);
    }

    static Point forward(Point point, Converter converter) {
      ProjectionParams zone = converter.getTo().getParams();
      double margin = margin(point.x, point.y, zone);
      if (margin >= EDGE_DEGREES) {
        return forwardInPlace(point, zone);
      }
      Point extended = converter.forward(point);
      if (extended != null && margin > 0) {
        forwardInPlace(point, zone);
        blend(extended, point.x, point.y, margin);
      }
      return extended;
    }

    // In-place form of proj4sedona's ExtendedTransverseMercator.forwardApprox for WGS 84
    // UTM. Reuse sin/cos for the tangent and the meridional arc, and avoid a Point per vertex.
    private static Point forwardInPlace(Point point, ProjectionParams zone) {
      double phi = point.y * Values.D2R;
      double sin = Math.sin(phi);
      double cos = Math.cos(phi);
      double tan = sin / cos;
      double t = tan * tan;
      double c = zone.ep2 * cos * cos;
      double a = cos * (point.x * Values.D2R - zone.getLong0());
      double a2 = a * a;
      double scale = zone.a * zone.k0;
      double n = scale / Math.sqrt(1 - zone.es * sin * sin);
      double m = scale * ProjMath.pjMlfn(phi, sin, cos, MERIDIAN);

      double x3 = 1 - t + c;
      double x5 = 5 + t * (t - 18) + c * (14 - 58 * t);
      double x7 = 61 + t * (-479 + t * (179 - t));
      double y4 = 5 - t + c * (9 + 4 * c);
      double y6 = 61 + t * (t - 58) + c * (270 - 330 * t);
      double y8 = 1385 + t * (-3111 + t * (543 - t));
      point.x = zone.x0 + n * a * (1 + a2 / 6 * (x3 + a2 / 20 * (x5 + a2 / 42 * x7)));
      point.y =
          zone.y0 + m + n * tan * a2 / 2 * (1 + a2 / 12 * (y4 + a2 / 30 * (y6 + a2 / 56 * y8)));
      return point;
    }

    // Snyder, Map Projections — A Working Manual, eqs. 3-24 and 3-26. Evaluate the
    // footpoint latitude series with ProjMath.gatg instead of iterating per vertex.
    private static double[] footpointCoefficients() {
      double bOverA = Math.sqrt(1 - Values.SRS_WGS84_ESQUARED);
      double n = (1 - bOverA) / (1 + bOverA);
      double n2 = n * n;
      return new double[] {
        n * (3.0 / 2 - 27.0 / 32 * n2),
        n2 * (21.0 / 16 - 55.0 / 32 * n2),
        151.0 / 96 * n * n2,
        1097.0 / 512 * n2 * n2
      };
    }

    static Point inverse(Point point, Converter converter) {
      ProjectionParams zone = converter.getFrom().getParams();
      double x = point.x - zone.x0;
      double y = point.y - zone.y0;
      // Bound the series before evaluating it. This rectangle encloses the six-degree
      // zone in metres, but the longitude check below is still needed at high latitudes.
      boolean south = Boolean.TRUE.equals(zone.utmSouth);
      double northing = south ? -y : y;
      if (!(Math.abs(x) <= 335000 && northing >= 0 && northing <= (south ? 8890000 : 9330000))) {
        return converter.forward(point);
      }

      // In-place ellipsoidal series from proj4sedona's ExtendedTransverseMercator.inverseApprox.
      double scale = zone.a * zone.k0;
      double phi = ProjMath.gatg(FOOTPOINT, y / (scale * MERIDIAN[0]));
      double sin = Math.sin(phi);
      double cos = Math.cos(phi);
      double tan = sin / cos;
      double t = tan * tan;
      double c = zone.ep2 * cos * cos;
      double q = 1 - zone.es * sin * sin;
      double d = x * Math.sqrt(q) / scale;
      double d2 = d * d;

      double x3 = 1 + 2 * t + c;
      double x5 = 5 + t * (28 + 24 * t) + c * (6 + 8 * t);
      double x7 = 61 + t * (662 + t * (1320 + 720 * t));
      double y4 = 5 + 3 * t + c * (1 - 9 * t - 4 * c);
      double y6 = 61 + t * (90 + 45 * t) + c * (46 - 252 * t);
      double y8 = 1385 + t * (3633 + t * (4095 + 1574 * t));
      double lon = zone.getLong0() + d / cos * (1 - d2 / 6 * (x3 - d2 / 20 * (x5 - d2 / 42 * x7)));
      double latitudeCorrection = q * tan * d2 / (2 * (1 - zone.es));
      double lat = phi - latitudeCorrection * (1 - d2 / 12 * (y4 - d2 / 30 * (y6 - d2 / 56 * y8)));
      lon *= Values.R2D;
      lat *= Values.R2D;
      double margin = margin(lon, lat, zone);
      if (margin >= EDGE_DEGREES) {
        point.x = lon;
        point.y = lat;
        return point;
      }
      // The series gives only an estimate of the margin. Keep the full inverse within
      // its angular error at the edge to avoid blending +180 and -180 at the date line.
      Point extended = converter.forward(point);
      if (extended != null && margin > 1e-9) {
        blend(extended, lon, lat, margin);
      }
      return extended;
    }
  }

  // Avoid a Matcher and a substring for every input row.
  private static Integer extractEpsgCode(String crs) {
    if (crs == null) return null;
    String code = crs.trim();
    if (code.length() <= 5
        || !code.regionMatches(true, 0, "EPSG:", 0, 5)
        || !Character.isDigit(code.charAt(5))) {
      return null;
    }
    try {
      return Integer.parseInt(code, 5, code.length(), 10);
    } catch (NumberFormatException e) {
      return null;
    }
  }
}
