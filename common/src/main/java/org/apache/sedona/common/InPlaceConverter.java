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
import java.util.Set;
import org.datasyslab.proj4sedona.common.ProjMath;
import org.datasyslab.proj4sedona.constants.Values;
import org.datasyslab.proj4sedona.core.Point;
import org.datasyslab.proj4sedona.defs.BuiltInCRSProvider;
import org.datasyslab.proj4sedona.projection.ProjectionParams;
import org.datasyslab.proj4sedona.transform.CheckSanity;
import org.datasyslab.proj4sedona.transform.Converter;

/**
 * Temporary adapter for proj4sedona 0.1.9. Select the projection once per geometry and reuse the
 * caller's point across its vertices.
 *
 * <p>TODO: Once <a href="https://github.com/jiayuasu/proj4sedona/pull/169">proj4sedona #169</a>
 * ships, update proj4sedona.version, call Converter.forwardInPlace directly and delete this class.
 */
final class InPlaceConverter {
  private static final BuiltInCRSProvider BUILTIN = new BuiltInCRSProvider();
  private static final String WGS84 = BUILTIN.resolve("epsg", "4326").getDefinition();
  private static final String WEB_MERCATOR = BUILTIN.resolve("epsg", "3857").getDefinition();

  private final Converter converter;
  private final boolean utmForward;
  private final boolean utmInverse;
  private final boolean forward;
  private final boolean inverse;

  InPlaceConverter(Converter converter) {
    this.converter = converter;
    // Check the resolved definitions, since providers can override even well-known EPSG codes.
    ProjectionParams from = converter.getFrom().getParams();
    ProjectionParams to = converter.getTo().getParams();
    utmForward = WGS84.equals(from.projStr) && isWgs84Utm(to);
    utmInverse = WGS84.equals(to.projStr) && isWgs84Utm(from);
    forward = WGS84.equals(from.projStr) && WEB_MERCATOR.equals(to.projStr);
    inverse = WGS84.equals(to.projStr) && WEB_MERCATOR.equals(from.projStr);
  }

  private static boolean isWgs84Utm(ProjectionParams params) {
    return "utm".equals(params.projName) && Wgs84Utm.DEFINITIONS.contains(params.projStr);
  }

  Point forwardInPlace(Point point) {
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
      if (result != null) {
        result.x *= Values.R2D;
        result.y *= Values.R2D;
      }
    } else {
      result = converter.forward(point);
    }
    if (result == null) {
      return null;
    }
    // Some projections in 0.1.9 still return a new point.
    if (result != point) {
      point.x = result.x;
      point.y = result.y;
      point.z = result.z;
    }
    return point;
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
}
