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

import java.util.Arrays;
import org.apache.sedona.common.FunctionsGeoTools;
import org.apache.sedona.common.utils.CachedCRSTransformFinder;
import org.geotools.api.referencing.FactoryException;
import org.geotools.api.referencing.crs.CoordinateReferenceSystem;
import org.geotools.api.referencing.operation.MathTransform;
import org.geotools.api.referencing.operation.TransformException;
import org.geotools.coverage.grid.GridCoverage2D;
import org.geotools.geometry.jts.JTS;
import org.geotools.referencing.crs.DefaultEngineeringCRS;
import org.geotools.referencing.crs.DefaultGeographicCRS;
import org.locationtech.jts.densify.Densifier;
import org.locationtech.jts.geom.Coordinate;
import org.locationtech.jts.geom.Envelope;
import org.locationtech.jts.geom.Geometry;
import org.locationtech.jts.geom.GeometryFactory;
import org.locationtech.jts.geom.Polygon;

/**
 * The area in WGS84 that a raster or a geometry in any CRS lies in: one box, or two for an area
 * across the antimeridian.
 *
 * <p>A raster and a geometry in different CRSs whose areas do not intersect do not intersect
 * either. A join on a raster predicate finds its pairs by these areas.
 *
 * <p>The area is found from points along the outline: of the raster's footprint, or of the
 * geometry's envelope in its own CRS. Their longitudes are followed from one point to the next, so
 * that an outline across the antimeridian, one wider than half the globe and one around a pole are
 * told apart. The envelope of the points alone does not tell: it is nearly as wide as the globe for
 * all three.
 */
public final class WGS84Envelopes {
  private WGS84Envelopes() {}

  private static final GeometryFactory FACTORY = new GeometryFactory();

  /** How many pieces the outline is cut into: 16 to the side of a square. */
  private static final int PIECES = 64;

  /** How much is added on each side, as a part of the width and of the height. */
  private static final double MARGIN = 0.1;

  /**
   * The area of a raster.
   *
   * @param raster the raster
   * @return its area in WGS84, or its own envelope if the raster has no CRS
   */
  public static Geometry ofRaster(GridCoverage2D raster) {
    Geometry footprint;
    try {
      footprint = GeometryFunctions.convexHull(raster);
    } catch (FactoryException | TransformException e) {
      throw new RuntimeException("Failed to calculate the convex hull of the raster", e);
    }
    return ofFootprint(footprint, raster.getCoordinateReferenceSystem());
  }

  /**
   * The area of a raster given by its footprint.
   *
   * @param footprint the raster's footprint, in the raster's CRS
   * @param crs the raster's CRS
   * @return its area in WGS84, or the envelope of the footprint if the raster has no CRS
   */
  static Geometry ofFootprint(Geometry footprint, CoordinateReferenceSystem crs) {
    if (crs == null || crs instanceof DefaultEngineeringCRS) {
      return FACTORY.toGeometry(footprint.getEnvelopeInternal());
    }
    return ofOutline(footprint, crs);
  }

  /**
   * The area of a geometry.
   *
   * @param geometry the geometry
   * @return the geometry itself if it is in WGS84 or has no SRID, and otherwise the area in WGS84
   *     of its envelope
   */
  public static Geometry ofGeometry(Geometry geometry) {
    int srid = geometry.getSRID();
    if (srid <= 0 || srid == 4326) {
      return geometry;
    }
    return ofOutline(
        FACTORY.toGeometry(geometry.getEnvelopeInternal()), FunctionsGeoTools.sridToCRS(srid));
  }

  /**
   * The area in WGS84 of what is inside an outline.
   *
   * @param shape a polygon without holes, or a line or a point when there is no inside
   * @param crs its CRS
   */
  private static Geometry ofOutline(Geometry shape, CoordinateReferenceSystem crs) {
    Coordinate[] outline;
    try {
      MathTransform transform =
          CachedCRSTransformFinder.findTransform(crs, DefaultGeographicCRS.WGS84);
      double length = shape.getLength();
      Geometry cut = length > 0 ? Densifier.densify(shape, length / PIECES) : shape;
      outline = JTS.transform(cut, transform).getCoordinates();
    } catch (TransformException | RuntimeException e) {
      // The CRS has no coordinates in WGS84 for a part of the outline.
      return FACTORY.toGeometry(new Envelope(-180, 180, -90, 90));
    }
    if (outline.length == 0) {
      return shape;
    }

    // The longitude of each point, counted on from that of the first without the jump at the
    // antimeridian, and how far it has turned when the outline is back where it started.
    double longitude = outline[0].x;
    double west = longitude;
    double east = longitude;
    double south = outline[0].y;
    double north = outline[0].y;
    double latitudes = outline[0].y;
    boolean besidePole = false;
    for (int i = 1; i < outline.length; i++) {
      double step = outline[i].x - outline[i - 1].x;
      if (step > 180) {
        step -= 360;
      } else if (step < -180) {
        step += 360;
      }
      // Between two neighbours of 64 points, a quarter of the circle is a step next to a pole.
      besidePole |= Math.abs(step) > 90;
      longitude += step;
      west = Math.min(west, longitude);
      east = Math.max(east, longitude);
      south = Math.min(south, outline[i].y);
      north = Math.max(north, outline[i].y);
      latitudes += outline[i].y;
    }
    if (!Double.isFinite(west + east + south + north)) {
      return FACTORY.toGeometry(new Envelope(-180, 180, -90, 90));
    }

    boolean aroundPole = shape instanceof Polygon && Math.abs(longitude - outline[0].x) >= 180;
    if (aroundPole || besidePole) {
      // Every longitude, from the outline to the pole it goes around. An outline that passes
      // next to a pole is taken to go around it.
      boolean northPole = isInside(shape, crs, 90);
      boolean southPole = isInside(shape, crs, -90);
      if (!northPole && !southPole) {
        northPole = latitudes > 0;
        southPole = !northPole;
      }
      double margin = MARGIN * (north - south);
      return FACTORY.toGeometry(
          new Envelope(
              -180,
              180,
              southPole ? -90 : Math.max(south - margin, -90),
              northPole ? 90 : Math.min(north + margin, 90)));
    }

    double marginX = MARGIN * (east - west);
    double marginY = MARGIN * (north - south);
    west -= marginX;
    east += marginX;
    south = Math.max(south - marginY, -90);
    north = Math.min(north + marginY, 90);
    if (east - west >= 360) {
      return FACTORY.toGeometry(new Envelope(-180, 180, south, north));
    }
    // The west end between -180 and 180, and the part past the antimeridian as a second box.
    double turns = Math.floor((west + 180) / 360);
    west -= 360 * turns;
    east -= 360 * turns;
    if (east <= 180) {
      return FACTORY.toGeometry(new Envelope(west, east, south, north));
    }
    // Two boxes, or two lines or points for an area without a height or a width.
    return FACTORY.buildGeometry(
        Arrays.asList(
            FACTORY.toGeometry(new Envelope(west, 180, south, north)),
            FACTORY.toGeometry(new Envelope(-180, east - 360, south, north))));
  }

  /** Whether a pole, which the CRS may have no coordinates for, is inside a shape in that CRS. */
  private static boolean isInside(Geometry shape, CoordinateReferenceSystem crs, double latitude) {
    try {
      MathTransform transform =
          CachedCRSTransformFinder.findTransform(DefaultGeographicCRS.WGS84, crs);
      double[] pole = {0, latitude};
      transform.transform(pole, 0, pole, 0, 1);
      return Double.isFinite(pole[0])
          && Double.isFinite(pole[1])
          && shape.intersects(FACTORY.createPoint(new Coordinate(pole[0], pole[1])));
    } catch (TransformException | RuntimeException e) {
      return false;
    }
  }
}
