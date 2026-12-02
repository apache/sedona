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

import com.google.common.geometry.S1Interval;
import com.google.common.geometry.S2LatLng;
import com.google.common.geometry.S2LatLngRect;
import com.google.common.geometry.S2Loop;
import com.google.common.geometry.S2Point;
import com.google.common.geometry.S2Polygon;
import com.google.common.geometry.S2Polyline;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import org.apache.sedona.common.FunctionsGeoTools;
import org.apache.sedona.common.S2Geography.Geography;
import org.apache.sedona.common.S2Geography.PolygonGeography;
import org.apache.sedona.common.S2Geography.SinglePointGeography;
import org.apache.sedona.common.S2Geography.SinglePolylineGeography;
import org.apache.sedona.common.utils.CachedCRSTransformFinder;
import org.geotools.api.referencing.FactoryException;
import org.geotools.api.referencing.crs.CoordinateReferenceSystem;
import org.geotools.api.referencing.crs.GeographicCRS;
import org.geotools.api.referencing.operation.MathTransform;
import org.geotools.api.referencing.operation.TransformException;
import org.geotools.coverage.grid.GridCoverage2D;
import org.geotools.geometry.jts.JTS;
import org.geotools.referencing.crs.DefaultEngineeringCRS;
import org.geotools.referencing.crs.DefaultGeographicCRS;
import org.geotools.referencing.operation.LinearTransform;
import org.locationtech.jts.algorithm.Orientation;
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
 * <p>The area is the bounding rectangle of a {@link Geography}, which is what {@code ST_Envelope}
 * gives a geography: the rectangle is on the sphere, so it can lie across the antimeridian, and it
 * has every longitude up to a pole that is inside the geography. The geography is the outline in
 * longitude and latitude: points along the raster's footprint, or along the geometry's envelope in
 * its own CRS, transformed to WGS84.
 */
public final class WGS84Envelopes {
  private WGS84Envelopes() {}

  private static final GeometryFactory FACTORY = new GeometryFactory();

  /** How many pieces the outline is cut into: 4 to the side of a square. */
  private static final int PIECES = 16;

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
   * @return the area, which is the whole globe when the outline has no place on it in WGS84
   */
  private static Geometry ofOutline(Geometry shape, CoordinateReferenceSystem crs) {
    S2LatLngRect bound;
    try {
      MathTransform transform =
          CachedCRSTransformFinder.findTransform(crs, DefaultGeographicCRS.WGS84);
      if (crs instanceof GeographicCRS) {
        // In longitude and latitude already. The predicates compare such coordinates with those
        // of a geometry in WGS84 as numbers, so a raster from 230 to 240 degrees east, of a grid
        // that counts longitudes from 0 to 360, holds a point at 235 degrees and not one at -125.
        // The area keeps the numbers the outline has in WGS84.
        Envelope envelope;
        if (transform.isIdentity() || transform instanceof LinearTransform) {
          // WGS84 itself, or its axes in another order or unit: the corners are enough.
          envelope = JTS.transform(shape, transform).getEnvelopeInternal();
        } else {
          envelope = onAnotherDatum(shape, transform);
        }
        envelope.expandBy(MARGIN * envelope.getWidth(), MARGIN * envelope.getHeight());
        return FACTORY.toGeometry(envelope);
      }
      Geometry outline = JTS.transform(cut(shape), transform);
      if (outline.isEmpty()) {
        return shape;
      }
      Geography geography = toGeography(outline, shape, transform);
      bound = geography == null ? S2LatLngRect.full() : geography.region().getRectBound();
    } catch (TransformException | RuntimeException | AssertionError e) {
      // The CRS has no coordinates in WGS84 for a part of the outline, or S2 cannot take it. S2
      // reports some of that in an assertion.
      bound = S2LatLngRect.full();
    }

    // The predicates transform the four corners of a footprint to WGS84 and read a quadrilateral
    // wider than half of all longitudes as one across the antimeridian: for such a raster they
    // accept geometries on the other side of the globe and not those in it. A join has to return
    // what the predicate accepts, so the area of such an outline has every longitude.
    if (bound.lng().getLength() > Math.PI) {
      bound = new S2LatLngRect(bound.lat(), S1Interval.full());
    }
    bound =
        bound.expanded(
            S2LatLng.fromRadians(
                MARGIN * bound.lat().getLength(), MARGIN * bound.lng().getLength()));
    double south = Math.max(-90, bound.latLo().degrees());
    double north = Math.min(90, bound.latHi().degrees());
    if (bound.lng().isFull()) {
      return FACTORY.toGeometry(new Envelope(-180, 180, south, north));
    }
    double west = Math.max(-180, bound.lngLo().degrees());
    double east = Math.min(180, bound.lngHi().degrees());
    if (!bound.lng().isInverted()) {
      return FACTORY.toGeometry(new Envelope(west, east, south, north));
    }
    // Across the antimeridian: two boxes, or two lines or points for an area without a height or
    // a width.
    return FACTORY.buildGeometry(
        Arrays.asList(
            FACTORY.toGeometry(new Envelope(west, 180, south, north)),
            FACTORY.toGeometry(new Envelope(-180, east, south, north))));
  }

  /** An outline with points along its sides, {@link #PIECES} of them all around. */
  private static Geometry cut(Geometry shape) {
    double length = shape.getLength();
    return length > 0 ? Densifier.densify(shape, length / PIECES) : shape;
  }

  /**
   * The envelope in WGS84 of an outline in longitude and latitude on another datum.
   *
   * <p>The shift between two datums is another in every place, so a line along a parallel can be
   * further north between its ends than at either of them, and the envelope is that of points along
   * the outline.
   *
   * <p>The way to WGS84 is through coordinates from the centre of the Earth, and it counts
   * longitudes from -180 to 180 whatever the outline counts them from. An outline across 180
   * degrees comes out in two parts with an envelope around everything between them, and the
   * predicates take that for the footprint when the geometry is in another CRS. So the area of such
   * an outline has every longitude: where it is, for a geometry in its own CRS, and where the
   * predicates take it to be.
   *
   * <p>The poles of two datums are up to a few hundred metres apart, so what ends at the pole of
   * one can lie around the pole of the other. An outline within a degree of a pole has every
   * longitude up to that pole.
   *
   * @param shape the outline in its own CRS
   * @param transform from that CRS to WGS84
   * @return the envelope
   */
  private static Envelope onAnotherDatum(Geometry shape, MathTransform transform)
      throws TransformException {
    Envelope envelope = JTS.transform(cut(shape), transform).getEnvelopeInternal();
    double south = envelope.getMinY() < -89 ? -90 : envelope.getMinY();
    double north = envelope.getMaxY() > 89 ? 90 : envelope.getMaxY();
    if (envelope.getWidth() > 180 || south == -90 || north == 90) {
      envelope.expandToInclude(new Envelope(-180, 180, south, north));
    }
    return envelope;
  }

  /**
   * An outline in longitude and latitude as a geography. It is built from the points of the
   * outline, without the WKB and the builder of S2 that a geography otherwise goes through: the
   * outline of a footprint or of an envelope needs no repair.
   *
   * <p>A ring on the sphere has two sides, and a geography takes its smaller side for the inside. A
   * raster can cover more than half the globe, as a polar grid of the whole northern hemisphere and
   * some of the southern does. So the inside is the side with the middle of the shape, whichever is
   * larger.
   *
   * @param outline the outline in WGS84
   * @param shape the same outline in its own CRS, where its middle is found
   * @param transform from that CRS to WGS84
   * @return the geography, or null if the outline has a point that is not on the globe or crosses
   *     itself, as the outline of a raster of the whole world does where its two sides meet on the
   *     antimeridian
   */
  private static Geography toGeography(Geometry outline, Geometry shape, MathTransform transform)
      throws TransformException {
    List<S2Point> points = new ArrayList<>(outline.getNumPoints());
    for (Coordinate coordinate : outline.getCoordinates()) {
      S2LatLng latLng = S2LatLng.fromDegrees(coordinate.y, coordinate.x);
      // False for a coordinate that is not a number as well.
      if (!latLng.isValid()) {
        return null;
      }
      S2Point point = latLng.toPoint();
      // No point twice in a row, which a loop and a line of S2 do not have.
      if (points.isEmpty() || !point.equalsPoint(points.get(points.size() - 1))) {
        points.add(point);
      }
    }
    if (shape instanceof Polygon) {
      while (points.size() > 1 && points.get(points.size() - 1).equalsPoint(points.get(0))) {
        points.remove(points.size() - 1);
      }
    }
    if (points.size() == 1) {
      return new SinglePointGeography(points.get(0));
    }
    if (!(shape instanceof Polygon) || points.size() < 3) {
      return new SinglePolylineGeography(new S2Polyline(points));
    }
    // S2 has the inside of a loop on its left. An outline that runs clockwise in its own CRS is
    // turned around, since it mostly runs the same way on the globe, and the middle of the shape
    // then tells whether it does.
    if (!Orientation.isCCW(((Polygon) shape).getExteriorRing().getCoordinateSequence())) {
      Collections.reverse(points);
    }
    S2Loop loop = new S2Loop(points);
    // Only an outline over half of all longitudes or more is checked, at as much again as the
    // rest costs: the sides of a smaller one do not meet.
    if (loop.getRectBound().lng().getLength() >= Math.PI && !loop.isValid()) {
      return null;
    }
    Coordinate middle = JTS.transform(shape.getCentroid(), transform).getCoordinate();
    S2LatLng middleLatLng = S2LatLng.fromDegrees(middle.y, middle.x);
    if (!middleLatLng.isValid()) {
      return null;
    }
    if (!loop.contains(middleLatLng.toPoint())) {
      loop.invert();
    }
    return new PolygonGeography(new S2Polygon(loop));
  }
}
