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
import java.util.Arrays;
import org.apache.sedona.common.FunctionsGeoTools;
import org.apache.sedona.common.S2Geography.Geography;
import org.apache.sedona.common.geography.Constructors;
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
 * across the antimeridian. A join on a raster predicate finds its pairs by these areas.
 *
 * <p>In a projected CRS the area is the bounding rectangle of a {@link Geography} made of points
 * along the outline, which is what {@code ST_Envelope} gives a geography.
 */
public final class WGS84Envelopes {
  private WGS84Envelopes() {}

  private static final GeometryFactory FACTORY = new GeometryFactory();

  /** How many pieces the outline is cut into: 4 to the side of a square. */
  private static final int PIECES = 16;

  /** How much is added on each side, as a part of the width and of the height. */
  private static final double MARGIN = 0.1;

  /** The area of a raster in WGS84, or its own envelope if the raster has no CRS. */
  public static Geometry ofRaster(GridCoverage2D raster) {
    Geometry footprint;
    try {
      footprint = GeometryFunctions.convexHull(raster);
    } catch (FactoryException | TransformException e) {
      throw new RuntimeException("Failed to calculate the convex hull of the raster", e);
    }
    return ofFootprint(footprint, raster.getCoordinateReferenceSystem());
  }

  /** The area of a raster given by its footprint in the raster's CRS. */
  static Geometry ofFootprint(Geometry footprint, CoordinateReferenceSystem crs) {
    if (crs == null || crs instanceof DefaultEngineeringCRS) {
      return FACTORY.toGeometry(footprint.getEnvelopeInternal());
    }
    return ofOutline(footprint, crs);
  }

  /** The geometry itself if it is in WGS84 or has no SRID, otherwise the area of its envelope. */
  public static Geometry ofGeometry(Geometry geometry) {
    int srid = geometry.getSRID();
    if (srid <= 0 || srid == 4326) {
      return geometry;
    }
    return ofOutline(
        FACTORY.toGeometry(geometry.getEnvelopeInternal()), FunctionsGeoTools.sridToCRS(srid));
  }

  /** The area of an outline: a polygon without holes, or a line or a point. */
  private static Geometry ofOutline(Geometry shape, CoordinateReferenceSystem crs) {
    S2LatLngRect bound;
    try {
      MathTransform transform =
          CachedCRSTransformFinder.findTransform(crs, DefaultGeographicCRS.WGS84);
      if (crs instanceof GeographicCRS) {
        // The predicates compare longitudes and latitudes as numbers: a raster from 230 to 240
        // degrees east holds a point at 235 degrees and not one at -125. The area keeps them.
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
      if (bound.isEmpty()) {
        // A line whose points are one place on the globe is no line there. Its area is that place.
        Coordinate place = outline.getCoordinate();
        bound = S2LatLngRect.fromPoint(S2LatLng.fromDegrees(place.y, place.x));
      }
    } catch (TransformException | RuntimeException | AssertionError e) {
      // The CRS has no coordinates in WGS84 for a part of the outline, or S2 cannot take it. S2
      // reports some of that in an assertion.
      bound = S2LatLngRect.full();
    }

    // The predicates read a footprint wider than half of all longitudes as one across the
    // antimeridian and accept geometries on the other side of the globe. A join has to return what
    // they accept, so such an outline has every longitude.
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
    // Across the antimeridian: two boxes, or two lines or points for a flat area.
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
   * The envelope in WGS84 of an outline in longitude and latitude on another datum, from points
   * along it: the shift between two datums is another in every place. The way to WGS84 counts
   * longitudes from -180 to 180, so an outline across 180 degrees comes out in two parts, which the
   * predicates read as what is between them, and it has every longitude. So has an outline within a
   * degree of a pole, up to the pole: the poles of two datums are a few hundred metres apart.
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
   * An outline in WGS84 as a geography with the middle of the shape inside it, whichever side of
   * the outline is larger: a raster can cover more than half the globe. Null if a point of the
   * outline is not on the globe.
   */
  private static Geography toGeography(Geometry outline, Geometry shape, MathTransform transform)
      throws TransformException {
    for (Coordinate coordinate : outline.getCoordinates()) {
      // False for a coordinate that is not a number as well.
      if (!S2LatLng.fromDegrees(coordinate.y, coordinate.x).isValid()) {
        return null;
      }
    }
    if (!(shape instanceof Polygon)) {
      return Constructors.geomToS2Geography(outline, true);
    }
    // The inside is on the left of a ring that runs counterclockwise. An outline mostly runs on
    // the globe the way it runs in its own CRS, and the middle of the shape tells whether it does.
    if (!Orientation.isCCW(((Polygon) shape).getExteriorRing().getCoordinateSequence())) {
      outline = outline.reverse();
    }
    Coordinate middle = JTS.transform(shape.getCentroid(), transform).getCoordinate();
    S2LatLng middleLatLng = S2LatLng.fromDegrees(middle.y, middle.x);
    if (!middleLatLng.isValid()) {
      return null;
    }
    Geography geography = Constructors.geomToS2Geography(outline, true);
    if (!geography.region().contains(middleLatLng.toPoint())) {
      geography = Constructors.geomToS2Geography(outline.reverse(), true);
    }
    return geography;
  }
}
