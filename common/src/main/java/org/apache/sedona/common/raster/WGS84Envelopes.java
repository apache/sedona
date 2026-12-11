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

import com.google.common.geometry.S1Angle;
import com.google.common.geometry.S1Interval;
import com.google.common.geometry.S2LatLng;
import com.google.common.geometry.S2LatLngRect;
import java.util.Arrays;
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
 * across the antimeridian. A join on a raster predicate finds its pairs by these areas, and the
 * predicates ask them whether a raster and a geometry are apart.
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
        FACTORY.toGeometry(geometry.getEnvelopeInternal()), RasterPredicates.crsOf(srid));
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
      if (shape.isEmpty()) {
        return shape;
      }
      bound = boundOf(shape, transform, RasterPredicates.toItsLongitudeAndLatitude(crs));
    } catch (TransformException | RuntimeException | AssertionError e) {
      // The CRS has no coordinates in WGS84 for a part of the outline, or S2 cannot take it. S2
      // reports some of that in an assertion.
      bound = S2LatLngRect.full();
    }

    // Where a raster is compared in WGS84, a footprint wider than half of all longitudes is read as
    // one across the antimeridian, and geometries on the other side of the globe are accepted. A
    // join has to return what the predicates accept, so such an outline has every longitude.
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
   * longitudes from -180 to 180, so an outline across 180 degrees comes out in two parts with an
   * envelope around what is between them, and it has every longitude. So has an outline within a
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
   * The bounding rectangle on the globe of an outline, which is the whole globe if a point of the
   * outline is not on it. It holds two geographies. One has the sides of the outline as they are in
   * its CRS, which the predicates compare with in that CRS. The other has the great circles between
   * its corners, which RS_DWithin measures to. The middle of the shape is inside both, whichever
   * side of the outline is larger: a raster can cover more than half the globe.
   *
   * <p>A point is on the globe if it has a longitude and a latitude and returns from them to where
   * it was. GeoTools gives a longitude and a latitude to a point that a projection is not made for
   * as well, and they mean nothing: every corner of the envelope of a line in a UTM zone that
   * reaches 190,000 km east and west gets one on the central meridian of the zone. A predicate
   * finds the part of such a line that is in a raster, so a join has to find the line.
   *
   * <p>A point whose datum is not WGS84's returns from WGS84 up to 130 m from where it was, as
   * {@link RasterPredicates#isOnTheGlobe} tells. It is on the globe if it returns from the
   * longitude and latitude of its own datum. The predicates take a point from WGS84 into the CRS of
   * a raster, the other way, and a point that near a side of the raster is on it, so the rectangle
   * is larger by twice how far apart the two ways are.
   *
   * @param toItsLongitudeAndLatitude see {@link RasterPredicates#toItsLongitudeAndLatitude}
   */
  private static S2LatLngRect boundOf(
      Geometry shape, MathTransform transform, MathTransform toItsLongitudeAndLatitude)
      throws TransformException {
    Geometry cut = cut(shape);
    Geometry sides = JTS.transform(cut, transform);
    // A ring or a line that is too thin or too short for the globe makes an empty geography, so
    // the rectangle holds the points of the outline as well.
    S2LatLngRect bound = S2LatLngRect.empty();
    Coordinate[] inItsCRS = cut.getCoordinates();
    Coordinate[] inWGS84 = sides.getCoordinates();
    MathTransform back = transform.inverse();
    double[] returned = new double[2];
    // How far apart the two ways are, in radians.
    double apart = 0;
    for (int i = 0; i < inWGS84.length; i++) {
      S2LatLng place = S2LatLng.fromDegrees(inWGS84[i].y, inWGS84[i].x);
      // False for a coordinate that is not a number as well.
      if (!place.isValid()) {
        return S2LatLngRect.full();
      }
      returned[0] = inWGS84[i].x;
      returned[1] = inWGS84[i].y;
      back.transform(returned, 0, returned, 0, 1);
      if (!RasterPredicates.isSamePlace(inItsCRS[i], new Coordinate(returned[0], returned[1]), 0)
          && !RasterPredicates.isOnTheGlobe(toItsLongitudeAndLatitude, inItsCRS[i])) {
        return S2LatLngRect.full();
      }
      // Where the point is in WGS84 the other way.
      transform.transform(returned, 0, returned, 0, 1);
      S2LatLng otherWay = S2LatLng.fromDegrees(returned[1], returned[0]);
      if (!otherWay.isValid()) {
        return S2LatLngRect.full();
      }
      apart = Math.max(apart, place.getDistance(otherWay).radians());
      bound = bound.addPoint(place);
    }
    // A predicate takes a point that is within twice that of a side of a raster to be on it.
    S1Angle twoWaysApart = S1Angle.radians(2 * apart);
    boolean reversed = false;
    Geography ofSides;
    if (shape instanceof Polygon) {
      Coordinate middle = JTS.transform(shape.getCentroid(), transform).getCoordinate();
      S2LatLng middleLatLng = S2LatLng.fromDegrees(middle.y, middle.x);
      if (!middleLatLng.isValid()) {
        return S2LatLngRect.full();
      }
      // The inside is on the left of a ring that runs counterclockwise. An outline mostly runs on
      // the globe the way it runs in its own CRS, and the middle of the shape tells whether it
      // does.
      reversed = !Orientation.isCCW(((Polygon) shape).getExteriorRing().getCoordinateSequence());
      ofSides = Constructors.geomToS2Geography(reversed ? sides.reverse() : sides, true);
      if (!ofSides.region().contains(middleLatLng.toPoint())) {
        reversed = !reversed;
        ofSides = Constructors.geomToS2Geography(reversed ? sides.reverse() : sides, true);
      }
    } else {
      ofSides = Constructors.geomToS2Geography(sides, true);
    }
    bound = bound.union(ofSides.region().getRectBound());
    if (cut == shape || bound.lng().getLength() > Math.PI) {
      // A point has no sides. And between corners that are more than half of all longitudes apart
      // a great circle runs the other way round, while a distance join pairs an outline that wide
      // with everything.
      return bound.expandedByDistance(twoWaysApart);
    }
    Geometry corners = JTS.transform(shape, transform);
    Geography ofCorners =
        Constructors.geomToS2Geography(reversed ? corners.reverse() : corners, true);
    return bound.union(ofCorners.region().getRectBound()).expandedByDistance(twoWaysApart);
  }
}
