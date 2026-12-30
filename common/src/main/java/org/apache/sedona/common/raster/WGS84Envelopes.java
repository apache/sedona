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
import org.apache.sedona.common.FunctionsGeoTools;
import org.apache.sedona.common.S2Geography.Geography;
import org.apache.sedona.common.annotations.PassEmpty;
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

  /**
   * The area of a raster in WGS84, or its own envelope if the raster has no CRS or is in a local
   * CRS.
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

  /** The area of a raster given by its footprint in the raster's CRS. */
  static Geometry ofFootprint(Geometry footprint, CoordinateReferenceSystem crs) {
    // A raster without a CRS and a raster in a local CRS have no place on the globe. Each is
    // compared with its like only, by the coordinates as they are, so that is its area.
    if (crs == null || crs instanceof DefaultEngineeringCRS) {
      return FACTORY.toGeometry(footprint.getEnvelopeInternal());
    }
    return ofOutline(footprint, crs);
  }

  /** The geometry itself if it is in WGS84 or has no SRID, otherwise the area of its envelope. */
  @PassEmpty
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
      if (shape.isEmpty()) {
        return shape;
      }
      bound = boundOf(shape, transform);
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
   * The bounding rectangle on the globe of an outline, which is the whole globe if a point of the
   * outline is not on it. It holds two geographies. One has the sides of the outline as they are in
   * its CRS, which the predicates compare with in that CRS. The other has the great circles between
   * its corners, which RS_DWithin measures to. The middle of the shape is inside both, whichever
   * side of the outline is larger: a raster can cover more than half the globe.
   *
   * <p>The predicates take a point from WGS84 into the CRS of a raster, and the rectangle is made
   * the other way. Where the datum changes, the two ways are apart: GeoTools drops the height that
   * the change gives a point, so a point of the projection of a sphere, such as EPSG:3408 or
   * EPSG:2163, comes back from WGS84 up to 130 m from where it was. A predicate takes a point that
   * is within twice that of a side of a raster to be on it, so the rectangle is larger by twice how
   * far apart the two ways are at the points of the outline.
   */
  private static S2LatLngRect boundOf(Geometry shape, MathTransform transform)
      throws TransformException {
    Geometry cut = cut(shape);
    Geometry sides = JTS.transform(cut, transform);
    // A ring or a line that is too thin or too short for the globe makes an empty geography, so
    // the rectangle holds the points of the outline as well.
    S2LatLngRect bound = S2LatLngRect.empty();
    MathTransform back = transform.inverse();
    double[] otherWay = new double[2];
    // How far apart the two ways are, in radians.
    double apart = 0;
    for (Coordinate coordinate : sides.getCoordinates()) {
      S2LatLng place = S2LatLng.fromDegrees(coordinate.y, coordinate.x);
      otherWay[0] = coordinate.x;
      otherWay[1] = coordinate.y;
      back.transform(otherWay, 0, otherWay, 0, 1);
      transform.transform(otherWay, 0, otherWay, 0, 1);
      S2LatLng thereTheOtherWay = S2LatLng.fromDegrees(otherWay[1], otherWay[0]);
      // False for a coordinate that is not a number as well.
      if (!place.isValid() || !thereTheOtherWay.isValid()) {
        return S2LatLngRect.full();
      }
      apart = Math.max(apart, place.getDistance(thereTheOtherWay).radians());
      bound = bound.addPoint(place);
    }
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
