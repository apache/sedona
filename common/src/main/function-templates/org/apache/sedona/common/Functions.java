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

import static com.google.common.geometry.S2.DBL_EPSILON;

import com.google.common.geometry.S2CellId;
import com.uber.h3core.exceptions.H3Exception;
import com.uber.h3core.util.LatLng;
import java.util.*;
import java.util.List;
import java.util.function.Predicate;
import java.util.stream.Collectors;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.sedona.common.S2Geography.Geography;
import org.apache.sedona.common.annotations.NullOnEmpty;
import org.apache.sedona.common.annotations.PassEmpty;
import org.apache.sedona.common.approximate.StraightSkeleton;
import org.apache.sedona.common.geometryObjects.Box2D;
import org.apache.sedona.common.geometryObjects.Box3D;
import org.apache.sedona.common.geometryObjects.Circle;
import org.apache.sedona.common.geometrySerde.GeometrySerializer;
import org.apache.sedona.common.jts2geojson.GeoJSONWriter;
import org.apache.sedona.common.sphere.Spheroid;
import org.apache.sedona.common.subDivide.GeometrySubDivider;
import org.apache.sedona.common.utils.*;
import org.datasyslab.jts.geom.util.GeometryCopier;
import org.datasyslab.proj4sedona.defs.BuiltInCRSProvider;
import org.locationtech.jts.algorithm.Angle;
import org.locationtech.jts.algorithm.MinimumAreaRectangle;
import org.locationtech.jts.algorithm.MinimumBoundingCircle;
import org.locationtech.jts.algorithm.Orientation;
import org.locationtech.jts.algorithm.construct.LargestEmptyCircle;
import org.locationtech.jts.algorithm.construct.MaximumInscribedCircle;
import org.locationtech.jts.algorithm.hull.ConcaveHull;
import org.locationtech.jts.densify.Densifier;
import org.locationtech.jts.geom.*;
import org.locationtech.jts.geom.Point;
import org.locationtech.jts.geom.Polygon;
import org.locationtech.jts.geom.util.AffineTransformation;
import org.locationtech.jts.geom.util.GeometryFixer;
import org.locationtech.jts.geom.util.PolygonExtracter;
import org.locationtech.jts.io.ByteOrderValues;
import org.locationtech.jts.io.Ordinate;
import org.locationtech.jts.io.gml2.GMLWriter;
import org.locationtech.jts.io.kml.KMLWriter;
import org.locationtech.jts.linearref.LengthIndexedLine;
import org.locationtech.jts.operation.buffer.BufferOp;
import org.locationtech.jts.operation.buffer.BufferParameters;
import org.locationtech.jts.operation.buffer.OffsetCurve;
import org.locationtech.jts.operation.distance.DistanceOp;
import org.locationtech.jts.operation.distance3d.Distance3DOp;
import org.locationtech.jts.operation.linemerge.LineMerger;
import org.locationtech.jts.operation.overlay.snap.GeometrySnapper;
import org.locationtech.jts.operation.polygonize.Polygonizer;
import org.locationtech.jts.operation.union.UnaryUnionOp;
import org.locationtech.jts.operation.valid.IsSimpleOp;
import org.locationtech.jts.operation.valid.IsValidOp;
import org.locationtech.jts.operation.valid.TopologyValidationError;
import org.locationtech.jts.precision.GeometryPrecisionReducer;
import org.locationtech.jts.precision.MinimumClearance;
import org.locationtech.jts.simplify.DouglasPeuckerSimplifier;
import org.locationtech.jts.simplify.PolygonHullSimplifier;
import org.locationtech.jts.simplify.TopologyPreservingSimplifier;
import org.locationtech.jts.simplify.VWSimplifier;
import org.locationtech.jts.triangulate.DelaunayTriangulationBuilder;
import org.locationtech.jts.triangulate.VoronoiDiagramBuilder;
import org.locationtech.jts.triangulate.polygon.ConstrainedDelaunayTriangulator;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.wololo.geojson.Feature;
import org.wololo.geojson.FeatureCollection;

public class Functions {
  private static final Logger log = LoggerFactory.getLogger(Functions.class);
  private static final double DEFAULT_TOLERANCE = 1e-6;
  private static final int DEFAULT_MAX_ITER = 1000;
  private static final int OGC_SFS_VALIDITY = 0; // Use usual OGC SFS validity semantics
  private static final int ESRI_VALIDITY = 1; // ESRI validity model

  @PassEmpty
  public static double area(Geometry geometry) {
    return geometry.getArea();
  }

  @PassEmpty
  public static Geometry labelPoint(Geometry geometry) {
    return labelPoint(geometry, 16, 0.2);
  }

  @PassEmpty
  public static Geometry labelPoint(Geometry geometry, int gridResolution) {
    return labelPoint(geometry, gridResolution, 0.2);
  }

  @PassEmpty
  public static Geometry labelPoint(
      Geometry geometry, int gridResolution, double goodnessThreshold) {
    if (geometry.getArea() <= 0) {
      throw new IllegalArgumentException("Geometry must have a positive area");
    }

    // the geometry's own factory, so a point of the grid search keeps its SRID as the centroid does
    GeometryFactory geometryFactory = geometry.getFactory();

    // Find the largest polygon
    Polygon largestPolygon = findLargestPolygon(geometry);

    if (largestPolygon == null) {
      throw new IllegalArgumentException("Geometry must contain at least one Polygon");
    }

    return polygonToLabel(largestPolygon, gridResolution, goodnessThreshold, geometryFactory);
  }

  private static Polygon findLargestPolygon(Geometry geometry) {
    if (geometry instanceof Polygon) {
      return (Polygon) geometry;
    }

    if (geometry instanceof GeometryCollection) {
      GeometryCollection gc = (GeometryCollection) geometry;
      Polygon largestPolygon = null;
      double maxArea = Double.MIN_VALUE;

      for (int i = 0; i < gc.getNumGeometries(); i++) {
        Geometry subGeometry = gc.getGeometryN(i);
        Polygon candidate = findLargestPolygon(subGeometry);

        if (candidate != null && candidate.getArea() > maxArea) {
          largestPolygon = candidate;
          maxArea = candidate.getArea();
        }
      }
      return largestPolygon;
    }

    return null;
  }

  private static Point polygonToLabel(
      Polygon polygon,
      int gridResolution,
      double goodnessThreshold,
      GeometryFactory geometryFactory) {
    if (polygon.getArea() <= 0) {
      throw new IllegalArgumentException("Polygon must have a positive area");
    }

    Envelope env = polygon.getEnvelopeInternal();
    double xmin = env.getMinX();
    double ymin = env.getMinY();
    double xmax = env.getMaxX();
    double ymax = env.getMaxY();

    // Calculate step size based on grid resolution
    double stepSizeX = (xmax - xmin) / gridResolution;
    double stepSizeY = (ymax - ymin) / gridResolution;

    Point centroid = polygon.getCentroid();
    double radius = Math.sqrt(polygon.getArea() / Math.PI);
    goodnessThreshold = radius * goodnessThreshold;

    double bestGoodness = labelGoodness(polygon, centroid);

    if (bestGoodness < goodnessThreshold) {
      for (int x = 0; x < gridResolution; x++) {
        for (int y = 0; y < gridResolution; y++) {
          double candidateX = xmin + x * stepSizeX;
          double candidateY = ymin + y * stepSizeY;
          Point candidate = geometryFactory.createPoint(new Coordinate(candidateX, candidateY));

          double candidateGoodness = labelGoodness(polygon, candidate);

          if (candidateGoodness > bestGoodness) {
            centroid = candidate;
            bestGoodness = candidateGoodness;
          }
        }
      }
    }

    return centroid;
  }

  private static double labelGoodness(Geometry geometry, Point point) {
    if (!geometry.intersects(point)) {
      return 0.0;
    }

    double closest = Double.POSITIVE_INFINITY;
    Coordinate[] coordinates = geometry.getCoordinates();

    for (Coordinate coord : coordinates) {
      double dx = coord.x - point.getX();
      double dy = coord.y - point.getY();
      double distanceSquared = dx * dx + dy * dy;

      if (distanceSquared < closest) {
        closest = distanceSquared;
      }
    }

    return Math.sqrt(closest);
  }

  @NullOnEmpty
  public static Double azimuth(Geometry left, Geometry right) {
    Coordinate leftCoordinate = left.getCoordinate();
    Coordinate rightCoordinate = right.getCoordinate();
    double deltaX = rightCoordinate.x - leftCoordinate.x;
    double deltaY = rightCoordinate.y - leftCoordinate.y;
    if (deltaX == 0 && deltaY == 0) {
      return null;
    }
    double azimuth = Math.atan2(deltaX, deltaY);
    return azimuth < 0 ? azimuth + (2 * Math.PI) : azimuth;
  }

  @PassEmpty
  public static Geometry boundary(Geometry geometry) {
    Geometry boundary = geometry.getBoundary();
    if (boundary instanceof LinearRing) {
      boundary = geometry.getFactory().createLineString(boundary.getCoordinates());
    }
    return boundary;
  }

  @PassEmpty
  public static Geometry expand(Geometry geometry, double uniformDelta) {
    return expand(geometry, uniformDelta, uniformDelta, uniformDelta);
  }

  @PassEmpty
  public static Geometry expand(Geometry geometry, double deltaX, double deltaY) {
    return expand(geometry, deltaX, deltaY, 0);
  }

  /** Expand a {@link Box2D} uniformly on both axes. NULL on null input. */
  public static Box2D expand(Box2D box, double uniformDelta) {
    return expand(box, uniformDelta, uniformDelta);
  }

  /**
   * Expand a {@link Box2D} by the given per-axis deltas. Negative deltas shrink the bbox; if a
   * negative delta produces {@code xmin > xmax} or {@code ymin > ymax}, the resulting Box2D is
   * returned as-is (callers can detect the degenerate result via the accessor functions). NULL on
   * null input.
   */
  public static Box2D expand(Box2D box, double deltaX, double deltaY) {
    if (box == null) {
      return null;
    }
    return new Box2D(
        box.getXMin() - deltaX,
        box.getYMin() - deltaY,
        box.getXMax() + deltaX,
        box.getYMax() + deltaY);
  }

  @PassEmpty
  public static Geometry expand(Geometry geometry, double deltaX, double deltaY, double deltaZ) {
    if (geometry == null || geometry.isEmpty()) {
      return geometry;
    }

    Coordinate[] coordinates = geometry.getCoordinates();
    double minX = Double.MAX_VALUE;
    double maxX = -Double.MAX_VALUE;
    double minY = Double.MAX_VALUE;
    double maxY = -Double.MAX_VALUE;
    double minZ = Double.MAX_VALUE;
    double maxZ = -Double.MAX_VALUE;

    for (int i = 0; i < coordinates.length; i++) {
      minX = Math.min(minX, coordinates[i].x);
      maxX = Math.max(maxX, coordinates[i].x);
      minY = Math.min(minY, coordinates[i].y);
      maxY = Math.max(maxY, coordinates[i].y);
      minZ = Math.min(minZ, coordinates[i].z);
      maxZ = Math.max(maxZ, coordinates[i].z);
    }

    minX = minX - deltaX;
    maxX = maxX + deltaX;
    minY = minY - deltaY;
    maxY = maxY + deltaY;

    if (Functions.hasZ(geometry)) {
      minZ = minZ - deltaZ;
      maxZ = maxZ + deltaZ;
      Coordinate[] newCoords = new Coordinate[5];
      newCoords[0] = new Coordinate(minX, minY, minZ);
      newCoords[1] = new Coordinate(minX, maxY, minZ);
      newCoords[2] = new Coordinate(maxX, maxY, maxZ);
      newCoords[3] = new Coordinate(maxX, minY, maxZ);
      newCoords[4] = new Coordinate(newCoords[0]);
      return geometry.getFactory().createPolygon(newCoords);
    }
    return Constructors.polygonFromEnvelope(minX, minY, maxX, maxY, geometry.getFactory());
  }

  @PassEmpty
  public static Geometry buffer(Geometry geometry, double radius) {
    return buffer(geometry, radius, false, "");
  }

  @PassEmpty
  public static Geometry buffer(Geometry geometry, double radius, boolean useSpheroid) {
    return buffer(geometry, radius, useSpheroid, "");
  }

  @PassEmpty
  public static Geometry buffer(
      Geometry geometry, double radius, boolean useSpheroid, String params)
      throws IllegalArgumentException {
    BufferParameters bufferParameters = new BufferParameters();

    // Processing parameters
    if (!params.isEmpty()) {
      bufferParameters = parseBufferParams(params);

      // convert the sign to the appropriate direction
      // left - radius should be positive
      // right - radius should be negative
      if (bufferParameters.isSingleSided()
          && (params.toLowerCase().contains("left") && radius < 0
              || params.toLowerCase().contains("right") && radius > 0)) {
        radius = -radius;
      }
    }

    if (useSpheroid) {
      // Spheroidal buffering logic
      try {
        return bufferSpheroid(
            geometry,
            radius,
            bufferParameters,
            bufferProjection(geometry),
            FunctionsProj4::transformForBuffer);
      } catch (RuntimeException e) {
        throw new RuntimeException("Error processing spheroidal buffer", e);
      }
    } else {
      // Existing planar buffer logic with params handling
      return BufferOp.bufferOp(geometry, radius, bufferParameters);
    }
  }

  // Pass local definitions for every projection picked by bestSRID. A URL provider registered
  // by ST_Transform can otherwise take precedence over even the bundled UTM definitions.
  private static String bufferProjection(Geometry geometry) {
    int srid = bestSRID(geometry);
    switch (srid) {
      case Spheroid.EPSG_WORLD_MERCATOR:
        // Keep shifted longitudes beyond 180 degrees together until after buffering.
        return "+proj=merc +datum=WGS84 +units=m +over";
      case Spheroid.EPSG_NORTH_LAMBERT:
        return "+proj=laea +lat_0=90 +lon_0=-40 +datum=WGS84 +units=m";
      case Spheroid.EPSG_SOUTH_LAMBERT:
        return "+proj=laea +lat_0=-90 +lon_0=0 +R=6371228 +units=m";
      default:
        // WGS 84 UTM uses EPSG:32601–32660 in the north and EPSG:32701–32760 in the south.
        return BuiltInCRSProvider.wgs84Utm(srid % 100, srid >= Spheroid.EPSG_SOUTH_UTM_START);
    }
  }

  @FunctionalInterface
  interface BufferTransform {
    @PassEmpty
    Geometry apply(Geometry geometry, String sourceCRS, String targetCRS, boolean inverse);
  }

  static Geometry bufferSpheroid(
      Geometry geometry,
      double radius,
      BufferParameters params,
      String bufferCRS,
      BufferTransform transform) {
    String sourceCRS = "EPSG:" + (geometry.getSRID() == 0 ? 4326 : geometry.getSRID());
    if (crossesDateLine(geometry)) {
      geometry = shiftLongitude(geometry.copy());
    }

    Geometry projected = transform.apply(geometry, sourceCRS, bufferCRS, false);
    Geometry buffered = BufferOp.bufferOp(projected, radius, params);
    Geometry result = transform.apply(buffered, bufferCRS, sourceCRS, true);
    normalizeLongitude(result);
    return result;
  }

  private static BufferParameters parseBufferParams(String params) {

    String[] listBufferParameters = {
      "quad_segs", "endcap", "join", "mitre_limit", "miter_limit", "side"
    };
    String[] endcapOptions = {"round", "flat", "butt", "square"};
    String[] joinOptions = {"round", "mitre", "miter", "bevel"};
    String[] sideOptions = {"both", "left", "right"};

    BufferParameters bufferParameters = new BufferParameters();
    String[] listParams = params.split(" ");
    boolean endCapSpecified = false;

    for (String param : listParams) {
      String[] singleParam = param.split("=");

      if (singleParam.length != 2) {
        throw new IllegalArgumentException(
            String.format(
                "%s is not the valid format. The valid format is key=value, for example `endcap=butt quad_segs=4`.",
                param));
      }

      // Set quadrant segment
      if (singleParam[0].equalsIgnoreCase(listBufferParameters[0])) {
        try {
          bufferParameters.setQuadrantSegments(Integer.parseInt(singleParam[1]));
        } catch (NumberFormatException e) {
          throw new IllegalArgumentException(
              String.format(
                  "%1$s is not an integer. Quadrant segment should be an integer.",
                  singleParam[1]));
        }
      }
      // Set end cap style
      else if (singleParam[0].equalsIgnoreCase(listBufferParameters[1])) {
        if (singleParam[1].equalsIgnoreCase(endcapOptions[0])) {
          bufferParameters.setEndCapStyle(BufferParameters.CAP_ROUND);
        } else if (singleParam[1].equalsIgnoreCase(endcapOptions[1])
            || singleParam[1].equalsIgnoreCase(endcapOptions[2])) {
          bufferParameters.setEndCapStyle(BufferParameters.CAP_FLAT);
        } else if (singleParam[1].equalsIgnoreCase(endcapOptions[3])) {
          bufferParameters.setEndCapStyle(BufferParameters.CAP_SQUARE);
        } else {
          throw new IllegalArgumentException(
              String.format(
                  "%s is not a valid option. Accepted options are %s.",
                  singleParam[1], Arrays.toString(endcapOptions)));
        }
        endCapSpecified = true;
      }
      // Set join style
      else if (singleParam[0].equalsIgnoreCase(listBufferParameters[2])) {
        if (singleParam[1].equalsIgnoreCase(joinOptions[0])) {
          bufferParameters.setJoinStyle(BufferParameters.JOIN_ROUND);
        } else if (singleParam[1].equalsIgnoreCase(joinOptions[1])
            || singleParam[1].equalsIgnoreCase(joinOptions[2])) {
          bufferParameters.setJoinStyle(BufferParameters.JOIN_MITRE);
        } else if (singleParam[1].equalsIgnoreCase(joinOptions[3])) {
          bufferParameters.setJoinStyle(BufferParameters.JOIN_BEVEL);
        } else {
          throw new IllegalArgumentException(
              String.format(
                  "%s is not a valid option. Accepted options are %s",
                  singleParam[1], Arrays.toString(joinOptions)));
        }
      }
      // Set mitre ratio limit
      else if (singleParam[0].equalsIgnoreCase(listBufferParameters[3])
          || singleParam[0].equalsIgnoreCase(listBufferParameters[4])) {
        try {
          bufferParameters.setMitreLimit(Double.parseDouble(singleParam[1]));
        } catch (NumberFormatException e) {
          throw new IllegalArgumentException(
              String.format(
                  "%1$s is not a double. Mitre limit should be a double.", singleParam[1]));
        }
        continue;
      }
      // Set side to add buffer
      else if (singleParam[0].equalsIgnoreCase(listBufferParameters[5])) {
        if (singleParam[1].equalsIgnoreCase(sideOptions[0])) {
          // Default value is 'both'
          continue;
        } else if (singleParam[1].equalsIgnoreCase(sideOptions[1])
            || singleParam[1].equalsIgnoreCase(sideOptions[2])) {
          bufferParameters.setSingleSided(true);

          // Specifying 'left' or 'right' defaults to square end cap style when side is specified
          if (!endCapSpecified) {
            bufferParameters.setEndCapStyle(BufferParameters.CAP_SQUARE);
          }
        } else {
          throw new IllegalArgumentException(
              String.format(
                  "%s is not a valid option. Accepted options are %s ",
                  singleParam[1], Arrays.toString(sideOptions)));
        }
      }
      // everything else
      else {
        throw new IllegalArgumentException(
            String.format(
                "%s is not a valid style parameter. Accepted style parameters are %s.",
                singleParam[0], Arrays.toString(listBufferParameters)));
      }
    }
    return bufferParameters;
  }

  @PassEmpty
  public static Geometry offsetCurve(Geometry geometry, double distance) {
    return offsetCurve(geometry, distance, BufferParameters.DEFAULT_QUADRANT_SEGMENTS);
  }

  @NullOnEmpty
  public static Geometry offsetCurve(Geometry geometry, double distance, int quadrantSegments) {
    BufferParameters bufferParameters = new BufferParameters();
    bufferParameters.setQuadrantSegments(quadrantSegments);
    OffsetCurve oc = new OffsetCurve(geometry, distance, bufferParameters);
    return oc.getCurve();
  }

  @PassEmpty
  public static int bestSRID(Geometry geometry) throws IllegalArgumentException {
    // Check envelope
    Envelope envelope = geometry.getEnvelopeInternal();
    if (envelope.isNull()) return Spheroid.EPSG_WORLD_MERCATOR; // Fallback EPSG

    // A geometry on both sides of the date line has an envelope that runs from about -180 to 180,
    // whether one of its segments crosses the date line or its parts lie on either side of it.
    // Use the envelope with longitudes from 0 to 360 when that one is narrower.
    if (envelope.getWidth() > 180) {
      Envelope shifted = shiftLongitude(geometry.copy()).getEnvelopeInternal();
      if (shifted.getWidth() < envelope.getWidth()) {
        envelope = shifted;
      }
    }

    // Calculate the center of the envelope
    double centerX = (envelope.getMinX() + envelope.getMaxX()) / 2.0; // centroid.getX();
    double centerY = (envelope.getMinY() + envelope.getMaxY()) / 2.0; // centroid.getY();

    // Calculate angular width and height. The geodesic between the west and east edges takes the
    // shorter way round, so it cannot measure an envelope wider than half the globe.
    Double xwidth =
        envelope.getWidth() > 180 ? envelope.getWidth() : Spheroid.angularWidth(envelope);
    Double ywidth = Spheroid.angularHeight(envelope);
    if (xwidth.isNaN() | ywidth.isNaN()) {
      throw new IllegalArgumentException(
          "Only lon/lat coordinate systems are supported by ST_BestSRID");
    }

    // Prioritize polar regions for Lambert Azimuthal Equal Area projection
    if (centerY >= 70.0 && ywidth < 45.0) return Spheroid.EPSG_NORTH_LAMBERT;
    if (centerY <= -70.0 && ywidth < 45.0) return Spheroid.EPSG_SOUTH_LAMBERT;

    // Check for UTM zones
    if (xwidth < 6.0) {
      int zone;
      if (centerX == -180.0 || centerX == 180.0) {
        zone = 59; // UTM zone 60
      } else {
        zone = (int) Math.floor((centerX + 180.0) / 6.0);
        zone = (zone > 59) ? zone - 60 : zone;
      }
      return (centerY < 0.0)
          ? Spheroid.EPSG_SOUTH_UTM_START + zone
          : Spheroid.EPSG_NORTH_UTM_START + zone;
    }

    // Default fallback to Mercator projection
    return Spheroid.EPSG_WORLD_MERCATOR;
  }

  /**
   * Corrects the longitudes of a geometry to be within the -180 to 180 range. This method modifies
   * the original geometry.
   *
   * @param geometry The geometry to be corrected.
   */
  @PassEmpty
  public static void normalizeLongitude(Geometry geometry) {
    if (geometry == null || geometry.isEmpty()) {
      return;
    }

    geometry.apply(
        new CoordinateSequenceFilter() {
          @Override
          public void filter(CoordinateSequence seq, int i) {
            double x = seq.getX(i);
            // Normalize the longitude to be within -180 to 180 range
            while (x > 180) x -= 360;
            while (x < -180) x += 360;
            seq.setOrdinate(i, CoordinateSequence.X, x);
          }

          @Override
          public boolean isDone() {
            return false; // Continue processing until all coordinates are processed
          }

          @Override
          public boolean isGeometryChanged() {
            return true; // The geometry is changed as we are modifying the coordinates
          }
        });

    geometry.geometryChanged(); // Notify the geometry that its coordinates have been changed
  }

  /**
   * Checks if a geometry crosses the International Date Line.
   *
   * @param geometry The geometry to check.
   * @return True if the geometry crosses the Date Line, false otherwise.
   */
  @PassEmpty
  public static boolean crossesDateLine(Geometry geometry) {
    if (geometry == null
        || geometry.isEmpty()
        || geometry.getEnvelopeInternal().getWidth() <= 180) {
      return false;
    }

    CoordinateSequenceFilter filter =
        new CoordinateSequenceFilter() {
          private double previous;
          private boolean crossesDateLine = false;

          @Override
          public void filter(CoordinateSequence seq, int i) {
            double current = seq.getX(i);
            if (i != 0 && Math.abs(current - previous) > 180) {
              crossesDateLine = true;
            }
            previous = current;
          }

          @Override
          public boolean isDone() {
            return crossesDateLine;
          }

          @Override
          public boolean isGeometryChanged() {
            return false;
          }
        };

    geometry.apply(filter);
    return filter.isDone();
  }

  @PassEmpty
  public static Geometry shiftLongitude(Geometry geometry) {
    geometry.apply(
        new CoordinateSequenceFilter() {
          @Override
          public void filter(CoordinateSequence seq, int i) {
            double newX = seq.getX(i);
            if (newX < 0) {
              newX += 360;
            } else if (newX > 180) {
              newX -= 360;
            }
            seq.setOrdinate(i, CoordinateSequence.X, newX);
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
    return geometry;
  }

  @PassEmpty
  public static Geometry envelope(Geometry geometry) {
    if (geometry.isEmpty()) {
      return geometry;
    }
    return geometry.getEnvelope();
  }

  @PassEmpty
  public static Box2D box2D(Geometry geometry) {
    return Box2D.fromGeometry(geometry);
  }

  @PassEmpty
  public static Box3D box3D(Geometry geometry) {
    return Box3D.fromGeometry(geometry);
  }

  @NullOnEmpty
  public static Double distance(Geometry left, Geometry right) {
    return left.distance(right);
  }

  @NullOnEmpty
  public static Double distance3d(Geometry left, Geometry right) {
    return new Distance3DOp(
            GeomUtils.withoutEmptyComponents(left), GeomUtils.withoutEmptyComponents(right))
        .distance();
  }

  @PassEmpty
  public static double baseLength(Geometry geometry) {
    return geometry.getLength();
  }

  @PassEmpty
  public static double length(Geometry geometry) {
    String geomType = geometry.getGeometryType();
    if (geomType.equalsIgnoreCase(Geometry.TYPENAME_LINESTRING)
        || geomType.equalsIgnoreCase(Geometry.TYPENAME_POINT)
        || geomType.equalsIgnoreCase(Geometry.TYPENAME_MULTIPOINT)
        || geomType.equalsIgnoreCase(Geometry.TYPENAME_MULTILINESTRING)) {
      return baseLength(geometry);
    } else if (geomType.equalsIgnoreCase(Geometry.TYPENAME_GEOMETRYCOLLECTION)) {
      double length = 0;
      for (int i = 0; i < geometry.getNumGeometries(); i++) {
        length += length(geometry.getGeometryN(i));
      }
      return length;
    } else {
      return 0;
    }
  }

  @PassEmpty
  public static Geometry normalize(Geometry geometry) {
    geometry.normalize();
    return geometry;
  }

  @PassEmpty
  public static Double x(Geometry geometry) {
    return pointOrdinate(geometry, Ordinate.X);
  }

  @PassEmpty
  public static Double y(Geometry geometry) {
    return pointOrdinate(geometry, Ordinate.Y);
  }

  @PassEmpty
  public static Double z(Geometry geometry) {
    return pointOrdinate(geometry, Ordinate.Z);
  }

  @PassEmpty
  public static Double m(Geometry geom) {
    return pointOrdinate(geom, Ordinate.M);
  }

  @NullOnEmpty
  private static Double pointOrdinate(Geometry geometry, Ordinate ordinate) {
    if (!(geometry instanceof Point)) return null;
    CoordinateSequence sequence = ((Point) geometry).getCoordinateSequence();
    switch (ordinate) {
      case X:
        return sequence.getX(0);
      case Y:
        return sequence.getY(0);
      case Z:
        // JTS also stores XY points in XYZ sequences padded with NaN. Use the same
        // declared layout as the serializer to distinguish padding from an explicit NaN.
        return GeometrySerializer.getCoordinateType(geometry).hasZ ? sequence.getZ(0) : null;
      case M:
        return sequence.hasM() ? sequence.getM(0) : null;
      default:
        throw new IllegalArgumentException("Unsupported ordinate: " + ordinate);
    }
  }

  @NullOnEmpty
  public static Double mMin(Geometry geometry) {
    Coordinate[] points = geometry.getCoordinates();
    double min = Double.MAX_VALUE;
    for (int i = 0; i < points.length; i++) {
      if (Double.isNaN(points[i].getM())) continue;
      min = Math.min(points[i].getM(), min);
    }
    return min == Double.MAX_VALUE ? null : min;
  }

  @NullOnEmpty
  public static Double mMax(Geometry geometry) {
    Coordinate[] points = geometry.getCoordinates();
    double max = -Double.MAX_VALUE;
    for (int i = 0; i < points.length; i++) {
      if (Double.isNaN(points[i].getM())) continue;
      max = Math.max(points[i].getM(), max);
    }
    return max == -Double.MAX_VALUE ? null : max;
  }

  @NullOnEmpty
  public static Double xMin(Geometry geometry) {
    Coordinate[] points = geometry.getCoordinates();
    double min = Double.MAX_VALUE;
    for (int i = 0; i < points.length; i++) {
      min = Math.min(points[i].getX(), min);
    }
    return min == Double.MAX_VALUE ? null : min;
  }

  public static Double xMin(Box2D box) {
    return box == null ? null : box.getXMin();
  }

  public static Double xMin(Box3D box) {
    return box == null ? null : box.getXMin();
  }

  @NullOnEmpty
  public static Double xMax(Geometry geometry) {
    Coordinate[] points = geometry.getCoordinates();
    double max = -Double.MAX_VALUE;
    for (int i = 0; i < points.length; i++) {
      max = Math.max(points[i].getX(), max);
    }
    return max == -Double.MAX_VALUE ? null : max;
  }

  public static Double xMax(Box2D box) {
    return box == null ? null : box.getXMax();
  }

  public static Double xMax(Box3D box) {
    return box == null ? null : box.getXMax();
  }

  @NullOnEmpty
  public static Double yMin(Geometry geometry) {
    Coordinate[] points = geometry.getCoordinates();
    double min = Double.MAX_VALUE;
    for (int i = 0; i < points.length; i++) {
      min = Math.min(points[i].getY(), min);
    }
    return min == Double.MAX_VALUE ? null : min;
  }

  public static Double yMin(Box2D box) {
    return box == null ? null : box.getYMin();
  }

  public static Double yMin(Box3D box) {
    return box == null ? null : box.getYMin();
  }

  @NullOnEmpty
  public static Double yMax(Geometry geometry) {
    Coordinate[] points = geometry.getCoordinates();
    double max = -Double.MAX_VALUE;
    for (int i = 0; i < points.length; i++) {
      max = Math.max(points[i].getY(), max);
    }
    return max == -Double.MAX_VALUE ? null : max;
  }

  public static Double yMax(Box2D box) {
    return box == null ? null : box.getYMax();
  }

  public static Double yMax(Box3D box) {
    return box == null ? null : box.getYMax();
  }

  @NullOnEmpty
  public static Double zMax(Geometry geometry) {
    Coordinate[] points = geometry.getCoordinates();
    double max = -Double.MAX_VALUE;
    for (int i = 0; i < points.length; i++) {
      if (Double.isNaN(points[i].getZ())) continue;
      max = Math.max(points[i].getZ(), max);
    }
    return max == -Double.MAX_VALUE ? null : max;
  }

  public static Double zMax(Box3D box) {
    return box == null ? null : box.getZMax();
  }

  @NullOnEmpty
  public static Double zMin(Geometry geometry) {
    Coordinate[] points = geometry.getCoordinates();
    double min = Double.MAX_VALUE;
    for (int i = 0; i < points.length; i++) {
      if (Double.isNaN(points[i].getZ())) continue;
      min = Math.min(points[i].getZ(), min);
    }
    return min == Double.MAX_VALUE ? null : min;
  }

  public static Double zMin(Box3D box) {
    return box == null ? null : box.getZMin();
  }

  @PassEmpty
  public static boolean hasM(Geometry geom) {
    Coordinate coord = geom.getCoordinate();
    return coord != null && !Double.isNaN(coord.getM());
  }

  @PassEmpty
  public static boolean hasZ(Geometry geom) {
    Coordinate coord = geom.getCoordinate();
    return coord != null && !Double.isNaN(coord.getZ());
  }

  @PassEmpty
  public static Geometry flipCoordinates(Geometry geometry) {
    GeomUtils.flipCoordinates(geometry);
    return geometry;
  }

  @PassEmpty
  public static String geohash(Geometry geometry, int precision) {
    return GeometryGeoHashEncoder.calculate(geometry, precision);
  }

  /**
   * Returns the 8 neighbors of the given geohash in the order: [N, NE, E, SE, S, SW, W, NW].
   *
   * @param geohash a geohash string (1-12 characters, lowercase base32)
   * @return an array of 8 neighbor geohash strings, or null if the input is null or empty
   * @throws IllegalArgumentException if the geohash exceeds 12 characters
   */
  public static String[] geohashNeighbors(String geohash) {
    return GeoHashNeighbor.getNeighbors(geohash);
  }

  /**
   * Returns a single neighbor of the given geohash in the specified direction.
   *
   * <p>Accepted direction values (case-insensitive): {@code "N"}, {@code "NE"}, {@code "E"}, {@code
   * "SE"}, {@code "S"}, {@code "SW"}, {@code "W"}, {@code "NW"}.
   *
   * @param geohash a geohash string (1-12 characters, lowercase base32)
   * @param direction the compass direction of the desired neighbor
   * @return the neighbor geohash string, or null if either input is null or empty
   * @throws IllegalArgumentException if the geohash exceeds 12 characters or the direction is
   *     invalid
   */
  public static String geohashNeighbor(String geohash, String direction) {
    return GeoHashNeighbor.getNeighbor(geohash, direction);
  }

  @PassEmpty
  public static Geometry pointOnSurface(Geometry geometry) {
    return GeomUtils.getInteriorPoint(geometry);
  }

  @PassEmpty
  public static Geometry reverse(Geometry geometry) {
    return geometry.reverse();
  }

  /**
   * Returns the 1-based nth geometry of a collection (PostGIS semantics). A non-collection is its
   * own first geometry; an index outside 1..N returns null.
   */
  @PassEmpty
  public static Geometry geometryN(Geometry geometry, int n) {
    if (n >= 1 && n <= geometry.getNumGeometries()) {
      Geometry subGeom = geometry.getGeometryN(n - 1);
      if (subGeom.getSRID() == geometry.getSRID()) {
        return subGeom;
      }
      return setSRID(subGeom, geometry.getSRID());
    }
    return null;
  }

  /**
   * Returns the 1-based nth interior ring of a polygon (PostGIS semantics). An index outside 1..N
   * returns null.
   */
  @PassEmpty
  public static Geometry interiorRingN(Geometry geometry, int n) {
    if (geometry instanceof Polygon) {
      Polygon polygon = (Polygon) geometry;
      if (n >= 1 && n <= polygon.getNumInteriorRing()) {
        Geometry interiorRing = polygon.getInteriorRingN(n - 1);
        if (interiorRing instanceof LinearRing) {
          interiorRing = polygon.getFactory().createLineString(interiorRing.getCoordinates());
        }
        return interiorRing;
      }
    }
    return null;
  }

  @PassEmpty
  public static Geometry pointN(Geometry geometry, int n) {
    if (!(geometry instanceof LineString)) {
      return null;
    }
    return GeomUtils.getNthPoint((LineString) geometry, n);
  }

  @PassEmpty
  public static Geometry exteriorRing(Geometry geometry) {
    Geometry ring = GeomUtils.getExteriorRing(geometry);
    if (ring instanceof LinearRing) {
      ring = geometry.getFactory().createLineString(ring.getCoordinates());
    }
    return ring;
  }

  @PassEmpty
  public static String asEWKT(Geometry geometry) {
    return GeomUtils.getEWKT(geometry);
  }

  public static String asEWKT(Geography geography) {
    return asEWKT(geography);
  }

  @PassEmpty
  public static String asWKT(Geometry geometry) {
    return GeomUtils.getWKT(geometry);
  }

  /**
   * PostGIS-format text for a Box2D: {@code BOX(x1 y1, x2 y2)}. NULL on null input.
   *
   * <p>Values are emitted exactly as stored on the Box2D — this method does not normalize the
   * corners. Sedona's Box2D allows {@code xmin > xmax} (or {@code ymin > ymax}); that ordering is
   * reserved for a future antimeridian-wraparound semantics on geography bboxes (cf. sedona-db's
   * {@code WraparoundInterval}). The text faithfully reflects what {@code ST_XMin} / {@code
   * ST_XMax} / etc. would return.
   *
   * <p>Not WKT (WKT has no {@code BOX} type), so this lives outside the {@code asWKT} family to
   * keep that API a true geometry serializer.
   */
  public static String box2dAsText(Box2D box) {
    if (box == null) {
      return null;
    }
    return "BOX("
        + box.getXMin()
        + " "
        + box.getYMin()
        + ", "
        + box.getXMax()
        + " "
        + box.getYMax()
        + ")";
  }

  /**
   * PostGIS-format text for a Box3D: {@code BOX3D(xmin ymin zmin, xmax ymax zmax)}. NULL on null
   * input.
   *
   * <p>Values are emitted exactly as stored on the Box3D — this method does not normalize the
   * corners. Sedona's Box3D allows inverted bounds (e.g. {@code xmin > xmax}); that ordering is
   * reserved for the same future antimeridian-wraparound semantics noted on {@link
   * #box2dAsText(Box2D)}. The text faithfully reflects what {@code ST_XMin} / {@code ST_XMax} /
   * etc. would return.
   *
   * <p>Not WKT (WKT has no {@code BOX3D} type), so like {@link #box2dAsText(Box2D)} this lives
   * outside the {@code asWKT} family to keep that API a true geometry serializer.
   */
  public static String box3dAsText(Box3D box) {
    if (box == null) {
      return null;
    }
    return "BOX3D("
        + box.getXMin()
        + " "
        + box.getYMin()
        + " "
        + box.getZMin()
        + ", "
        + box.getXMax()
        + " "
        + box.getYMax()
        + " "
        + box.getZMax()
        + ")";
  }

  @PassEmpty
  public static byte[] asEWKB(Geometry geometry) {
    return GeomUtils.getEWKB(geometry);
  }

  public static byte[] asEWKB(Geography geography) {
    return asEWKB(geography);
  }

  @PassEmpty
  public static String asHexEWKB(Geometry geom, String endian) {
    if (endian.equalsIgnoreCase("NDR")) {
      return GeomUtils.getHexEWKB(geom, ByteOrderValues.LITTLE_ENDIAN);
    } else if (endian.equalsIgnoreCase("XDR")) {
      return GeomUtils.getHexEWKB(geom, ByteOrderValues.BIG_ENDIAN);
    }
    throw new IllegalArgumentException(
        "You must select either NDR (little-endian) or XDR (big-endian) as the endian format.");
  }

  @PassEmpty
  public static String asHexEWKB(Geometry geom) {
    return asHexEWKB(geom, "NDR");
  }

  @PassEmpty
  public static byte[] asWKB(Geometry geometry) {
    return GeomUtils.getWKB(geometry);
  }

  @PassEmpty
  public static String asGeoJson(Geometry geometry) {
    return asGeoJson(geometry, "simple");
  }

  @PassEmpty
  public static String asGeoJson(Geometry geometry, String type) {
    if (geometry == null) {
      return null;
    }

    GeoJSONWriter writer = new GeoJSONWriter();
    org.wololo.geojson.Geometry geoJson = writer.write(geometry);

    switch (type.toLowerCase()) {
      case "simple":
        return geoJson.toString();

      case "feature":
        Map<String, Object> properties = new HashMap<>();
        Feature feature = new Feature(geoJson, properties);
        return feature.toString();

      case "featurecollection":
        List<Feature> features = new ArrayList<>();
        features.add(new Feature(geoJson, new HashMap<>()));
        FeatureCollection featureCollection =
            new FeatureCollection(features.toArray(new Feature[0]));
        return featureCollection.toString();

      default:
        throw new IllegalArgumentException(
            "Unknown type: "
                + type
                + ". Valid types are: 'simple', 'feature', 'featurecollection'.");
    }
  }

  @PassEmpty
  public static int nPoints(Geometry geometry) {
    return geometry.getNumPoints();
  }

  @PassEmpty
  public static int nDims(Geometry geometry) {
    int count_dimension = 0;
    Coordinate geom = geometry.getCoordinate();
    if (geom == null) {
      // Empty geometries have no coordinate to inspect; report them as 2D like PostGIS does.
      return 2;
    }
    Double x_cord = geom.getX();
    Double y_cord = geom.getY();
    Double z_cord = geom.getZ();
    Double m_cord = geom.getM();
    if (!Double.isNaN(x_cord)) count_dimension++;
    if (!Double.isNaN(y_cord)) count_dimension++;
    if (!Double.isNaN(z_cord)) count_dimension++;
    if (!Double.isNaN(m_cord)) count_dimension++;
    return count_dimension;
  }

  @PassEmpty
  public static int numGeometries(Geometry geometry) {
    return geometry.getNumGeometries();
  }

  @PassEmpty
  public static Integer numInteriorRings(Geometry geometry) {
    if (geometry instanceof Polygon) {
      return ((Polygon) geometry).getNumInteriorRing();
    }
    return null;
  }

  @NullOnEmpty
  public static String asGML(Geometry geometry) {
    return new GMLWriter().write(withoutEmptyPoints(geometry));
  }

  @NullOnEmpty
  public static String asKML(Geometry geometry) {
    return new KMLWriter().write(withoutEmptyPoints(geometry));
  }

  /**
   * Leaves out the empty points of a collection. The JTS GML and KML writers throw a
   * NullPointerException for an empty point, as it has no coordinates to write.
   */
  private static Geometry withoutEmptyPoints(Geometry geometry) {
    if (!(geometry instanceof MultiPoint) && geometry.getClass() != GeometryCollection.class) {
      return geometry;
    }
    List<Geometry> parts = new ArrayList<>();
    for (int i = 0; i < geometry.getNumGeometries(); i++) {
      Geometry part = geometry.getGeometryN(i);
      if (!(part instanceof Point && part.isEmpty())) {
        parts.add(withoutEmptyPoints(part));
      }
    }
    GeometryFactory factory = geometry.getFactory();
    if (geometry instanceof MultiPoint) {
      return factory.createMultiPoint(parts.toArray(new Point[0]));
    }
    return factory.createGeometryCollection(parts.toArray(new Geometry[0]));
  }

  @PassEmpty
  public static Geometry force2D(Geometry geometry) {
    return GeometryForce2DTransformer.transform2D(geometry);
  }

  @PassEmpty
  public static boolean isEmpty(Geometry geometry) {
    return geometry.isEmpty();
  }

  @PassEmpty
  public static Geometry buildArea(Geometry geometry) {
    return GeomUtils.buildArea(geometry);
  }

  @PassEmpty
  public static Geometry setSRID(Geometry geometry, int srid) {
    if (geometry == null) {
      return null;
    }
    GeometryFactory factory =
        new GeometryFactory(
            geometry.getPrecisionModel(),
            srid,
            geometry.getFactory().getCoordinateSequenceFactory());
    return GeometryCopier.copy(geometry, factory);
  }

  @PassEmpty
  public static int getSRID(Geometry geometry) {
    if (geometry == null) {
      return 0;
    }
    return geometry.getSRID();
  }

  @PassEmpty
  public static boolean isClosed(Geometry geometry) {
    // As in PostGIS: an empty geometry is not closed, a multi-geometry or collection is closed
    // when every member is (so an empty member makes it not closed), and line ends and polygon
    // rings must also match in Z when the geometry has Z.
    if (geometry == null) {
      return false;
    }
    // Collections are handled before isEmpty(), which would walk the members again at every
    // level of nesting. This visits each member at most once and stops at the first one that is
    // not closed.
    if (geometry instanceof GeometryCollection) {
      int numGeometries = geometry.getNumGeometries();
      if (numGeometries == 0) {
        return false;
      }
      for (int i = 0; i < numGeometries; i++) {
        if (!isClosed(geometry.getGeometryN(i))) {
          return false;
        }
      }
      return true;
    }
    if (geometry.isEmpty()) {
      return false;
    }
    if (geometry instanceof LineString) {
      return endsMatch((LineString) geometry);
    }
    if (geometry instanceof Polygon) {
      Polygon polygon = (Polygon) geometry;
      if (!endsMatch(polygon.getExteriorRing())) {
        return false;
      }
      for (int i = 0; i < polygon.getNumInteriorRing(); i++) {
        if (!endsMatch(polygon.getInteriorRingN(i))) {
          return false;
        }
      }
      return true;
    }
    // Points and circles
    return true;
  }

  /**
   * Whether a line ends where it starts. Unlike {@link LineString#isClosed()}, which compares X and
   * Y only, this also compares Z when the coordinates have it. M is not compared.
   */
  private static boolean endsMatch(LineString line) {
    if (line.isEmpty()) {
      return false;
    }
    return line.getCoordinateN(0).equals3D(line.getCoordinateN(line.getNumPoints() - 1));
  }

  @PassEmpty
  public static boolean isRing(Geometry geometry) {
    return geometry instanceof LineString
        && ((LineString) geometry).isClosed()
        && geometry.isSimple();
  }

  @PassEmpty
  public static boolean isLineStringCCW(Geometry geometry) {
    return geometry instanceof LineString
        && geometry.getNumPoints() >= 4
        && Orientation.isCCW(((LineString) geometry).getCoordinateSequence());
  }

  @PassEmpty
  public static boolean isSimple(Geometry geometry) {
    return new IsSimpleOp(geometry).isSimple();
  }

  @PassEmpty
  public static boolean isValid(Geometry geometry) {
    return isValid(geometry, OGC_SFS_VALIDITY);
  }

  @PassEmpty
  public static boolean isValid(Geometry geom, int flag) {
    IsValidOp isValidOp = new IsValidOp(geom);

    // Set the validity model based on flags
    if (flag == ESRI_VALIDITY) {
      isValidOp.setSelfTouchingRingFormingHoleValid(true);
    } else {
      isValidOp.setSelfTouchingRingFormingHoleValid(false);
    }

    try {
      return isValidOp.isValid();
    } catch (RuntimeException e) {
      // JTS throws on some inputs instead of reporting them invalid, e.g. coordinates near
      // Double.MAX_VALUE that overflow its orientation test. A geometry that cannot be validated
      // is not valid, and one bad row must not fail the query. isValidReason and isValidDetail
      // report the error.
      log.debug("Geometry validation failed, reporting the geometry as invalid", e);
      return false;
    }
  }

  @PassEmpty
  public static boolean isValidTrajectory(Geometry geom) {
    if (!(geom.getClass().getSimpleName().equals("LineString"))) {
      return false;
    }

    if (!Functions.hasM(geom)) {
      return false;
    }

    double measure = -1 * Double.MAX_VALUE;
    Coordinate[] coordinates = geom.getCoordinates();
    for (int i = 0; i < geom.getNumPoints(); i++) {
      if (coordinates[i].getM() <= measure) {
        return false;
      }
      measure = coordinates[i].getM();
    }
    return true;
  }

  @PassEmpty
  public static Geometry addPoint(Geometry linestring, Geometry point) {
    return addPoint(linestring, point, -1);
  }

  @NullOnEmpty
  public static Geometry addPoint(Geometry linestring, Geometry point, int position) {
    if (linestring instanceof LineString && point instanceof Point) {
      List<Coordinate> coordinates = new ArrayList<>(Arrays.asList(linestring.getCoordinates()));
      if (-1 <= position && position <= coordinates.size()) {
        if (position < 0) {
          coordinates.add(point.getCoordinate());
        } else {
          coordinates.add(position, point.getCoordinate());
        }
        return linestring.getFactory().createLineString(coordinates.toArray(new Coordinate[0]));
      }
    }
    return null;
  }

  @PassEmpty
  public static Geometry removePoint(Geometry linestring) {
    if (linestring != null) {
      return removePoint(linestring, -1);
    }
    return null;
  }

  @PassEmpty
  public static Geometry removePoint(Geometry linestring, int position) {
    if (linestring instanceof LineString) {
      List<Coordinate> coordinates = new ArrayList<>(Arrays.asList(linestring.getCoordinates()));
      if (2 < coordinates.size() && position < coordinates.size()) {
        if (position == -1) {
          position = coordinates.size() - 1;
        }
        coordinates.remove(position);
        return linestring.getFactory().createLineString(coordinates.toArray(new Coordinate[0]));
      }
    }
    return null;
  }

  @PassEmpty
  public static Geometry removeRepeatedPoints(Geometry geom, double tolerance) {
    return GeometryDuplicateCoordinateRemover.process(geom, tolerance);
  }

  @PassEmpty
  public static Geometry removeRepeatedPoints(Geometry geom) {
    return removeRepeatedPoints(geom, 0);
  }

  @NullOnEmpty
  public static Geometry setPoint(Geometry linestring, int position, Geometry point) {
    if (linestring instanceof LineString) {
      List<Coordinate> coordinates = new ArrayList<>(Arrays.asList(linestring.getCoordinates()));
      if (-coordinates.size() <= position && position < coordinates.size()) {
        if (position < 0) {
          coordinates.set(coordinates.size() + position, point.getCoordinate());
        } else {
          coordinates.set(position, point.getCoordinate());
        }
        return linestring.getFactory().createLineString(coordinates.toArray(new Coordinate[0]));
      }
    }
    return null;
  }

  @PassEmpty
  public static Geometry lineFromMultiPoint(Geometry geometry) {
    if (!(geometry instanceof MultiPoint)) {
      return null;
    }
    List<Coordinate> coordinates = new ArrayList<>();
    for (Coordinate c : geometry.getCoordinates()) {
      coordinates.add(c);
    }
    return geometry.getFactory().createLineString(coordinates.toArray(new Coordinate[0]));
  }

  @PassEmpty
  public static Geometry closestPoint(Geometry left, Geometry right) {
    DistanceOp distanceOp = new DistanceOp(left, right);
    try {
      Coordinate[] closestPoints = distanceOp.nearestPoints();
      return left.getFactory().createPoint(closestPoints[0]);
    } catch (Exception e) {
      throw new IllegalArgumentException("ST_ClosestPoint doesn't support empty geometry object.");
    }
  }

  @NullOnEmpty
  public static Geometry shortestLine(Geometry left, Geometry right) {
    DistanceOp distanceOp = new DistanceOp(left, right);
    Coordinate[] closestPoints = distanceOp.nearestPoints();
    return left.getFactory().createLineString(closestPoints);
  }

  @PassEmpty
  public static Geometry delaunayTriangle(Geometry geometry) {
    return delaunayTriangle(geometry, 0.0, 0);
  }

  @PassEmpty
  public static Geometry delaunayTriangle(Geometry geometry, double tolerance) {
    return delaunayTriangle(geometry, tolerance, 0);
  }

  @PassEmpty
  public static Geometry delaunayTriangle(Geometry geometry, double tolerance, int flag) {
    DelaunayTriangulationBuilder dTBuilder = new DelaunayTriangulationBuilder();
    dTBuilder.setSites(geometry);
    dTBuilder.setTolerance(tolerance);
    if (flag == 0) {
      return dTBuilder.getTriangles(geometry.getFactory());
    } else if (flag == 1) {
      return dTBuilder.getEdges(geometry.getFactory());
    } else {
      throw new IllegalArgumentException("Select a valid flag option (0 or 1).");
    }
  }

  @PassEmpty
  public static int zmFlag(Geometry geom) {
    Coordinate coords = geom.getCoordinate();
    if (coords == null) {
      // Empty geometries have no coordinate to inspect; report them as 2D like PostGIS does.
      return 0;
    }
    boolean hasZ = !Double.isNaN(coords.getZ());
    boolean hasM = !Double.isNaN(coords.getM());
    if (hasM && hasZ) {
      // geom is 4D
      return 3;
    } else if (hasZ) {
      // geom is 3D-Z
      return 2;
    } else if (hasM) {
      // geom is 3D-M
      return 1;
    }
    // geom is 2D
    return 0;
  }

  @PassEmpty
  public static Geometry voronoiPolygons(Geometry geom, double tolerance, Geometry extendTo) {
    if (geom == null) {
      return null;
    }
    VoronoiDiagramBuilder builder = new VoronoiDiagramBuilder();
    builder.setSites(geom);
    builder.setTolerance(tolerance);
    if (extendTo != null) {
      Envelope extent = extendTo.getEnvelopeInternal();
      // A zero-area clip cannot contain a Voronoi cell. A null extent uses the default below.
      if (extent.getArea() == 0) {
        return geom.getFactory().createGeometryCollection();
      }
      builder.setClipEnvelope(extent);
    } else {
      Envelope e = geom.getEnvelopeInternal();
      e.expandBy(Math.max(e.getWidth(), e.getHeight()));
      builder.setClipEnvelope(e);
    }
    return builder.getDiagram(geom.getFactory());
  }

  @PassEmpty
  public static Geometry concaveHull(Geometry geometry, double pctConvex, boolean allowHoles) {
    ConcaveHull concave_hull = new ConcaveHull(geometry);
    concave_hull.setMaximumEdgeLengthRatio(pctConvex);
    concave_hull.setHolesAllowed(allowHoles);

    return concave_hull.getHull();
  }

  @PassEmpty
  public static Geometry convexHull(Geometry geometry) {
    return geometry.convexHull();
  }

  @PassEmpty
  public static Geometry getCentroid(Geometry geometry) {
    return geometry.getCentroid();
  }

  @PassEmpty
  public static Geometry intersection(Geometry leftGeometry, Geometry rightGeometry) {
    if (leftGeometry.getSRID() != rightGeometry.getSRID()) {
      throw new IllegalArgumentException(
          "Operation on mixed SRID geometries ("
              + leftGeometry.getSRID()
              + " != "
              + rightGeometry.getSRID()
              + ")");
    }
    boolean isIntersects = leftGeometry.intersects(rightGeometry);
    if (!isIntersects) {
      return leftGeometry.getFactory().createPolygon();
    }
    if (leftGeometry.contains(rightGeometry)) {
      return rightGeometry;
    }
    if (rightGeometry.contains(leftGeometry)) {
      return leftGeometry;
    }
    return leftGeometry.intersection(rightGeometry);
  }

  @PassEmpty
  public static Geometry sharedPaths(Geometry leftGeometry, Geometry rightGeometry) {
    return SharedPaths.compute(leftGeometry, rightGeometry);
  }

  @PassEmpty
  public static Geometry makeValid(Geometry geometry, boolean keepCollapsed) {
    GeometryFixer fixer = new GeometryFixer(geometry);
    fixer.setKeepCollapsed(keepCollapsed);
    return fixer.getResult();
  }

  @PassEmpty
  public static Geometry reducePrecision(Geometry geometry, int precisionScale) {
    GeometryPrecisionReducer precisionReduce =
        new GeometryPrecisionReducer(new PrecisionModel(Math.pow(10, precisionScale)));
    return precisionReduce.reduce(geometry);
  }

  @PassEmpty
  public static Geometry lineMerge(Geometry geometry) {
    if (geometry instanceof LineString) {
      return geometry;
    }
    if (geometry instanceof MultiLineString) {
      MultiLineString multiLineString = (MultiLineString) geometry;
      int numLineStrings = multiLineString.getNumGeometries();
      LineMerger merger = new LineMerger();
      for (int k = 0; k < numLineStrings; k++) {
        LineString line = (LineString) multiLineString.getGeometryN(k);
        merger.add(line);
      }
      if (merger.getMergedLineStrings().size() == 1) {
        // If the merger was able to join the lines, there will be only one element
        return (Geometry) merger.getMergedLineStrings().iterator().next();
      } else {
        // if the merger couldn't join the lines, it will contain the individual lines, so return
        // the input
        Object[] mergedLines = merger.getMergedLineStrings().toArray(new LineString[] {});
        multiLineString = geometry.getFactory().createMultiLineString((LineString[]) mergedLines);
        return multiLineString;
      }
    }
    return geometry.getFactory().createGeometryCollection();
  }

  @PassEmpty
  public static Geometry[] lineSegments(Geometry geometry, boolean lenient) {
    if (!(geometry instanceof LineString)) {
      if (lenient) {
        return new Geometry[] {};
      } else {
        throw new IllegalArgumentException(
            "Geometry is not a LineString. This function expects input geometry to be a LineString.");
      }
    }

    LineString line = (LineString) geometry;
    Coordinate[] coords = line.getCoordinates();
    if (coords.length == 2 || coords.length == 0) {
      return new Geometry[] {line};
    }

    GeometryFactory geometryFactory = geometry.getFactory();
    Geometry[] resultArray = new Geometry[coords.length - 1];
    for (int i = 1; i < coords.length; i++) {
      resultArray[i - 1] =
          geometryFactory.createLineString(new Coordinate[] {coords[i - 1], coords[i]});
    }

    return resultArray;
  }

  @PassEmpty
  public static Geometry[] lineSegments(Geometry geometry) {
    return lineSegments(geometry, true);
  }

  @PassEmpty
  public static Geometry minimumBoundingCircle(Geometry geometry, int quadrantSegments) {
    MinimumBoundingCircle minimumBoundingCircle = new MinimumBoundingCircle(geometry);
    Coordinate centre = minimumBoundingCircle.getCentre();
    double radius = minimumBoundingCircle.getRadius();
    Geometry circle = null;
    if (centre == null) {
      circle = geometry.getFactory().createPolygon();
    } else {
      circle = geometry.getFactory().createPoint(centre);
      if (radius != 0D) {
        circle = circle.buffer(radius, quadrantSegments);
      }
    }
    return circle;
  }

  @PassEmpty
  public static Geometry orientedEnvelope(Geometry geometry) {
    return MinimumAreaRectangle.getMinimumRectangle(geometry);
  }

  @PassEmpty
  public static InscribedCircle maximumInscribedCircle(Geometry geometry) {
    return maximumInscribedCircle(geometry, 0.0);
  }

  private static double defaultMaximumInscribedCircleTolerance(Geometry geometry) {
    Envelope envelope = geometry.getEnvelopeInternal();
    double size = Math.max(envelope.getWidth(), envelope.getHeight());
    return size / 1000.0;
  }

  @NullOnEmpty
  public static InscribedCircle maximumInscribedCircle(Geometry geometry, double tolerance) {
    if (Double.isNaN(tolerance)) {
      return null;
    }
    // JTS requires a positive tolerance. A zero value requests the same
    // geometry-dependent default used by GEOS and the one-argument overload.
    if (tolerance == 0.0) {
      tolerance = defaultMaximumInscribedCircleTolerance(geometry);
    }
    // A non-empty zero-extent geometry has no positive automatic tolerance.
    // GEOS returns the coincident center and boundary point for this case,
    // while JTS rejects a zero tolerance before evaluating the geometry.
    if (tolerance == 0.0) {
      Point point = geometry.getFactory().createPoint(geometry.getCoordinate());
      return new InscribedCircle(point, point.copy(), 0.0);
    }
    Geometry center, nearest;
    double radius;

    // All non-polygonal geometries use LargestEmptyCircle
    if (!geometry.getClass().getSimpleName().equals("Polygon")
        && !geometry.getClass().getSimpleName().equals("MultiPolygon")) {
      LargestEmptyCircle largestEmptyCircle = new LargestEmptyCircle(geometry, null, tolerance);
      center = largestEmptyCircle.getCenter();
      nearest = largestEmptyCircle.getRadiusPoint();
      radius = largestEmptyCircle.getRadiusLine().getLength();
      return new InscribedCircle(center, nearest, radius);
    }

    MaximumInscribedCircle maximumInscribedCircle = new MaximumInscribedCircle(geometry, tolerance);
    center = maximumInscribedCircle.getCenter();
    nearest = maximumInscribedCircle.getRadiusPoint();
    radius = maximumInscribedCircle.getRadiusLine().getLength();
    return new InscribedCircle(center, nearest, radius);
  }

  @PassEmpty
  public static Pair<Geometry, Double> minimumBoundingRadius(Geometry geometry) {
    MinimumBoundingCircle minimumBoundingCircle = new MinimumBoundingCircle(geometry);
    Coordinate coods = minimumBoundingCircle.getCentre();
    double radius = minimumBoundingCircle.getRadius();
    Point centre = geometry.getFactory().createPoint(coods);
    return Pair.of(centre, radius);
  }

  @PassEmpty
  public static double minimumClearance(Geometry geometry) {
    return MinimumClearance.getDistance(geometry);
  }

  @PassEmpty
  public static Geometry minimumClearanceLine(Geometry geometry) {
    return MinimumClearance.getLine(geometry);
  }

  @PassEmpty
  public static Geometry lineSubString(Geometry geom, double fromFraction, double toFraction) {
    double length = geom.getLength();
    LengthIndexedLine indexedLine = new LengthIndexedLine(GeomUtils.withoutEmptyComponents(geom));
    Geometry subLine = indexedLine.extractLine(length * fromFraction, length * toFraction);
    return subLine;
  }

  @PassEmpty
  public static Geometry lineInterpolatePoint(Geometry geom, double fraction) {
    if (geom.isEmpty()) return geom.getFactory().createPoint();
    double length = geom.getLength();
    LengthIndexedLine indexedLine = new LengthIndexedLine(GeomUtils.withoutEmptyComponents(geom));
    Coordinate interPoint = indexedLine.extractPoint(length * fraction);
    return geom.getFactory().createPoint(interPoint);
  }

  @PassEmpty
  public static double perimeter(Geometry geometry, boolean use_spheroid, boolean lenient) {
    if (use_spheroid && geometry.getSRID() != 4326) {
      if (!lenient) {
        throw new IllegalArgumentException(
            "For spheroidal perimeter calculations, the input geometry must be in the WGS84 CRS (SRID 4326).");
      }
    }

    String geomType = geometry.getGeometryType();
    if (geomType.equalsIgnoreCase(Geometry.TYPENAME_POLYGON)) {
      return calculateLength(geometry, use_spheroid);
    } else if (geomType.equalsIgnoreCase(Geometry.TYPENAME_MULTIPOLYGON)) {
      return calculateLength(geometry, use_spheroid);
    } else if (geomType.equalsIgnoreCase(Geometry.TYPENAME_GEOMETRYCOLLECTION)) {
      double perimeter = 0;
      for (int i = 0; i < geometry.getNumGeometries(); i++) {
        perimeter += perimeter(geometry.getGeometryN(i), use_spheroid, lenient);
      }
      return perimeter;
    } else {
      return 0;
    }
  }

  private static double calculateLength(Geometry geometry, boolean use_spheroid) {
    if (use_spheroid) {
      return Spheroid.baseLength(geometry);
    } else {
      return baseLength(geometry);
    }
  }

  @PassEmpty
  public static double perimeter(Geometry geometry, boolean use_spheroid) {
    return perimeter(geometry, use_spheroid, true);
  }

  @PassEmpty
  public static double perimeter(Geometry geometry) {
    return perimeter(geometry, false);
  }

  /**
   * Forces a Polygon/MultiPolygon to use clockwise orientation for the exterior ring and a
   * counter-clockwise for the interior ring(s). Polygonal members inside GeometryCollections are
   * transformed recursively.
   *
   * @param geom
   * @return the geometry with polygonal components oriented clockwise
   */
  @PassEmpty
  public static Geometry forcePolygonCW(Geometry geom) {
    if (geom == null || geom.isEmpty()) {
      return geom;
    }

    if (isPlainGeometryCollection(geom)) {
      return forcePolygonOrientationInCollection((GeometryCollection) geom, true);
    }

    if (isPolygonCW(geom)) {
      return geom;
    }

    if (geom instanceof Polygon) {
      return transformCW((Polygon) geom);

    } else if (geom instanceof MultiPolygon) {
      List<Polygon> polygons = new ArrayList<>();
      for (int i = 0; i < geom.getNumGeometries(); i++) {
        Polygon polygon = (Polygon) geom.getGeometryN(i);
        polygons.add((Polygon) transformCW(polygon));
      }

      return geom.getFactory().createMultiPolygon(polygons.toArray(new Polygon[0]));
    }
    // Non-polygonal geometries are returned unchanged
    return geom;
  }

  private static Geometry transformCW(Polygon polygon) {
    LinearRing exteriorRing = polygon.getExteriorRing();
    LinearRing exteriorRingEnforced = transformCW(exteriorRing, true);

    List<LinearRing> interiorRings = new ArrayList<>();
    for (int i = 0; i < polygon.getNumInteriorRing(); i++) {
      interiorRings.add(transformCW(polygon.getInteriorRingN(i), false));
    }

    return polygon
        .getFactory()
        .createPolygon(exteriorRingEnforced, interiorRings.toArray(new LinearRing[0]));
  }

  private static LinearRing transformCW(LinearRing ring, boolean isExteriorRing) {
    boolean isRingClockwise = !Orientation.isCCW(ring.getCoordinateSequence());

    LinearRing enforcedRing;
    if (isExteriorRing) {
      enforcedRing = isRingClockwise ? (LinearRing) ring.copy() : ring.reverse();
    } else {
      enforcedRing = isRingClockwise ? ring.reverse() : (LinearRing) ring.copy();
    }
    return enforcedRing;
  }

  /**
   * Recursively inspects the polygonal components of the input (Polygon, MultiPolygon, or any
   * nested GeometryCollection), and returns true if every one of them has a clockwise exterior ring
   * and counter-clockwise interior ring(s). Non-polygonal components (points, line strings) are
   * ignored. Inputs with no polygonal components at all, including points, line strings, and empty
   * geometry collections, vacuously return true, matching PostGIS semantics. Empty Polygon and
   * MultiPolygon inputs also return true because they contain no rings with the opposite
   * orientation.
   *
   * @param geom any geometry
   * @return
   */
  @PassEmpty
  public static boolean isPolygonCW(Geometry geom) {
    if (geom == null) {
      return false;
    }
    return allPolygonalComponentsMatchOrientation(geom, Functions::checkIfPolygonCW);
  }

  private static boolean checkIfPolygonCW(Polygon geom) {
    if (geom.isEmpty()) {
      return true;
    }

    LinearRing exteriorRing = geom.getExteriorRing();
    boolean isExteriorRingCW = !Orientation.isCCW(exteriorRing.getCoordinateSequence());

    if (geom.getNumInteriorRing() == 0) {
      return isExteriorRingCW;
    }

    boolean isInteriorRingCW = Orientation.isCCW(geom.getInteriorRingN(0).getCoordinateSequence());
    for (int i = 1; i < geom.getNumInteriorRing(); i++) {
      isInteriorRingCW =
          isInteriorRingCW && Orientation.isCCW(geom.getInteriorRingN(i).getCoordinateSequence());
    }

    return isExteriorRingCW && isInteriorRingCW;
  }

  /**
   * Recursively walks a geometry's polygonal components (Polygon, MultiPolygon, or any nested
   * GeometryCollection) and returns true only if every one of them satisfies {@code
   * ringOrientationCheck}. Non-polygonal components (points, line strings) are ignored, and inputs
   * with no polygonal components at all vacuously return true.
   */
  private static boolean allPolygonalComponentsMatchOrientation(
      Geometry geom, Predicate<Polygon> ringOrientationCheck) {
    if (geom instanceof Polygon) {
      return ringOrientationCheck.test((Polygon) geom);
    } else if (geom instanceof GeometryCollection) {
      GeometryCollection collection = (GeometryCollection) geom;
      for (int i = 0; i < collection.getNumGeometries(); i++) {
        if (!allPolygonalComponentsMatchOrientation(
            collection.getGeometryN(i), ringOrientationCheck)) {
          return false;
        }
      }
      return true;
    }
    // No polygonal component to violate the orientation for remaining geometry types
    return true;
  }

  @PassEmpty
  public static Geometry triangulatePolygon(Geometry geom) {
    // JTS's triangulator fails on an empty polygon (NegativeArraySizeException): leave those out
    List<Polygon> polygons = new ArrayList<>();
    PolygonExtracter.getPolygons(geom, polygons);
    polygons.removeIf(Polygon::isEmpty);
    // pass on only the polygons, so JTS doesn't go through a mixed collection again
    return ConstrainedDelaunayTriangulator.triangulate(
        geom.getFactory().createMultiPolygon(polygons.toArray(new Polygon[0])));
  }

  @NullOnEmpty
  public static Double lineLocatePoint(Geometry geom, Geometry point) {
    double length = geom.getLength();
    LengthIndexedLine indexedLine = new LengthIndexedLine(geom);
    return indexedLine.indexOf(point.getCoordinate()) / length;
  }

  @PassEmpty
  public static Geometry locateAlong(Geometry linear, double measure, double offset) {
    return GeometryLocateAlongProcessor.processGeometry(linear, measure, offset);
  }

  @PassEmpty
  public static Geometry locateAlong(Geometry linear, double measure) {
    return locateAlong(linear, measure, 0);
  }

  /**
   * Forces a Polygon/MultiPolygon to use counter-clockwise orientation for the exterior ring and a
   * clockwise for the interior ring(s). Polygonal members inside GeometryCollections are
   * transformed recursively.
   *
   * @param geom
   * @return the geometry with polygonal components oriented counter-clockwise
   */
  @PassEmpty
  public static Geometry forcePolygonCCW(Geometry geom) {
    if (geom == null || geom.isEmpty()) {
      return geom;
    }

    if (isPlainGeometryCollection(geom)) {
      return forcePolygonOrientationInCollection((GeometryCollection) geom, false);
    }

    if (isPolygonCCW(geom)) {
      return geom;
    }

    if (geom instanceof Polygon) {
      return transformCCW((Polygon) geom);

    } else if (geom instanceof MultiPolygon) {
      List<Polygon> polygons = new ArrayList<>();
      for (int i = 0; i < geom.getNumGeometries(); i++) {
        Polygon polygon = (Polygon) geom.getGeometryN(i);
        polygons.add((Polygon) transformCCW(polygon));
      }

      return geom.getFactory().createMultiPolygon(polygons.toArray(new Polygon[0]));
    }
    // Non-polygonal geometries are returned unchanged
    return geom;
  }

  private static boolean isPlainGeometryCollection(Geometry geometry) {
    return geometry instanceof GeometryCollection
        && !(geometry instanceof MultiPoint)
        && !(geometry instanceof MultiLineString)
        && !(geometry instanceof MultiPolygon);
  }

  private static Geometry forcePolygonOrientationInCollection(
      GeometryCollection collection, boolean clockwise) {
    Geometry[] orientedGeometries = new Geometry[collection.getNumGeometries()];
    boolean changed = false;
    for (int i = 0; i < collection.getNumGeometries(); i++) {
      Geometry geometry = collection.getGeometryN(i);
      Geometry orientedGeometry = clockwise ? forcePolygonCW(geometry) : forcePolygonCCW(geometry);
      orientedGeometries[i] = orientedGeometry;
      changed |= orientedGeometry != geometry;
    }

    if (!changed) {
      return collection;
    }
    GeometryCollection orientedCollection =
        collection.getFactory().createGeometryCollection(orientedGeometries);
    orientedCollection.setSRID(collection.getSRID());
    orientedCollection.setUserData(collection.getUserData());
    return orientedCollection;
  }

  private static Geometry transformCCW(Polygon polygon) {
    LinearRing exteriorRing = polygon.getExteriorRing();
    LinearRing exteriorRingEnforced = transformCCW(exteriorRing, true);

    List<LinearRing> interiorRings = new ArrayList<>();
    for (int i = 0; i < polygon.getNumInteriorRing(); i++) {
      interiorRings.add(transformCCW(polygon.getInteriorRingN(i), false));
    }

    return polygon
        .getFactory()
        .createPolygon(exteriorRingEnforced, interiorRings.toArray(new LinearRing[0]));
  }

  private static LinearRing transformCCW(LinearRing ring, boolean isExteriorRing) {
    boolean isRingCounterClockwise = Orientation.isCCW(ring.getCoordinateSequence());

    LinearRing enforcedRing;
    if (isExteriorRing) {
      enforcedRing = isRingCounterClockwise ? (LinearRing) ring.copy() : ring.reverse();
    } else {
      enforcedRing = isRingCounterClockwise ? ring.reverse() : (LinearRing) ring.copy();
    }
    return enforcedRing;
  }

  /**
   * Recursively inspects the polygonal components of the input (Polygon, MultiPolygon, or any
   * nested GeometryCollection), and returns true if every one of them has a counter-clockwise
   * exterior ring and clockwise interior ring(s). Non-polygonal components (points, line strings)
   * are ignored. Inputs with no polygonal components at all, including points, line strings, and
   * empty geometry collections, vacuously return true, matching PostGIS semantics. Empty Polygon
   * and MultiPolygon inputs also return true because they contain no rings with the opposite
   * orientation.
   *
   * @param geom any geometry
   * @return
   */
  @PassEmpty
  public static boolean isPolygonCCW(Geometry geom) {
    if (geom == null) {
      return false;
    }
    return allPolygonalComponentsMatchOrientation(geom, Functions::checkIfPolygonCCW);
  }

  private static boolean checkIfPolygonCCW(Polygon geom) {
    if (geom.isEmpty()) {
      return true;
    }

    LinearRing exteriorRing = geom.getExteriorRing();
    boolean isExteriorRingCCW = Orientation.isCCW(exteriorRing.getCoordinateSequence());

    if (geom.getNumInteriorRing() == 0) {
      return isExteriorRingCCW;
    }

    boolean isInteriorRingCCW =
        !Orientation.isCCW(geom.getInteriorRingN(0).getCoordinateSequence());
    for (int i = 1; i < geom.getNumInteriorRing(); i++) {
      isInteriorRingCCW =
          isInteriorRingCCW && !Orientation.isCCW(geom.getInteriorRingN(i).getCoordinateSequence());
    }

    return isExteriorRingCCW && isInteriorRingCCW;
  }

  @PassEmpty
  public static Geometry addMeasure(Geometry geom, double measure_start, double measure_end) {
    return GeomUtils.addMeasure(geom, measure_start, measure_end);
  }

  @PassEmpty
  public static Double maxDistance(Geometry geom1, Geometry geom2) {
    Geometry longestLine = longestLine(geom1, geom2);
    if (longestLine == null) {
      return null;
    }
    return longestLine.getLength();
  }

  @NullOnEmpty
  public static Geometry longestLine(Geometry geom1, Geometry geom2) {
    double maxLength = -Double.MAX_VALUE;
    Coordinate longestStart = null;
    Coordinate longestEnd = null;

    for (Coordinate coord1 : geom1.getCoordinates()) {
      for (Coordinate coord2 : geom2.getCoordinates()) {
        double length = coord1.distance(coord2);
        if (length > maxLength) {
          maxLength = length;
          longestStart = coord1;
          longestEnd = coord2;
        }
      }
    }
    return geom1.getFactory().createLineString(new Coordinate[] {longestStart, longestEnd});
  }

  @PassEmpty
  public static Geometry difference(Geometry leftGeometry, Geometry rightGeometry) {
    GeomUtils.checkSameSRID(leftGeometry, rightGeometry);
    boolean isIntersects = leftGeometry.intersects(rightGeometry);
    if (!isIntersects) {
      return leftGeometry;
    } else if (rightGeometry.contains(leftGeometry)) {
      return leftGeometry.getFactory().createPolygon();
    } else {
      return leftGeometry.difference(rightGeometry);
    }
  }

  @PassEmpty
  public static Geometry split(Geometry input, Geometry blade) {
    GeomUtils.checkSameSRID(input, blade);
    // check input geometry
    return new GeometrySplitter(input.getFactory()).split(input, blade);
  }

  @PassEmpty
  public static Integer dimension(Geometry geometry) {
    Integer dimension = geometry.getDimension();
    // unknown dimension such as an empty GEOMETRYCOLLECTION
    if (dimension < 0) {
      dimension = 0;
    }
    return dimension;
  }

  @NullOnEmpty(Point.class)
  public static Geometry project(Geometry point, double distance, double azimuth, boolean lenient) {
    if (!point.getClass().getSimpleName().equals("Point")) {
      if (lenient) {
        return point.getFactory().createPoint();
      } else {
        throw new IllegalArgumentException(
            String.format(
                "Input geometry is %s. It should be a Point type geometry",
                point.getClass().getSimpleName()));
      }
    }

    // Normalize azimuth if it is out of (-360, 360) range
    // by calculating the number of orbits and subtracting it
    int orbit = (int) Math.floor(azimuth / Angle.PI_TIMES_2);
    azimuth -= Angle.PI_TIMES_2 * orbit;
    // Convert azimuth to conventional slope
    double slope = Angle.PI_TIMES_2 - azimuth + Angle.PI_OVER_2;
    if (slope > Angle.PI_TIMES_2) slope -= Angle.PI_TIMES_2;
    if (slope < -Angle.PI_TIMES_2) slope += Angle.PI_TIMES_2;

    Coordinate projectedCoordinate = Angle.project(point.getCoordinate(), slope, distance);

    if (Functions.hasZ(point)) {
      projectedCoordinate.setZ(point.getCoordinate().getZ());
    }

    if (Functions.hasM(point)) {
      CoordinateXYZM projectedCoordinateM = new CoordinateXYZM(projectedCoordinate);
      projectedCoordinateM.setM(point.getCoordinate().getM());
      return point.getFactory().createPoint(projectedCoordinateM);
    }
    return point.getFactory().createPoint(projectedCoordinate);
  }

  @PassEmpty
  public static Geometry project(Geometry point, double distance, double azimuth) {
    return project(point, distance, azimuth, false);
  }

  /**
   * get the coordinates of a geometry and transform to Google s2 cell id
   *
   * @param input Geometry
   * @param level integer, minimum level of cells covering the geometry
   * @return List of coordinates
   */
  @PassEmpty
  public static Long[] s2CellIDs(Geometry input, int level) {
    HashSet<S2CellId> cellIds = new HashSet<>();
    List<Geometry> geoms = GeomUtils.extractGeometryCollection(input);
    for (Geometry geom : geoms) {
      try {
        cellIds.addAll(
            S2Utils.s2RegionToCellIDs(S2Utils.toS2Region(geom), 1, level, Integer.MAX_VALUE - 1));
      } catch (IllegalArgumentException e) {
        // the geometry can't be cast to region, we cover its coordinates, for example, Point
        cellIds.addAll(
            Arrays.stream(geom.getCoordinates())
                .map(c -> S2Utils.coordinateToCellID(c, level))
                .collect(Collectors.toList()));
      }
    }
    return S2Utils.roundCellsToSameLevel(new ArrayList<>(cellIds), level).stream()
        .map(S2CellId::id)
        .collect(Collectors.toList())
        .toArray(new Long[cellIds.size()]);
  }

  /**
   * @param cellIds array of cell ids
   * @return An array of polygons for the cell ids
   */
  public static Geometry[] s2ToGeom(long[] cellIds) {
    List<S2CellId> s2CellObjs =
        Arrays.stream(cellIds).mapToObj(S2CellId::new).collect(Collectors.toList());
    return s2CellObjs.stream().map(S2Utils::toJTSPolygon).toArray(Polygon[]::new);
  }

  /**
   * cover the geometry with H3 cells
   *
   * @param input the input geometry
   * @param level the resolution of h3 cells
   * @param fullCover whether enforce full cover or not.
   * @return
   */
  @PassEmpty
  public static Long[] h3CellIDs(Geometry input, int level, boolean fullCover) {
    if (level < 0 || level > 15) {
      throw new IllegalArgumentException("level must be between 0 and 15");
    }
    HashSet<Long> cellIds = new HashSet<>();
    // first flat all GeometryCollection implementations into single Geometry types (Polygon,
    // LineString, Point)
    List<Geometry> geoms = GeomUtils.extractGeometryCollection(input);
    for (Geometry geom : geoms) {
      if (geom.isEmpty()) {
        // an empty point or polygon has no coordinate to look up a cell for
        continue;
      }
      if (geom instanceof Polygon) {
        cellIds.addAll(H3Utils.polygonToCells((Polygon) geom, level, fullCover));
      } else if (geom instanceof LineString) {
        cellIds.addAll(H3Utils.lineStringToCells((LineString) geom, level, fullCover));
      } else if (geom instanceof Point) {
        cellIds.add(H3Utils.coordinateToCell(geom.getCoordinate(), level));
      } else {
        // if not type of polygon, point or lienSting, we cover its MBR
        cellIds.addAll(H3Utils.polygonToCells((Polygon) geom.getEnvelope(), level, fullCover));
      }
    }
    return cellIds.toArray(new Long[0]);
  }

  /**
   * return the distance between 2 cells, if the native h3 function doesn't work, use our
   * approximation function for shortest path and use the size - 1 as distance
   *
   * @param cell1 source cell
   * @param cell2 destination cell
   * @return
   */
  public static long h3CellDistance(long cell1, long cell2) {
    int resolution = H3Utils.h3.getResolution(cell1);
    if (resolution != H3Utils.h3.getResolution(cell2)) {
      throw new IllegalArgumentException("The argument cells should be of the same resolution");
    }
    try {
      return H3Utils.h3.gridDistance(cell1, cell2);
    } catch (H3Exception e) {
      // approximate if the original function hit error
      return H3Utils.approxPathCells(
                  H3Utils.cellToCoordinate(cell1),
                  H3Utils.cellToCoordinate(cell2),
                  resolution,
                  true)
              .size()
          - 1;
    }
  }

  /**
   * get the neighbor cells of the input cell by h3.gridDisk function
   *
   * @param cell: original cell
   * @param k: the k number of rings spread from the original cell
   * @param exactDistance: if exactDistance is true, it will only return the cells on the exact kth
   *     ring, else will return all 0 - kth neighbors
   * @return
   */
  public static Long[] h3KRing(long cell, int k, boolean exactDistance) {
    Set<Long> cells = new LinkedHashSet<>(H3Utils.h3.gridDisk(cell, k));
    if (exactDistance && k > 0) {
      List<Long> tbdCells = H3Utils.h3.gridDisk(cell, k - 1);
      tbdCells.forEach(cells::remove);
    }
    return cells.toArray(new Long[0]);
  }

  /**
   * Returns the parent of an H3 cell at the requested resolution.
   *
   * @param cell the H3 cell
   * @param resolution the resolution of the parent cell
   * @return the parent H3 cell
   */
  public static long h3ToParent(long cell, int resolution) {
    return H3Utils.h3.cellToParent(cell, resolution);
  }

  /**
   * Returns the children of an H3 cell at the requested resolution.
   *
   * @param cell the H3 cell
   * @param resolution the resolution of the child cells, between the input cell's resolution and 15
   * @return the child H3 cells, or the input cell when the resolutions are equal
   */
  public static Long[] h3ToChildren(long cell, int resolution) {
    return H3Utils.h3.cellToChildren(cell, resolution).toArray(new Long[0]);
  }

  /**
   * Returns the center child of an H3 cell at the requested resolution.
   *
   * @param cell the H3 cell
   * @param resolution the resolution of the center child, between the input cell's resolution and
   *     15
   * @return the center child H3 cell, or the input cell when the resolutions are equal
   */
  public static long h3ToCenterChild(long cell, int resolution) {
    return H3Utils.h3.cellToCenterChild(cell, resolution);
  }

  /**
   * Compacts H3 cells by recursively replacing complete child sets with their parents.
   *
   * @param cells unique H3 cells at the same resolution
   * @return the compacted H3 cells, which may have different resolutions
   */
  public static Long[] h3Compact(long[] cells) {
    return H3Utils.h3
        .compactCells(Arrays.stream(cells).boxed().collect(Collectors.toList()))
        .toArray(new Long[0]);
  }

  /**
   * Expands a collection of H3 cells to the requested resolution.
   *
   * @param cells the H3 cells, which may have different resolutions
   * @param resolution the target resolution, at least that of every input cell and at most 15
   * @return the H3 cells at the target resolution
   */
  public static Long[] h3Uncompact(long[] cells, int resolution) {
    return H3Utils.h3
        .uncompactCells(Arrays.stream(cells).boxed().collect(Collectors.toList()), resolution)
        .toArray(new Long[0]);
  }

  /**
   * Returns the H3 cell center in longitude/latitude order, with SRID 0 as in h3ToGeom.
   *
   * @param cell H3 cell index
   * @return the center point in degrees
   * @throws IllegalArgumentException if cell is not a valid H3 cell index
   */
  public static Geometry h3ToPoint(long cell) {
    if (!H3Utils.h3.isValidCell(cell)) {
      throw new IllegalArgumentException("Invalid H3 cell index: " + cell);
    }
    return new GeometryFactory().createPoint(H3Utils.cellToCoordinate(cell));
  }

  /**
   * gets the polygon for each h3 index provided
   *
   * @param cells: the set of cells
   * @return An Array of Polygons reversed
   */
  public static Geometry[] h3ToGeom(long[] cells) {
    GeometryFactory geomFactory = new GeometryFactory();
    List<Long> h3 = Arrays.stream(cells).boxed().collect(Collectors.toList());
    List<Polygon> polygons = new ArrayList<>();

    for (int j = 0; j < h3.size(); j++) {
      for (List<List<LatLng>> shellHoles :
          H3Utils.h3.cellsToMultiPolygon(Collections.singleton(h3.get(j)), true)) {
        List<LinearRing> rings = new ArrayList<>();
        for (List<LatLng> shell : shellHoles) {
          Coordinate[] coordinates = new Coordinate[shell.size()];
          for (int i = 0; i < shell.size(); i++) {
            LatLng latLng = shell.get(i);
            coordinates[i] = new Coordinate(latLng.lng, latLng.lat);
          }
          LinearRing ring = geomFactory.createLinearRing(coordinates);
          rings.add(ring);
        }

        LinearRing shell = rings.remove(0);
        if (rings.isEmpty()) {
          polygons.add(geomFactory.createPolygon(shell));
        } else {
          polygons.add(geomFactory.createPolygon(shell, rings.toArray(new LinearRing[0])));
        }
      }
    }
    return polygons.toArray(new Polygon[0]);
  }

  // =========================================================================
  // Bing Tile functions
  // =========================================================================

  /**
   * Creates a Bing tile quadkey from tile XY coordinates and zoom level.
   *
   * @param tileX the tile X coordinate
   * @param tileY the tile Y coordinate
   * @param zoomLevel the zoom level (1 to 23)
   * @return the quadkey string
   */
  public static String bingTile(int tileX, int tileY, int zoomLevel) {
    return BingTile.fromCoordinates(tileX, tileY, zoomLevel).toQuadKey();
  }

  /**
   * Returns the Bing tile quadkey at a given zoom level containing the specified point.
   *
   * @param longitude the longitude (-180 to 180)
   * @param latitude the latitude (-85.05112878 to 85.05112878)
   * @param zoomLevel the zoom level (1 to 23)
   * @return the quadkey string
   */
  public static String bingTileAt(double longitude, double latitude, int zoomLevel) {
    return BingTile.fromLatLon(latitude, longitude, zoomLevel).toQuadKey();
  }

  /**
   * Returns the 3x3 neighborhood of Bing tiles around the tile containing the specified point.
   *
   * @param longitude the longitude
   * @param latitude the latitude
   * @param zoomLevel the zoom level (1 to 23)
   * @return array of quadkey strings
   */
  public static String[] bingTilesAround(double longitude, double latitude, int zoomLevel) {
    List<BingTile> tiles = BingTile.tilesAround(latitude, longitude, zoomLevel);
    return tiles.stream().map(BingTile::toQuadKey).toArray(String[]::new);
  }

  /**
   * Returns the zoom level of a Bing tile quadkey.
   *
   * @param quadKey the quadkey string
   * @return the zoom level
   */
  public static int bingTileZoomLevel(String quadKey) {
    // Validate the quadkey by parsing it
    BingTile.fromQuadKey(quadKey);
    return quadKey.length();
  }

  /**
   * Returns the X coordinate of a Bing tile from its quadkey.
   *
   * @param quadKey the quadkey string
   * @return the tile X coordinate
   */
  public static int bingTileX(String quadKey) {
    return BingTile.fromQuadKey(quadKey).getX();
  }

  /**
   * Returns the Y coordinate of a Bing tile from its quadkey.
   *
   * @param quadKey the quadkey string
   * @return the tile Y coordinate
   */
  public static int bingTileY(String quadKey) {
    return BingTile.fromQuadKey(quadKey).getY();
  }

  /**
   * Returns the polygon representation of a Bing tile given its quadkey.
   *
   * @param quadKey the quadkey string
   * @return the tile polygon
   */
  public static Geometry bingTilePolygon(String quadKey) {
    return BingTile.fromQuadKey(quadKey).toPolygon();
  }

  /**
   * Validates and normalizes a Bing tile quadkey string.
   *
   * <p>The input quadkey is parsed into a {@code BingTile} for validation, and the corresponding
   * (possibly normalized) quadkey string is returned. Invalid quadkeys will cause {@code
   * BingTile.fromQuadKey} to throw an exception.
   *
   * @param quadKey the quadkey string to validate and normalize
   * @return the validated and normalized quadkey string
   */
  public static String bingTileQuadKey(String quadKey) {
    // Validate and return. This serves as a validation/normalization function.
    return BingTile.fromQuadKey(quadKey).toQuadKey();
  }

  /**
   * Returns the minimum set of Bing tile quadkeys that fully cover a given geometry at the
   * specified zoom level.
   *
   * @param geometry the geometry to cover
   * @param zoomLevel the zoom level (1 to 23)
   * @return array of quadkey strings
   */
  @PassEmpty
  public static String[] bingTileCellIDs(Geometry geometry, int zoomLevel) {
    List<BingTile> tiles = BingTile.tilesCovering(geometry, zoomLevel);
    return tiles.stream().map(BingTile::toQuadKey).toArray(String[]::new);
  }

  /**
   * Converts an array of Bing tile quadkeys to their polygon geometries.
   *
   * @param quadKeys the array of quadkey strings
   * @return array of polygon geometries
   */
  public static Geometry[] bingTileToGeom(String[] quadKeys) {
    Geometry[] polygons = new Geometry[quadKeys.length];
    for (int i = 0; i < quadKeys.length; i++) {
      polygons[i] = BingTile.fromQuadKey(quadKeys[i]).toPolygon();
    }
    return polygons;
  }

  @PassEmpty
  public static Geometry simplify(Geometry geom, double distanceTolerance) {
    return DouglasPeuckerSimplifier.simplify(geom, distanceTolerance);
  }

  // create static function named simplifyPreserveTopology
  @PassEmpty
  public static Geometry simplifyPreserveTopology(Geometry geometry, double distanceTolerance) {
    return TopologyPreservingSimplifier.simplify(geometry, distanceTolerance);
  }

  @PassEmpty
  public static Geometry simplifyVW(Geometry geometry, double tolerance) {
    // JTS squares the tolerance in its implementation, inorder to keep it consistent square rooting
    // the input tolerance
    // source:
    // https://github.com/locationtech/jts/blob/7ef2b9d2e6f36ce5e7a787cff57bd18281e50826/modules/core/src/main/java/org/locationtech/jts/simplify/VWLineSimplifier.java#L41
    tolerance = Math.sqrt(tolerance);
    return VWSimplifier.simplify(geometry, tolerance);
  }

  @PassEmpty
  public static Geometry simplifyPolygonHull(
      Geometry geometry, double vertexFactor, boolean isOuter) {
    return PolygonHullSimplifier.hull(geometry, isOuter, vertexFactor);
  }

  @PassEmpty
  public static Geometry simplifyPolygonHull(Geometry geometry, double vertexFactor) {
    return simplifyPolygonHull(geometry, vertexFactor, true);
  }

  @PassEmpty
  public static String geometryType(Geometry geometry) {
    return "ST_" + geometry.getGeometryType();
  }

  @PassEmpty
  public static String geometryTypeWithMeasured(Geometry geometry) {
    String geometryType = geometry.getGeometryType().toUpperCase();
    if (GeomUtils.isMeasuredGeometry(geometry)) {
      geometryType += "M";
    }
    return geometryType;
  }

  @PassEmpty
  public static Geometry startPoint(Geometry geometry) {
    if (geometry instanceof LineString) {
      LineString line = (LineString) geometry;
      return line.getStartPoint();
    }
    return null;
  }

  @PassEmpty
  public static Geometry endPoint(Geometry geometry) {
    if (geometry instanceof LineString) {
      LineString line = (LineString) geometry;
      return line.getEndPoint();
    }
    return null;
  }

  @PassEmpty
  public static Geometry[] dump(Geometry geometry) {
    int numGeom = geometry.getNumGeometries();
    if (geometry instanceof GeometryCollection) {
      Geometry[] geoms = new Geometry[geometry.getNumGeometries()];
      for (int i = 0; i < numGeom; i++) {
        geoms[i] = geometry.getGeometryN(i);
      }
      return geoms;
    } else {
      return new Geometry[] {geometry};
    }
  }

  @PassEmpty
  public static Geometry[] dumpPoints(Geometry geometry) {
    GeometryFactory factory = geometry.getFactory();
    return Arrays.stream(geometry.getCoordinates()).map(factory::createPoint).toArray(Point[]::new);
  }

  @PassEmpty
  public static Geometry symDifference(Geometry leftGeom, Geometry rightGeom) {
    GeomUtils.checkSameSRID(leftGeom, rightGeom);
    return leftGeom.symDifference(rightGeom);
  }

  @PassEmpty
  public static Geometry union(Geometry leftGeom, Geometry rightGeom) {
    GeomUtils.checkSameSRID(leftGeom, rightGeom);
    return leftGeom.union(rightGeom);
  }

  @PassEmpty
  public static Geometry union(Geometry[] geoms) {
    GeomUtils.checkSameSRID(geoms);
    GeometryFactory factory = (geoms.length > 0) ? geoms[0].getFactory() : new GeometryFactory();
    return factory.createGeometryCollection(geoms).union();
  }

  @PassEmpty
  public static Geometry unaryUnion(Geometry geom) {
    return UnaryUnionOp.union(geom);
  }

  @PassEmpty
  public static Geometry createMultiGeometryFromOneElement(Geometry geometry) {
    GeometryFactory factory = geometry.getFactory();
    if (geometry instanceof Circle) {
      return factory.createGeometryCollection(new Circle[] {(Circle) geometry});
    } else if (geometry instanceof GeometryCollection) {
      return geometry;
    } else if (geometry instanceof LineString) {
      return factory.createMultiLineString(new LineString[] {(LineString) geometry});
    } else if (geometry instanceof Point) {
      return factory.createMultiPoint(new Point[] {(Point) geometry});
    } else if (geometry instanceof Polygon) {
      return factory.createMultiPolygon(new Polygon[] {(Polygon) geometry});
    } else {
      return factory.createGeometryCollection();
    }
  }

  @PassEmpty
  public static Geometry[] subDivide(Geometry geometry, int maxVertices) {
    if (maxVertices < 5) {
      throw new IllegalArgumentException("ST_Subdivide needs 5 or more max vertices");
    }
    return GeometrySubDivider.subDivide(geometry, maxVertices);
  }

  @PassEmpty
  public static Geometry segmentize(Geometry geometry, double maxSegmentLength) {
    if (maxSegmentLength <= 0) {
      throw new IllegalArgumentException("maxSegmentLength must be greater than 0");
    }
    Geometry densified = Densifier.densify(geometry, maxSegmentLength);
    GeomUtils.interpolateAddedMeasures(geometry, densified);
    return densified;
  }

  @PassEmpty
  public static Geometry snap(Geometry input, Geometry reference, double tolerance) {
    GeomUtils.checkSameSRID(input, reference);
    GeometrySnapper snapper = new GeometrySnapper(input);
    return snapper.snapTo(reference, tolerance);
  }

  @PassEmpty
  public static Geometry makeLine(Geometry geom1, Geometry geom2) {
    Geometry[] geoms = new Geometry[] {geom1, geom2};
    return makeLine(geoms);
  }

  @PassEmpty
  public static Geometry makeLine(Geometry[] geoms) {
    ArrayList<Coordinate> coordinates = new ArrayList<>();
    for (Geometry geom : geoms) {
      if (geom instanceof Point || geom instanceof MultiPoint || geom instanceof LineString) {
        for (Coordinate coord : geom.getCoordinates()) {
          coordinates.add(coord);
        }
      } else {
        throw new IllegalArgumentException(
            "ST_MakeLine only supports Point, MultiPoint and LineString geometries");
      }
    }

    // As for geography, empty components contribute no coordinates. JTS needs two vertices
    // for a nonempty line, so repeat a lone surviving coordinate without losing its Z or M.
    if (coordinates.size() == 1) {
      coordinates.add(coordinates.get(0).copy());
    }
    Coordinate[] coords = coordinates.toArray(new Coordinate[0]);
    GeometryFactory factory = (geoms.length > 0) ? geoms[0].getFactory() : new GeometryFactory();
    return factory.createLineString(coords);
  }

  @PassEmpty
  public static Geometry makePolygon(Geometry shell, Geometry[] holes) {
    GeometryFactory factory = shell.getFactory();
    return makePolygon(shell, holes, factory);
  }

  @PassEmpty
  public static Geometry makePolygon(Geometry shell, Geometry[] holes, GeometryFactory factory) {
    try {
      LinearRing shellRing = factory.createLinearRing(shell.getCoordinates());
      if (holes != null) {
        LinearRing[] interiorRings =
            Arrays.stream(holes)
                .filter(
                    h ->
                        h != null
                            && !h.isEmpty()
                            && h instanceof LineString
                            && ((LineString) h).isClosed())
                .map(h -> factory.createLinearRing(h.getCoordinates()))
                .toArray(LinearRing[]::new);
        if (interiorRings.length != 0) {
          Polygon shellPolygon = factory.createPolygon(shellRing);
          for (LinearRing hole : interiorRings) {
            Polygon holePolygon = factory.createPolygon(hole);
            if (!shellPolygon.contains(holePolygon)) {
              log.warn("Hole lies outside shell at or near point {}", hole.getCoordinate());
            }
          }
          return factory.createPolygon(shellRing, interiorRings);
        }
      }
      return factory.createPolygon(shellRing);
    } catch (IllegalArgumentException e) {
      return null;
    }
  }

  @PassEmpty
  public static Geometry makepolygonWithSRID(Geometry lineString, Integer srid) {
    GeometryFactory factory =
        (srid != null) ? new GeometryFactory(new PrecisionModel(), srid) : lineString.getFactory();
    return makePolygon(lineString, null, factory);
  }

  @PassEmpty
  public static Geometry createMultiGeometry(Geometry[] geometries) {
    if (geometries.length > 1) {
      return geometries[0].getFactory().buildGeometry(Arrays.asList(geometries));
    } else if (geometries.length == 1) {
      return createMultiGeometryFromOneElement(geometries[0]);
    } else {
      GeometryFactory factory = new GeometryFactory();
      return factory.createGeometryCollection();
    }
  }

  @PassEmpty
  public static Geometry collectionExtract(Geometry geometry, Integer geomType) {
    if (geomType == null) {
      return collectionExtract(geometry);
    }
    GeometryFactory factory = geometry.getFactory();
    Class<? extends Geometry> geomClass;
    GeometryCollection emptyResult;
    switch (geomType) {
      case 1:
        geomClass = Point.class;
        emptyResult = factory.createMultiPoint();
        break;
      case 2:
        geomClass = LineString.class;
        emptyResult = factory.createMultiLineString();
        break;
      case 3:
        geomClass = Polygon.class;
        emptyResult = factory.createMultiPolygon();
        break;
      default:
        throw new IllegalArgumentException("Invalid geometry type");
    }
    List<Geometry> geometries = GeomUtils.extractGeometryCollection(geometry, geomClass);
    if (geometries.isEmpty()) {
      return emptyResult;
    }
    return Functions.createMultiGeometry(geometries.toArray(new Geometry[0]));
  }

  @PassEmpty
  public static Geometry collectionExtract(Geometry geometry) {
    List<Geometry> geometries = GeomUtils.extractGeometryCollection(geometry);
    GeometryFactory factory = geometry.getFactory();
    Polygon[] polygons =
        geometries.stream().filter(g -> g instanceof Polygon).toArray(Polygon[]::new);
    if (polygons.length > 0) {
      return factory.createMultiPolygon(polygons);
    }
    LineString[] lines =
        geometries.stream().filter(g -> g instanceof LineString).toArray(LineString[]::new);
    if (lines.length > 0) {
      return factory.createMultiLineString(lines);
    }
    Point[] points = geometries.stream().filter(g -> g instanceof Point).toArray(Point[]::new);
    if (points.length > 0) {
      return factory.createMultiPoint(points);
    }
    return factory.createGeometryCollection();
  }

  // ported from
  // https://github.com/postgis/postgis/blob/f6ed58d1fdc865d55d348212d02c11a10aeb2b30/liblwgeom/lwgeom_median.c
  // geometry ST_GeometricMedian ( geometry g , float8 tolerance , int max_iter , boolean
  // fail_if_not_converged );

  private static double distance3d(Coordinate p1, Coordinate p2) {
    double dx = p2.x - p1.x;
    double dy = p2.y - p1.y;
    double dz = p2.z - p1.z;
    return Math.sqrt(dx * dx + dy * dy + dz * dz);
  }

  private static void distances(Coordinate curr, Coordinate[] points, double[] distances) {
    for (int i = 0; i < points.length; i++) {
      distances[i] = distance3d(curr, points[i]);
    }
  }

  private static double iteratePoints(Coordinate curr, Coordinate[] points, double[] distances) {
    Coordinate next = new Coordinate(0, 0, 0);
    double delta = 0;
    double denom = 0;
    boolean hit = false;
    distances(curr, points, distances);

    for (int i = 0; i < points.length; i++) {
      /* we need to use lower epsilon than in FP_IS_ZERO in the loop for calculation to converge */
      double distance = distances[i];
      if (distance > DBL_EPSILON) {
        Coordinate coordinate = points[i];
        next.x += coordinate.x / distance;
        next.y += coordinate.y / distance;
        next.z += coordinate.z / distance;
        denom += 1.0 / distance;
      } else {
        hit = true;
      }
    }
    /* negative weight shouldn't get here */
    // assert(denom >= 0);

    /* denom is zero in case of multipoint of single point when we've converged perfectly */
    if (denom > DBL_EPSILON) {
      next.x /= denom;
      next.y /= denom;
      next.z /= denom;

      /* If any of the intermediate points in the calculation is found in the
       * set of input points, the standard Weiszfeld method gets stuck with a
       * divide-by-zero.
       *
       * To get ourselves out of the hole, we follow an alternate procedure to
       * get the next iteration, as described in:
       *
       * Vardi, Y. and Zhang, C. (2011) "A modified Weiszfeld algorithm for the
       * Fermat-Weber location problem."  Math. Program., Ser. A 90: 559-566.
       * DOI 10.1007/s101070100222
       *
       * Available online at the time of this writing at
       * http://www.stat.rutgers.edu/home/cunhui/papers/43.pdf
       */
      if (hit) {
        double dx = 0;
        double dy = 0;
        double dz = 0;
        for (int i = 0; i < points.length; i++) {
          double distance = distances[i];
          if (distance > DBL_EPSILON) {
            Coordinate coordinate = points[i];
            dx += (coordinate.x - curr.x) / distance;
            dy += (coordinate.y - curr.y) / distance;
            dz += (coordinate.z - curr.z) / distance;
          }
        }
        double dSqr = Math.sqrt(dx * dx + dy * dy + dz * dz);
        /* Avoid division by zero if the intermediate point is the median */
        if (dSqr > DBL_EPSILON) {
          double rInv = Math.max(0, 1.0 / dSqr);
          next.x = (1.0 - rInv) * next.x + rInv * curr.x;
          next.y = (1.0 - rInv) * next.y + rInv * curr.y;
          next.z = (1.0 - rInv) * next.z + rInv * curr.z;
        }
      }
      delta = distance3d(curr, next);
      curr.x = next.x;
      curr.y = next.y;
      curr.z = next.z;
    }
    return delta;
  }

  private static Coordinate initGuess(Coordinate[] points) {
    Coordinate guess = new Coordinate(0, 0, 0);
    for (Coordinate point : points) {
      guess.x += point.x / points.length;
      guess.y += point.y / points.length;
      guess.z += point.z / points.length;
    }
    return guess;
  }

  private static Coordinate[] extractCoordinates(Geometry geometry) {
    Coordinate[] points = geometry.getCoordinates();
    if (points.length == 0) return points;

    Coordinate[] coordinates = new Coordinate[points.length];
    for (int i = 0; i < points.length; i++) {
      boolean is3d = !Double.isNaN(points[i].z);
      coordinates[i] = points[i].copy();
      if (!is3d) coordinates[i].z = 0.0;
    }
    return coordinates;
  }

  @PassEmpty
  public static int numPoints(Geometry geometry) throws Exception {
    String geometryType = geometry.getGeometryType();
    if (!(Geometry.TYPENAME_LINESTRING.equalsIgnoreCase(geometryType))) {
      throw new IllegalArgumentException(
          "Unsupported geometry type: "
              + geometryType
              + ", only LineString geometry is supported.");
    }
    return geometry.getNumPoints();
  }

  @PassEmpty
  public static Geometry force3DM(Geometry geom, double mValue) {
    return GeometryForce3DMTransformer.transform(geom, mValue);
  }

  @PassEmpty
  public static Geometry force3DM(Geometry geom) {
    return force3DM(geom, 0.0);
  }

  @PassEmpty
  public static Geometry force4D(Geometry geom, double zValue, double mValue) {
    return GeometryForce4DTransformer.transform(geom, zValue, mValue);
  }

  @PassEmpty
  public static Geometry force4D(Geometry geom) {
    return force4D(geom, 0.0, 0.0);
  }

  @PassEmpty
  public static Geometry force3D(Geometry geometry, double zValue) {
    return GeometryForce3DTransformer.transform(geometry, zValue);
  }

  @PassEmpty
  public static Geometry force3D(Geometry geometry) {
    return GeometryForce3DTransformer.transform(geometry, 0.0);
  }

  @PassEmpty
  public static Geometry forceCollection(Geometry geom) {
    return geom.getFactory().createGeometryCollection(convertGeometryToArray(geom));
  }

  private static Geometry[] convertGeometryToArray(Geometry geom) {
    Geometry[] array = new Geometry[geom.getNumGeometries()];
    for (int i = 0; i < array.length; i++) {
      array[i] = geom.getGeometryN(i);
    }
    return array;
  }

  @NullOnEmpty(Polygonal.class)
  public static Geometry generatePoints(Geometry geom, int numPoints, long seed) {
    return generatePoints(geom, numPoints, new RandomPointsBuilderSeed(geom.getFactory(), seed));
  }

  @PassEmpty
  public static Geometry generatePoints(Geometry geom, int numPoints) {
    return generatePoints(geom, numPoints, 0);
  }

  @NullOnEmpty(Polygonal.class)
  public static Geometry generatePoints(Geometry geom, int numPoints, Random random) {
    return generatePoints(geom, numPoints, new RandomPointsBuilderSeed(geom.getFactory(), random));
  }

  /**
   * The builder draws random points in the envelope until enough fall inside the polygon, so it
   * never returns for a polygon that has no interior. As in PostGIS, an empty polygon gives null
   * and a polygon with zero area is an error.
   */
  private static Geometry generatePoints(
      Geometry geom, int numPoints, RandomPointsBuilderSeed pointsBuilder) {
    pointsBuilder.setExtent(geom);
    if (numPoints > 0 && geom.getArea() == 0) {
      throw new IllegalArgumentException(
          "Cannot generate points in a polygon with zero area: " + geom.getGeometryType());
    }
    pointsBuilder.setNumPoints(numPoints);
    return pointsBuilder.getGeometry();
  }

  @PassEmpty
  public static Integer nRings(Geometry geometry) throws Exception {
    String geometryType = geometry.getGeometryType();
    if (!(geometry instanceof Polygon || geometry instanceof MultiPolygon)) {
      throw new IllegalArgumentException(
          "Unsupported geometry type: "
              + geometryType
              + ", only Polygon or MultiPolygon geometries are supported.");
    }
    int numRings = 0;
    if (geometry instanceof Polygon) {
      Polygon polygon = (Polygon) geometry;
      numRings = GeomUtils.getPolygonNumRings(polygon);
    } else {
      MultiPolygon multiPolygon = (MultiPolygon) geometry;
      int numPolygons = multiPolygon.getNumGeometries();
      for (int i = 0; i < numPolygons; i++) {
        Polygon polygon = (Polygon) multiPolygon.getGeometryN(i);
        numRings += GeomUtils.getPolygonNumRings(polygon);
      }
    }
    return numRings;
  }

  @PassEmpty
  public static Geometry translate(Geometry geometry, double deltaX, double deltaY, double deltaZ) {
    if (!geometry.isEmpty()) {
      GeomUtils.translateGeom(geometry, deltaX, deltaY, deltaZ);
    }
    return geometry;
  }

  @PassEmpty
  public static Geometry translate(Geometry geometry, double deltaX, double deltaY) {
    if (!geometry.isEmpty()) {
      GeomUtils.translateGeom(geometry, deltaX, deltaY, 0.0);
    }
    return geometry;
  }

  @PassEmpty
  public static Geometry affine(
      Geometry geometry,
      double a,
      double b,
      double c,
      double d,
      double e,
      double f,
      double g,
      double h,
      double i,
      double xOff,
      double yOff,
      double zOff) {
    if (!geometry.isEmpty()) {
      GeomUtils.affineGeom(geometry, a, b, c, d, e, f, g, h, i, xOff, yOff, zOff);
    }
    return geometry;
  }

  @PassEmpty
  public static Geometry affine(
      Geometry geometry, double a, double b, double d, double e, double xOff, double yOff) {
    if (!geometry.isEmpty()) {
      GeomUtils.affineGeom(geometry, a, b, null, d, e, null, null, null, null, xOff, yOff, null);
    }
    return geometry;
  }

  @PassEmpty
  public static Geometry geometricMedian(
      Geometry geometry, double tolerance, int maxIter, boolean failIfNotConverged)
      throws Exception {
    GeometryFactory factory = geometry.getFactory();
    String geometryType = geometry.getGeometryType();
    if (!(Geometry.TYPENAME_POINT.equals(geometryType)
        || Geometry.TYPENAME_MULTIPOINT.equals(geometryType))) {
      throw new Exception("Unsupported geometry type: " + geometryType);
    }
    Coordinate[] coordinates = extractCoordinates(geometry);
    if (coordinates.length == 0) return new Point(null, factory);
    Coordinate median = initGuess(coordinates);
    double delta = Double.MAX_VALUE;
    double[] distances =
        new double[coordinates.length]; // preallocate to reduce gc pressure for large iterations
    for (int i = 0; i < maxIter && delta > tolerance; i++)
      delta = iteratePoints(median, coordinates, distances);
    if (failIfNotConverged && delta > tolerance)
      throw new Exception(
          String.format(
              "Median failed to converge within %.1E after %d iterations.", tolerance, maxIter));
    boolean is3d = !Double.isNaN(geometry.getCoordinate().z);
    if (!is3d) median.z = Double.NaN;
    return factory.createPoint(median);
  }

  @PassEmpty
  public static Geometry geometricMedian(Geometry geometry, double tolerance, int maxIter)
      throws Exception {
    return geometricMedian(geometry, tolerance, maxIter, false);
  }

  @PassEmpty
  public static Geometry geometricMedian(Geometry geometry, double tolerance) throws Exception {
    return geometricMedian(geometry, tolerance, DEFAULT_MAX_ITER, false);
  }

  @PassEmpty
  public static Geometry geometricMedian(Geometry geometry) throws Exception {
    return geometricMedian(geometry, DEFAULT_TOLERANCE, DEFAULT_MAX_ITER, false);
  }

  @PassEmpty
  public static Double frechetDistance(Geometry g1, Geometry g2) {
    return GeomUtils.getFrechetDistance(g1, g2);
  }

  @PassEmpty
  public static boolean isCollection(Geometry geometry) {
    String geoType = geometry.getGeometryType();
    return Geometry.TYPENAME_GEOMETRYCOLLECTION.equalsIgnoreCase(geoType)
        || Geometry.TYPENAME_MULTIPOINT.equalsIgnoreCase(geoType)
        || Geometry.TYPENAME_MULTIPOLYGON.equalsIgnoreCase(geoType)
        || Geometry.TYPENAME_MULTILINESTRING.equalsIgnoreCase(geoType);
  }

  @PassEmpty
  public static Geometry boundingDiagonal(Geometry geometry) {
    GeometryFactory factory = geometry.getFactory();
    if (geometry.isEmpty()) {
      return factory.createLineString();
    } else {
      Double startX = null, startY = null, startZ = null, endX = null, endY = null, endZ = null;
      Double startM = null, endM = null;
      boolean is3d = !Double.isNaN(geometry.getCoordinate().z);
      boolean hasM = hasM(geometry);
      for (Coordinate currCoordinate : geometry.getCoordinates()) {
        startX = startX == null ? currCoordinate.getX() : Math.min(startX, currCoordinate.getX());
        startY = startY == null ? currCoordinate.getY() : Math.min(startY, currCoordinate.getY());

        endX = endX == null ? currCoordinate.getX() : Math.max(endX, currCoordinate.getX());
        endY = endY == null ? currCoordinate.getY() : Math.max(endY, currCoordinate.getY());
        if (is3d) {
          Double geomZ = currCoordinate.getZ();
          startZ = startZ == null ? currCoordinate.getZ() : Math.min(startZ, currCoordinate.getZ());
          endZ = endZ == null ? currCoordinate.getZ() : Math.max(endZ, currCoordinate.getZ());
        }
        if (hasM) {
          startM = startM == null ? currCoordinate.getM() : Math.min(startM, currCoordinate.getM());
          endM = endM == null ? currCoordinate.getM() : Math.max(endM, currCoordinate.getM());
        }
      }
      Coordinate startCoordinate;
      Coordinate endCoordinate;
      if (is3d && hasM) {
        startCoordinate = new CoordinateXYZM(startX, startY, startZ, startM);
        endCoordinate = new CoordinateXYZM(endX, endY, endZ, endM);
      } else if (hasM) {
        startCoordinate = new CoordinateXYM(startX, startY, startM);
        endCoordinate = new CoordinateXYM(endX, endY, endM);
      } else if (is3d) {
        startCoordinate = new Coordinate(startX, startY, startZ);
        endCoordinate = new Coordinate(endX, endY, endZ);
      } else {
        startCoordinate = new Coordinate(startX, startY);
        endCoordinate = new Coordinate(endX, endY);
      }
      return factory.createLineString(new Coordinate[] {startCoordinate, endCoordinate});
    }
  }

  @PassEmpty
  public static double angle(Geometry point1, Geometry point2, Geometry point3, Geometry point4)
      throws IllegalArgumentException {
    if (point3 == null && point4 == null) return Functions.angle(point1, point2);
    else if (point4 == null) return Functions.angle(point1, point2, point3);
    if (GeomUtils.isAnyGeomEmpty(point1, point2, point3, point4))
      throw new IllegalArgumentException("ST_Angle cannot support empty geometries.");
    if (!(point1 instanceof Point
        && point2 instanceof Point
        && point3 instanceof Point
        && point4 instanceof Point))
      throw new IllegalArgumentException(
          "ST_Angle supports either only POINT or only LINESTRING geometries.");
    return GeomUtils.calcAngle(
        point1.getCoordinate(),
        point2.getCoordinate(),
        point3.getCoordinate(),
        point4.getCoordinate());
  }

  @PassEmpty
  public static double angle(Geometry point1, Geometry point2, Geometry point3)
      throws IllegalArgumentException {
    if (GeomUtils.isAnyGeomEmpty(point1, point2, point3))
      throw new IllegalArgumentException("ST_Angle cannot support empty geometries.");
    if (!(point1 instanceof Point && point2 instanceof Point && point3 instanceof Point))
      throw new IllegalArgumentException(
          "ST_Angle supports either only POINT or only LINESTRING geometries.");
    return GeomUtils.calcAngle(
        point2.getCoordinate(),
        point1.getCoordinate(),
        point2.getCoordinate(),
        point3.getCoordinate());
  }

  @PassEmpty
  public static double angle(Geometry line1, Geometry line2) throws IllegalArgumentException {
    if (GeomUtils.isAnyGeomEmpty(line1, line2))
      throw new IllegalArgumentException("ST_Angle cannot support empty geometries.");
    if (!(line1 instanceof LineString && line2 instanceof LineString))
      throw new IllegalArgumentException(
          "ST_Angle supports either only POINT or only LINESTRING geometries.");
    Coordinate[] startEndLine1 = GeomUtils.getStartEndCoordinates(line1);
    Coordinate[] startEndLine2 = GeomUtils.getStartEndCoordinates(line2);
    assert startEndLine1 != null;
    assert startEndLine2 != null;
    return GeomUtils.calcAngle(
        startEndLine1[0], startEndLine1[1], startEndLine2[0], startEndLine2[1]);
  }

  public static double degrees(double angleInRadian) {
    return GeomUtils.toDegrees(angleInRadian);
  }

  @PassEmpty
  public static Double hausdorffDistance(Geometry g1, Geometry g2, double densityFrac) {
    return GeomUtils.getHausdorffDistance(g1, g2, densityFrac);
  }

  @PassEmpty
  public static Double hausdorffDistance(Geometry g1, Geometry g2) {
    return GeomUtils.getHausdorffDistance(g1, g2, -1);
  }

  private static IsValidOp getIsValidOpObject(Geometry geom, int flag) {
    IsValidOp isValidOp = new IsValidOp(geom);

    // Set the validity model based on flags
    if (flag == ESRI_VALIDITY) {
      isValidOp.setSelfTouchingRingFormingHoleValid(true);
    } else {
      isValidOp.setSelfTouchingRingFormingHoleValid(false);
    }
    return isValidOp;
  }

  @PassEmpty
  public static ValidDetail isValidDetail(Geometry geom) {
    return isValidDetail(geom, OGC_SFS_VALIDITY);
  }

  @PassEmpty
  public static ValidDetail isValidDetail(Geometry geom, int flag) {
    if (geom == null) {
      return null;
    }
    IsValidOp isValidOp = getIsValidOpObject(geom, flag);

    try {
      if (isValidOp.isValid()) {
        return new ValidDetail(true, null, null);
      }
    } catch (RuntimeException e) {
      // The validator threw before it found a location
      return new ValidDetail(false, validationFailureReason(e), null);
    }
    TopologyValidationError error = isValidOp.getValidationError();
    String reason = error.toString();
    Geometry location = geom.getFactory().createPoint(error.getCoordinate());
    return new ValidDetail(false, reason, location);
  }

  @PassEmpty
  public static String isValidReason(Geometry geom) {
    return isValidReason(geom, OGC_SFS_VALIDITY);
  }

  @PassEmpty
  public static String isValidReason(Geometry geom, int flag) {
    if (geom == null) {
      return null;
    }
    IsValidOp isValidOp = getIsValidOpObject(geom, flag);

    try {
      if (isValidOp.isValid()) {
        return "Valid Geometry";
      }
    } catch (RuntimeException e) {
      return validationFailureReason(e);
    }
    TopologyValidationError error = isValidOp.getValidationError();
    return error.toString();
  }

  /**
   * The reason reported for a geometry the validator throws on (see {@link #isValid(Geometry,
   * int)}), in the form GEOS reports it, e.g. "IllegalArgumentException: Segment vertex does not
   * intersect ring".
   */
  private static String validationFailureReason(RuntimeException e) {
    String type = e.getClass().getSimpleName();
    return e.getMessage() == null ? type : type + ": " + e.getMessage();
  }

  /**
   * This method takes a GeometryCollection and returns another GeometryCollection containing the
   * polygons formed by the linework of a set of geometries.
   *
   * @param geometry A collection of Geometry objects that should contain only linestrings.
   * @return A GeometryCollection containing the resultant polygons.
   */
  @PassEmpty
  public static Geometry polygonize(Geometry geometry) {
    GeometryFactory factory = (geometry != null) ? geometry.getFactory() : new GeometryFactory();
    if (geometry == null || geometry.isEmpty()) {
      return factory.createGeometryCollection(null);
    }

    if (geometry instanceof GeometryCollection) {
      Polygonizer polygonizer = new Polygonizer();

      for (int i = 0; i < geometry.getNumGeometries(); i++) {
        polygonizer.add(geometry.getGeometryN(i));
      }

      Collection polygons = polygonizer.getPolygons();
      Geometry[] polyArray = (Geometry[]) polygons.toArray(new Geometry[0]);

      return factory.createGeometryCollection(polyArray);
    } else {
      return factory.createGeometryCollection(null);
    }
  }

  /**
   * Creates a MultiPoint containing all coordinates of the given geometry. Duplicates, M and Z
   * coordinates are preserved.
   *
   * @param geometry The input geometry
   * @return A MultiPoint geometry
   */
  @PassEmpty
  public static Geometry points(Geometry geometry) {
    if (geometry == null) {
      return null;
    }

    // Extracting all coordinates from the geometry
    Coordinate[] coordinates = geometry.getCoordinates();

    // Creating a MultiPoint from the extracted coordinates
    return geometry.getFactory().createMultiPointFromCoords(coordinates);
  }

  @PassEmpty
  public static Geometry scale(Geometry geometry, double scaleX, double scaleY) {
    return scaleGeom(geometry, Constructors.point(scaleX, scaleY));
  }

  @PassEmpty
  public static Geometry scaleGeom(Geometry geometry, Geometry factor) {
    return scaleGeom(geometry, factor, null);
  }

  @PassEmpty
  public static Geometry scaleGeom(Geometry geometry, Geometry factor, Geometry origin) {
    if (geometry == null || factor == null || geometry.isEmpty() || factor.isEmpty()) {
      return geometry;
    }

    if (!factor.getGeometryType().equalsIgnoreCase(Geometry.TYPENAME_POINT)) {
      throw new IllegalArgumentException("Scale factor geometry should be a Point type.");
    }

    Geometry resultGeom = null;
    AffineTransformation scaleInstance = null;
    Coordinate factorCoordinate = factor.getCoordinate();

    if (origin == null || origin.isEmpty()) {
      scaleInstance =
          AffineTransformation.scaleInstance(factorCoordinate.getX(), factorCoordinate.getY());
      resultGeom = scaleInstance.transform(geometry);
    } else {
      Coordinate falseOrigin = origin.getCoordinate();
      scaleInstance =
          AffineTransformation.scaleInstance(
              factorCoordinate.getX(),
              factorCoordinate.getY(),
              falseOrigin.getX(),
              falseOrigin.getY());
      resultGeom = scaleInstance.transform(geometry);
    }

    return resultGeom;
  }

  @PassEmpty
  public static Geometry rotateX(Geometry geometry, double angle) {
    if (GeomUtils.isAnyGeomEmpty(geometry)) {
      return geometry;
    }
    double sinAngle = Math.sin(angle);
    double cosAngle = Math.cos(angle);
    return affine(geometry, 1, 0, 0, 0, cosAngle, -sinAngle, 0, sinAngle, cosAngle, 0, 0, 0);
  }

  @PassEmpty
  public static Geometry rotateY(Geometry geometry, double angle) {
    if (GeomUtils.isAnyGeomEmpty(geometry)) {
      return geometry;
    }
    double sinAngle = Math.sin(angle);
    double cosAngle = Math.cos(angle);
    return affine(geometry, cosAngle, 0, sinAngle, 0, 1, 0, -sinAngle, 0, cosAngle, 0, 0, 0);
  }

  /**
   * Rotates a geometry by a given angle in radians.
   *
   * @param geometry The input geometry to rotate.
   * @param angle The angle in radians to rotate the geometry.
   * @return The rotated geometry.
   */
  @PassEmpty
  public static Geometry rotate(Geometry geometry, double angle) {
    if (geometry == null || geometry.isEmpty()) {
      return geometry;
    }
    AffineTransformation rotation = AffineTransformation.rotationInstance(angle);
    return rotation.transform(geometry);
  }

  /**
   * Rotates a geometry by a given angle in radians around a given origin point (x, y).
   *
   * @param geometry The input geometry to rotate.
   * @param angle The angle in radians to rotate the geometry.
   * @param originX The x coordinate of the origin point around which to rotate.
   * @param originY The y coordinate of the origin point around which to rotate.
   * @return The rotated geometry.
   */
  @PassEmpty
  public static Geometry rotate(Geometry geometry, double angle, double originX, double originY) {
    if (geometry == null || geometry.isEmpty()) {
      return geometry;
    }
    AffineTransformation rotation = AffineTransformation.rotationInstance(angle, originX, originY);
    return rotation.transform(geometry);
  }

  /**
   * Rotates a geometry by a given angle in radians around a given origin point.
   *
   * @param geometry The input geometry to rotate.
   * @param angle The angle in radians to rotate the geometry.
   * @param pointOrigin The origin point around which to rotate.
   * @return The rotated geometry.
   * @throws IllegalArgumentException if the pointOrigin is not a Point geometry.
   */
  @PassEmpty
  public static Geometry rotate(Geometry geometry, double angle, Geometry pointOrigin) {
    if (geometry == null || geometry.isEmpty()) {
      return geometry;
    }
    if (pointOrigin == null || pointOrigin.isEmpty() || !(pointOrigin instanceof Point)) {
      throw new IllegalArgumentException("The origin must be a non-empty Point geometry.");
    }
    Point origin = (Point) pointOrigin;
    double originX = origin.getX();
    double originY = origin.getY();
    AffineTransformation rotation = AffineTransformation.rotationInstance(angle, originX, originY);
    return rotation.transform(geometry);
  }

  /**
   * This function returns the m coordinate of the closest point in a LineString to the specified
   * Point.
   *
   * @param geom1 The measured LineString to be evaluated.
   * @param geom2 The Point object to find the closest point to.
   * @return The interpolated M value, or null for a null input or an empty, valid input.
   * @throws IllegalArgumentException if the types or SRIDs are incompatible or the line lacks a
   *     measure.
   */
  @PassEmpty
  public static Double interpolatePoint(Geometry geom1, Geometry geom2) {
    if (geom1 == null || geom2 == null) {
      return null;
    }
    if (!(Geometry.TYPENAME_LINESTRING.equalsIgnoreCase(geom1.getGeometryType()))) {
      throw new IllegalArgumentException(
          String.format(
              "First argument is of type %s, should be a LineString.", geom1.getGeometryType()));
    }
    if (!(Geometry.TYPENAME_POINT.equalsIgnoreCase(geom2.getGeometryType()))) {
      throw new IllegalArgumentException(
          String.format(
              "Second argument is of type %s, should be a Point.", geom2.getGeometryType()));
    }
    if (geom1.getSRID() != geom2.getSRID()) {
      throw new IllegalArgumentException(
          String.format(
              "The Line has SRID %d and Point has SRID %d. The Line and Point should be in the same SRID.",
              geom1.getSRID(), geom2.getSRID()));
    }

    return interpolateMeasure((LineString) geom1, (Point) geom2);
  }

  // An empty geometry must not mask a type or SRID error in the input pair.
  @NullOnEmpty
  private static Double interpolateMeasure(LineString line, Point point) {
    if (Float.isNaN((float) line.getCoordinate().getM())) {
      throw new IllegalArgumentException("The given linestring does not have a measure value.");
    }

    CoordinateSequence coordinates = line.getCoordinateSequence();
    Coordinate target = point.getCoordinate();

    // Find the segment closest to the point, keeping the first one along the line on a tie, so a
    // stationary track (a zero-length segment) keeps the measure of its first vertex
    LineSegment segment = new LineSegment();
    int closestIndex = 0;
    double closestFraction = 0;
    double closestDistance = Double.POSITIVE_INFINITY;
    for (int i = 0; i < coordinates.size() - 1; i++) {
      segment.setCoordinates(coordinates.getCoordinate(i), coordinates.getCoordinate(i + 1));
      double distance = segment.distance(target);
      if (distance < closestDistance) {
        closestDistance = distance;
        closestIndex = i;
        closestFraction =
            segment.getLength() == 0
                ? 0
                : Math.max(0, Math.min(1, segment.projectionFactor(target)));
      }
    }

    // Interpolate the M value between the two vertices of that segment. Measures need not be
    // proportional to length, so the line's first and last measures alone are not enough.
    double startM = coordinates.getM(closestIndex);
    double endM = coordinates.getM(closestIndex + 1);
    return startM + closestFraction * (endM - startM);
  }

  /**
   * Computes the straight skeleton of an areal geometry. The straight skeleton is a method of
   * representing a polygon by a topological skeleton, formed by a continuous shrinking process
   * where each edge moves inward in parallel at a uniform speed.
   *
   * <p>This implementation uses the campskeleton library which implements the weighted straight
   * skeleton algorithm based on Felkel's approach. The result represents the "skeleton" or
   * centerline of the polygon.
   *
   * @param geometry The areal geometry (Polygon or MultiPolygon)
   * @return A MultiLineString representing the straight skeleton, or null if input is null/empty
   */
  @PassEmpty
  public static Geometry straightSkeleton(Geometry geometry) {
    return straightSkeleton(geometry, 0);
  }

  /**
   * Computes the straight skeleton of an areal geometry with optional vertex simplification.
   *
   * <p>The straight skeleton is a method of representing a polygon by a topological skeleton,
   * formed by a continuous shrinking process where each edge moves inward in parallel at a uniform
   * speed.
   *
   * <p>For polygons with many vertices, performance can be improved by limiting the vertex count.
   * The algorithm will merge the shortest edges until the vertex count is reduced to the specified
   * limit.
   *
   * @param geometry The areal geometry (Polygon or MultiPolygon)
   * @param maxVertices Maximum number of vertices per polygon (0 to disable simplification).
   *     Recommended: 100-500 for performance
   * @return A MultiLineString representing the straight skeleton, or null if input is null/empty
   */
  @NullOnEmpty
  public static Geometry straightSkeleton(Geometry geometry, Integer maxVertices) {
    // Check if the geometry is areal (Polygon or MultiPolygon)
    if (!(geometry instanceof Polygon || geometry instanceof MultiPolygon)) {
      throw new IllegalArgumentException(
          "ST_StraightSkeleton only supports Polygon and MultiPolygon geometries");
    }

    GeometryFactory factory = geometry.getFactory();

    // Use straight skeleton algorithm with optional simplification
    int maxVerts = (maxVertices != null) ? maxVertices : 0;
    return computeStraightSkeleton(geometry, factory, maxVerts);
  }

  /**
   * Computes an approximate medial axis of an areal geometry by computing the straight skeleton and
   * filtering to keep only interior edges.
   *
   * <p>The medial axis is approximated by first computing the straight skeleton, then filtering to
   * keep only edges where both endpoints are interior to the polygon (not on the boundary). This
   * produces a cleaner skeleton by removing branches that extend to the boundary.
   *
   * @param geometry The areal geometry (Polygon or MultiPolygon)
   * @return A MultiLineString representing the approximate medial axis, or null if input is
   *     null/empty
   */
  @PassEmpty
  public static Geometry approximateMedialAxis(Geometry geometry) {
    return approximateMedialAxis(geometry, 0);
  }

  /**
   * Computes an approximate medial axis of an areal geometry by computing the straight skeleton and
   * filtering to keep only interior edges, with optional vertex simplification.
   *
   * <p>The medial axis is approximated by first computing the straight skeleton, then filtering to
   * keep only edges where both endpoints are interior to the polygon (not on the boundary). This
   * produces a cleaner skeleton by removing branches that extend to the boundary.
   *
   * <p>For polygons with many vertices, performance can be improved by limiting the vertex count
   * before computing the skeleton. The algorithm will merge the shortest edges until the vertex
   * count is reduced to the specified limit.
   *
   * @param geometry The areal geometry (Polygon or MultiPolygon)
   * @param maxVertices Maximum number of vertices per polygon (0 to disable simplification).
   *     Recommended: 100-500 for performance
   * @return A MultiLineString representing the approximate medial axis, or null if input is
   *     null/empty
   */
  @NullOnEmpty
  public static Geometry approximateMedialAxis(Geometry geometry, Integer maxVertices) {
    // Check if the geometry is areal (Polygon or MultiPolygon)
    if (!(geometry instanceof Polygon || geometry instanceof MultiPolygon)) {
      throw new IllegalArgumentException(
          "ST_ApproximateMedialAxis only supports Polygon and MultiPolygon geometries");
    }

    GeometryFactory factory = geometry.getFactory();

    // Compute the straight skeleton with optional vertex simplification
    Geometry skeleton = straightSkeleton(geometry, maxVertices);

    if (skeleton == null || skeleton.isEmpty()) {
      return skeleton;
    }

    // Filter to keep only interior edges (not touching boundary)
    return filterInteriorEdges(skeleton, geometry, factory);
  }

  /**
   * Compute the straight skeleton of a geometry.
   *
   * <p>This method implements the straight skeleton algorithm, which simulates continuous inward
   * movement of polygon edges to construct the skeleton. The algorithm processes edge and split
   * events in temporal order.
   *
   * @param geometry The input geometry (Polygon or MultiPolygon)
   * @param factory GeometryFactory for creating result geometries
   * @return MultiLineString representing the straight skeleton
   */
  private static Geometry computeStraightSkeleton(
      Geometry geometry, GeometryFactory factory, int maxVertices) {
    try {
      // Handle MultiPolygon by processing each polygon separately
      if (geometry instanceof MultiPolygon) {
        MultiPolygon multiPoly = (MultiPolygon) geometry;
        java.util.List<LineString> allEdges = new java.util.ArrayList<>();

        for (int i = 0; i < multiPoly.getNumGeometries(); i++) {
          Polygon poly = (Polygon) multiPoly.getGeometryN(i);
          StraightSkeleton skeleton = new StraightSkeleton();
          Geometry skeletonGeom = skeleton.computeSkeleton(poly, maxVertices);

          if (skeletonGeom != null && !skeletonGeom.isEmpty()) {
            // Extract LineStrings from the skeleton geometry
            for (int j = 0; j < skeletonGeom.getNumGeometries(); j++) {
              allEdges.add((LineString) skeletonGeom.getGeometryN(j));
            }
          }
        }

        if (allEdges.isEmpty()) {
          return factory.createMultiLineString(new LineString[0]);
        }

        Geometry result = factory.createMultiLineString(allEdges.toArray(new LineString[0]));
        result.setSRID(geometry.getSRID());
        return result;
      } else {
        // Single polygon
        Polygon poly = (Polygon) geometry;
        StraightSkeleton skeleton = new StraightSkeleton();
        Geometry result = skeleton.computeSkeleton(poly, maxVertices);

        if (result != null) {
          result.setSRID(geometry.getSRID());
        }

        return result;
      }
    } catch (Exception e) {
      return factory.createMultiLineString(new LineString[0]);
    }
  }

  /**
   * Filters skeleton edges to keep only interior edges (those that don't touch the polygon
   * boundary).
   *
   * <p>An edge is considered interior if both of its endpoints are NOT on the polygon boundary.
   * This produces a cleaner medial axis by removing all branches that extend to corners and edges.
   *
   * @param skeleton The straight skeleton as a MultiLineString
   * @param polygon The original polygon geometry
   * @param factory GeometryFactory for creating result geometries
   * @return MultiLineString containing only interior skeleton edges
   */
  private static Geometry filterInteriorEdges(
      Geometry skeleton, Geometry polygon, GeometryFactory factory) {
    java.util.List<LineString> interiorEdges = new java.util.ArrayList<>();

    // Get the polygon boundary for distance checking
    Geometry boundary = polygon.getBoundary();

    // Distance threshold for considering a point "on" the boundary
    final double BOUNDARY_TOLERANCE = 1e-6;

    // Check each skeleton edge
    for (int i = 0; i < skeleton.getNumGeometries(); i++) {
      LineString edge = (LineString) skeleton.getGeometryN(i);

      Coordinate start = edge.getCoordinateN(0);
      Coordinate end = edge.getCoordinateN(edge.getNumPoints() - 1);

      // Check if both endpoints are interior (not on boundary)
      Point startPoint = factory.createPoint(start);
      Point endPoint = factory.createPoint(end);

      double startDist = boundary.distance(startPoint);
      double endDist = boundary.distance(endPoint);

      // Keep edge only if BOTH endpoints are interior (away from boundary)
      if (startDist > BOUNDARY_TOLERANCE && endDist > BOUNDARY_TOLERANCE) {
        interiorEdges.add(edge);
      }
    }

    // Return the filtered edges, preserving SRID from input polygon
    Geometry result = factory.createMultiLineString(interiorEdges.toArray(new LineString[0]));
    result.setSRID(polygon.getSRID());
    return result;
  }
}
