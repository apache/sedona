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
import com.google.common.geometry.S2LatLng;
import com.google.common.geometry.S2Point;
import java.util.Set;
import javax.measure.Unit;
import javax.measure.quantity.Length;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.sedona.common.FunctionsGeoTools;
import org.apache.sedona.common.S2Geography.Distance;
import org.apache.sedona.common.S2Geography.ShapeIndexGeography;
import org.apache.sedona.common.S2Geography.WkbS2Shape;
import org.apache.sedona.common.sphere.Haversine;
import org.apache.sedona.common.utils.CachedCRSTransformFinder;
import org.apache.sedona.common.utils.GeomUtils;
import org.apache.sedona.common.utils.RasterUtils;
import org.geotools.api.referencing.FactoryException;
import org.geotools.api.referencing.ReferenceIdentifier;
import org.geotools.api.referencing.crs.CoordinateReferenceSystem;
import org.geotools.api.referencing.crs.GeographicCRS;
import org.geotools.api.referencing.crs.ProjectedCRS;
import org.geotools.api.referencing.cs.AxisDirection;
import org.geotools.api.referencing.cs.CoordinateSystem;
import org.geotools.api.referencing.operation.MathTransform;
import org.geotools.api.referencing.operation.TransformException;
import org.geotools.coverage.grid.GridCoverage2D;
import org.geotools.geometry.jts.JTS;
import org.geotools.referencing.CRS;
import org.geotools.referencing.crs.DefaultEngineeringCRS;
import org.geotools.referencing.crs.DefaultGeographicCRS;
import org.locationtech.jts.algorithm.Orientation;
import org.locationtech.jts.algorithm.PointLocation;
import org.locationtech.jts.algorithm.locate.SimplePointInAreaLocator;
import org.locationtech.jts.geom.Coordinate;
import org.locationtech.jts.geom.CoordinateList;
import org.locationtech.jts.geom.Envelope;
import org.locationtech.jts.geom.Geometry;
import org.locationtech.jts.geom.GeometryCollection;
import org.locationtech.jts.geom.GeometryFactory;
import org.locationtech.jts.geom.LineSegment;
import org.locationtech.jts.geom.LineString;
import org.locationtech.jts.geom.LinearRing;
import org.locationtech.jts.geom.Location;
import org.locationtech.jts.geom.Point;
import org.locationtech.jts.geom.Polygon;
import org.locationtech.jts.geom.util.GeometryEditor;
import org.locationtech.jts.io.ByteOrderValues;
import org.locationtech.jts.io.WKBWriter;
import si.uom.SI;

public class RasterPredicates {
  /**
   * Test if a raster intersects a query window. A raster or a query window without a CRS is taken
   * to be in WGS84. If the two are in different CRSs, a point or a multipoint is transformed into
   * the CRS of the raster and tested against the raster's footprint there. A line or a polygon, or
   * a point the raster's CRS cannot take, and the footprint are both transformed to WGS84 and
   * tested there. Please note that the CRS transformation will be lenient, which means that the
   * transformation may not be accurate.
   *
   * @param raster the raster
   * @param geometry the query window
   * @return true if the raster intersects the query window
   */
  public static boolean rsIntersects(GridCoverage2D raster, Geometry geometry) {
    CoordinateReferenceSystem rasterCRS = raster.getCoordinateReferenceSystem();
    if (neitherHasACRS(rasterCRS, geometry)) {
      return footprintOf(raster).intersects(geometry);
    }
    return intersects(footprintOf(raster), rasterCRS, geometry);
  }

  /**
   * Whether a raster and a geometry are compared as they are, because neither has a CRS. A missing
   * CRS equals a missing CRS, and it is not read as WGS84: a value without a CRS is not compared
   * with a value that has one. A geometry has a CRS when it has an SRID. A raster has one unless
   * {@link RasterUtils#hasCRS} says otherwise, so a raster in a CRS without an EPSG code has one,
   * although its SRID is 0.
   *
   * <p>A local CRS is a CRS, and nothing can be transformed into it or out of it, so a raster in
   * one is not compared with a geometry at all: no SRID says that a geometry is in that CRS.
   *
   * <p>This is the rule of RS_Intersects, RS_Contains and RS_Within, and it is checked where they
   * are called. The functions that rasterize a geometry do not come through here.
   *
   * @return true if neither has a CRS, false if both have one
   * @throws IllegalArgumentException if only one of the two has a CRS, or the raster is in a local
   *     CRS
   */
  private static boolean neitherHasACRS(CoordinateReferenceSystem rasterCRS, Geometry geometry) {
    boolean rasterHasOne = RasterUtils.hasCRS(rasterCRS);
    boolean geometryHasOne = geometry.getSRID() > 0;
    if (rasterHasOne && !geometryHasOne) {
      throw new IllegalArgumentException(
          "The raster has a CRS and the geometry has none (its SRID is 0), so the two cannot be "
              + "compared. Set the SRID of the geometry with ST_SetSRID. To compare the "
              + "coordinates as they are, remove the CRS of the raster with RS_SetCRS(raster, '0').");
    }
    if (!rasterHasOne && geometryHasOne) {
      throw new IllegalArgumentException(
          "The geometry is in EPSG:"
              + geometry.getSRID()
              + " and the raster has no CRS, so the two cannot be compared. Set the CRS of the "
              + "raster with RS_SetSRID or RS_SetCRS. To compare the coordinates as they are, "
              + "remove the SRID of the geometry with ST_SetSRID(geom, 0).");
    }
    if (RasterUtils.isLocalCRS(rasterCRS)) {
      throw new IllegalArgumentException(
          "The raster is in a local CRS, which nothing can be transformed into or out of, so it "
              + "cannot be compared with a geometry in EPSG:"
              + geometry.getSRID()
              + ". To compare the coordinates as they are, remove the CRS of the raster with "
              + "RS_SetCRS(raster, '0') and the SRID of the geometry with ST_SetSRID(geom, 0).");
    }
    return !rasterHasOne;
  }

  /**
   * {@link #neitherHasACRS} for two rasters. Two rasters in the same CRS are compared as they are,
   * which is the one way to compare a raster in a local CRS.
   *
   * @throws IllegalArgumentException if only one of the two has a CRS, or one is in a local CRS and
   *     the other in another CRS
   */
  private static void checkCRSOf(GridCoverage2D left, GridCoverage2D right) {
    CoordinateReferenceSystem leftCRS = left.getCoordinateReferenceSystem();
    CoordinateReferenceSystem rightCRS = right.getCoordinateReferenceSystem();
    boolean leftHasOne = RasterUtils.hasCRS(leftCRS);
    boolean rightHasOne = RasterUtils.hasCRS(rightCRS);
    if (leftHasOne != rightHasOne) {
      throw new IllegalArgumentException(
          "One raster has a CRS and the other has none, so the two cannot be compared. Set the "
              + "CRS of the raster without one with RS_SetSRID or RS_SetCRS. To compare the "
              + "coordinates as they are, remove the CRS of the other with RS_SetCRS(raster, '0').");
    }
    boolean leftIsLocal = RasterUtils.isLocalCRS(leftCRS);
    boolean rightIsLocal = RasterUtils.isLocalCRS(rightCRS);
    if ((leftIsLocal || rightIsLocal)
        && leftCRS != rightCRS
        && !(leftIsLocal
            && rightIsLocal
            && RasterUtils.definitionOfLocalCRS(leftCRS)
                .equals(RasterUtils.definitionOfLocalCRS(rightCRS)))) {
      throw new IllegalArgumentException(
          "A raster in a local CRS, which nothing can be transformed into or out of, can only be "
              + "compared with a raster in the same CRS. To compare the coordinates as they are, "
              + "remove the CRS of both rasters with RS_SetCRS(raster, '0').");
    }
  }

  /**
   * {@link #rsIntersects(GridCoverage2D, Geometry)} for a raster given by its footprint and its
   * CRS, for a caller that does not test the raster's convex hull.
   *
   * @param rasterFootprint the raster's footprint, in the raster's CRS
   * @param rasterCRS the raster's CRS
   * @param geometry the query window
   * @return true if the footprint intersects the query window
   */
  static boolean intersects(
      Geometry rasterFootprint, CoordinateReferenceSystem rasterCRS, Geometry geometry) {
    Boolean ofPoints = comparePoints(rasterFootprint, rasterCRS, geometry, false);
    if (ofPoints != null) {
      return ofPoints;
    }
    return intersectsInWGS84(rasterFootprint, rasterCRS, geometry);
  }

  /**
   * Whether a footprint and a geometry intersect once both are transformed to WGS84, where each has
   * straight sides between its vertices. In the same CRS they are compared as they are.
   *
   * <p>RS_Clip asks this about a geometry that it cannot take for what it is in the raster's CRS,
   * see {@link Rasterization#reaches}. It is not what RS_Intersects answers, and does not change
   * with it.
   *
   * @param rasterFootprint the raster's footprint, in the raster's CRS
   * @param rasterCRS the raster's CRS, or null if it has none
   * @param geometry the geometry in its own CRS
   */
  static boolean intersectsInWGS84(
      Geometry rasterFootprint, CoordinateReferenceSystem rasterCRS, Geometry geometry) {
    Pair<Geometry, Geometry> geometries = convertCRSIfNeeded(rasterFootprint, rasterCRS, geometry);
    return geometries.getLeft().intersects(geometries.getRight());
  }

  public static boolean rsContains(GridCoverage2D raster, Geometry geometry) {
    CoordinateReferenceSystem rasterCRS = raster.getCoordinateReferenceSystem();
    boolean asTheyAre = neitherHasACRS(rasterCRS, geometry);
    Geometry footprint = footprintOf(raster);
    if (asTheyAre) {
      return footprint.contains(geometry);
    }
    Boolean ofPoints = comparePoints(footprint, rasterCRS, geometry, true);
    if (ofPoints != null) {
      return ofPoints;
    }
    Pair<Geometry, Geometry> geometries = convertCRSIfNeeded(footprint, rasterCRS, geometry);
    return geometries.getLeft().contains(geometries.getRight());
  }

  public static boolean rsWithin(GridCoverage2D raster, Geometry geometry) {
    if (neitherHasACRS(raster.getCoordinateReferenceSystem(), geometry)) {
      return footprintOf(raster).within(geometry);
    }
    Pair<Geometry, Geometry> geometries = convertCRSIfNeeded(raster, geometry);
    Geometry rasterGeometry = geometries.getLeft();
    Geometry queryWindow = geometries.getRight();
    return rasterGeometry.within(queryWindow);
  }

  public static boolean rsIntersects(GridCoverage2D left, GridCoverage2D right) {
    checkCRSOf(left, right);
    Pair<Geometry, Geometry> geometries = convertCRSIfNeeded(left, right);
    Geometry leftGeometry = geometries.getLeft();
    Geometry rightGeometry = geometries.getRight();
    return leftGeometry.intersects(rightGeometry);
  }

  public static boolean rsContains(GridCoverage2D left, GridCoverage2D right) {
    checkCRSOf(left, right);
    Pair<Geometry, Geometry> geometries = convertCRSIfNeeded(left, right);
    Geometry leftGeometry = geometries.getLeft();
    Geometry rightGeometry = geometries.getRight();
    return leftGeometry.contains(rightGeometry);
  }

  /**
   * Test if a raster is within {@code distance} meters of a geometry. Both shapes are projected to
   * WGS84 unconditionally so the distance unit is always meters regardless of input CRS, then the
   * minimum spherical distance between the two shapes (NOT centroid-to-centroid — uses S2's {@code
   * ClosestEdgeQuery}) is compared against the threshold. Two raster footprints that overlap or
   * touch therefore satisfy {@code RS_DWithin(a, b, 0)} just like {@link #rsIntersects}, which
   * matches the natural reading of "are these shapes within d meters." The WGS84-only path is also
   * what the join planner's R-tree filter assumes — see {@code
   * TraitJoinQueryBase.toExpandedWGS84EnvelopeRDD} and the {@code isGeography = true} envelope
   * expansion — so the index bound and the per-row predicate share one unit.
   */
  public static boolean rsDWithin(GridCoverage2D raster, Geometry geometry, double distance) {
    requireAPlaceOnTheGlobe(raster);
    if (geometry.getSRID() <= 0) {
      throw new IllegalArgumentException(
          "RS_DWithin measures in meters on the globe, so both sides need a CRS, and the geometry "
              + "has none (its SRID is 0). Set it with ST_SetSRID. For a distance in the units of "
              + "the coordinates, use ST_DWithin(RS_ConvexHull(raster), geom, distance).");
    }
    Pair<Geometry, Geometry> geometries = toWGS84Pair(raster, geometry);
    return geographyDWithin(geometries.getLeft(), geometries.getRight(), distance);
  }

  /** Raster-raster variant of {@link #rsDWithin(GridCoverage2D, Geometry, double)}. */
  public static boolean rsDWithin(GridCoverage2D left, GridCoverage2D right, double distance) {
    requireAPlaceOnTheGlobe(left);
    requireAPlaceOnTheGlobe(right);
    Pair<Geometry, Geometry> geometries = toWGS84Pair(left, right);
    return geographyDWithin(geometries.getLeft(), geometries.getRight(), distance);
  }

  /**
   * RS_DWithin measures in meters on the globe, so it needs a CRS on both sides, also when neither
   * has one: there is no distance in meters between coordinates as they are.
   *
   * @throws IllegalArgumentException if the raster has no CRS, or is in a local CRS
   */
  private static void requireAPlaceOnTheGlobe(GridCoverage2D raster) {
    CoordinateReferenceSystem crs = raster.getCoordinateReferenceSystem();
    if (!RasterUtils.hasCRS(crs)) {
      throw new IllegalArgumentException(
          "RS_DWithin measures in meters on the globe, so both sides need a CRS, and a raster has "
              + "none. Set it with RS_SetSRID or RS_SetCRS. For a distance in the units of the "
              + "coordinates, use ST_DWithin(RS_ConvexHull(raster), geom, distance).");
    }
    if (crs instanceof DefaultEngineeringCRS) {
      throw new IllegalArgumentException(
          "RS_DWithin measures in meters on the globe, and a raster in a local CRS has no place "
              + "on it. For a distance in the units of the coordinates, use "
              + "ST_DWithin(RS_ConvexHull(raster), geom, distance).");
    }
  }

  /**
   * Run S2's {@code ClosestEdgeQuery} on two WGS84 JTS geometries, interpreting ring direction as
   * the spherical interior. The result is the minimum geodesic distance — overlap/touch returns 0 —
   * so the threshold is interpreted strictly as "meters between any two points on the shapes."
   *
   * <p>This intentionally uses a private directed-ring conversion rather than public Geography
   * construction, where polygon ring positions have simple-features semantics independent of
   * winding. Raster convex hulls (especially global mosaics, polar projections, and
   * antimeridian-crossing UTM zones) can cover more than a hemisphere after WGS84 reprojection, so
   * choosing the smaller spherical side would invert the intended footprint. The directed path
   * preserves the orientation set by {@link #orientPolygonForS2} without changing Geography
   * behavior elsewhere.
   */
  private static boolean geographyDWithin(Geometry left, Geometry right, double distance) {
    boolean leftIsPoint = left instanceof Point && !left.isEmpty();
    boolean rightIsPoint = right instanceof Point && !right.isEmpty();

    double radians;
    if (leftIsPoint && rightIsPoint) {
      radians = new S1Angle(toS2Point((Point) left), toS2Point((Point) right)).radians();
    } else {
      WKBWriter writer = new WKBWriter(2, ByteOrderValues.LITTLE_ENDIAN);
      if (leftIsPoint) {
        radians =
            Distance.S2_distancePointToIndex(
                toS2Point((Point) left), toDirectedShapeIndex(right, writer));
      } else if (rightIsPoint) {
        radians =
            Distance.S2_distancePointToIndex(
                toS2Point((Point) right), toDirectedShapeIndex(left, writer));
      } else {
        radians =
            new Distance()
                .S2_distance(
                    toDirectedShapeIndex(left, writer), toDirectedShapeIndex(right, writer));
      }
    }
    return radians * Haversine.AVG_EARTH_RADIUS <= distance;
  }

  private static S2Point toS2Point(Point point) {
    return S2LatLng.fromDegrees(point.getY(), point.getX()).toPoint();
  }

  /**
   * Builds a temporary ShapeIndex whose polygon chains retain the direction supplied by the JTS
   * geometry. Multi-geometries are decomposed into their simple components so the directed behavior
   * never leaks into the general Geography WKB reader.
   */
  private static ShapeIndexGeography toDirectedShapeIndex(Geometry geometry, WKBWriter writer) {
    ShapeIndexGeography result = new ShapeIndexGeography();
    addDirectedShapes(geometry, writer, result);
    return result;
  }

  private static void addDirectedShapes(
      Geometry geometry, WKBWriter writer, ShapeIndexGeography result) {
    if (geometry.isEmpty()) {
      return;
    }
    if (geometry instanceof Polygon) {
      result.shapeIndex.add(WkbS2Shape.withPreservedLoopOrientation(writer.write(geometry)));
      return;
    }
    if (geometry instanceof Point || geometry instanceof LineString) {
      result.shapeIndex.add(WkbS2Shape.withPreservedLoopOrientation(writer.write(geometry)));
      return;
    }
    if (geometry instanceof GeometryCollection) {
      for (int i = 0; i < geometry.getNumGeometries(); i++) {
        addDirectedShapes(geometry.getGeometryN(i), writer, result);
      }
      return;
    }
    throw new IllegalArgumentException(
        "Unsupported JTS geometry for raster distance: " + geometry.getGeometryType());
  }

  /**
   * Returns a polygon whose shell traverses CCW and whose holes traverse CW, as required by the
   * directed S2 shape. Ring position remains authoritative even when the JTS input uses arbitrary
   * winding. The input polygon is returned unchanged when every ring is already oriented correctly.
   */
  private static Polygon orientPolygonForS2(Polygon polygon) {
    if (polygon.isEmpty()) {
      return polygon;
    }

    LinearRing shell = (LinearRing) polygon.getExteriorRing();
    boolean changed = false;
    if (!Orientation.isCCW(shell.getCoordinates())) {
      shell = (LinearRing) shell.reverse();
      changed = true;
    }

    int numHoles = polygon.getNumInteriorRing();
    LinearRing[] holes = new LinearRing[numHoles];
    for (int i = 0; i < numHoles; i++) {
      LinearRing hole = (LinearRing) polygon.getInteriorRingN(i);
      if (Orientation.isCCW(hole.getCoordinates())) {
        hole = (LinearRing) hole.reverse();
        changed = true;
      }
      holes[i] = hole;
    }
    if (!changed) {
      return polygon;
    }

    Polygon oriented = polygon.getFactory().createPolygon(shell, holes);
    oriented.setSRID(polygon.getSRID());
    return oriented;
  }

  private static Pair<Geometry, Geometry> toWGS84Pair(GridCoverage2D raster, Geometry queryWindow) {
    Geometry rasterGeometry;
    try {
      rasterGeometry = GeometryFunctions.convexHull(raster);
    } catch (FactoryException | TransformException e) {
      throw new RuntimeException("Failed to calculate the convex hull of the raster", e);
    }

    CoordinateReferenceSystem rasterCRS = raster.getCoordinateReferenceSystem();
    if (rasterCRS == null || rasterCRS instanceof DefaultEngineeringCRS) {
      rasterCRS = DefaultGeographicCRS.WGS84;
    }

    int queryWindowSRID = queryWindow.getSRID();
    if (queryWindowSRID <= 0) {
      queryWindowSRID = 4326;
    }
    CoordinateReferenceSystem queryWindowCRS = FunctionsGeoTools.sridToCRS(queryWindowSRID);

    return outlinesToWGS84(rasterGeometry, rasterCRS, queryWindow, queryWindowCRS);
  }

  private static Pair<Geometry, Geometry> toWGS84Pair(GridCoverage2D left, GridCoverage2D right) {
    Geometry leftGeometry;
    Geometry rightGeometry;
    try {
      leftGeometry = GeometryFunctions.convexHull(left);
      rightGeometry = GeometryFunctions.convexHull(right);
    } catch (FactoryException | TransformException e) {
      throw new RuntimeException("Failed to calculate the convex hull of the raster", e);
    }

    CoordinateReferenceSystem leftCRS = left.getCoordinateReferenceSystem();
    if (leftCRS == null || leftCRS instanceof DefaultEngineeringCRS) {
      leftCRS = DefaultGeographicCRS.WGS84;
    }
    CoordinateReferenceSystem rightCRS = right.getCoordinateReferenceSystem();
    if (rightCRS == null || rightCRS instanceof DefaultEngineeringCRS) {
      rightCRS = DefaultGeographicCRS.WGS84;
    }

    return outlinesToWGS84(leftGeometry, leftCRS, rightGeometry, rightCRS);
  }

  private static final double DWITHIN_SEGMENT_DEGREES = 0.05;

  private static final double DWITHIN_SEGMENT_METERS = 2000;

  private static final int DWITHIN_MAX_SEGMENTS = 10_000;

  private static Pair<Geometry, Geometry> outlinesToWGS84(
      Geometry left,
      CoordinateReferenceSystem leftCRS,
      Geometry right,
      CoordinateReferenceSystem rightCRS) {
    if (isBeyondGlobe(left, leftCRS) || isBeyondGlobe(right, rightCRS)) {
      return Pair.of(
          orientForS2(transformGeometryToWGS84(left, leftCRS), false),
          orientForS2(transformGeometryToWGS84(right, rightCRS), false));
    }
    return Pair.of(outlineToWGS84(left, leftCRS), outlineToWGS84(right, rightCRS));
  }

  private static boolean isBeyondGlobe(Geometry outline, CoordinateReferenceSystem crs) {
    if (!(crs instanceof GeographicCRS)) {
      return false;
    }
    Envelope envelope = outline.getEnvelopeInternal();
    boolean latitudeFirst =
        AxisDirection.NORTH.equals(crs.getCoordinateSystem().getAxis(0).getDirection());
    double west = latitudeFirst ? envelope.getMinY() : envelope.getMinX();
    double east = latitudeFirst ? envelope.getMaxY() : envelope.getMaxX();
    double south = latitudeFirst ? envelope.getMinX() : envelope.getMinY();
    double north = latitudeFirst ? envelope.getMaxX() : envelope.getMaxY();
    return west < -180 || east > 180 || south < -90 || north > 90;
  }

  private static Geometry orientForS2(Geometry outline, boolean mirrored) {
    return new GeometryEditor()
        .edit(
            outline,
            new GeometryEditor.GeometryEditorOperation() {
              @Override
              public Geometry edit(Geometry part, GeometryFactory factory) {
                if (part instanceof Polygon) {
                  Polygon oriented = orientPolygonForS2((Polygon) part);
                  return mirrored ? oriented.reverse() : oriented;
                }
                return part;
              }
            });
  }

  private static Geometry outlineToWGS84(Geometry outline, CoordinateReferenceSystem crs) {
    if (outline.isEmpty()) {
      return outline;
    }
    double segment = DWITHIN_SEGMENT_DEGREES;
    if (!(crs instanceof GeographicCRS)) {
      Unit<?> unit = crs.getCoordinateSystem().getAxis(0).getUnit();
      segment =
          unit.isCompatible(SI.METRE)
              ? unit.asType(Length.class)
                  .getConverterTo(SI.METRE)
                  .inverse()
                  .convert(DWITHIN_SEGMENT_METERS)
              : DWITHIN_SEGMENT_METERS;
    }
    double piece = Math.max(segment, outline.getLength() / DWITHIN_MAX_SEGMENTS);
    try {
      MathTransform transform =
          CachedCRSTransformFinder.findTransform(crs, DefaultGeographicCRS.WGS84);
      boolean mirrored =
          isMirrored(transform, outline.getEnvelopeInternal().centre(), segment / 100);
      boolean wraps = outline.getEnvelopeInternal().getWidth() == 360;
      Geometry prepared =
          new GeometryEditor()
              .edit(
                  orientForS2(outline, mirrored),
                  new GeometryEditor.CoordinateOperation() {
                    @Override
                    public Coordinate[] edit(Coordinate[] coordinates, Geometry part) {
                      return densify(coordinates, piece, transform.isIdentity(), wraps);
                    }
                  });
      return JTS.transform(prepared, transform);
    } catch (TransformException e) {
      throw new RuntimeException("Cannot transform CRS for evaluating predicate", e);
    }
  }

  private static boolean isMirrored(MathTransform transform, Coordinate at, double step)
      throws TransformException {
    double[] points = {at.x, at.y, at.x + step, at.y, at.x, at.y + step};
    transform.transform(points, 0, points, 0, 3);
    S2Point origin = S2LatLng.fromDegrees(points[1], points[0]).toPoint();
    S2Point east = S2LatLng.fromDegrees(points[3], points[2]).toPoint();
    S2Point north = S2LatLng.fromDegrees(points[5], points[4]).toPoint();
    return origin.dotProd(S2Point.crossProd(S2Point.sub(east, origin), S2Point.sub(north, origin)))
        < 0;
  }

  private static Coordinate[] densify(
      Coordinate[] coordinates, double piece, boolean isLonLat, boolean wraps) {
    CoordinateList densified = new CoordinateList();
    for (int i = 0; i < coordinates.length; i++) {
      if (i > 0) {
        LineSegment side = new LineSegment(coordinates[i - 1], coordinates[i]);
        boolean isMeridian =
            side.p0.x == side.p1.x && (wraps || Math.abs(side.p1.y - side.p0.y) < 180);
        boolean isPole = side.p0.y == side.p1.y && Math.abs(side.p0.y) == 90;
        boolean isGreatCircle = isLonLat && (isMeridian || isPole);
        int pieces = isGreatCircle ? 1 : (int) Math.ceil(side.getLength() / piece);
        for (int j = 1; j < pieces; j++) {
          densified.add(side.pointAlong((double) j / pieces), true);
        }
      }
      densified.add(coordinates[i].copy(), true);
    }
    return densified.toCoordinateArray();
  }

  private static Geometry footprintOf(GridCoverage2D raster) {
    try {
      return GeometryFunctions.convexHull(raster);
    } catch (FactoryException | TransformException e) {
      throw new RuntimeException("Failed to calculate the convex hull of the raster", e);
    }
  }

  private static Pair<Geometry, Geometry> convertCRSIfNeeded(
      GridCoverage2D raster, Geometry queryWindow) {
    return convertCRSIfNeeded(
        footprintOf(raster), raster.getCoordinateReferenceSystem(), queryWindow);
  }

  private static Pair<Geometry, Geometry> convertCRSIfNeeded(
      Geometry rasterGeometry, CoordinateReferenceSystem rasterCRS, Geometry queryWindow) {
    if (rasterCRS == null || rasterCRS instanceof DefaultEngineeringCRS) {
      rasterCRS = DefaultGeographicCRS.WGS84;
    }

    int queryWindowSRID = queryWindow.getSRID();
    if (queryWindowSRID <= 0) {
      queryWindowSRID = 4326;
    }

    if (isCRSMatchesSRID(rasterCRS, queryWindowSRID)) {
      // Fast path: The CRS of the query window has the same EPSG code as the raster, so we don't
      // need to decode the CRS of the query window and transform it.
      return Pair.of(rasterGeometry, queryWindow);
    }

    // Raster has a non-authoritative CRS, or the CRS of the raster is different from the
    // CRS of the query window. We'll transform both sides to a common CRS (WGS84) before
    // testing for relationship. A query window made of points does not come here from
    // RS_Intersects and RS_Contains, see comparePoints.
    CoordinateReferenceSystem queryWindowCRS;
    queryWindowCRS = FunctionsGeoTools.sridToCRS(queryWindowSRID);
    Geometry transformedQueryWindow = transformGeometryToWGS84(queryWindow, queryWindowCRS);

    // Transform the raster envelope. Here we don't use the envelope transformation method
    // provided by GeoTools since it performs poorly when the raster envelope crosses the
    // anti-meridian.
    Geometry transformedRasterGeometry = transformGeometryToWGS84(rasterGeometry, rasterCRS);
    return Pair.of(transformedRasterGeometry, transformedQueryWindow);
  }

  /**
   * How far a vertex may be from where it started after it has been transformed into the raster's
   * CRS and back, as a fraction of the size of its coordinates: about 20 m for a longitude and
   * latitude, 10 m for a projected coordinate of 10,000 km.
   *
   * <p>Vertices a projection is made for return within a thousandth of that, and vertices it has no
   * coordinates for return hundreds of kilometres away or not at all. Between the two is the
   * transverse Mercator projection of the UTM zones, which GeoTools computes with a series that
   * loses accuracy with the distance from the central meridian. A vertex returns within this
   * tolerance up to 17 to 20 degrees of longitude from it, where its coordinates in the zone are
   * within 5 m of the right ones. At 30 degrees they are up to 120 m off, and at 40 degrees up to
   * 1.5 km.
   */
  private static final double ROUND_TRIP_TOLERANCE = 1e-6;

  /**
   * How near a side of a raster a point is taken to be on it, as a fraction of the size of its
   * coordinates, or of 10,000 where they are smaller: 4 micrometres at a northing of 4,000 km. To
   * that comes twice what the point misses itself by when it goes back to its own CRS and into the
   * raster's once more, which is a centimetre where the datum changes.
   *
   * <p>A transformation is not exact. GeoTools takes the equator to y = -7.08e-10 m in Web
   * Mercator, so without this a point on the side that two tiles share there would be in the
   * southern tile and not on the side of the northern one.
   */
  private static final double SIDE_TOLERANCE = 1e-12;

  /**
   * Compares a geometry made of points with a raster in another CRS, point by point.
   *
   * <p>A point is transformed into the CRS of the raster and compared with the footprint there,
   * where the sides of the footprint are straight and are curves in every other CRS. A point that
   * CRS cannot take is compared in WGS84 with the footprint transformed there, as a line or a
   * polygon is, unless it is in longitude and latitude outside the ranges of its CRS: such a point
   * is in no raster. So a point is in a raster or not whatever it is collected with.
   *
   * @param footprint the footprint of the raster, in its CRS
   * @param rasterCRS the CRS of the raster
   * @param geometry the geometry
   * @param contains whether the raster is asked to contain the geometry, and otherwise to intersect
   *     it
   * @return the answer, or null for a geometry that is compared as a whole: one with a line or a
   *     polygon in it, or one in the CRS of the raster
   */
  private static Boolean comparePoints(
      Geometry footprint,
      CoordinateReferenceSystem rasterCRS,
      Geometry geometry,
      boolean contains) {
    if (geometry.getDimension() != 0
        || !(footprint instanceof Polygon)
        || ((Polygon) footprint).getNumInteriorRing() > 0) {
      return null;
    }
    if (rasterCRS == null || rasterCRS instanceof DefaultEngineeringCRS) {
      rasterCRS = DefaultGeographicCRS.WGS84;
    }
    int srid = geometry.getSRID() <= 0 ? 4326 : geometry.getSRID();
    if (isCRSMatchesSRID(rasterCRS, srid)) {
      return null;
    }
    CoordinateReferenceSystem crs = crsOf(srid);
    IntoRasterCRS intoRasterCRS;
    try {
      intoRasterCRS =
          new IntoRasterCRS(
              crs, rasterCRS, ((Polygon) footprint).getExteriorRing().getCoordinates());
    } catch (TransformException e) {
      return null;
    }

    Geometry footprintInWGS84 = null;
    boolean isInside = false;
    for (Coordinate vertex : geometry.getCoordinates()) {
      int location = intoRasterCRS.locate(vertex);
      if (location == Location.NONE
          && crs instanceof GeographicCRS
          && !isInTheRangeOf(crs, vertex.x, vertex.y)) {
        // No place: the way from another datum to WGS84 would take 185 degrees east to 175 west.
        location = Location.EXTERIOR;
      } else if (location == Location.NONE) {
        if (footprintInWGS84 == null) {
          footprintInWGS84 = transformGeometryToWGS84(footprint, rasterCRS);
        }
        Coordinate inWGS84 =
            transformGeometryToWGS84(geometry.getFactory().createPoint(vertex), crs)
                .getCoordinate();
        location =
            inWGS84 == null
                ? Location.EXTERIOR
                : SimplePointInAreaLocator.locate(inWGS84, footprintInWGS84);
      }
      if (location == Location.EXTERIOR) {
        if (contains) {
          return false;
        }
      } else if (!contains) {
        return true;
      } else if (location == Location.INTERIOR) {
        isInside = true;
      }
    }
    // A raster contains points that are in it or on its sides, if one of them is in it.
    return contains && isInside;
  }

  /**
   * Whether a vertex has returned to where it started. In longitude and latitude a difference in
   * longitude is taken around the globe and counts for less towards a pole, where every longitude
   * is the same place.
   *
   * <p>A longitude outside -180 to 180 has not: a projection takes 237 degrees east to where it
   * takes 123 degrees west, and in WGS84, where a raster is compared with what its CRS cannot take
   * and where a join looks for it, the two are 360 degrees apart. Such a vertex is compared there,
   * or is in no raster if it is outside the ranges of its CRS, see {@link #comparePoints}.
   */
  private static boolean isSamePlace(
      Coordinate start, Coordinate returned, boolean isLongitudeLatitude) {
    double dx = Math.abs(returned.x - start.x);
    if (isLongitudeLatitude) {
      if (Math.abs(start.x) > 180 || Math.abs(start.y) > 90) {
        return false;
      }
      dx = Math.min(dx, Math.abs(360 - dx)) * Math.cos(Math.toRadians(start.y));
    }
    double dy = Math.abs(returned.y - start.y);
    // False for a coordinate that is not a number as well.
    return Math.max(Math.abs(dx), dy) <= ROUND_TRIP_TOLERANCE * sizeOf(start);
  }

  private static double sizeOf(Coordinate coordinate) {
    return Math.max(1, Math.max(Math.abs(coordinate.x), Math.abs(coordinate.y)));
  }

  /**
   * The CRS of an SRID. A geometry has two coordinates here, so for a CRS with a height, as
   * EPSG:4979 or a compound CRS, it is the CRS without the height, with its longitude or easting
   * first as everywhere in Sedona. GeoTools gives the horizontal part of a compound CRS in the
   * order of its EPSG code: NAD83 with its latitude first for EPSG:5498, NAD83 with a height. Such
   * a part is taken by its own EPSG code, and the CRS stays as it is if it has none.
   */
  private static CoordinateReferenceSystem crsOf(int srid) {
    CoordinateReferenceSystem crs = FunctionsGeoTools.sridToCRS(srid);
    if (crs.getCoordinateSystem().getDimension() <= 2) {
      return crs;
    }
    CoordinateReferenceSystem withoutHeight = CRS.getHorizontalCRS(crs);
    if (withoutHeight == null || CRS.getAxisOrder(withoutHeight) != CRS.AxisOrder.NORTH_EAST) {
      return withoutHeight == null ? crs : withoutHeight;
    }
    Integer code;
    try {
      code = CRS.lookupEpsgCode(withoutHeight, false);
    } catch (FactoryException e) {
      code = null;
    }
    return code == null ? crs : FunctionsGeoTools.sridToCRS(code);
  }

  /**
   * Whether coordinates of a CRS in longitude and latitude are within the ranges of its axes: -180
   * to 180 degrees of longitude, or -200 to 200 grads, and so on.
   */
  private static boolean isInTheRangeOf(CoordinateReferenceSystem crs, double x, double y) {
    CoordinateSystem axes = crs.getCoordinateSystem();
    return x >= axes.getAxis(0).getMinimumValue()
        && x <= axes.getAxis(0).getMaximumValue()
        && y >= axes.getAxis(1).getMinimumValue()
        && y <= axes.getAxis(1).getMaximumValue();
  }

  /**
   * The longitudes and latitudes a CRS is made from, on its own datum: those a projection is made
   * from, those of a CRS in longitude and latitude, and WGS84 for any other CRS.
   */
  private static CoordinateReferenceSystem longitudesAndLatitudesOf(CoordinateReferenceSystem crs) {
    if (crs instanceof ProjectedCRS) {
      return ((ProjectedCRS) crs).getBaseCRS();
    }
    return crs instanceof GeographicCRS ? crs : DefaultGeographicCRS.WGS84;
  }

  /**
   * Finds where a point of another CRS is in the footprint of a raster, in the CRS of the raster.
   * One is made for one geometry.
   *
   * <p><b>Points the CRS has no coordinates for.</b> A projection has coordinates for a part of the
   * globe only: UTM zone 10 for the longitudes around 123 degrees west, the Mercator projection for
   * everything but the poles. For a point outside that part GeoTools throws in some cases, and only
   * when JVM assertions are enabled in most. Otherwise it returns coordinates that mean nothing,
   * and that can be inside the raster: a point in Siberia gets coordinates inside a tall raster of
   * UTM zone 10. So every point is transformed back as well, and is taken to be in the raster's CRS
   * only when it returns to where it was.
   */
  private static final class IntoRasterCRS {
    private static final int[] TURNS = {0, 360, -360};

    private final CoordinateReferenceSystem crs;
    private final CoordinateReferenceSystem rasterCRS;
    private final MathTransform toRasterCRS;
    private final MathTransform back;
    private final boolean isLongitudeLatitude;
    /** Which coordinate of the raster's CRS is a longitude: 0, 1, or -1 if none is. */
    private final int rasterLongitude;

    private final Coordinate[] footprint;
    /** See {@link #runsPastTheAntimeridian()}. Null until a point is outside the footprint. */
    private Boolean runsPastTheAntimeridian;
    /** From WGS84 into the raster's CRS, for a raster that runs past the antimeridian. */
    private IntoRasterCRS fromWGS84;

    private final double[] source = new double[2];
    private final double[] target = new double[2];
    /** Where the last point came back to from the raster's CRS. */
    private final double[] returned = new double[2];

    IntoRasterCRS(
        CoordinateReferenceSystem crs, CoordinateReferenceSystem rasterCRS, Coordinate[] footprint)
        throws TransformException {
      this.crs = crs;
      this.rasterCRS = rasterCRS;
      this.toRasterCRS = CachedCRSTransformFinder.findTransform(crs, rasterCRS);
      this.back = toRasterCRS.inverse();
      // The CRS of a geometry has its longitude first. The CRS of a raster can have its latitude
      // first.
      this.isLongitudeLatitude =
          crs instanceof GeographicCRS && CRS.getAxisOrder(crs) == CRS.AxisOrder.EAST_NORTH;
      this.rasterLongitude =
          !(rasterCRS instanceof GeographicCRS)
              ? -1
              : CRS.getAxisOrder(rasterCRS) == CRS.AxisOrder.NORTH_EAST ? 1 : 0;
      this.footprint = footprint;
    }

    /**
     * @param vertex a point in its own CRS
     * @return {@link Location#INTERIOR}, {@link Location#BOUNDARY} or {@link Location#EXTERIOR} of
     *     the footprint, or {@link Location#NONE} for a point the raster's CRS cannot take
     */
    int locate(Coordinate vertex) {
      Coordinate inRasterCRS = transform(vertex, 0);
      if (inRasterCRS == null) {
        return Location.NONE;
      }
      int location = locateInFootprint(inRasterCRS);
      if (location == Location.EXTERIOR && runsPastTheAntimeridian()) {
        location = fromWGS84.locateATurnAway(inRasterCRS);
      }
      return location;
    }

    /**
     * Whether a corner of a raster in a projected CRS is past 180 degrees east or west, as the
     * eastern corners of a Web Mercator mosaic from 170 to 190 degrees east are. A projection that
     * does not take a longitude around the globe has the place at 175 degrees west at the western
     * end of its world, and such a raster has it a turn of longitude further east.
     *
     * <p>It is found once, for the first point that is outside the footprint.
     */
    private boolean runsPastTheAntimeridian() {
      if (runsPastTheAntimeridian == null) {
        runsPastTheAntimeridian = false;
        if (rasterLongitude >= 0) {
          return false;
        }
        try {
          MathTransform toWGS84 =
              CachedCRSTransformFinder.findTransform(rasterCRS, DefaultGeographicCRS.WGS84);
          // The first corner closes the ring as well.
          for (int i = 1; i < footprint.length; i++) {
            source[0] = footprint[i].x;
            source[1] = footprint[i].y;
            toWGS84.transform(source, 0, target, 0, 1);
            runsPastTheAntimeridian |= Math.abs(target[0]) > 180;
          }
          if (runsPastTheAntimeridian) {
            fromWGS84 = new IntoRasterCRS(DefaultGeographicCRS.WGS84, rasterCRS, footprint);
          }
        } catch (TransformException | RuntimeException e) {
          // A raster with a corner that has no longitude is compared where its CRS has a point.
          runsPastTheAntimeridian = false;
        }
      }
      return runsPastTheAntimeridian;
    }

    /**
     * Called on {@link #fromWGS84}. A turn is 360 degrees there, whatever the CRS of the point
     * counts its longitudes in.
     *
     * @param inRasterCRS a point in the raster's CRS, outside the footprint
     * @return where the footprint has its place at the longitudes a turn from the one it is at
     */
    private int locateATurnAway(Coordinate inRasterCRS) {
      source[0] = inRasterCRS.x;
      source[1] = inRasterCRS.y;
      try {
        back.transform(source, 0, returned, 0, 1);
      } catch (TransformException | RuntimeException e) {
        return Location.EXTERIOR;
      }
      // A point of a projected CRS can be past the end of its world itself, and is turned from the
      // longitude between -180 and 180.
      double longitude = returned[0];
      Coordinate usual = new Coordinate(longitude - 360 * Math.rint(longitude / 360), returned[1]);
      for (int turn : TURNS) {
        Coordinate copy = usual.x + turn == longitude ? null : transform(usual, turn);
        int location = copy == null ? Location.EXTERIOR : locateInFootprint(copy);
        if (location != Location.EXTERIOR) {
          return location;
        }
      }
      return Location.EXTERIOR;
    }

    /**
     * @param vertex a point in its own CRS
     * @param turn degrees to add to its longitude
     * @return the point in the raster's CRS, or null if that CRS cannot take it
     */
    private Coordinate transform(Coordinate vertex, int turn) {
      source[0] = vertex.x + turn;
      source[1] = vertex.y;
      try {
        toRasterCRS.transform(source, 0, target, 0, 1);
        // A longitude of the raster's own that is outside -180 to 180 is not where a join looks
        // for the point: GeoTools takes a Web Mercator x of 26,160,080 m to 235 degrees east.
        if (rasterLongitude >= 0
            && (Math.abs(target[rasterLongitude]) > 180
                || Math.abs(target[1 - rasterLongitude]) > 90)) {
          return null;
        }
        back.transform(target, 0, returned, 0, 1);
      } catch (TransformException | RuntimeException e) {
        // GeoTools has an IllegalArgumentException as well, for a latitude it cannot write into
        // the warning it logs about a coordinate that is out of range.
        return null;
      }
      return isSamePlace(vertex, new Coordinate(returned[0], returned[1]), isLongitudeLatitude)
              || isPlaceOfTheRastersProjection(source[0], source[1])
          ? new Coordinate(target[0], target[1])
          : null;
    }

    /**
     * Whether a point that does not come back from the raster's CRS to where it was is a place all
     * the same: the raster's projection takes the point's longitude and latitude on the raster's
     * datum back to themselves. Where the datum changes, GeoTools drops the height that the change
     * gives a point, so a point of the projection of a sphere, such as EPSG:3408 or EPSG:2163,
     * comes back from WGS84 up to 130 m from where it was.
     *
     * <p>The raster's projection is asked at the longitude and latitude, not where the point is in
     * the raster's CRS: far from its central meridian, the projection of a UTM zone gives a point
     * coordinates that come back to themselves through it, and mean nothing.
     */
    private boolean isPlaceOfTheRastersProjection(double x, double y) {
      if (isLongitudeLatitude && !isInTheRangeOf(crs, x, y)) {
        return false;
      }
      if (rasterLongitude >= 0) {
        // The longitude and latitude of a raster in longitude and latitude are places.
        return true;
      }
      CoordinateReferenceSystem rasterLongitudesAndLatitudes = longitudesAndLatitudesOf(rasterCRS);
      MathTransform rasterProjection =
          CachedCRSTransformFinder.findTransform(rasterCRS, rasterLongitudesAndLatitudes);
      double[] longitudeAndLatitude = {x, y};
      double[] back = new double[2];
      try {
        CachedCRSTransformFinder.findTransform(crs, rasterLongitudesAndLatitudes)
            .transform(longitudeAndLatitude, 0, longitudeAndLatitude, 0, 1);
        rasterProjection.inverse().transform(longitudeAndLatitude, 0, back, 0, 1);
        rasterProjection.transform(back, 0, back, 0, 1);
      } catch (TransformException | RuntimeException e) {
        return false;
      }
      return isSamePlace(
          new Coordinate(longitudeAndLatitude[0], longitudeAndLatitude[1]),
          new Coordinate(back[0], back[1]),
          false);
    }

    /** Where the point that was transformed last is in the footprint, see SIDE_TOLERANCE. */
    private int locateInFootprint(Coordinate point) {
      double size = sizeOf(point);
      double distance =
          org.locationtech.jts.algorithm.Distance.pointToSegmentString(point, footprint);
      if (distance <= ROUND_TRIP_TOLERANCE * size
          && distance <= SIDE_TOLERANCE * Math.max(1e4, size) + 2 * miss(point)) {
        return Location.BOUNDARY;
      }
      return PointLocation.locateInRing(point, footprint);
    }

    /**
     * How far the point that was transformed last is from itself after it has gone back to its own
     * CRS and into the raster's once more.
     */
    private double miss(Coordinate point) {
      try {
        toRasterCRS.transform(returned, 0, target, 0, 1);
      } catch (TransformException | RuntimeException e) {
        return 0;
      }
      return Math.hypot(target[0] - point.x, target[1] - point.y);
    }
  }

  private static Pair<Geometry, Geometry> convertCRSIfNeeded(
      GridCoverage2D left, GridCoverage2D right) {
    Geometry leftGeometry;
    Geometry rightGeometry;
    try {
      leftGeometry = GeometryFunctions.convexHull(left);
      rightGeometry = GeometryFunctions.convexHull(right);
    } catch (FactoryException | TransformException e) {
      throw new RuntimeException("Failed to calculate the convex hull of the raster", e);
    }

    CoordinateReferenceSystem leftCRS = left.getCoordinateReferenceSystem();
    if (leftCRS == null || leftCRS instanceof DefaultEngineeringCRS) {
      leftCRS = DefaultGeographicCRS.WGS84;
    }
    CoordinateReferenceSystem rightCRS = right.getCoordinateReferenceSystem();
    if (rightCRS == null || rightCRS instanceof DefaultEngineeringCRS) {
      rightCRS = DefaultGeographicCRS.WGS84;
    }

    if (leftCRS == rightCRS || CRS.equalsIgnoreMetadata(leftCRS, rightCRS)) {
      return Pair.of(leftGeometry, rightGeometry);
    }

    // Transform both sides to WGS84, and then return transformed geometries for evaluating
    // predicates.
    Geometry transformedLeftGeometry = transformGeometryToWGS84(leftGeometry, leftCRS);
    Geometry transformedRightGeometry = transformGeometryToWGS84(rightGeometry, rightCRS);
    return Pair.of(transformedLeftGeometry, transformedRightGeometry);
  }

  /**
   * Test if crs matches the EPSG code. This method tries to avoid the expensive CRS.decode and
   * CRS.equalsIgnoreMetadata calls. If the crs has an identifier matching the EPSG code, we assume
   * that the crs matches the EPSG code.
   *
   * @param crs The crs to test
   * @param srid The SRID to test. The axis-order of the decoded CRS is assumed to be in lon/lat
   *     order
   * @return true if the crs matches the EPSG code, false otherwise
   */
  public static boolean isCRSMatchesSRID(CoordinateReferenceSystem crs, int srid) {
    CRS.AxisOrder axisOrder = CRS.getAxisOrder(crs);
    if (axisOrder == CRS.AxisOrder.NORTH_EAST) {
      // SRID of geometries will always be decoded as CRS in lon/lat axis order. For projected CRS,
      // the
      // axis order should be east/north. If the crs is for Antarctic or Arctic, the axis order may
      // be
      // INAPPLICABLE. In this case, we'll assume that the axis order would match with the query
      // window if
      // they have the same EPSG code.
      return false;
    }

    Set<ReferenceIdentifier> crsIds = crs.getIdentifiers();
    String strSrid = String.valueOf(srid);
    for (ReferenceIdentifier crsId : crsIds) {
      if ("EPSG".equals(crsId.getCodeSpace()) && strSrid.equals(crsId.getCode())) {
        return true;
      }
    }
    return false;
  }

  private static Geometry transformGeometryToWGS84(
      Geometry geometry, CoordinateReferenceSystem crs) {
    if (crs == DefaultGeographicCRS.WGS84) {
      return geometry;
    }
    try {
      MathTransform transform =
          CachedCRSTransformFinder.findTransform(crs, DefaultGeographicCRS.WGS84);
      Geometry transformedGeometry = JTS.transform(geometry, transform);
      if (!(crs instanceof GeographicCRS)) {
        transformedGeometry = GeomUtils.antiMeridianSafeGeom(transformedGeometry);
      }
      return transformedGeometry;
    } catch (TransformException e) {
      throw new RuntimeException("Cannot transform CRS for evaluating predicate", e);
    }
  }
}
