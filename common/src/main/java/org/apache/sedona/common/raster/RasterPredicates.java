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
import java.util.function.Supplier;
import javax.measure.IncommensurableException;
import javax.measure.UnconvertibleException;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.sedona.common.FunctionsGeoTools;
import org.apache.sedona.common.S2Geography.Distance;
import org.apache.sedona.common.S2Geography.ShapeIndexGeography;
import org.apache.sedona.common.S2Geography.WkbS2Shape;
import org.apache.sedona.common.sphere.Haversine;
import org.apache.sedona.common.utils.CachedCRSTransformFinder;
import org.apache.sedona.common.utils.GeomUtils;
import org.geotools.api.referencing.FactoryException;
import org.geotools.api.referencing.ReferenceIdentifier;
import org.geotools.api.referencing.crs.CoordinateReferenceSystem;
import org.geotools.api.referencing.crs.GeographicCRS;
import org.geotools.api.referencing.crs.ProjectedCRS;
import org.geotools.api.referencing.operation.MathTransform;
import org.geotools.api.referencing.operation.TransformException;
import org.geotools.coverage.grid.GridCoverage2D;
import org.geotools.geometry.jts.JTS;
import org.geotools.referencing.CRS;
import org.geotools.referencing.crs.DefaultEngineeringCRS;
import org.geotools.referencing.crs.DefaultGeographicCRS;
import org.locationtech.jts.algorithm.Orientation;
import org.locationtech.jts.algorithm.RectangleLineIntersector;
import org.locationtech.jts.algorithm.locate.SimplePointInAreaLocator;
import org.locationtech.jts.densify.Densifier;
import org.locationtech.jts.geom.Coordinate;
import org.locationtech.jts.geom.CoordinateArrays;
import org.locationtech.jts.geom.CoordinateSequence;
import org.locationtech.jts.geom.Envelope;
import org.locationtech.jts.geom.Geometry;
import org.locationtech.jts.geom.GeometryCollection;
import org.locationtech.jts.geom.LineString;
import org.locationtech.jts.geom.LinearRing;
import org.locationtech.jts.geom.Location;
import org.locationtech.jts.geom.Point;
import org.locationtech.jts.geom.Polygon;
import org.locationtech.jts.io.ByteOrderValues;
import org.locationtech.jts.io.WKBWriter;
import si.uom.NonSI;

public class RasterPredicates {
  /**
   * Test if a raster intersects a query window. A raster or a query window without a CRS is taken
   * to be in WGS84. If the two are in different CRSs, they are compared in the CRS of the raster,
   * with the sides of the query window drawn there as the curves they are, see {@link
   * IntoRasterCRS}. Please note that the CRS transformation will be lenient, which means that the
   * transformation may not be accurate.
   *
   * @param raster the raster
   * @param geometry the query window
   * @return true if the raster intersects the query window
   */
  public static boolean rsIntersects(GridCoverage2D raster, Geometry geometry) {
    return compare(
        footprintOf(raster), raster.getCoordinateReferenceSystem(), geometry, Relation.INTERSECTS);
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
    return compare(rasterFootprint, rasterCRS, geometry, Relation.INTERSECTS);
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
    return compare(
        footprintOf(raster), raster.getCoordinateReferenceSystem(), geometry, Relation.CONTAINS);
  }

  public static boolean rsWithin(GridCoverage2D raster, Geometry geometry) {
    return compare(
        footprintOf(raster), raster.getCoordinateReferenceSystem(), geometry, Relation.WITHIN);
  }

  public static boolean rsIntersects(GridCoverage2D left, GridCoverage2D right) {
    return compare(left, right, Relation.INTERSECTS);
  }

  public static boolean rsContains(GridCoverage2D left, GridCoverage2D right) {
    return compare(left, right, Relation.CONTAINS);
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
    Pair<Geometry, Geometry> geometries = toWGS84Pair(raster, geometry);
    return geographyDWithin(geometries.getLeft(), geometries.getRight(), distance);
  }

  /** Raster-raster variant of {@link #rsDWithin(GridCoverage2D, Geometry, double)}. */
  public static boolean rsDWithin(GridCoverage2D left, GridCoverage2D right, double distance) {
    Pair<Geometry, Geometry> geometries = toWGS84Pair(left, right);
    return geographyDWithin(geometries.getLeft(), geometries.getRight(), distance);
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
      Polygon oriented = orientPolygonForS2((Polygon) geometry);
      result.shapeIndex.add(WkbS2Shape.withPreservedLoopOrientation(writer.write(oriented)));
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

    Geometry transformedRaster = transformGeometryToWGS84(rasterGeometry, rasterCRS);
    Geometry transformedQuery = transformGeometryToWGS84(queryWindow, queryWindowCRS);
    return Pair.of(transformedRaster, transformedQuery);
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

    Geometry transformedLeft = transformGeometryToWGS84(leftGeometry, leftCRS);
    Geometry transformedRight = transformGeometryToWGS84(rightGeometry, rightCRS);
    return Pair.of(transformedLeft, transformedRight);
  }

  private static Geometry footprintOf(GridCoverage2D raster) {
    try {
      return GeometryFunctions.convexHull(raster);
    } catch (FactoryException | TransformException e) {
      throw new RuntimeException("Failed to calculate the convex hull of the raster", e);
    }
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
    // testing for relationship. Only RS_Clip comes here, see intersectsInWGS84.
    CoordinateReferenceSystem queryWindowCRS;
    queryWindowCRS = FunctionsGeoTools.sridToCRS(queryWindowSRID);
    Geometry transformedQueryWindow = transformGeometryToWGS84(queryWindow, queryWindowCRS);

    // Transform the raster envelope. Here we don't use the envelope transformation method
    // provided by GeoTools since it performs poorly when the raster envelope crosses the
    // anti-meridian.
    Geometry transformedRasterGeometry = transformGeometryToWGS84(rasterGeometry, rasterCRS);
    return Pair.of(transformedRasterGeometry, transformedQueryWindow);
  }

  /** What a raster is asked about a geometry. */
  private enum Relation {
    INTERSECTS,
    /** The raster contains the geometry. */
    CONTAINS,
    /** The raster is within the geometry. */
    WITHIN;

    /** The answer for a footprint and a geometry in one CRS. */
    boolean of(Geometry footprint, Geometry geometry) {
      switch (this) {
        case INTERSECTS:
          return footprint.intersects(geometry);
        case CONTAINS:
          return footprint.contains(geometry);
        default:
          return footprint.within(geometry);
      }
    }
  }

  private static CoordinateReferenceSystem orWGS84(CoordinateReferenceSystem crs) {
    return crs == null || crs instanceof DefaultEngineeringCRS ? DefaultGeographicCRS.WGS84 : crs;
  }

  /**
   * The CRS of an SRID. A geometry has two coordinates here, so for a CRS with a height, as
   * EPSG:4979 or a compound CRS, it is the CRS without the height.
   */
  static CoordinateReferenceSystem crsOf(int srid) {
    CoordinateReferenceSystem crs = FunctionsGeoTools.sridToCRS(srid);
    if (crs.getCoordinateSystem().getDimension() > 2) {
      CoordinateReferenceSystem withoutHeight = CRS.getHorizontalCRS(crs);
      if (withoutHeight != null) {
        return withoutHeight;
      }
    }
    return crs;
  }

  /**
   * Transforms a point.
   *
   * @return false if the transformation has no numbers for the point. GeoTools throws for some of
   *     the points a projection is not made for, an IllegalArgumentException among them: for a
   *     latitude it cannot write into the warning it logs about a coordinate that is out of range.
   *     Whatever else is thrown is not about the point, and is not taken for a point that is
   *     outside a raster.
   */
  private static boolean transform(MathTransform transform, double[] from, double[] to) {
    try {
      transform.transform(from, 0, to, 0, 1);
    } catch (TransformException | IllegalArgumentException e) {
      return false;
    }
    return Double.isFinite(to[0]) && Double.isFinite(to[1]);
  }

  /**
   * @param footprint the footprint of the raster, in its CRS
   * @param givenRasterCRS the CRS of the raster, or null if it has none
   */
  private static boolean compare(
      Geometry footprint,
      CoordinateReferenceSystem givenRasterCRS,
      Geometry geometry,
      Relation relation) {
    CoordinateReferenceSystem rasterCRS = orWGS84(givenRasterCRS);
    int srid = geometry.getSRID() <= 0 ? 4326 : geometry.getSRID();
    if (isCRSMatchesSRID(rasterCRS, srid)) {
      // Fast path: The CRS of the query window has the same EPSG code as the raster, so we don't
      // need to decode the CRS of the query window and transform it.
      return relation.of(footprint, geometry);
    }
    if (relation != Relation.WITHIN) {
      Boolean ofPoints =
          comparePoints(footprint, givenRasterCRS, geometry, relation == Relation.CONTAINS);
      if (ofPoints != null) {
        return ofPoints;
      }
    }
    CoordinateReferenceSystem crs = crsOf(srid);
    Boolean answer = inTheCRSOfTheRaster(footprint, givenRasterCRS, geometry, crs, relation);
    if (answer != null) {
      return answer;
    }
    return inWGS84(
        relation, toWGS84WithinATurn(withPointsAlongItsSides(footprint), rasterCRS), geometry, crs);
  }

  /**
   * The answer in WGS84, for what is not decided in the CRS of the raster: a raster that reaches
   * further than its CRS is made for, and a geometry with a side that cannot be drawn there. The
   * geometry is transformed to WGS84, where its sides are straight between its vertices, and a
   * collection is compared part by part.
   */
  private static boolean inWGS84(
      Relation relation,
      Geometry footprintInWGS84,
      Geometry geometry,
      CoordinateReferenceSystem crs) {
    if (geometry.getClass() == GeometryCollection.class) {
      // The raster intersects a collection if it intersects a part of it, and so for being within
      // one. It contains a collection if it contains every part. An empty part is no place, and
      // changes no answer.
      boolean ofEveryPart = relation == Relation.CONTAINS;
      boolean hasAPlace = false;
      for (int i = 0; i < geometry.getNumGeometries(); i++) {
        Geometry part = geometry.getGeometryN(i);
        if (part.isEmpty()) {
          continue;
        }
        hasAPlace = true;
        if (inWGS84(relation, footprintInWGS84, part, crs) != ofEveryPart) {
          return !ofEveryPart;
        }
      }
      return ofEveryPart && hasAPlace;
    }
    return relation.of(footprintInWGS84, toWGS84WithinATurn(geometry, crs));
  }

  /**
   * A geometry in WGS84, where the predicates compare what is not decided in the CRS of the raster:
   * as {@link #transformGeometryToWGS84} has it, but for a geometry more than a turn of longitude
   * from the globe. Cutting a geometry at the antimeridian makes a piece of it for every turn that
   * it is long, and one that is millions of turns long has coordinates that are no longitudes: it
   * is compared as the numbers it has, and is not cut. RS_DWithin and RS_Clip do not come here.
   */
  private static Geometry toWGS84WithinATurn(Geometry geometry, CoordinateReferenceSystem crs) {
    if (crs == DefaultGeographicCRS.WGS84) {
      return geometry;
    }
    try {
      Geometry transformed =
          JTS.transform(
              geometry, CachedCRSTransformFinder.findTransform(crs, DefaultGeographicCRS.WGS84));
      Envelope extent = transformed.getEnvelopeInternal();
      return crs instanceof GeographicCRS || extent.getMinX() < -360 || extent.getMaxX() > 360
          ? transformed
          : GeomUtils.antiMeridianSafeGeom(transformed);
    } catch (TransformException e) {
      throw new RuntimeException("Cannot transform CRS for evaluating predicate", e);
    }
  }

  private static boolean compare(GridCoverage2D left, GridCoverage2D right, Relation relation) {
    Geometry leftFootprint = footprintOf(left);
    Geometry rightFootprint = footprintOf(right);
    CoordinateReferenceSystem leftCRS = orWGS84(left.getCoordinateReferenceSystem());
    CoordinateReferenceSystem rightCRS = orWGS84(right.getCoordinateReferenceSystem());
    if (leftCRS == rightCRS || CRS.equalsIgnoreMetadata(leftCRS, rightCRS)) {
      return relation.of(leftFootprint, rightFootprint);
    }

    // The two are compared in the CRS of one of them, with the footprint of the other as the
    // geometry. Which one does not depend on which raster is given first: of a CRS in longitude
    // and latitude and a projected one it is the projected one, and otherwise the one whose name
    // comes first.
    boolean isLeftGeographic = leftCRS instanceof GeographicCRS;
    boolean inTheRight =
        isLeftGeographic != rightCRS instanceof GeographicCRS
            ? isLeftGeographic
            : leftCRS.getName().toString().compareTo(rightCRS.getName().toString()) > 0;
    for (int attempt = 0; attempt < 2; attempt++, inTheRight = !inTheRight) {
      // The left raster contains the right one if the right one is within the left one.
      Boolean answer =
          inTheRight
              ? inTheCRSOfTheRaster(
                  rightFootprint,
                  right.getCoordinateReferenceSystem(),
                  leftFootprint,
                  leftCRS,
                  relation == Relation.CONTAINS ? Relation.WITHIN : relation)
              : inTheCRSOfTheRaster(
                  leftFootprint,
                  left.getCoordinateReferenceSystem(),
                  rightFootprint,
                  rightCRS,
                  relation);
      if (answer != null) {
        return answer;
      }
    }
    return relation.of(
        toWGS84WithinATurn(withPointsAlongItsSides(leftFootprint), leftCRS),
        toWGS84WithinATurn(withPointsAlongItsSides(rightFootprint), rightCRS));
  }

  /**
   * Compares a geometry with a raster in the CRS of the raster, see {@link IntoRasterCRS}.
   *
   * @param footprint the footprint of the raster, in its CRS
   * @param givenRasterCRS the CRS of the raster, or null if it has none
   * @param geometry the geometry
   * @param crs the CRS of the geometry
   * @return the answer, or null for what is not decided there and is compared in WGS84 instead: a
   *     raster that reaches further than its own CRS has coordinates for, whose corners do not
   *     return from WGS84, and a geometry with a side that cannot be drawn in the raster's CRS
   */
  private static Boolean inTheCRSOfTheRaster(
      Geometry footprint,
      CoordinateReferenceSystem givenRasterCRS,
      Geometry geometry,
      CoordinateReferenceSystem crs,
      Relation relation) {
    if (!(footprint instanceof Polygon) || footprint.getNumPoints() != 5) {
      return null;
    }
    try {
      Coordinate[] ring = ((Polygon) footprint).getExteriorRing().getCoordinates();
      return new IntoRasterCRS(crs, orWGS84(givenRasterCRS), ring)
          .compare(geometry, relation, () -> WGS84Envelopes.ofFootprint(footprint, givenRasterCRS));
    } catch (TransformException e) {
      return null;
    }
  }

  /**
   * Whether a raster and a geometry lie in areas of WGS84 that do not intersect. If the area of the
   * geometry cannot be found, they are not said to be apart.
   *
   * @param rasterGeometry the raster's footprint, in the raster's CRS
   * @param rasterCRS the raster's CRS, or null if it has none
   * @param queryWindow the geometry
   */
  private static boolean isApartInWGS84(
      Geometry rasterGeometry, CoordinateReferenceSystem rasterCRS, Geometry queryWindow) {
    try {
      return !WGS84Envelopes.ofFootprint(rasterGeometry, rasterCRS)
          .intersects(WGS84Envelopes.ofGeometry(queryWindow));
    } catch (RuntimeException e) {
      return false;
    }
  }

  /**
   * A raster's footprint with points along its sides, 256 to the side of a square, for a CRS in
   * which those sides are curves. Between two of the points the side of a raster of 400 km is
   * within a metre of the straight line in longitude and latitude.
   */
  private static Geometry withPointsAlongItsSides(Geometry footprint) {
    return Densifier.densify(footprint, footprint.getLength() / 1024);
  }

  /**
   * How far the side of a geometry may be from the straight pieces it is drawn with in the frame of
   * a raster's footprint, as a fraction of the sides of the footprint: 60 cm for a raster of 60 km,
   * a hundredth of a pixel for one of 1,000 pixels.
   */
  private static final double CURVE_TOLERANCE = 1e-5;

  /**
   * How many parts one side of a geometry is cut into. A side that takes more is not decided here:
   * it is not said to be outside the raster, and the geometry is compared in WGS84 unless another
   * side tells the answer. A curve across a raster takes some hundreds, and so does a side that
   * runs out of the raster's CRS.
   */
  private static final int MAX_PIECES = 1 << 12;

  /**
   * How small a part of a side is, as a fraction of the size of its coordinates, when it is taken
   * for a point and not cut in half any more: 4 mm at a northing of 4,000 km. A part that is cut
   * down to this is one that leaves the raster's CRS, or jumps in it. Much below this, whether a
   * point returns from the raster's CRS at the edge of what that CRS takes depends on the last
   * digits of the arithmetic, and changes from one point to the next.
   */
  private static final double POINT_SIZE = 1e-9;

  /**
   * How small a part of a side is, as a part of the area of WGS84 that the raster is in, when no
   * place is looked for in it any more: neither of its ends is a place of the raster's CRS, nor is
   * its middle.
   */
  private static final double PLACE_RESOLUTION = 1.0 / 64;

  /**
   * How many times a side is cut in half to find where it is on the globe, when a part of it is
   * nowhere on it at its two ends and in its middle: they have no longitude and latitude that they
   * return from. That makes 64 parts of a side.
   */
  private static final int NOWHERE_HALVINGS = 6;

  /**
   * How much is added on each side to the envelope of a footprint in the CRS of a geometry, as a
   * part of its size, for what is near the raster.
   */
  private static final double MARGIN = 0.1;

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
   * CRS cannot take is not in the raster. For a raster that reaches further than its CRS is made
   * for, such a point is compared in WGS84 with the footprint transformed there. So a point is in a
   * raster or not whatever it is collected with.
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
    CoordinateReferenceSystem givenRasterCRS = rasterCRS;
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
    Boolean isWhereItsCRSIsMadeFor = null;
    boolean isInside = false;
    for (Coordinate vertex : geometry.getCoordinates()) {
      int location = intoRasterCRS.locate(vertex);
      if (location == Location.NONE && isWhereItsCRSIsMadeFor == null) {
        isWhereItsCRSIsMadeFor = intoRasterCRS.isWhereItsCRSIsMadeFor();
      }
      if (location == Location.NONE && isWhereItsCRSIsMadeFor) {
        // What is no place of the raster's CRS is not in a raster that is where that CRS has
        // places.
        location = Location.EXTERIOR;
      } else if (location == Location.NONE) {
        if (footprintInWGS84 == null) {
          footprintInWGS84 = toWGS84WithinATurn(footprint, rasterCRS);
        }
        Point point = geometry.getFactory().createPoint(vertex);
        point.setSRID(srid);
        Coordinate inWGS84 = toWGS84WithinATurn(point, crs).getCoordinate();
        location =
            inWGS84 == null
                ? Location.EXTERIOR
                : SimplePointInAreaLocator.locate(inWGS84, footprintInWGS84);
        // The four corners of a raster wider than half of all longitudes are read as a footprint
        // across the antimeridian there. A point is not in a raster whose area it is outside of,
        // which is where a join looks for the raster.
        if (location != Location.EXTERIOR && isApartInWGS84(footprint, givenRasterCRS, point)) {
          location = Location.EXTERIOR;
        }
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
   * takes 123 degrees west, and in WGS84, where a join looks for a vertex, the two are 360 degrees
   * apart.
   *
   * @param turn a turn of longitude in the unit of the vertex, 360 for degrees, or 0 for a vertex
   *     that is not in longitude and latitude
   */
  static boolean isSamePlace(Coordinate start, Coordinate returned, double turn) {
    double dx = Math.abs(returned.x - start.x);
    if (turn > 0) {
      if (Math.abs(start.x) > turn / 2 || Math.abs(start.y) > turn / 4) {
        return false;
      }
      dx = Math.min(dx, Math.abs(turn - dx)) * Math.cos(Math.toRadians(start.y * 360 / turn));
    }
    double dy = Math.abs(returned.y - start.y);
    // False for a coordinate that is not a number as well.
    return Math.max(Math.abs(dx), dy) <= ROUND_TRIP_TOLERANCE * sizeOf(start);
  }

  private static double sizeOf(Coordinate coordinate) {
    return Math.max(1, Math.max(Math.abs(coordinate.x), Math.abs(coordinate.y)));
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

  /** The way from a CRS to {@link #longitudesAndLatitudesOf} it. See {@link #isOnTheGlobe}. */
  static MathTransform toItsLongitudeAndLatitude(CoordinateReferenceSystem crs) {
    return CachedCRSTransformFinder.findTransform(crs, longitudesAndLatitudesOf(crs));
  }

  /**
   * Whether a point of a CRS that is not in longitude and latitude is on the globe: it has a
   * longitude and a latitude and returns from them to where it was. GeoTools gives a longitude and
   * a latitude to a point that a projection is not made for as well, and they mean nothing. A
   * longitude outside -180 to 180 is none either, as {@link #isSamePlace} has it: Web Mercator
   * takes a point past the end of its world to 180.75 degrees east and back.
   *
   * <p>A point returns from the longitude and latitude of its own datum. Where a datum changes,
   * GeoTools drops the height the change gives a point, so a point of the projection of a sphere,
   * such as EPSG:3408 or EPSG:2163, returns from WGS84 up to 130 m from where it was.
   *
   * @param toItsLongitudeAndLatitude see {@link #toItsLongitudeAndLatitude}
   */
  static boolean isOnTheGlobe(MathTransform toItsLongitudeAndLatitude, Coordinate point) {
    double[] there = {point.x, point.y};
    try {
      return transform(toItsLongitudeAndLatitude, there, there)
          // Whichever of the two is the longitude.
          && Math.abs(there[0]) <= 180
          && Math.abs(there[1]) <= 180
          && transform(toItsLongitudeAndLatitude.inverse(), there, there)
          && isSamePlace(point, new Coordinate(there[0], there[1]), 0);
    } catch (TransformException e) {
      // No way back.
      return false;
    }
  }

  /**
   * Compares a geometry with a raster in another CRS, in the CRS of the raster. One is made for one
   * geometry.
   *
   * <p><b>What is compared.</b> A side of a geometry is the straight line between two of its
   * vertices in the CRS of the geometry. A side of a raster is the straight line between two of its
   * corners in the CRS of the raster. Each is a curve in the other CRS. The two are compared in the
   * frame of the footprint, in which the footprint is the square from 0 to 1 whichever way the
   * raster is turned, and a side of the geometry is drawn there as the curve it is: it is cut in
   * half, and each half again, until its middle and its first quarter are within {@link
   * #CURVE_TOLERANCE} of the straight line between its ends.
   *
   * <p><b>Side by side.</b> Every side is drawn and compared on its own, and so is every part of
   * it. A raster intersects a geometry if a piece of a side reaches the square, or if a polygon of
   * the geometry is around the middle of the raster. It contains a geometry if every piece of every
   * side is in the square. It is within a geometry if no piece of the boundary of its polygons runs
   * through the inside of the square, and the middle of the raster is in a polygon. So the answer
   * is the same whichever way the vertices of a geometry run, whatever order its parts are in, and
   * whatever it has far from the raster.
   *
   * <p><b>Places.</b> A projection has coordinates for a part of the globe only: UTM zone 10 for
   * the longitudes around 123 degrees west, the Mercator projection for everything but the poles.
   * For a point outside that part GeoTools throws in some cases, and only when JVM assertions are
   * enabled in most. Otherwise it returns coordinates that mean nothing, and that can be inside the
   * raster: a point in Siberia gets coordinates inside a tall raster of UTM zone 10. So every point
   * is transformed back as well, and is a place of the raster's CRS only when it returns to where
   * it was. What is no place of the raster's CRS is not in the raster, and a side is drawn as far
   * as its points are places: from a place towards what is none it is cut in half down to {@link
   * #POINT_SIZE}.
   *
   * <p><b>A part of a side with no place</b> at its ends or in its middle may still have one
   * between them. It has none if it is far from the area of WGS84 that the raster is in, which is
   * the area a join finds the raster by, see {@link WGS84Envelopes}: so a join returns what the
   * predicates accept. Near that area it is cut in half down to {@link #PLACE_RESOLUTION} of the
   * area. A point of it can also be nowhere on the globe, with coordinates that the CRS of the
   * geometry itself is not made for. What is nowhere on the globe is not in a raster, and where
   * such a part comes onto the globe is looked for in {@link #NOWHERE_HALVINGS} halvings of its
   * side.
   *
   * <p><b>What is not decided.</b> A part of a side is in the raster, outside it, or not decided:
   * its side takes more than {@link #MAX_PIECES} parts. That is not taken for being outside. If no
   * other part settles the answer, the geometry is compared in WGS84 instead.
   *
   * <p><b>Near the raster.</b> Most of a geometry of many vertices is nowhere near a raster. The
   * footprint is drawn in the CRS of the geometry, through its corners and three points along each
   * side, and only the parts of the sides of the geometry inside its envelope there are drawn. A
   * footprint that cannot be drawn there, one around a pole or across the antimeridian in longitude
   * and latitude, has the boxes of WGS84 that a join finds the raster by in its place.
   *
   * <p><b>The antimeridian</b> has two longitudes, 180 and -180 degrees. A projection that takes a
   * longitude around the globe takes both to one place. One that does not, as the Mercator
   * projection, has the antimeridian at both ends of its world, and a raster that ends there or
   * runs past the end has a place a turn of longitude from where the projection takes it. A point
   * outside the footprint is taken that turn nearer to it. A longitude outside -180 to 180 is no
   * place: in WGS84, where a join looks for a geometry, it is 360 degrees from the raster.
   *
   * <p><b>A point on a side of the raster.</b> A transformation is not exact, see {@link
   * #SIDE_TOLERANCE}: a line along a side that two tiles share would come out a nanometre inside
   * one of them and outside the other. A point that is on the line of a side as nearly as that is
   * put on that line.
   */
  private static final class IntoRasterCRS {
    private static final Envelope SQUARE = new Envelope(0, 1, 0, 1);
    /** Far enough inside the square to be inside the footprint wherever it is compared. */
    private static final Envelope WELL_INSIDE = new Envelope(1e-3, 1 - 1e-3, 1e-3, 1 - 1e-3);
    /** How far from a corner of the square, towards its middle, the raster is looked for. */
    private static final double BESIDE_A_CORNER = 1e-6;

    private final CoordinateReferenceSystem crs;
    private final CoordinateReferenceSystem rasterCRS;
    private final MathTransform toRasterCRS;
    private final MathTransform back;
    private final boolean isLongitudeLatitude;
    /**
     * A turn of longitude in the unit of the geometry's CRS, 360 degrees or 400 grads, and the
     * longitudes and latitudes that are places: half a turn east and west and a quarter north and
     * south. Unused for a geometry in a projected CRS.
     */
    private final double turnOfLongitude;

    private final Envelope longitudesAndLatitudes;
    /** Which coordinate of the raster's CRS is a longitude: 0, 1, or -1 if none is. */
    private final int rasterLongitude;

    /** The corners of the footprint, the first one at the end as well. */
    private final Coordinate[] footprint;
    /** The sides of the footprint from its first corner to its second and to its last. */
    private final double toSecondX;

    private final double toSecondY;
    private final double toLastX;
    private final double toLastY;
    private final double area;
    private final RectangleLineIntersector square = new RectangleLineIntersector(SQUARE);
    /**
     * A turn of longitude in the frame of the footprint, both 0 for a CRS that a turn changes
     * nothing in. Null until it is asked for.
     */
    private double[] turn;

    private final double[] source = new double[2];
    private final double[] target = new double[2];
    /** Where the last point came back to from the raster's CRS. */
    private final double[] returned = new double[2];
    /**
     * The ways from the geometry's CRS to {@link #longitudesAndLatitudesOf} it and to those of the
     * raster's CRS, and from the raster's CRS to its own. Null until a point does not come back.
     */
    private MathTransform toItsLongitudeAndLatitude;

    private MathTransform toTheRastersLongitudeAndLatitude;
    private MathTransform rasterToItsLongitudeAndLatitude;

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
      double degrees = 360;
      if (isLongitudeLatitude) {
        try {
          degrees =
              NonSI.DEGREE_ANGLE
                  .getConverterToAny(crs.getCoordinateSystem().getAxis(0).getUnit())
                  .convert(360);
        } catch (IncommensurableException | UnconvertibleException e) {
          // Degrees, as nearly every CRS in longitude and latitude has.
        }
      }
      this.turnOfLongitude = degrees;
      this.longitudesAndLatitudes =
          new Envelope(-degrees / 2, degrees / 2, -degrees / 4, degrees / 4);
      this.footprint = footprint;
      this.toSecondX = footprint[1].x - footprint[0].x;
      this.toSecondY = footprint[1].y - footprint[0].y;
      this.toLastX = footprint[3].x - footprint[0].x;
      this.toLastY = footprint[3].y - footprint[0].y;
      this.area = toSecondX * toLastY - toSecondY * toLastX;
    }

    /**
     * @param vertex a point in its own CRS
     * @return {@link Location#INTERIOR}, {@link Location#BOUNDARY} or {@link Location#EXTERIOR} of
     *     the footprint, or {@link Location#NONE} for a point the raster's CRS cannot take
     */
    int locate(Coordinate vertex) {
      Coordinate place = area == 0 ? null : place(vertex);
      if (place == null) {
        return Location.NONE;
      }
      Coordinate inFrame = onTheSides(place);
      if (!SQUARE.covers(inFrame)) {
        return Location.EXTERIOR;
      }
      return isInside(inFrame) ? Location.INTERIOR : Location.BOUNDARY;
    }

    /**
     * @param point a point in the CRS of the geometry
     * @return where it is in the frame of the footprint, as the transformation has it, or null if
     *     it is no place of the raster's CRS. Its third coordinate is how near a side of the
     *     footprint it is taken to be on that side, see {@link #onTheSides}.
     */
    private Coordinate place(Coordinate point) {
      source[0] = point.x;
      source[1] = point.y;
      if (!transform(toRasterCRS, source, target)
          // A longitude of the raster's own that is outside -180 to 180 is not where a join looks
          // for the point: GeoTools takes a Web Mercator x of 26,160,080 m to 235 degrees east.
          || (rasterLongitude >= 0
              && (Math.abs(target[rasterLongitude]) > 180
                  || Math.abs(target[1 - rasterLongitude]) > 90))
          || !transform(back, target, returned)) {
        return null;
      }
      return isSamePlace(
                  point,
                  new Coordinate(returned[0], returned[1]),
                  isLongitudeLatitude ? turnOfLongitude : 0)
              || isPlaceOfBothProjections(point)
          ? inFrame(new Coordinate(target[0], target[1]), true)
          : null;
    }

    /**
     * Whether a point that does not come back from the raster's CRS to where it was is a place all
     * the same: the projection of each CRS takes it back from its own longitude and latitude, that
     * of the geometry's CRS at the point, and that of the raster's at the longitude and latitude of
     * the point on the raster's datum. Then only the change of datum between the two makes the
     * point miss: GeoTools drops the height that the change gives a point, so a point of the
     * projection of a sphere, such as EPSG:3408 or EPSG:2163, comes back from WGS84 up to 130 m
     * from where it was.
     *
     * <p>The raster's projection is asked at the longitude and latitude, not where the point is in
     * the raster's CRS: far from its central meridian, the projection of a UTM zone gives a point
     * coordinates that come back to themselves through it, and mean nothing.
     *
     * @param point the point that was transformed last
     */
    private boolean isPlaceOfBothProjections(Coordinate point) {
      if (toTheRastersLongitudeAndLatitude == null) {
        toItsLongitudeAndLatitude = toItsLongitudeAndLatitude(crs);
        toTheRastersLongitudeAndLatitude =
            CachedCRSTransformFinder.findTransform(crs, longitudesAndLatitudesOf(rasterCRS));
        rasterToItsLongitudeAndLatitude = toItsLongitudeAndLatitude(rasterCRS);
      }
      if (!(isLongitudeLatitude
          ? longitudesAndLatitudes.covers(point)
          : isOnTheGlobe(toItsLongitudeAndLatitude, point))) {
        return false;
      }
      if (rasterLongitude >= 0) {
        // The longitude and latitude of a raster in longitude and latitude are places.
        return true;
      }
      double[] lonLat = {point.x, point.y};
      double[] back = new double[2];
      try {
        if (!transform(toTheRastersLongitudeAndLatitude, lonLat, lonLat)
            || !transform(rasterToItsLongitudeAndLatitude.inverse(), lonLat, back)
            || !transform(rasterToItsLongitudeAndLatitude, back, back)) {
          return false;
        }
      } catch (TransformException e) {
        // No way into the raster's CRS.
        return false;
      }
      return isSamePlace(new Coordinate(lonLat[0], lonLat[1]), new Coordinate(back[0], back[1]), 0);
    }

    /**
     * @param point a point in the CRS of the geometry
     * @return where it is in the frame of the footprint without the way back, which tells whether
     *     it is a place. Null if the raster's CRS has no numbers for it.
     */
    private Coordinate roughly(Coordinate point) {
      source[0] = point.x;
      source[1] = point.y;
      return transform(toRasterCRS, source, target)
          ? inFrame(new Coordinate(target[0], target[1]), false)
          : null;
    }

    /**
     * @param point a point in the raster's CRS
     * @param isAPlace whether it is the place that was transformed last
     * @return the point in the frame of the footprint, and for a place how near a side it is on
     *     that side
     */
    private Coordinate inFrame(Coordinate point, boolean isAPlace) {
      double x = point.x - footprint[0].x;
      double y = point.y - footprint[0].y;
      double alongSecond = (x * toLastY - y * toLastX) / area;
      double alongLast = (toSecondX * y - toSecondY * x) / area;
      if (alongSecond < 0 || alongSecond > 1 || alongLast < 0 || alongLast > 1) {
        // Outside the footprint. The same place can be nearer to it a turn of longitude away.
        double[] turn = turn();
        double length = turn[0] * turn[0] + turn[1] * turn[1];
        if (length > 0) {
          double turns =
              Math.rint(((0.5 - alongSecond) * turn[0] + (0.5 - alongLast) * turn[1]) / length);
          alongSecond += turns * turn[0];
          alongLast += turns * turn[1];
        }
      }
      double near = 0;
      double size = sizeOf(point);
      // The way back and in once more is gone only for a place next to the line of a side.
      if (isAPlace
          && Math.min(
                  toASide(alongSecond, Math.hypot(toLastX, toLastY)),
                  toASide(alongLast, Math.hypot(toSecondX, toSecondY)))
              <= ROUND_TRIP_TOLERANCE * size) {
        near =
            Math.min(
                ROUND_TRIP_TOLERANCE * size,
                SIDE_TOLERANCE * Math.max(1e4, size) + 2 * miss(point));
      }
      return new Coordinate(alongSecond, alongLast, near);
    }

    /**
     * How far a coordinate of the frame is, in the raster's CRS, from the nearer of the two sides
     * of the footprint that it is 0 and 1 on.
     *
     * @param sideLength the length of those two sides
     */
    private double toASide(double coordinate, double sideLength) {
      return Math.abs((coordinate - (coordinate < 0.5 ? 0 : 1)) * area) / sideLength;
    }

    /**
     * A place with the 0 or 1 of each side of the footprint that it is on, see SIDE_TOLERANCE. It
     * is compared with the footprint there. Whether a part of a side of a geometry is straight is
     * told by where the transformation has its ends: a place is put on a side from further than a
     * curve may be from its pieces in a raster of a metre.
     */
    private Coordinate onTheSides(Coordinate place) {
      return new Coordinate(
          toASide(place.x, Math.hypot(toLastX, toLastY)) <= place.z
              ? (place.x < 0.5 ? 0 : 1)
              : place.x,
          toASide(place.y, Math.hypot(toSecondX, toSecondY)) <= place.z
              ? (place.y < 0.5 ? 0 : 1)
              : place.y);
    }

    /**
     * How far the place that was transformed last is from itself after it has gone back to its own
     * CRS and into the raster's once more.
     */
    private double miss(Coordinate point) {
      return transform(toRasterCRS, returned, target)
          ? Math.hypot(target[0] - point.x, target[1] - point.y)
          : 0;
    }

    /**
     * A turn of longitude in the frame of the footprint: how far it is from a place to where the
     * raster's CRS takes the longitude 360 degrees east of it. That is nowhere in a projection that
     * takes a longitude around the globe, and the width of the world in the Mercator projection,
     * which has the antimeridian at both ends of its world. A raster in longitude and latitude has
     * its longitudes as the numbers they are, and no turn.
     *
     * <p>It is found once, for the first point that is outside the footprint.
     */
    private double[] turn() {
      if (turn == null) {
        turn = new double[2];
        if (rasterLongitude < 0) {
          double[] atFirst = aTurnFrom(footprint[0]);
          double[] atThird = aTurnFrom(footprint[2]);
          // No turn for a raster with a corner that has no longitude.
          if (atFirst != null && atThird != null) {
            double length = Math.hypot(atFirst[0], atFirst[1]);
            // It is one step everywhere, or the raster is in a CRS that has no such step.
            if (length > ROUND_TRIP_TOLERANCE * sizeOf(footprint[0])
                && Math.hypot(atFirst[0] - atThird[0], atFirst[1] - atThird[1])
                    <= ROUND_TRIP_TOLERANCE * length) {
              turn[0] = (atFirst[0] * toLastY - atFirst[1] * toLastX) / area;
              turn[1] = (toSecondX * atFirst[1] - toSecondY * atFirst[0]) / area;
            }
          }
        }
      }
      return turn;
    }

    /**
     * @return how far it is in the raster's CRS from a corner to the longitude 360 degrees east of
     *     it, or null if the corner has no longitude
     */
    private double[] aTurnFrom(Coordinate corner) {
      MathTransform toWGS84 =
          CachedCRSTransformFinder.findTransform(rasterCRS, DefaultGeographicCRS.WGS84);
      double[] place = {corner.x, corner.y};
      if (!transform(toWGS84, place, place)) {
        return null;
      }
      place[0] += 360;
      try {
        return transform(toWGS84.inverse(), place, place)
            ? new double[] {place[0] - corner.x, place[1] - corner.y}
            : null;
      } catch (TransformException e) {
        // No way back from WGS84.
        return null;
      }
    }

    /**
     * Whether the raster's CRS has the corners and the middle of the footprint as places, as it has
     * a vertex of a geometry in longitude and latitude that is at one of them. A raster that
     * reaches further than its CRS is made for has not, as one in a UTM zone that is 2,000 km wide.
     */
    private boolean isWhereItsCRSIsMadeFor() {
      if (rasterLongitude >= 0) {
        return true;
      }
      try {
        IntoRasterCRS fromWGS84 =
            new IntoRasterCRS(DefaultGeographicCRS.WGS84, rasterCRS, footprint);
        for (int i = 0; i < 5; i++) {
          Coordinate inWGS84 =
              i < 4
                  ? fromWGS84.backOf(footprint[i].x, footprint[i].y)
                  : fromWGS84.backOf(
                      (footprint[0].x + footprint[2].x) / 2, (footprint[0].y + footprint[2].y) / 2);
          if (inWGS84 == null) {
            return false;
          }
          // The place of a corner that is past the antimeridian has the usual longitude.
          inWGS84.x -= 360 * Math.rint(inWGS84.x / 360);
          if (fromWGS84.place(inWGS84) == null) {
            return false;
          }
        }
        return true;
      } catch (TransformException e) {
        // No way back from the raster's CRS to WGS84.
        return false;
      }
    }

    /**
     * The part of the geometry's CRS that the footprint is in: the envelope of the footprint drawn
     * there through its corners and three points along each side, with {@link #MARGIN} on each
     * side.
     *
     * @return null for a footprint that cannot be drawn there: one with a corner or a middle that
     *     the two CRSs do not both take, one with a side in two parts on either side of an edge of
     *     the geometry's CRS, as a footprint across the antimeridian has in longitude and latitude,
     *     and in longitude and latitude one that is not between -180 and 180 degrees
     */
    private Envelope neighbourhood() {
      Coordinate[] outline = new Coordinate[17];
      for (int i = 0; i < 16; i++) {
        Coordinate from = footprint[i / 4];
        Coordinate to = footprint[i / 4 + 1];
        double along = (i % 4) / 4.0;
        Coordinate there =
            backOf(from.x + along * (to.x - from.x), from.y + along * (to.y - from.y));
        // A corner has to be a place of the raster's CRS, as a vertex of a geometry at it has to.
        if (there == null || (i % 4 == 0 && place(there) == null)) {
          return null;
        }
        outline[i] = there;
      }
      outline[16] = outline[0];
      for (int i = 0; i < 16; i += 4) {
        if (!isBetween(outline[i + 2], outline[i], outline[i + 4])
            || !isBetween(outline[i + 1], outline[i], outline[i + 2])
            || !isBetween(outline[i + 3], outline[i + 2], outline[i + 4])) {
          return null;
        }
      }
      Envelope envelope = CoordinateArrays.envelope(outline);
      Coordinate middle =
          backOf((footprint[0].x + footprint[2].x) / 2, (footprint[0].y + footprint[2].y) / 2);
      if (middle == null || !envelope.covers(middle) || place(middle) == null) {
        return null;
      }
      envelope.expandBy(MARGIN * Math.max(envelope.getWidth(), envelope.getHeight()));
      // A footprint at the antimeridian has places there under either of its two longitudes, and
      // in a projection that does not take a longitude around the globe under two coordinates.
      if (isLongitudeLatitude) {
        return envelope.getMinX() < longitudesAndLatitudes.getMinX()
                || envelope.getMaxX() > longitudesAndLatitudes.getMaxX()
            ? null
            : envelope.intersection(longitudesAndLatitudes);
      }
      double west = Double.POSITIVE_INFINITY;
      double east = Double.NEGATIVE_INFINITY;
      MathTransform toWGS84 =
          CachedCRSTransformFinder.findTransform(crs, DefaultGeographicCRS.WGS84);
      for (int i = 0; i < 16; i += 4) {
        source[0] = outline[i].x;
        source[1] = outline[i].y;
        if (!transform(toWGS84, source, target)) {
          return null;
        }
        west = Math.min(west, target[0]);
        east = Math.max(east, target[0]);
      }
      return west - MARGIN * (east - west) >= -180 && east + MARGIN * (east - west) <= 180
          ? envelope
          : null;
    }

    /** A point of the raster's CRS in the CRS of the geometry, or null if it has no numbers. */
    private Coordinate backOf(double x, double y) {
      source[0] = x;
      source[1] = y;
      return transform(back, source, returned) ? new Coordinate(returned[0], returned[1]) : null;
    }

    /**
     * Whether a point of a side of the footprint is somewhere between two others in the CRS of the
     * geometry. On the two sides of an edge of that CRS two parts of a side are far apart, and a
     * point between its ends is next to one of them.
     */
    private static boolean isBetween(Coordinate point, Coordinate start, Coordinate end) {
      return Math.max(point.distance(start), point.distance(end))
          <= 0.75 * start.distance(end) + ROUND_TRIP_TOLERANCE * sizeOf(start);
    }

    /**
     * @param geometry a geometry in its own CRS
     * @param relation what the raster is asked about it
     * @param areaInWGS84 the boxes of WGS84 that a join finds the raster by
     * @return the answer, or null if it is not decided here: for a raster that reaches further than
     *     its own CRS is made for, and for a geometry with a side that cannot be drawn
     */
    Boolean compare(Geometry geometry, Relation relation, Supplier<Geometry> areaInWGS84) {
      if (area == 0) {
        return null;
      }
      if (geometry.isEmpty() || (relation == Relation.WITHIN && geometry.getDimension() < 2)) {
        return false;
      }
      if (relation == Relation.INTERSECTS) {
        // A first vertex in the raster tells, before anything is looked for around the raster.
        Coordinate first = place(geometry.getCoordinate());
        if (first != null && WELL_INSIDE.covers(first)) {
          return true;
        }
      }
      Envelope near = neighbourhood();
      if (near == null) {
        if (!isWhereItsCRSIsMadeFor()) {
          // A side that reaches such a raster where its CRS has places tells that the two
          // intersect. The rest of the raster is compared in WGS84.
          return relation == Relation.INTERSECTS
                  && Boolean.TRUE.equals(new Comparison(relation, null, areaInWGS84).of(geometry))
              ? Boolean.TRUE
              : null;
        }
      } else if (!near.intersects(geometry.getEnvelopeInternal())) {
        return false;
      }
      return new Comparison(relation, near, areaInWGS84).of(geometry);
    }

    private static boolean isInside(Coordinate inFrame) {
      return inFrame.x > 0 && inFrame.x < 1 && inFrame.y > 0 && inFrame.y < 1;
    }

    private static Coordinate between(Coordinate a, Coordinate b, double along) {
      return new Coordinate(a.x + along * (b.x - a.x), a.y + along * (b.y - a.y));
    }

    /**
     * The part of a straight line that is in a box.
     *
     * @return where it starts and ends along the line, from 0 at a to 1 at b, or null if no part of
     *     the line is in the box
     */
    private static double[] clip(Coordinate a, Coordinate b, Envelope box) {
      double from = 0;
      double to = 1;
      double[] steps = {a.x - b.x, b.x - a.x, a.y - b.y, b.y - a.y};
      double[] room = {
        a.x - box.getMinX(), box.getMaxX() - a.x, a.y - box.getMinY(), box.getMaxY() - a.y
      };
      for (int i = 0; i < 4; i++) {
        if (steps[i] == 0) {
          if (room[i] < 0) {
            return null;
          }
        } else if (steps[i] < 0) {
          from = Math.max(from, room[i] / steps[i]);
        } else {
          to = Math.min(to, room[i] / steps[i]);
        }
      }
      return from <= to ? new double[] {from, to} : null;
    }

    /**
     * One geometry compared with the raster, side by side.
     *
     * <p>A part of a side tells one of three things. It is in the raster, or on its sides. It is
     * outside the raster: outside the footprint, or no place of the raster's CRS. Or it is not
     * decided: it could not be found out which, see {@link #undecided}. The answer for the geometry
     * is what its parts tell together, whatever order they come in. A part that settles it ends the
     * comparison: one in the raster for whether the two intersect, one outside it for whether the
     * raster contains the geometry. Otherwise, if a part is not decided, neither is the geometry.
     */
    private final class Comparison {
      private final Relation relation;
      /** Where a side is near the raster, in the CRS of the geometry, or null. */
      private final Envelope near;
      /** Whether the footprint is not drawn in the CRS of the geometry. */
      private final boolean hasNoNeighbourhood;
      /** Finds the boxes of WGS84 that the raster is in. */
      private final Supplier<Geometry> areaInWGS84;
      /** Those boxes and the size of the largest of them, once they are asked for. */
      private Envelope[] areas;

      private double sizeOfTheArea;
      /** From the CRS of the geometry to WGS84 and back, or null if it is WGS84. */
      private MathTransform toWGS84;

      private MathTransform fromWGS84;

      /** The answer, once a part of a side has settled it. */
      private Boolean answer;
      /** Whether a part of a side is not decided. */
      private boolean isUndecided;
      /** Whether a point of the geometry is inside the footprint, and not on its sides alone. */
      private boolean isInsideSomewhere;

      /** How many parts the side that is being drawn has been cut into. */
      private int pieces;
      /** The points that were last asked where they are on the globe, and what they were told. */
      private final Coordinate[] asked = new Coordinate[4];

      private final double[][] told = new double[4][];
      private int next;
      /** The two ends of the side before, and where they are in the frame. */
      private Coordinate lastA;

      private Coordinate lastB;
      private Coordinate lastInFrameA;
      private Coordinate lastInFrameB;

      Comparison(Relation relation, Envelope near, Supplier<Geometry> areaInWGS84) {
        this.relation = relation;
        this.hasNoNeighbourhood = near == null;
        this.near = near != null ? near : isLongitudeLatitude ? longitudesAndLatitudes : null;
        this.areaInWGS84 = areaInWGS84;
      }

      /**
       * @return the answer, or null if it is not decided
       */
      Boolean of(Geometry geometry) {
        if (visit(geometry)) {
          return answer;
        }
        if (isUndecided) {
          return null;
        }
        switch (relation) {
          case INTERSECTS:
            // No side reaches the raster, so the raster is all inside a polygon or all outside.
            return geometry.getDimension() == 2
                && (isIn(geometry, 0.5, 0.5)
                    || (mayBeAtTheEdge() && isInBesideItsCorners(geometry, false)));
          case CONTAINS:
            // Every side is in the raster. A line along a side of the raster alone is not in it.
            return isInsideSomewhere || geometry.getDimension() == 2;
          default:
            // No side runs through the raster.
            return mayBeAtTheEdge()
                ? isInBesideItsCorners(geometry, true)
                : isIn(geometry, 0.5, 0.5);
        }
      }

      /**
       * Whether the raster may be across the antimeridian or around a pole while the geometry is in
       * longitude and latitude: its footprint is not drawn there then. A polygon ends at the edge
       * of longitude and latitude, or goes on there with the other of the two longitudes of the
       * antimeridian, and what is true of the raster on one side of that edge is not on the other.
       * The raster has a corner on either side of it.
       */
      private boolean mayBeAtTheEdge() {
        return near == longitudesAndLatitudes;
      }

      /**
       * Whether the raster is in a polygon of the geometry beside its corners.
       *
       * @param all whether beside all four of them, and otherwise beside one
       */
      private boolean isInBesideItsCorners(Geometry geometry, boolean all) {
        double low = BESIDE_A_CORNER;
        double high = 1 - BESIDE_A_CORNER;
        for (double[] corner :
            new double[][] {{low, low}, {high, low}, {high, high}, {low, high}}) {
          if (isIn(geometry, corner[0], corner[1]) != all) {
            return !all;
          }
        }
        return all;
      }

      /**
       * Whether a point of the footprint is in a polygon of the geometry. It is looked for in the
       * CRS of the geometry, where the sides of a polygon are straight, and has to be a place there
       * as a vertex has to be one in the raster's CRS.
       *
       * @param alongSecond where the point is in the frame of the footprint
       */
      private boolean isIn(Geometry geometry, double alongSecond, double alongLast) {
        Coordinate point =
            backOf(
                footprint[0].x + alongSecond * toSecondX + alongLast * toLastX,
                footprint[0].y + alongSecond * toSecondY + alongLast * toLastY);
        if (point == null) {
          return false;
        }
        if (isLongitudeLatitude) {
          point.x -= turnOfLongitude * Math.rint(point.x / turnOfLongitude);
        }
        Coordinate inFrame = place(point);
        return inFrame != null
            && SQUARE.covers(onTheSides(inFrame))
            && SimplePointInAreaLocator.locate(point, geometry) != Location.EXTERIOR;
      }

      /**
       * @return whether the answer is settled
       */
      private boolean visit(Geometry geometry) {
        if (geometry instanceof GeometryCollection) {
          for (int i = 0; i < geometry.getNumGeometries(); i++) {
            if (visit(geometry.getGeometryN(i))) {
              return true;
            }
          }
          return false;
        }
        if (geometry instanceof Polygon) {
          Polygon polygon = (Polygon) geometry;
          if (sides(polygon.getExteriorRing().getCoordinateSequence())) {
            return true;
          }
          for (int i = 0; i < polygon.getNumInteriorRing(); i++) {
            if (sides(polygon.getInteriorRingN(i).getCoordinateSequence())) {
              return true;
            }
          }
          return false;
        }
        // A raster is within polygons alone.
        if (relation == Relation.WITHIN) {
          return false;
        }
        if (geometry instanceof LineString) {
          return sides(((LineString) geometry).getCoordinateSequence());
        }
        return geometry instanceof Point && sides(((Point) geometry).getCoordinateSequence());
      }

      private boolean sides(CoordinateSequence vertices) {
        if (vertices.size() == 1) {
          return side(vertices.getCoordinate(0), vertices.getCoordinate(0));
        }
        for (int i = 1; i < vertices.size(); i++) {
          if (side(vertices.getCoordinate(i - 1), vertices.getCoordinate(i))) {
            return true;
          }
        }
        return false;
      }

      /**
       * @return whether the answer is settled
       */
      private boolean side(Coordinate start, Coordinate end) {
        // The raster is not outside a polygon across a side of it that is on the antimeridian or
        // at a pole: the polygon may go on there, see mayBeAtTheEdge.
        if (relation == Relation.WITHIN
            && isLongitudeLatitude
            && ((start.x == end.x && Math.abs(start.x) == turnOfLongitude / 2)
                || (start.y == end.y && Math.abs(start.y) == turnOfLongitude / 4))) {
          return false;
        }
        // A side is cut the same way whichever way it runs.
        Coordinate a = start.compareTo(end) <= 0 ? start : end;
        Coordinate b = a == start ? end : start;
        if (near != null) {
          // Only the part of it near the raster.
          double[] part = clip(a, b, near);
          if (part == null || (relation == Relation.CONTAINS && (part[0] > 0 || part[1] < 1))) {
            return outside();
          }
          Coordinate from = part[0] > 0 ? between(a, b, part[0]) : a;
          b = part[1] < 1 ? between(a, b, part[1]) : b;
          a = from;
        }
        if (hasNoNeighbourhood
            && Boolean.TRUE.equals(isFarFromTheRaster(a, between(a, b, 0.5), b, false))) {
          return outside();
        }
        Coordinate inFrameA = a == lastA ? lastInFrameA : a == lastB ? lastInFrameB : place(a);
        Coordinate inFrameB = b == lastA ? lastInFrameA : b == lastB ? lastInFrameB : place(b);
        lastA = a;
        lastB = b;
        lastInFrameA = inFrameA;
        lastInFrameB = inFrameB;
        pieces = 0;
        return draw(a, inFrameA, b, inFrameB, 0);
      }

      /**
       * What a part of a side tells that is not in the raster: it is outside the footprint, or no
       * place of the raster's CRS.
       *
       * @return whether the answer is settled
       */
      private boolean outside() {
        if (relation == Relation.CONTAINS) {
          answer = false;
        }
        return answer != null;
      }

      /**
       * What a part of a side tells when it is not found out whether it is in the raster: the side
       * has more parts than a side is cut into, see {@link #MAX_PIECES}.
       *
       * @return whether the answer is settled
       */
      private boolean undecided() {
        isUndecided = true;
        return answer != null;
      }

      /**
       * Draws the part of a side between two of its points.
       *
       * <p>Between two places it is a curve, and is cut in half until each part is straight. The
       * middle of a part alone does not tell whether it is straight: a side that bends one way and
       * then the other, as one does that crosses the middle of a projection at an angle, has its
       * middle on the straight line between its ends. So its first quarter is looked at as well.
       *
       * <p>A part that does not get straight is not a curve from one end to the other in the
       * raster's CRS: it leaves that CRS on one edge and comes back on another, as a side across
       * the antimeridian does in longitude and latitude, or it ends where that CRS has no places.
       * It is cut in half down to {@link #POINT_SIZE}, and an end of it that is a place is a point
       * of the geometry all the same.
       *
       * <p>A part with no place at either end or in its middle is outside the raster if it is far
       * from the area of WGS84 that the raster is in, see {@link #isFarFromTheRaster}, and cut in
       * half as well if it is near that area. If it is nowhere on the globe at one of the three, it
       * has coordinates that its CRS is not made for, and may come onto the globe anywhere between
       * them. It is cut in half until the side has been cut {@link #NOWHERE_HALVINGS} times, and is
       * outside the raster then: what is nowhere on the globe is not in a raster.
       *
       * @param a a point of the side in the CRS of the geometry
       * @param inFrameA where it is in the frame of the footprint, or null if it is no place of the
       *     raster's CRS
       * @param halvings how many times the side has been cut in half for this part
       * @return whether the answer is settled
       */
      private boolean draw(
          Coordinate a, Coordinate inFrameA, Coordinate b, Coordinate inFrameB, int halvings) {
        if (relation == Relation.CONTAINS && (inFrameA == null || inFrameB == null)) {
          // A point of the geometry that is no place of the raster's CRS is not in the raster.
          return outside();
        }
        if (++pieces > MAX_PIECES) {
          return undecided();
        }
        Coordinate middle = between(a, b, 0.5);
        if (inFrameA != null && inFrameB != null) {
          Coordinate nearMiddle = roughly(middle);
          if (nearMiddle != null) {
            if (isFarFromTheSquare(inFrameA, inFrameB, nearMiddle)) {
              return outside();
            }
            Coordinate nearQuarter = roughly(between(a, b, 0.25));
            if (nearQuarter != null
                && isOnTheLine(nearMiddle, inFrameA, inFrameB)
                && isOnTheLine(nearQuarter, inFrameA, inFrameB)
                && Math.max(nearMiddle.distance(inFrameA), nearMiddle.distance(inFrameB))
                    <= 0.75 * inFrameA.distance(inFrameB) + CURVE_TOLERANCE) {
              return piece(inFrameA, inFrameB);
            }
          }
        }
        if (Math.max(Math.abs(b.x - a.x), Math.abs(b.y - a.y))
            <= POINT_SIZE * Math.max(sizeOf(a), sizeOf(b))) {
          // A point: what is left of a part between two places that are not next to each other in
          // the raster's CRS, or between a place and what is no place.
          if ((inFrameA != null && piece(inFrameA, inFrameA))
              || (inFrameB != null && piece(inFrameB, inFrameB))) {
            return true;
          }
          return inFrameA == null || inFrameB == null ? outside() : answer != null;
        }
        if (inFrameA == null
            && inFrameB == null
            && halvings >= NOWHERE_HALVINGS
            && (onTheGlobe(a) == null || onTheGlobe(b) == null)) {
          return outside();
        }
        Coordinate inFrameMiddle = place(middle);
        if (inFrameA == null && inFrameB == null && inFrameMiddle == null) {
          Boolean isFar = isFarFromTheRaster(a, middle, b, true);
          if (isFar == null ? halvings >= NOWHERE_HALVINGS : isFar) {
            return outside();
          }
        }
        return draw(a, inFrameA, middle, inFrameMiddle, halvings + 1)
            || draw(middle, inFrameMiddle, b, inFrameB, halvings + 1);
      }

      private boolean isOnTheLine(Coordinate point, Coordinate start, Coordinate end) {
        return org.locationtech.jts.algorithm.Distance.pointToSegment(point, start, end)
            <= CURVE_TOLERANCE;
      }

      /**
       * Whether a part of a side is further from the footprint than it is long, by its two ends and
       * its middle in the frame: it is not drawn then, and not cut where it is a curve.
       */
      private boolean isFarFromTheSquare(Coordinate a, Coordinate b, Coordinate middle) {
        double minX = Math.min(a.x, Math.min(b.x, middle.x));
        double maxX = Math.max(a.x, Math.max(b.x, middle.x));
        double minY = Math.min(a.y, Math.min(b.y, middle.y));
        double maxY = Math.max(a.y, Math.max(b.y, middle.y));
        double size = Math.max(maxX - minX, maxY - minY);
        return minX - size > 1 || maxX + size < 0 || minY - size > 1 || maxY + size < 0;
      }

      /**
       * Where a point of the geometry's CRS is on the globe.
       *
       * @return its longitude and latitude in WGS84, or null if it is nowhere on the globe: it has
       *     none, or does not return from them to where it was. GeoTools gives a point that a
       *     projection is not made for a longitude and a latitude all the same, and they mean
       *     nothing.
       */
      private double[] onTheGlobe(Coordinate point) {
        for (int i = 0; i < asked.length; i++) {
          if (asked[i] == point) {
            return told[i];
          }
        }
        double[] place = findOnTheGlobe(point);
        asked[next] = point;
        told[next] = place;
        next = (next + 1) % asked.length;
        return place;
      }

      private double[] findOnTheGlobe(Coordinate point) {
        if (areas == null) {
          Geometry boxes = areaInWGS84.get();
          areas = new Envelope[boxes.getNumGeometries()];
          for (int i = 0; i < areas.length; i++) {
            areas[i] = boxes.getGeometryN(i).getEnvelopeInternal();
            sizeOfTheArea =
                Math.max(sizeOfTheArea, Math.max(areas[i].getWidth(), areas[i].getHeight()));
          }
          toWGS84 = CachedCRSTransformFinder.findTransform(crs, DefaultGeographicCRS.WGS84);
          if (toWGS84.isIdentity()) {
            toWGS84 = null;
          } else {
            fromWGS84 = CachedCRSTransformFinder.findTransform(DefaultGeographicCRS.WGS84, crs);
          }
        }
        double[] place = {point.x, point.y};
        if (toWGS84 != null) {
          double[] back = new double[2];
          if (!transform(toWGS84, place, place)
              // A geometry in longitude and latitude has been cut to the longitudes and latitudes
              // that are places, and the way to another datum has numbers for all of them.
              || (!isLongitudeLatitude
                  && !(transform(fromWGS84, place, back)
                      && isSamePlace(point, new Coordinate(back[0], back[1]), 0)))) {
            return null;
          }
        }
        return Math.abs(place[1]) <= 90 ? place : null;
      }

      /**
       * Whether a part of a side is far from the area of WGS84 that the raster is in, which is the
       * area a join finds the raster by: further than it is long from each of its boxes, by its two
       * ends and its middle. Such a part has no point in the raster.
       *
       * <p>A raster in a projection that does not take a longitude around the globe has places a
       * whole number of turns from where it is, see {@link #turn}, so a longitude is compared with
       * the boxes of such a raster a turn either way as well.
       *
       * @param orSmall whether a part near the area is said to be far from the raster as well once
       *     it is smaller than {@link #PLACE_RESOLUTION} of the area, for a part that has no place
       *     of the raster's CRS at the three points
       * @return null if one of the three points is nowhere on the globe
       */
      private Boolean isFarFromTheRaster(
          Coordinate a, Coordinate middle, Coordinate b, boolean orSmall) {
        Envelope reach = new Envelope();
        for (Coordinate point : new Coordinate[] {a, b, middle}) {
          double[] place = onTheGlobe(point);
          if (place == null) {
            return null;
          }
          reach.expandToInclude(place[0], place[1]);
        }
        double size = Math.max(reach.getWidth(), reach.getHeight());
        // And a tenth of a metre, for a point that is on the antimeridian as nearly as that.
        reach.expandBy(size + 1e-6);
        boolean hasATurn = turn()[0] != 0 || turn()[1] != 0;
        for (Envelope box : areas) {
          if (box.getMinY() <= reach.getMaxY()
              && box.getMaxY() >= reach.getMinY()
              && (hasATurn
                  ? Math.ceil((reach.getMinX() - box.getMaxX()) / 360)
                      <= Math.floor((reach.getMaxX() - box.getMinX()) / 360)
                  : box.getMinX() <= reach.getMaxX() && box.getMaxX() >= reach.getMinX())) {
            return orSmall && size <= PLACE_RESOLUTION * sizeOfTheArea;
          }
        }
        return true;
      }

      /**
       * What a straight piece of a side tells, in the frame of the footprint.
       *
       * @return whether the answer is settled
       */
      private boolean piece(Coordinate a, Coordinate b) {
        a = onTheSides(a);
        b = onTheSides(b);
        switch (relation) {
          case INTERSECTS:
            if (square.intersects(a, b)) {
              answer = true;
            }
            break;
          case CONTAINS:
            if (!SQUARE.covers(a) || !SQUARE.covers(b)) {
              answer = false;
            } else if (!isInsideSomewhere) {
              isInsideSomewhere = isInside(a) || isInside(b) || isInside(between(a, b, 0.5));
            }
            break;
          default:
            // The raster is not within a polygon whose boundary runs through the inside of it.
            double[] inTheSquare = clip(a, b, SQUARE);
            if (inTheSquare != null
                && isInside(between(a, b, (inTheSquare[0] + inTheSquare[1]) / 2))) {
              answer = false;
            }
        }
        return answer != null;
      }
    }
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
