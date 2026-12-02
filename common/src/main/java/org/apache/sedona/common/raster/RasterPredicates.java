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
import org.geotools.api.referencing.operation.MathTransform;
import org.geotools.api.referencing.operation.TransformException;
import org.geotools.coverage.grid.GridCoverage2D;
import org.geotools.geometry.jts.JTS;
import org.geotools.referencing.CRS;
import org.geotools.referencing.crs.DefaultEngineeringCRS;
import org.geotools.referencing.crs.DefaultGeographicCRS;
import org.locationtech.jts.algorithm.Orientation;
import org.locationtech.jts.geom.Coordinate;
import org.locationtech.jts.geom.CoordinateSequence;
import org.locationtech.jts.geom.Geometry;
import org.locationtech.jts.geom.GeometryCollection;
import org.locationtech.jts.geom.LineString;
import org.locationtech.jts.geom.LinearRing;
import org.locationtech.jts.geom.Point;
import org.locationtech.jts.geom.Polygon;
import org.locationtech.jts.geom.util.GeometryTransformer;
import org.locationtech.jts.io.ByteOrderValues;
import org.locationtech.jts.io.WKBWriter;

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
    Pair<Geometry, Geometry> geometries = convertCRSIfNeeded(raster, geometry);
    Geometry rasterGeometry = geometries.getLeft();
    Geometry queryWindow = geometries.getRight();
    return rasterGeometry.intersects(queryWindow);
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
    Pair<Geometry, Geometry> geometries = convertCRSIfNeeded(rasterFootprint, rasterCRS, geometry);
    return geometries.getLeft().intersects(geometries.getRight());
  }

  public static boolean rsContains(GridCoverage2D raster, Geometry geometry) {
    Pair<Geometry, Geometry> geometries = convertCRSIfNeeded(raster, geometry);
    Geometry rasterGeometry = geometries.getLeft();
    Geometry queryWindow = geometries.getRight();
    return rasterGeometry.contains(queryWindow);
  }

  public static boolean rsWithin(GridCoverage2D raster, Geometry geometry) {
    Pair<Geometry, Geometry> geometries = convertCRSIfNeeded(raster, geometry);
    Geometry rasterGeometry = geometries.getLeft();
    Geometry queryWindow = geometries.getRight();
    return rasterGeometry.within(queryWindow);
  }

  public static boolean rsIntersects(GridCoverage2D left, GridCoverage2D right) {
    Pair<Geometry, Geometry> geometries = convertCRSIfNeeded(left, right);
    Geometry leftGeometry = geometries.getLeft();
    Geometry rightGeometry = geometries.getRight();
    return leftGeometry.intersects(rightGeometry);
  }

  public static boolean rsContains(GridCoverage2D left, GridCoverage2D right) {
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

  private static Pair<Geometry, Geometry> convertCRSIfNeeded(
      GridCoverage2D raster, Geometry queryWindow) {
    Geometry rasterGeometry;
    try {
      rasterGeometry = GeometryFunctions.convexHull(raster);
    } catch (FactoryException | TransformException e) {
      throw new RuntimeException("Failed to calculate the convex hull of the raster", e);
    }
    return convertCRSIfNeeded(rasterGeometry, raster.getCoordinateReferenceSystem(), queryWindow);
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

    // A point is compared with the raster in the raster's CRS. The sides of a raster's footprint
    // are straight there and curved in every other CRS, so the footprint is left as it is, and
    // the point is the side that is transformed.
    CoordinateReferenceSystem queryWindowCRS = FunctionsGeoTools.sridToCRS(queryWindowSRID);
    Geometry queryWindowInRasterCRS =
        transformGeometryToRasterCRS(queryWindow, queryWindowCRS, rasterCRS);
    if (queryWindowInRasterCRS != null) {
      return Pair.of(rasterGeometry, queryWindowInRasterCRS);
    }

    // A line or a polygon, or a point the raster's CRS cannot take. Both sides are transformed to
    // WGS84 before testing for relationship.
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
   * Transforms a geometry made of points into the CRS of a raster, or finds that the CRS cannot
   * take it.
   *
   * <p><b>Points the CRS has no coordinates for.</b> A projection has coordinates for a part of the
   * globe only: UTM zone 10 for the longitudes around 123 degrees west, the Mercator projection for
   * everything but the poles. For a point outside that part GeoTools throws in some cases, and only
   * when JVM assertions are enabled in most. Otherwise it returns coordinates that mean nothing,
   * and that can be inside the raster: a point in Siberia gets coordinates inside a tall raster of
   * UTM zone 10. So every point is transformed back as well, and the geometry is taken to be in the
   * raster's CRS only when each of its points returns to where it was.
   *
   * <p><b>Lines and polygons</b> are not transformed. A side that is straight in the geometry's CRS
   * is a curve in the raster's, and its two ends do not tell where it runs between them.
   *
   * @param geometry the geometry
   * @param crs the CRS of the geometry
   * @param rasterCRS the CRS of the raster
   * @return the geometry in the raster's CRS, or null if it has a line or a polygon in it, or a
   *     point the raster's CRS has no coordinates for
   */
  private static Geometry transformGeometryToRasterCRS(
      Geometry geometry, CoordinateReferenceSystem crs, CoordinateReferenceSystem rasterCRS) {
    if (geometry.getDimension() != 0) {
      return null;
    }
    // The CRS of a geometry has its longitude first. The CRS of a raster's footprint can have its
    // latitude first.
    boolean isLongitudeLatitude =
        crs instanceof GeographicCRS && CRS.getAxisOrder(crs) == CRS.AxisOrder.EAST_NORTH;
    try {
      MathTransform transform = CachedCRSTransformFinder.findTransform(crs, rasterCRS);
      return new IntoRasterCRS(transform, isLongitudeLatitude).transform(geometry);
    } catch (TransformException | NotInRasterCRSException e) {
      return null;
    }
  }

  /**
   * Whether a vertex has returned to where it started. In longitude and latitude a difference in
   * longitude is taken around the globe and counts for less towards a pole, where every longitude
   * is the same place.
   *
   * <p>A longitude outside -180 to 180 has not: a projection takes 237 degrees east to where it
   * takes 123 degrees west, and in WGS84, where a raster is compared with what its CRS cannot take
   * and where a join looks for it, the two are 360 degrees apart. Such a vertex is compared there.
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
    double size = Math.max(1, Math.max(Math.abs(start.x), Math.abs(start.y)));
    // False for a coordinate that is not a number as well.
    return Math.max(Math.abs(dx), dy) <= ROUND_TRIP_TOLERANCE * size;
  }

  /** Thrown inside {@link IntoRasterCRS} for a point the raster's CRS has no coordinates for. */
  private static final class NotInRasterCRSException extends RuntimeException {
    NotInRasterCRSException() {
      super(null, null, false, false);
    }
  }

  /**
   * Transforms the points of a geometry into the CRS of a raster, see {@link
   * #transformGeometryToRasterCRS}. One is made for one geometry.
   */
  private static final class IntoRasterCRS extends GeometryTransformer {
    private final MathTransform toRasterCRS;
    private final MathTransform back;
    private final boolean isLongitudeLatitude;
    private final double[] source = new double[2];
    private final double[] target = new double[2];

    IntoRasterCRS(MathTransform toRasterCRS, boolean isLongitudeLatitude)
        throws TransformException {
      this.toRasterCRS = toRasterCRS;
      this.back = toRasterCRS.inverse();
      this.isLongitudeLatitude = isLongitudeLatitude;
    }

    @Override
    protected CoordinateSequence transformCoordinates(CoordinateSequence coords, Geometry parent) {
      Coordinate[] vertices = new Coordinate[coords.size()];
      for (int i = 0; i < vertices.length; i++) {
        vertices[i] = thereAndBack(coords.getCoordinate(i));
      }
      return createCoordinateSequence(vertices);
    }

    private Coordinate thereAndBack(Coordinate vertex) {
      Coordinate inRasterCRS = transform(toRasterCRS, vertex);
      if (!isSamePlace(vertex, transform(back, inRasterCRS), isLongitudeLatitude)) {
        throw new NotInRasterCRSException();
      }
      return inRasterCRS;
    }

    private Coordinate transform(MathTransform transform, Coordinate coordinate) {
      source[0] = coordinate.x;
      source[1] = coordinate.y;
      try {
        transform.transform(source, 0, target, 0, 1);
      } catch (TransformException | RuntimeException e) {
        // GeoTools has an IllegalArgumentException as well, for a latitude it cannot write into
        // the warning it logs about a coordinate that is out of range.
        throw new NotInRasterCRSException();
      }
      return new Coordinate(target[0], target[1]);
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
