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
import org.locationtech.jts.algorithm.PointLocation;
import org.locationtech.jts.algorithm.RectangleLineIntersector;
import org.locationtech.jts.algorithm.locate.SimplePointInAreaLocator;
import org.locationtech.jts.densify.Densifier;
import org.locationtech.jts.geom.Coordinate;
import org.locationtech.jts.geom.CoordinateArrays;
import org.locationtech.jts.geom.CoordinateList;
import org.locationtech.jts.geom.CoordinateSequence;
import org.locationtech.jts.geom.Envelope;
import org.locationtech.jts.geom.Geometry;
import org.locationtech.jts.geom.GeometryCollection;
import org.locationtech.jts.geom.LineString;
import org.locationtech.jts.geom.LinearRing;
import org.locationtech.jts.geom.Location;
import org.locationtech.jts.geom.Point;
import org.locationtech.jts.geom.Polygon;
import org.locationtech.jts.geom.util.GeometryTransformer;
import org.locationtech.jts.io.ByteOrderValues;
import org.locationtech.jts.io.WKBWriter;

public class RasterPredicates {
  /**
   * Test if a raster intersects a query window. A raster or a query window without a CRS is taken
   * to be in WGS84. If the two are in different CRSs, the query window is drawn in the CRS of the
   * raster, with its sides cut into pieces where they are curves there, and tested against the
   * raster's footprint there. If the raster's CRS cannot take the query window, the query window
   * and the footprint are both transformed to WGS84 and tested there. Please note that the CRS
   * transformation will be lenient, which means that the transformation may not be accurate.
   *
   * @param raster the raster
   * @param geometry the query window
   * @return true if the raster intersects the query window
   */
  public static boolean rsIntersects(GridCoverage2D raster, Geometry geometry) {
    return intersects(
        footprintOf(raster),
        raster.getCoordinateReferenceSystem(),
        geometry,
        Drawing.TO_A_VERTEX_INSIDE);
  }

  /**
   * Whether a geometry intersects a raster as the rasterizer draws it: with its vertices in the
   * raster's CRS and straight sides between them, where {@link #rsIntersects(GridCoverage2D,
   * Geometry)} follows the curves those sides are. The raster is given by its footprint and its
   * CRS, for a caller that does not test the raster's convex hull.
   *
   * @param rasterFootprint the raster's footprint, in the raster's CRS
   * @param rasterCRS the raster's CRS
   * @param geometry the query window
   * @return true if the footprint intersects the query window
   */
  static boolean intersects(
      Geometry rasterFootprint, CoordinateReferenceSystem rasterCRS, Geometry geometry) {
    return intersects(rasterFootprint, rasterCRS, geometry, Drawing.STRAIGHT_TO_THE_FOOTPRINT);
  }

  private static boolean intersects(
      Geometry rasterFootprint,
      CoordinateReferenceSystem rasterCRS,
      Geometry geometry,
      Drawing drawing) {
    Boolean ofPoints = comparePoints(rasterFootprint, rasterCRS, geometry, false);
    if (ofPoints != null) {
      return ofPoints;
    }
    Pair<Geometry, Geometry> geometries =
        convertCRSIfNeeded(rasterFootprint, rasterCRS, geometry, drawing);
    return geometries != null && geometries.getLeft().intersects(geometries.getRight());
  }

  public static boolean rsContains(GridCoverage2D raster, Geometry geometry) {
    Geometry footprint = footprintOf(raster);
    CoordinateReferenceSystem rasterCRS = raster.getCoordinateReferenceSystem();
    Boolean ofPoints = comparePoints(footprint, rasterCRS, geometry, true);
    if (ofPoints != null) {
      return ofPoints;
    }
    Pair<Geometry, Geometry> geometries =
        convertCRSIfNeeded(footprint, rasterCRS, geometry, Drawing.WHOLE);
    return geometries != null && geometries.getLeft().contains(geometries.getRight());
  }

  public static boolean rsWithin(GridCoverage2D raster, Geometry geometry) {
    Pair<Geometry, Geometry> geometries =
        convertCRSIfNeeded(
            footprintOf(raster), raster.getCoordinateReferenceSystem(), geometry, Drawing.WHOLE);
    return geometries != null && geometries.getLeft().within(geometries.getRight());
  }

  public static boolean rsIntersects(GridCoverage2D left, GridCoverage2D right) {
    Pair<Geometry, Geometry> geometries =
        convertCRSIfNeeded(left, right, Drawing.TO_A_VERTEX_INSIDE);
    return geometries != null && geometries.getLeft().intersects(geometries.getRight());
  }

  public static boolean rsContains(GridCoverage2D left, GridCoverage2D right) {
    Pair<Geometry, Geometry> geometries = convertCRSIfNeeded(left, right, Drawing.WHOLE);
    return geometries != null && geometries.getLeft().contains(geometries.getRight());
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

  /** How a line or a polygon is drawn in the CRS of a raster, see {@link IntoRasterCRS#draw}. */
  private enum Drawing {
    /** All of it, with its sides as the curves they are in that CRS. */
    WHOLE,
    /** The same up to its first vertex inside the footprint, which tells that the two intersect. */
    TO_A_VERTEX_INSIDE,
    /**
     * With straight sides between its vertices, as the rasterizer draws it, up to its first vertex
     * inside the footprint or its first side that reaches it. A vertex that the raster's CRS cannot
     * take is left out, with the two sides that end at it.
     */
    STRAIGHT_TO_THE_FOOTPRINT
  }

  /**
   * The raster's footprint and the query window in one CRS, to test one against the other.
   *
   * @param drawing how the query window is drawn if it is in another CRS than the raster's
   * @return the two, or null if they are found to be apart before they are in one CRS
   */
  private static Pair<Geometry, Geometry> convertCRSIfNeeded(
      Geometry rasterGeometry,
      CoordinateReferenceSystem rasterCRS,
      Geometry queryWindow,
      Drawing drawing) {
    CoordinateReferenceSystem givenRasterCRS = rasterCRS;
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

    // The two are compared in the raster's CRS. The sides of a raster's footprint are straight
    // there and curved in every other CRS, so the query window is the one that is drawn there, in
    // the frame of the footprint. A query window made of points does not come here from
    // RS_Intersects and RS_Contains, see comparePoints.
    //
    // A query window of many vertices or of long sides costs many transformations, and most
    // rasters of a table are nowhere near it. So it is drawn as far as FEW_PIECES go, and if they
    // do not draw it, the areas the two lie in in WGS84 are compared, as a join compares them
    // before it asks this predicate. Then the middle of the raster is looked for in it, and only
    // then is it drawn in full.
    CoordinateReferenceSystem queryWindowCRS = FunctionsGeoTools.sridToCRS(queryWindowSRID);
    Geometry drawn =
        draw(queryWindow, queryWindowCRS, rasterGeometry, rasterCRS, FEW_PIECES, drawing);
    if (drawn == null) {
      if (isApartInWGS84(rasterGeometry, givenRasterCRS, queryWindow)) {
        return null;
      }
      drawn = draw(queryWindow, queryWindowCRS, rasterGeometry, rasterCRS, MAX_PIECES, drawing);
    }
    if (drawn != null) {
      return Pair.of(inItsFrame(rasterGeometry), drawn);
    }

    // The raster's CRS cannot take the query window: it reaches far from the raster, or lies
    // across an edge of that CRS. The two are compared in WGS84 instead.
    Geometry transformedQueryWindow = transformGeometryToWGS84(queryWindow, queryWindowCRS);
    Geometry transformedRasterGeometry =
        transformGeometryToWGS84(withPointsAlongItsSides(rasterGeometry), rasterCRS);
    return Pair.of(transformedRasterGeometry, transformedQueryWindow);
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
   * Draws a geometry in the CRS of a raster, see {@link IntoRasterCRS#draw}.
   *
   * @param footprint the footprint of the raster, in its CRS: four corners
   * @return the geometry in the frame of the footprint, or null if it is not drawn
   */
  private static Geometry draw(
      Geometry geometry,
      CoordinateReferenceSystem crs,
      Geometry footprint,
      CoordinateReferenceSystem rasterCRS,
      int maxPieces,
      Drawing drawing) {
    if (!(footprint instanceof Polygon) || footprint.getNumPoints() != 5) {
      return null;
    }
    try {
      Coordinate[] ring = ((Polygon) footprint).getExteriorRing().getCoordinates();
      return new IntoRasterCRS(crs, rasterCRS, ring).draw(geometry, maxPieces, drawing);
    } catch (TransformException e) {
      return null;
    }
  }

  /** The footprint of a raster in its own frame, which {@link IntoRasterCRS#draw} draws in. */
  private static Geometry inItsFrame(Geometry footprint) {
    return footprint.getFactory().toGeometry(new Envelope(0, 1, 0, 1));
  }

  /**
   * How far the side of a geometry may be, in the raster's CRS, from the straight pieces it is
   * drawn with there, as a fraction of the size of the raster's footprint: 60 cm for a raster of 60
   * km, a hundredth of a pixel for one of 1,000 pixels.
   */
  private static final double CURVE_TOLERANCE = 1e-5;

  /**
   * How many times a side is cut in half before it is found not to be a curve from one end to the
   * other in the raster's CRS: into 65,536 pieces.
   */
  private static final int MAX_HALVINGS = 16;

  /**
   * How many vertices and cuts a geometry is drawn with before the areas of the two are compared.
   * They cost what the area of a raster costs.
   */
  private static final int FEW_PIECES = 32;

  /** How many vertices and cuts a geometry gets before it is compared in WGS84 instead. */
  private static final int MAX_PIECES = 1 << 22;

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
   * CRS cannot take is compared in WGS84 with the footprint transformed there. So a point is in a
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
    CoordinateReferenceSystem crs = FunctionsGeoTools.sridToCRS(srid);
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
      if (location == Location.NONE) {
        if (footprintInWGS84 == null) {
          footprintInWGS84 = transformGeometryToWGS84(footprint, rasterCRS);
        }
        Point point = geometry.getFactory().createPoint(vertex);
        point.setSRID(srid);
        Coordinate inWGS84 = transformGeometryToWGS84(point, crs).getCoordinate();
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
    // False for a coordinate that is not a number as well.
    return Math.max(Math.abs(dx), dy) <= ROUND_TRIP_TOLERANCE * sizeOf(start);
  }

  private static double sizeOf(Coordinate coordinate) {
    return Math.max(1, Math.max(Math.abs(coordinate.x), Math.abs(coordinate.y)));
  }

  /**
   * Finds where a point of another CRS is in the footprint of a raster, in the CRS of the raster,
   * and draws a line or a polygon there. One is made for one geometry.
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

    private final CoordinateReferenceSystem rasterCRS;
    private final MathTransform toRasterCRS;
    private final MathTransform back;
    private final boolean isLongitudeLatitude;
    /** Which coordinate of the raster's CRS is a longitude: 0, 1, or -1 if none is. */
    private final int rasterLongitude;

    private final Coordinate[] footprint;
    /**
     * How far east or west the corners of a raster in a projected CRS are, in degrees of longitude
     * without their sign. Negative until a point is outside the footprint.
     */
    private double farthestLongitude = -1;
    /** From WGS84 into the raster's CRS, for a raster that reaches the antimeridian. */
    private IntoRasterCRS fromWGS84;

    private final double[] source = new double[2];
    private final double[] target = new double[2];
    /** Where the last point came back to from the raster's CRS. */
    private final double[] returned = new double[2];

    IntoRasterCRS(
        CoordinateReferenceSystem crs, CoordinateReferenceSystem rasterCRS, Coordinate[] footprint)
        throws TransformException {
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
      if (location == Location.EXTERIOR && reachesTheAntimeridian()) {
        location = fromWGS84.locateATurnAway(inRasterCRS);
      }
      return location;
    }

    /**
     * Whether a corner of a raster in a projected CRS is at 180 degrees east or west or past it, as
     * the eastern corners of the last tile of a row of Web Mercator tiles are. A projection that
     * does not take a longitude around the globe has the antimeridian at both ends of its world,
     * and a place on it with a longitude of -180 degrees is on the eastern side of such a tile, a
     * turn of longitude from where the projection takes it.
     *
     * <p>GeoTools takes the eastern corners of such a tile to 180 degrees or to a longitude that is
     * above or below it in its last digit, so a corner reaches the antimeridian as nearly as a
     * point is on a side.
     *
     * <p>It is found once, for the first point that is outside the footprint.
     */
    private boolean reachesTheAntimeridian() {
      if (farthestLongitude < 0) {
        farthestLongitude = 0;
        if (rasterLongitude >= 0) {
          return false;
        }
        try {
          MathTransform toWGS84 =
              CachedCRSTransformFinder.findTransform(rasterCRS, DefaultGeographicCRS.WGS84);
          double farthest = 0;
          // The first corner closes the ring as well.
          for (int i = 1; i < footprint.length; i++) {
            source[0] = footprint[i].x;
            source[1] = footprint[i].y;
            toWGS84.transform(source, 0, target, 0, 1);
            farthest = Math.max(farthest, Math.abs(target[0]));
          }
          if (farthest >= 180 * (1 - SIDE_TOLERANCE)) {
            fromWGS84 = new IntoRasterCRS(DefaultGeographicCRS.WGS84, rasterCRS, footprint);
            farthestLongitude = farthest;
          }
        } catch (TransformException | RuntimeException e) {
          // A raster with a corner that has no longitude is compared where its CRS has a point.
        }
      }
      return farthestLongitude > 0;
    }

    /**
     * Whether a corner of a raster in a projected CRS is past 180 degrees east or west, as the
     * eastern corners of a Web Mercator mosaic from 170 to 190 degrees east are. Such a raster has
     * the place at 175 degrees west inside it, a turn of longitude east of where the projection
     * takes it.
     */
    private boolean runsPastTheAntimeridian() {
      return reachesTheAntimeridian() && farthestLongitude > 180 * (1 + SIDE_TOLERANCE);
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
          ? new Coordinate(target[0], target[1])
          : null;
    }

    /** Where the point that was transformed last is in the footprint, see SIDE_TOLERANCE. */
    private int locateInFootprint(Coordinate point) {
      double distance =
          org.locationtech.jts.algorithm.Distance.pointToSegmentString(point, footprint);
      return isOnASide(point, distance)
          ? Location.BOUNDARY
          : PointLocation.locateInRing(point, footprint);
    }

    /**
     * Whether the point that was transformed last, this far from a side of the footprint, is taken
     * to be on that side, see SIDE_TOLERANCE.
     */
    private boolean isOnASide(Coordinate point, double distance) {
      double size = sizeOf(point);
      return distance <= ROUND_TRIP_TOLERANCE * size
          && distance <= SIDE_TOLERANCE * Math.max(1e4, size) + 2 * miss(point);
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

    /**
     * Draws a line or a polygon in the CRS of the raster.
     *
     * <p><b>Sides.</b> A side that is straight in the geometry's CRS is a curve in the raster's.
     * The north side of a box of 15 degrees of longitude is, in a UTM zone, 26 km from the straight
     * line between its two ends. So a side is not transformed by its ends alone: it is cut in half,
     * and each half again, until its middle and its first quarter are within {@link
     * #CURVE_TOLERANCE} of the straight line between its ends in the raster's CRS. A side that is
     * short or straight there is not cut.
     *
     * <p><b>Vertices the CRS has no coordinates for.</b> Every vertex, and every point a side is
     * cut at, is transformed back as a point is, and the geometry is drawn only when each of them
     * returns to where it was.
     *
     * <p><b>Sides across an edge of the CRS.</b> A CRS has edges: longitude and latitude and the
     * Mercator projection end at the antimeridian. A side across such an edge is in two parts in
     * that CRS, far from each other, and no number of cuts draws it from one end to the other. A
     * geometry with such a side is not drawn.
     *
     * <p><b>A raster that runs past the antimeridian of its CRS</b> has a part of a geometry a turn
     * of longitude from where the projection takes it. Nothing is drawn for such a raster.
     *
     * <p><b>A raster that ends at the antimeridian</b> has a geometry that ends there as well, with
     * the other of the two longitudes of the antimeridian, at the other end of its world. To tell
     * whether the two intersect, a geometry in longitude and latitude is drawn a turn of longitude
     * from where it is as well.
     *
     * <p><b>The frame of the footprint.</b> A transformation is not exact, see SIDE_TOLERANCE: a
     * line along a side that two tiles share would come out a nanometre inside one of them and
     * outside the other. So the geometry is drawn in the frame of the footprint, in which the
     * footprint is the square from 0 to 1 whichever way the raster is turned, and a vertex that is
     * on the line of a side as nearly as a point is on a side is put on that line.
     *
     * <p><b>A polygon around the raster</b> has no vertex in it, and all of the polygon would be
     * drawn to find that the two intersect. The middle of the raster tells as much, see {@link
     * #isAroundTheMiddle}, and is looked for before a geometry is drawn in full.
     *
     * @param geometry a geometry in its own CRS
     * @param maxPieces how many vertices and cuts it may be drawn with
     * @param drawing how much of it is drawn, and whether its sides are drawn straight
     * @return the geometry in the frame of the footprint, or a part of it that reaches the
     *     footprint if the drawing may stop there, or null if it is not drawn
     */
    Geometry draw(Geometry geometry, int maxPieces, Drawing drawing) {
      Sides sides = new Sides(maxPieces, drawing);
      if (sides.area == 0 || runsPastTheAntimeridian()) {
        return null;
      }
      try {
        if (maxPieces == MAX_PIECES && drawing != Drawing.WHOLE && isAroundTheMiddle(geometry)) {
          return geometry.getFactory().createPoint(new Coordinate(0.5, 0.5));
        }
        Geometry drawn = sides.transform(geometry);
        if (drawing != Drawing.WHOLE && isLongitudeLatitude && reachesTheAntimeridian()) {
          Envelope envelope = geometry.getEnvelopeInternal();
          double antimeridian = 180 * (1 - SIDE_TOLERANCE);
          for (int turn : new int[] {360, -360}) {
            if (turn > 0
                ? envelope.getMinX() <= -antimeridian
                : envelope.getMaxX() >= antimeridian) {
              sides.turn = turn;
              drawn =
                  geometry
                      .getFactory()
                      .createGeometryCollection(new Geometry[] {drawn, sides.transform(geometry)});
            }
          }
        }
        return sides.leftOut ? null : drawn;
      } catch (DrawingStopped e) {
        return sides.reached;
      }
    }

    /**
     * Whether a geometry has a polygon around the middle of the footprint. The middle is looked for
     * in the CRS of the geometry, where the sides of the polygon are straight, and has to be a
     * place that the raster's CRS takes, as a vertex has to be.
     */
    private boolean isAroundTheMiddle(Geometry geometry) {
      source[0] = (footprint[0].x + footprint[2].x) / 2;
      source[1] = (footprint[0].y + footprint[2].y) / 2;
      try {
        back.transform(source, 0, returned, 0, 1);
      } catch (TransformException | RuntimeException e) {
        return false;
      }
      Coordinate middle = new Coordinate(returned[0], returned[1]);
      if (SimplePointInAreaLocator.locate(middle, geometry) != Location.INTERIOR) {
        return false;
      }
      Coordinate inRasterCRS = transform(middle, 0);
      return inRasterCRS != null && locateInFootprint(inRasterCRS) == Location.INTERIOR;
    }

    /** The sides of a geometry in the frame of the footprint, see {@link #draw}. */
    private final class Sides extends GeometryTransformer {
      private final int maxPieces;
      private final Drawing drawing;
      private final double tolerance;
      /** The sides of the footprint from its first corner to its second and to its last. */
      private final Coordinate first = footprint[0];

      private final double toSecondX = footprint[1].x - first.x;
      private final double toSecondY = footprint[1].y - first.y;
      private final double toLastX = footprint[3].x - first.x;
      private final double toLastY = footprint[3].y - first.y;
      private final double area = toSecondX * toLastY - toSecondY * toLastX;
      private final RectangleLineIntersector frame =
          new RectangleLineIntersector(new Envelope(0, 1, 0, 1));
      private int pieces;
      /** Degrees that are added to the longitudes of the geometry. */
      private int turn;
      /** Whether a vertex of straight sides was left out: the raster's CRS cannot take it. */
      private boolean leftOut;
      /** The vertex inside the footprint, or the straight side into it, the drawing stopped at. */
      private Geometry reached;

      Sides(int maxPieces, Drawing drawing) {
        this.maxPieces = maxPieces;
        this.drawing = drawing;
        Envelope envelope = CoordinateArrays.envelope(footprint);
        this.tolerance = CURVE_TOLERANCE * Math.max(envelope.getWidth(), envelope.getHeight());
      }

      @Override
      protected CoordinateSequence transformCoordinates(
          CoordinateSequence coords, Geometry parent) {
        boolean straight = drawing == Drawing.STRAIGHT_TO_THE_FOOTPRINT;
        CoordinateList result = new CoordinateList();
        Coordinate previous = null;
        Coordinate previousInRasterCRS = null;
        for (int i = 0; i < coords.size(); i++) {
          Coordinate vertex = coords.getCoordinate(i);
          Coordinate vertexInRasterCRS = thereAndBack(vertex);
          if (vertexInRasterCRS == null) {
            leftOut = true;
            previous = null;
            continue;
          }
          Coordinate vertexInFrame = inFrame(vertexInRasterCRS);
          if (previous != null && straight) {
            stopIfItReaches(result.get(result.size() - 1), vertexInFrame);
          } else if (previous != null) {
            cut(previous, previousInRasterCRS, vertex, vertexInRasterCRS, 0, result);
          }
          result.add(vertexInFrame, true);
          previous = vertex;
          previousInRasterCRS = vertexInRasterCRS;
        }
        // What is left of a geometry that a vertex was left out of is not compared.
        return leftOut ? coords : createCoordinateSequence(result.toCoordinateArray());
      }

      /**
       * Stops at a straight side that reaches the footprint. The rasterizer burns that side
       * whatever the rest of the geometry is, so it tells that the two intersect in a geometry with
       * a vertex that is left out as well, which is not compared as a whole.
       */
      private void stopIfItReaches(Coordinate start, Coordinate end) {
        if (frame.intersects(start, end)) {
          reached = factory.createLineString(new Coordinate[] {start, end});
          throw new DrawingStopped();
        }
      }

      /**
       * The vertex that was transformed last in the frame of the footprint.
       *
       * @throws DrawingStopped at a vertex inside the footprint, if the drawing may stop there
       */
      private Coordinate inFrame(Coordinate vertex) {
        double x = vertex.x - first.x;
        double y = vertex.y - first.y;
        double alongSecond = (x * toLastY - y * toLastX) / area;
        double alongLast = (toSecondX * y - toSecondY * x) / area;
        Coordinate inFrame =
            new Coordinate(
                onASide(alongSecond, Math.hypot(toLastX, toLastY), vertex),
                onASide(alongLast, Math.hypot(toSecondX, toSecondY), vertex));
        if (drawing != Drawing.WHOLE
            && inFrame.x > 0
            && inFrame.x < 1
            && inFrame.y > 0
            && inFrame.y < 1) {
          reached = factory.createPoint(inFrame);
          throw new DrawingStopped();
        }
        return inFrame;
      }

      /**
       * A coordinate in the frame of the footprint, or the 0 or 1 of the side it is on.
       *
       * @param sideLength the length of the two sides that this coordinate is 0 and 1 on
       */
      private double onASide(double coordinate, double sideLength, Coordinate vertex) {
        double side = coordinate < 0.5 ? 0 : 1;
        double distance = Math.abs((coordinate - side) * area) / sideLength;
        return isOnASide(vertex, distance) ? side : coordinate;
      }

      /**
       * Adds the points between the two ends of a side that the side has to be drawn through.
       *
       * <p>The middle of a side alone does not tell: a side that bends one way and then the other,
       * as one does that crosses the middle of a projection at an angle, has its middle on the
       * straight line between its ends.
       */
      private void cut(
          Coordinate start,
          Coordinate startInRasterCRS,
          Coordinate end,
          Coordinate endInRasterCRS,
          int halvings,
          CoordinateList result) {
        Coordinate middle = new Coordinate((start.x + end.x) / 2, (start.y + end.y) / 2);
        Coordinate quarter = new Coordinate((start.x + middle.x) / 2, (start.y + middle.y) / 2);
        Coordinate middleInRasterCRS = there(middle);
        if (isOnTheLine(middleInRasterCRS, startInRasterCRS, endInRasterCRS)
            && isBetween(middleInRasterCRS, startInRasterCRS, endInRasterCRS)
            && isOnTheLine(there(quarter), startInRasterCRS, endInRasterCRS)) {
          return;
        }
        // A side that is still not drawn after this many cuts is not a curve from one end to the
        // other in the raster's CRS: it leaves that CRS on one edge and comes back on another, as
        // a side across the antimeridian does in the Mercator projection.
        if (halvings == MAX_HALVINGS) {
          throw new DrawingStopped();
        }
        middleInRasterCRS = thereAndBack(middle);
        Coordinate middleInFrame = inFrame(middleInRasterCRS);
        cut(start, startInRasterCRS, middle, middleInRasterCRS, halvings + 1, result);
        result.add(middleInFrame, true);
        cut(middle, middleInRasterCRS, end, endInRasterCRS, halvings + 1, result);
      }

      /** False for a point whose coordinates are not numbers as well. */
      private boolean isOnTheLine(Coordinate point, Coordinate start, Coordinate end) {
        return org.locationtech.jts.algorithm.Distance.pointToSegment(point, start, end)
            <= tolerance;
      }

      /**
       * Whether the middle of a side is somewhere between its two ends, and not at one of them. On
       * the two sides of an edge of the raster's CRS the two halves of a side are far apart, and
       * its middle is on the straight line between them all the same, next to one end.
       */
      private boolean isBetween(Coordinate middle, Coordinate start, Coordinate end) {
        return Math.max(middle.distance(start), middle.distance(end))
            <= 0.75 * start.distance(end) + tolerance;
      }

      /**
       * A vertex, or a point a side is cut at, in the raster's CRS.
       *
       * @return null for a vertex of straight sides that the raster's CRS cannot take: the sides
       *     between the other vertices are the ones the rasterizer burns all the same
       * @throws DrawingStopped for such a point of sides that are drawn as curves
       */
      private Coordinate thereAndBack(Coordinate vertex) {
        if (++pieces > maxPieces) {
          throw new DrawingStopped();
        }
        Coordinate inRasterCRS = IntoRasterCRS.this.transform(vertex, turn);
        if (inRasterCRS == null && drawing != Drawing.STRAIGHT_TO_THE_FOOTPRINT) {
          throw new DrawingStopped();
        }
        return inRasterCRS;
      }

      /** A point of a side in the raster's CRS, which is not transformed back. */
      private Coordinate there(Coordinate point) {
        source[0] = point.x + turn;
        source[1] = point.y;
        try {
          toRasterCRS.transform(source, 0, target, 0, 1);
        } catch (TransformException | RuntimeException e) {
          throw new DrawingStopped();
        }
        return new Coordinate(target[0], target[1]);
      }
    }
  }

  /**
   * Thrown where {@link IntoRasterCRS#draw} stops: at a part of a geometry that it does not draw,
   * or at a part that reaches the footprint.
   */
  private static final class DrawingStopped extends RuntimeException {
    DrawingStopped() {
      super(null, null, false, false);
    }
  }

  private static Pair<Geometry, Geometry> convertCRSIfNeeded(
      GridCoverage2D left, GridCoverage2D right, Drawing drawing) {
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

    // The two are compared in the CRS of one of them, with the footprint of the other drawn there
    // as a geometry is, and their areas are compared at the same point, see convertCRSIfNeeded
    // for a geometry.
    Pair<Geometry, Geometry> inOneCRS =
        inTheCRSOfOne(leftGeometry, leftCRS, rightGeometry, rightCRS, FEW_PIECES, drawing);
    if (inOneCRS == null) {
      if (!WGS84Envelopes.ofFootprint(leftGeometry, left.getCoordinateReferenceSystem())
          .intersects(
              WGS84Envelopes.ofFootprint(rightGeometry, right.getCoordinateReferenceSystem()))) {
        return null;
      }
      inOneCRS = inTheCRSOfOne(leftGeometry, leftCRS, rightGeometry, rightCRS, MAX_PIECES, drawing);
    }
    if (inOneCRS != null) {
      return inOneCRS;
    }

    // Neither CRS has coordinates for the footprint of the other raster. Transform both sides to
    // WGS84, and then return transformed geometries for evaluating predicates.
    Geometry transformedLeftGeometry =
        transformGeometryToWGS84(withPointsAlongItsSides(leftGeometry), leftCRS);
    Geometry transformedRightGeometry =
        transformGeometryToWGS84(withPointsAlongItsSides(rightGeometry), rightCRS);
    return Pair.of(transformedLeftGeometry, transformedRightGeometry);
  }

  /**
   * The footprints of two rasters in the frame of one of them, with the other drawn there. Of a CRS
   * in longitude and latitude and a projected one, the projected one is tried first: a footprint
   * around a pole is not a polygon in longitude and latitude.
   *
   * @return the two, or null if neither footprint is drawn in the CRS of the other raster
   */
  private static Pair<Geometry, Geometry> inTheCRSOfOne(
      Geometry leftGeometry,
      CoordinateReferenceSystem leftCRS,
      Geometry rightGeometry,
      CoordinateReferenceSystem rightCRS,
      int maxPieces,
      Drawing drawing) {
    boolean rightFirst = leftCRS instanceof GeographicCRS && !(rightCRS instanceof GeographicCRS);
    for (boolean inTheCRSOfTheRight : new boolean[] {rightFirst, !rightFirst}) {
      if (inTheCRSOfTheRight) {
        Geometry left = draw(leftGeometry, leftCRS, rightGeometry, rightCRS, maxPieces, drawing);
        if (left != null) {
          return Pair.of(left, inItsFrame(rightGeometry));
        }
      } else {
        Geometry right = draw(rightGeometry, rightCRS, leftGeometry, leftCRS, maxPieces, drawing);
        if (right != null) {
          return Pair.of(inItsFrame(leftGeometry), right);
        }
      }
    }
    return null;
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
