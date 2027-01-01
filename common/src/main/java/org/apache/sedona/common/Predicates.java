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

import org.apache.sedona.common.geometryObjects.Box2D;
import org.apache.sedona.common.geometryObjects.Box3D;
import org.apache.sedona.common.sphere.Spheroid;
import org.apache.sedona.common.utils.GeometryEquality;
import org.locationtech.jts.geom.*;
import org.locationtech.jts.operation.distance3d.Distance3DOp;
import org.locationtech.jts.operation.relate.RelateOp;
import org.locationtech.jts.operation.relateng.RelateNG;
import org.locationtech.jts.operation.relateng.RelatePredicate;

public class Predicates {
  /**
   * Checks for a generic GeometryCollection, excluding MultiPoint, MultiLineString and
   * MultiPolygon.
   */
  public static boolean hasGeometryCollection(Geometry left, Geometry right) {
    return Geometry.TYPENAME_GEOMETRYCOLLECTION.equals(left.getGeometryType())
        || Geometry.TYPENAME_GEOMETRYCOLLECTION.equals(right.getGeometryType());
  }

  public static boolean contains(Geometry leftGeometry, Geometry rightGeometry) {
    // RelateNG evaluates adjacent and overlapping collection members as a union.
    if (hasGeometryCollection(leftGeometry, rightGeometry)) {
      return RelateNG.relate(leftGeometry, rightGeometry, RelatePredicate.contains());
    }
    return leftGeometry.contains(rightGeometry);
  }

  /**
   * Closed-interval bbox intersection: true if {@code a} and {@code b} overlap on <em>both</em> the
   * X and Y axes (matches PostGIS {@code &&} on box2d). Edge- and corner-touching boxes count as
   * intersecting.
   *
   * <p>Both arguments must have ordered bounds ({@code xmin <= xmax} and {@code ymin <= ymax}).
   * Sedona's Box2D type allows inverted bounds ({@code xmin > xmax}) — that ordering is reserved
   * for a future antimeridian-wraparound semantics on geography bboxes (cf. sedona-db's {@code
   * WraparoundInterval}). Until those semantics ship, planar predicates throw on inverted input
   * rather than silently returning misleading results. SQL callers see NULL in/out null
   * propagation; this Java entry point throws on null.
   */
  public static boolean boxIntersects(Box2D a, Box2D b) {
    requireOrderedPlanarBox(a, "a");
    requireOrderedPlanarBox(b, "b");
    return !(a.getXMax() < b.getXMin()
        || a.getXMin() > b.getXMax()
        || a.getYMax() < b.getYMin()
        || a.getYMin() > b.getYMax());
  }

  /**
   * True if {@code a} fully contains {@code b} on <em>both</em> the X and Y axes (closed intervals;
   * matches PostGIS {@code ~} on box2d). Equal boxes contain each other.
   *
   * <p>Same ordered-bound contract as {@link #boxIntersects(Box2D, Box2D)} — inverted bounds throw
   * because planar containment with inverted intervals has no defined meaning until antimeridian
   * wraparound semantics ship.
   */
  public static boolean boxContains(Box2D a, Box2D b) {
    requireOrderedPlanarBox(a, "a");
    requireOrderedPlanarBox(b, "b");
    return a.getXMin() <= b.getXMin()
        && a.getYMin() <= b.getYMin()
        && a.getXMax() >= b.getXMax()
        && a.getYMax() >= b.getYMax();
  }

  private static void requireOrderedPlanarBox(Box2D box, String argName) {
    if (box.getXMin() > box.getXMax() || box.getYMin() > box.getYMax()) {
      throw new IllegalArgumentException(
          "Box2D argument '"
              + argName
              + "' has inverted bounds (xmin > xmax or ymin > ymax). Planar Box2D predicates "
              + "require ordered intervals; inverted bounds are reserved for future antimeridian "
              + "wraparound semantics.");
    }
  }

  private static void requireOrderedBox3D(Box3D box, String argName) {
    if (box.getXMin() > box.getXMax()
        || box.getYMin() > box.getYMax()
        || box.getZMin() > box.getZMax()) {
      throw new IllegalArgumentException(
          "Box3D argument '"
              + argName
              + "' has inverted bounds (xmin > xmax, ymin > ymax, or zmin > zmax). Box3D "
              + "predicates require ordered intervals on all three axes.");
    }
  }

  /**
   * Closed-interval bbox intersection over two Box3D arguments. Returns true if the boxes overlap
   * on <em>all three</em> axes. Mirrors PostGIS {@code &&&} on box3d. Edge-, face-, and
   * corner-touching boxes count as intersecting. Throws on inverted bounds.
   */
  public static boolean box3dIntersects(Box3D a, Box3D b) {
    requireOrderedBox3D(a, "a");
    requireOrderedBox3D(b, "b");
    return !(a.getXMax() < b.getXMin()
        || a.getXMin() > b.getXMax()
        || a.getYMax() < b.getYMin()
        || a.getYMin() > b.getYMax()
        || a.getZMax() < b.getZMin()
        || a.getZMin() > b.getZMax());
  }

  /**
   * Closed-interval bbox containment over two Box3D arguments. Returns true if {@code a} fully
   * contains {@code b} on <em>all three</em> axes. Equal boxes contain each other. Throws on
   * inverted bounds.
   */
  public static boolean box3dContains(Box3D a, Box3D b) {
    requireOrderedBox3D(a, "a");
    requireOrderedBox3D(b, "b");
    return a.getXMin() <= b.getXMin()
        && a.getYMin() <= b.getYMin()
        && a.getZMin() <= b.getZMin()
        && a.getXMax() >= b.getXMax()
        && a.getYMax() >= b.getYMax()
        && a.getZMax() >= b.getZMax();
  }

  public static boolean intersects(Geometry leftGeometry, Geometry rightGeometry) {
    return leftGeometry.intersects(rightGeometry);
  }

  public static boolean within(Geometry leftGeometry, Geometry rightGeometry) {
    return contains(rightGeometry, leftGeometry);
  }

  public static boolean covers(Geometry leftGeometry, Geometry rightGeometry) {
    return leftGeometry.covers(rightGeometry);
  }

  public static boolean coveredBy(Geometry leftGeometry, Geometry rightGeometry) {
    return leftGeometry.coveredBy(rightGeometry);
  }

  public static boolean crosses(Geometry leftGeometry, Geometry rightGeometry) {
    return RelateNG.relate(leftGeometry, rightGeometry, RelatePredicate.crosses());
  }

  public static boolean overlaps(Geometry leftGeometry, Geometry rightGeometry) {
    return leftGeometry.overlaps(rightGeometry);
  }

  public static boolean touches(Geometry leftGeometry, Geometry rightGeometry) {
    return leftGeometry.touches(rightGeometry);
  }

  public static boolean equals(Geometry leftGeometry, Geometry rightGeometry) {
    if (leftGeometry.isEmpty() && rightGeometry.isEmpty()) {
      return true;
    }
    return leftGeometry.equalsTopo(rightGeometry);
  }

  public static boolean equalsExact(
      Geometry leftGeometry, Geometry rightGeometry, double tolerance) {
    return leftGeometry.equalsExact(rightGeometry, tolerance);
  }

  public static boolean equalsIdentical(Geometry leftGeometry, Geometry rightGeometry) {
    return GeometryEquality.equalsIdentical(leftGeometry, rightGeometry);
  }

  public static boolean disjoint(Geometry leftGeometry, Geometry rightGeometry) {
    return leftGeometry.disjoint(rightGeometry);
  }

  public static boolean orderingEquals(Geometry leftGeometry, Geometry rightGeometry) {
    return leftGeometry.equalsExact(rightGeometry);
  }

  public static boolean dWithin(Geometry leftGeometry, Geometry rightGeometry, double distance) {
    return dWithin(leftGeometry, rightGeometry, distance, false);
  }

  public static boolean dWithin(
      Geometry leftGeometry, Geometry rightGeometry, double distance, boolean useSpheroid) {
    // An empty geometry is not within any distance of another geometry. Check this up front: the
    // spheroid distance is undefined for empty input, and JTS isWithinDistance treats the distance
    // to an empty geometry as 0 whenever the envelope pre-check passes.
    if (leftGeometry.isEmpty() || rightGeometry.isEmpty()) {
      return false;
    }
    if (useSpheroid) {
      double distanceSpheroid = Spheroid.distance(leftGeometry, rightGeometry);
      return distanceSpheroid <= distance;
    } else {
      return leftGeometry.isWithinDistance(rightGeometry, distance);
    }
  }

  /**
   * Closed-interval planar distance test between two Box2D rectangles. Returns true if the minimum
   * Euclidean distance between the rectangles is less than or equal to {@code distance}.
   *
   * <p>Overlapping or edge/corner-touching boxes have distance 0 and therefore match for any {@code
   * distance >= 0}. Inverted bounds throw for the same reason {@link #boxIntersects(Box2D, Box2D)}
   * does — planar predicates have no defined meaning on inverted intervals.
   */
  public static boolean dWithin(Box2D a, Box2D b, double distance) {
    requireOrderedPlanarBox(a, "a");
    requireOrderedPlanarBox(b, "b");
    double dx = Math.max(0.0, Math.max(a.getXMin() - b.getXMax(), b.getXMin() - a.getXMax()));
    double dy = Math.max(0.0, Math.max(a.getYMin() - b.getYMax(), b.getYMin() - a.getYMax()));
    // Compare squared distance to avoid a sqrt; bail out fast if either delta already exceeds
    // the supplied radius.
    if (dx > distance || dy > distance) return false;
    return dx * dx + dy * dy <= distance * distance;
  }

  /**
   * 3D Euclidean distance-within predicate for Geometry inputs. Mirrors PostGIS {@code
   * ST_3DDWithin}. Returns true iff the minimum 3D Euclidean distance between the two geometries is
   * less than or equal to {@code distance}. Coordinates without a Z dimension are treated as {@code
   * z = 0}, matching PostGIS and the {@code ST_Box3D} convention.
   *
   * <p>JTS's {@link Distance3DOp} only tolerates NaN Z on point-point inputs; segment-based
   * distance math throws {@code IllegalArgumentException: Ordinates must not be NaN}. Fold missing
   * Z to 0 on both arguments before dispatching so XY LineString / Polygon inputs (or any mix of XY
   * and XYZ geometry kinds) behave as documented.
   */
  public static boolean dWithin3D(Geometry leftGeometry, Geometry rightGeometry, double distance) {
    Geometry left = Functions.force3D(leftGeometry);
    Geometry right = Functions.force3D(rightGeometry);
    return new Distance3DOp(left, right).distance() <= distance;
  }

  /**
   * Closed-interval 3D Euclidean distance test between two Box3D rectangular cuboids. Returns true
   * if the minimum 3D Euclidean distance between the cuboids is less than or equal to {@code
   * distance}.
   *
   * <p>Overlapping or edge/face/corner-touching boxes have distance 0 and therefore match for any
   * {@code distance >= 0}. Inverted bounds throw for the same reason {@link #box3dIntersects(Box3D,
   * Box3D)} does — Z has no wraparound convention, so all three axes must be ordered.
   */
  public static boolean dWithin3D(Box3D a, Box3D b, double distance) {
    requireOrderedBox3D(a, "a");
    requireOrderedBox3D(b, "b");
    double dx = Math.max(0.0, Math.max(a.getXMin() - b.getXMax(), b.getXMin() - a.getXMax()));
    double dy = Math.max(0.0, Math.max(a.getYMin() - b.getYMax(), b.getYMin() - a.getYMax()));
    double dz = Math.max(0.0, Math.max(a.getZMin() - b.getZMax(), b.getZMin() - a.getZMax()));
    if (dx > distance || dy > distance || dz > distance) return false;
    return dx * dx + dy * dy + dz * dz <= distance * distance;
  }

  public static String relate(Geometry leftGeometry, Geometry rightGeometry) {
    return RelateOp.relate(leftGeometry, rightGeometry).toString();
  }

  public static boolean relate(
      Geometry leftGeometry, Geometry rightGeometry, String intersectionMatrix) {
    String matrixFromGeom = relate(leftGeometry, rightGeometry);
    return IntersectionMatrix.matches(matrixFromGeom, intersectionMatrix);
  }

  public static boolean relateMatch(String matrix1, String matrix2) {
    return IntersectionMatrix.matches(matrix1, matrix2);
  }

  public static boolean knn(Geometry leftGeometry, Geometry rightGeometry, int k) {
    throw new UnsupportedOperationException("KNN predicate is not supported");
  }

  public static boolean knn(
      Geometry leftGeometry, Geometry rightGeometry, int k, boolean includeTieBreakers) {
    throw new UnsupportedOperationException("KNN predicate is not supported");
  }
}
