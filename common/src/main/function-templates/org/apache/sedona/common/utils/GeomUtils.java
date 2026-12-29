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
package org.apache.sedona.common.utils;

import static org.locationtech.jts.geom.Coordinate.NULL_ORDINATE;

import java.nio.ByteOrder;
import java.util.*;
import org.apache.sedona.common.Functions;
import org.apache.sedona.common.annotations.NullOnEmpty;
import org.apache.sedona.common.annotations.PassEmpty;
import org.apache.sedona.common.geometrySerde.GeometrySerializer;
import org.datasyslab.jts.io.WKTWriter;
import org.locationtech.jts.algorithm.Angle;
import org.locationtech.jts.algorithm.distance.DiscreteFrechetDistance;
import org.locationtech.jts.algorithm.distance.DiscreteHausdorffDistance;
import org.locationtech.jts.geom.*;
import org.locationtech.jts.io.ByteOrderValues;
import org.locationtech.jts.io.WKBWriter;
import org.locationtech.jts.operation.polygonize.Polygonizer;
import org.locationtech.jts.operation.union.UnaryUnionOp;
import org.locationtech.spatial4j.context.jts.JtsSpatialContext;
import org.locationtech.spatial4j.shape.jts.JtsGeometry;

public class GeomUtils {
  @PassEmpty
  public static String printGeom(Geometry geom) {
    if (geom.getUserData() != null) return geom.toText() + "\t" + geom.getUserData();
    else return geom.toText();
  }

  public static String printGeom(Object geom) {
    Geometry g = (Geometry) geom;
    return printGeom(g);
  }

  @PassEmpty
  public static int hashCode(Geometry geom) {
    return geom.getUserData() == null
        ? geom.hashCode()
        : geom.hashCode() * 31 + geom.getUserData().hashCode();
  }

  @PassEmpty
  public static boolean equalsTopoGeom(Geometry geom1, Geometry geom2) {
    if (Objects.equals(geom1.getUserData(), geom2.getUserData())) return geom1.equals(geom2);
    return false;
  }

  @PassEmpty
  public static boolean equalsExactGeom(Geometry geom1, Object geom2) {
    if (!(geom2 instanceof Geometry)) return false;
    Geometry g = (Geometry) geom2;
    if (Objects.equals(geom1.getUserData(), g.getUserData())) return geom1.equalsExact(g);
    else return false;
  }

  /**
   * This is for verifying the correctness of two geometries loaded from geojson
   *
   * @param geom1
   * @param geom2
   * @return
   */
  @PassEmpty
  public static boolean equalsExactGeomUnsortedUserData(Geometry geom1, Object geom2) {
    if (!(geom2 instanceof Geometry)) return false;
    Geometry g = (Geometry) geom2;
    if (equalsUserData(geom1.getUserData(), g.getUserData())) return geom1.equalsExact(g);
    else return false;
  }

  /**
   * Use for check if two user data attributes are equal This is mainly used for GeoJSON parser as
   * the column order is uncertain each time
   *
   * @param userData1
   * @param userData2
   * @return
   */
  public static boolean equalsUserData(Object userData1, Object userData2) {
    String[] split1 = ((String) userData1).split("\t");
    String[] split2 = ((String) userData2).split("\t");
    Arrays.sort(split1);
    Arrays.sort(split2);
    return Arrays.equals(split1, split2);
  }

  /**
   * Fails when the geometries do not all have the same SRID, with the message PostGIS and
   * ST_SharedPaths use. SRID 0 only matches SRID 0. Null entries are skipped.
   */
  @PassEmpty
  public static void checkSameSRID(Geometry... geometries) {
    Geometry first = null;
    for (Geometry geometry : geometries) {
      if (geometry == null) {
        continue;
      }
      if (first == null) {
        first = geometry;
      } else if (first.getSRID() != geometry.getSRID()) {
        throw new IllegalArgumentException(
            String.format(
                "Operation on mixed SRID geometries (%d != %d)",
                first.getSRID(), geometry.getSRID()));
      }
    }
  }

  /** Swaps the XY coordinates of a geometry. */
  @PassEmpty
  public static void flipCoordinates(Geometry g) {
    g.apply(
        new CoordinateSequenceFilter() {

          @Override
          public void filter(CoordinateSequence seq, int i) {
            double oldX = seq.getCoordinate(i).x;
            double oldY = seq.getCoordinateCopy(i).y;
            seq.getCoordinate(i).setX(oldY);
            seq.getCoordinate(i).setY(oldX);
          }

          @Override
          public boolean isGeometryChanged() {
            return true;
          }

          @Override
          public boolean isDone() {
            return false;
          }
        });
  }
  /*
   * Returns a POINT that is guaranteed to lie on the surface.
   */
  @PassEmpty
  public static Geometry getInteriorPoint(Geometry geometry) {
    if (geometry == null) {
      return null;
    }
    return geometry.getInteriorPoint();
  }

  /**
   * Return the nth point from the given geometry (which could be a linestring or a circular
   * linestring) If the value of n is negative, return a point backwards E.g. if n = 1, return 1st
   * point, if n = -1, return last point
   *
   * @param lineString from which the nth point is to be returned
   * @param n is the position of the point in the geometry
   * @return a point
   */
  @PassEmpty
  public static Geometry getNthPoint(LineString lineString, int n) {
    if (lineString == null || n == 0) {
      return null;
    }

    int p = lineString.getNumPoints();
    if (Math.abs(n) > p) {
      return null;
    }

    Coordinate coordinate;
    if (n > 0) {
      coordinate = lineString.getCoordinates()[n - 1];
    } else {
      coordinate = lineString.getCoordinates()[p + n];
    }
    return lineString.getFactory().createPoint(coordinate);
  }

  @PassEmpty
  public static Geometry getExteriorRing(Geometry geometry) {
    try {
      Polygon polygon = (Polygon) geometry;
      return polygon.getExteriorRing();
    } catch (ClassCastException e) {
      return null;
    }
  }

  @PassEmpty
  public static String getEWKT(Geometry geometry) {
    if (geometry == null) {
      return null;
    }

    int srid = geometry.getSRID();
    String sridString = "";
    if (srid != 0) {
      sridString = "SRID=" + String.valueOf(srid) + ";";
    }
    return sridString + writeWKT(geometry);
  }

  @PassEmpty
  public static String getWKT(Geometry geometry) {
    if (geometry == null) {
      return null;
    }
    return writeWKT(geometry);
  }

  private static String writeWKT(Geometry geometry) {
    return new WKTWriter(4).write(geometry);
  }

  @PassEmpty
  public static String getHexEWKB(Geometry geometry, int endian) {
    return WKBWriter.toHex(
        createDimensionPreservingWKBWriter(endian, geometry.getSRID() != 0).write(geometry));
  }

  @PassEmpty
  public static byte[] getEWKB(Geometry geometry) {
    if (geometry == null) {
      return null;
    }
    return createDimensionPreservingWKBWriter(NATIVE_WKB_BYTE_ORDER, geometry.getSRID() != 0)
        .write(geometry);
  }

  @PassEmpty
  public static byte[] getWKB(Geometry geometry) {
    if (geometry == null) {
      return null;
    }
    return createDimensionPreservingWKBWriter(NATIVE_WKB_BYTE_ORDER, false).write(geometry);
  }

  private static org.datasyslab.jts.io.WKBWriter createDimensionPreservingWKBWriter(
      int byteOrder, boolean includeSRID) {
    org.datasyslab.jts.io.WKBWriter writer =
        new org.datasyslab.jts.io.WKBWriter(4, byteOrder, includeSRID);
    writer.setPreserveCoordinateDimensions(true);
    return writer;
  }

  private static final int NATIVE_WKB_BYTE_ORDER =
      ByteOrder.nativeOrder() == ByteOrder.BIG_ENDIAN
          ? ByteOrderValues.BIG_ENDIAN
          : ByteOrderValues.LITTLE_ENDIAN;

  public static WKBWriter createWKBWriter(int dimension, boolean includeSRID) {
    return new WKBWriter(dimension, NATIVE_WKB_BYTE_ORDER, includeSRID);
  }

  public static WKBWriter createWKBWriter(int dimension) {
    return createWKBWriter(dimension, false);
  }

  @PassEmpty
  public static Geometry get2dGeom(Geometry geom) {
    Coordinate[] coordinates = geom.getCoordinates();
    GeometryFactory geometryFactory = geom.getFactory();
    CoordinateSequence sequence =
        geometryFactory.getCoordinateSequenceFactory().create(coordinates);
    if (sequence.getDimension() > 2) {
      for (int i = 0; i < coordinates.length; i++) {
        sequence.setOrdinate(i, 2, NULL_ORDINATE);
      }
      if (sequence.getDimension() == 4) {
        for (int i = 0; i < coordinates.length; i++) {
          sequence.setOrdinate(i, 3, NULL_ORDINATE);
        }
      }
    }
    geom.geometryChanged();
    return geom;
  }

  @PassEmpty
  public static Geometry buildArea(Geometry geom) {
    if (geom == null || geom.isEmpty()) {
      return geom;
    }
    Polygonizer polygonizer = new Polygonizer();
    polygonizer.add(geom);
    List<Polygon> polygons = (List<Polygon>) polygonizer.getPolygons();
    if (polygons.isEmpty()) {
      return null;
    } else if (polygons.size() == 1) {
      return polygons.get(0);
    }
    int srid = geom.getSRID();
    Map<Polygon, Polygon> parentMap = findFaceHoles(polygons);
    List<Polygon> facesWithEvenAncestors = new ArrayList<>();
    for (Polygon face : polygons) {
      face.normalize();
      if (countParents(parentMap, face) % 2 == 0) {
        facesWithEvenAncestors.add(face);
      }
    }
    UnaryUnionOp unaryUnionOp = new UnaryUnionOp(facesWithEvenAncestors);
    Geometry outputGeom = unaryUnionOp.union();
    if (outputGeom != null) {
      outputGeom.normalize();
      if (outputGeom.getSRID() != srid) {
        outputGeom = Functions.setSRID(outputGeom, srid);
      }
    }
    return outputGeom;
  }

  @PassEmpty
  public static int getDimension(Geometry geometry) {
    return geometry.getCoordinate() != null
            && !java.lang.Double.isNaN(geometry.getCoordinate().getZ())
        ? 3
        : 2;
  }

  /**
   * Checks if the geometry only contains geometry of the same dimension. By dimension this refers
   * to whether the geometries are all, for example, lines (1D).
   *
   * @param geometry geometry to check
   * @return true iff geometry is homogeneous
   */
  @PassEmpty
  public static boolean geometryIsHomogeneous(Geometry geometry) {
    int dimension = geometry.getDimension();

    if (!geometry.isEmpty()) {
      for (int i = 0; i < geometry.getNumGeometries(); i++) {
        if (dimension != geometry.getGeometryN(i).getDimension()) {
          return false;
        }
      }
    }

    return true;
  }

  /**
   * Checks if either the geometry is, or contains, only point geometry. GeometryCollections that
   * only contain points will return true.
   *
   * @param geometry geometry to check
   * @return true iff geometry is puntal
   */
  @PassEmpty
  public static boolean geometryIsPuntal(Geometry geometry) {
    if (geometry instanceof Puntal) {
      return true;
    } else if (geometryIsHomogeneous(geometry) && geometry.getDimension() == 0) {
      return true;
    }
    return false;
  }

  /**
   * Checks if either the geometry is, or contains, only line geometry. GeometryCollections that
   * only contain lines will return true.
   *
   * @param geometry geometry to check
   * @return true iff geometry is lineal
   */
  @PassEmpty
  public static boolean geometryIsLineal(Geometry geometry) {
    if (geometry instanceof Lineal) {
      return true;
    } else if (geometryIsHomogeneous(geometry) && geometry.getDimension() == 1) {
      return true;
    }
    return false;
  }

  /**
   * Checks if either the geometry is, or contains, only polygon geometry. GeometryCollections that
   * only contain polygons will return true.
   *
   * @param geometry geometry to check
   * @return true iff geometry is polygonal
   */
  @PassEmpty
  public static boolean geometryIsPolygonal(Geometry geometry) {
    if (geometry instanceof Polygonal) {
      return true;
    } else if (geometryIsHomogeneous(geometry) && geometry.getDimension() == 2) {
      return true;
    }
    return false;
  }

  /**
   * Checks if the geometry pair - <code>left</code> and <code>right</code> - should be handled be
   * the current partition - <code>extent</code>.
   *
   * @param left
   * @param right
   * @param extent
   * @return
   */
  @PassEmpty
  public static boolean isDuplicate(Geometry left, Geometry right, HalfOpenRectangle extent) {
    // Handle easy case: points. Since each point is assigned to exactly one partition,
    // different partitions cannot emit duplicate results.
    if (left instanceof Point || right instanceof Point) {
      return false;
    }

    // Neither geometry is a point

    // Check if reference point of the intersection of the bounding boxes lies within
    // the extent of this partition. If not, don't run any checks. Let the partition
    // that contains the reference point do all the work.
    Envelope intersection = left.getEnvelopeInternal().intersection(right.getEnvelopeInternal());
    if (!intersection.isNull()) {
      final Point referencePoint =
          left.getFactory()
              .createPoint(new Coordinate(intersection.getMinX(), intersection.getMinY()));
      if (!extent.contains(referencePoint)) {
        return true;
      }
    }

    return false;
  }

  private static Map<Polygon, Polygon> findFaceHoles(List<Polygon> faces) {
    Map<Polygon, Polygon> parentMap = new HashMap<>();
    faces.sort(Comparator.comparing((Polygon p) -> p.getEnvelope().getArea()).reversed());
    for (int i = 0; i < faces.size(); i++) {
      Polygon face = faces.get(i);
      int nHoles = face.getNumInteriorRing();
      for (int h = 0; h < nHoles; h++) {
        Geometry hole = face.getInteriorRingN(h);
        for (int j = i + 1; j < faces.size(); j++) {
          Polygon face2 = faces.get(j);
          if (parentMap.containsKey(face2)) {
            continue;
          }
          Geometry face2ExteriorRing = face2.getExteriorRing();
          if (face2ExteriorRing.equals(hole)) {
            parentMap.put(face2, face);
          }
        }
      }
    }
    return parentMap;
  }

  private static int countParents(Map<Polygon, Polygon> parentMap, Polygon face) {
    int pCount = 0;
    while (parentMap.containsKey(face)) {
      pCount++;
      face = parentMap.get(face);
    }
    return pCount;
  }

  @PassEmpty
  public static <T extends Geometry> List<Geometry> extractGeometryCollection(
      Geometry geom, Class<T> geomType) {
    ArrayList<Geometry> leafs = new ArrayList<>();
    if (!(geom instanceof GeometryCollection)) {
      if (geomType.isAssignableFrom(geom.getClass())) {
        leafs.add(geom);
      }
      return leafs;
    }
    LinkedList<GeometryCollection> parents = new LinkedList<>();
    parents.add((GeometryCollection) geom);
    while (!parents.isEmpty()) {
      GeometryCollection parent = parents.removeFirst();
      for (int i = 0; i < parent.getNumGeometries(); i++) {
        Geometry child = parent.getGeometryN(i);
        if (child instanceof GeometryCollection) {
          parents.add((GeometryCollection) child);
        } else {
          if (geomType.isAssignableFrom(child.getClass())) {
            leafs.add(child);
          }
        }
      }
    }
    return leafs;
  }

  @PassEmpty
  public static List<Geometry> extractGeometryCollection(Geometry geom) {
    return extractGeometryCollection(geom, Geometry.class);
  }

  /** Omit empty collection members recursively, retaining the type and order of each collection. */
  @PassEmpty
  public static Geometry withoutEmptyComponents(Geometry geometry) {
    if (!(geometry instanceof GeometryCollection)) return geometry;

    List<Geometry> parts = null;
    for (int i = 0; i < geometry.getNumGeometries(); i++) {
      Geometry original = geometry.getGeometryN(i);
      Geometry part = withoutEmptyComponents(original);
      // A filtered collection is empty exactly when it has no remaining members.
      boolean empty =
          part instanceof GeometryCollection ? part.getNumGeometries() == 0 : part.isEmpty();
      if (parts == null) {
        if (!empty && part == original) continue;
        // Only copy the prefix when the first member changes.
        parts = new ArrayList<>(geometry.getNumGeometries());
        for (int j = 0; j < i; j++) parts.add(geometry.getGeometryN(j));
      }
      if (!empty) parts.add(part);
    }
    if (parts == null) return geometry;

    GeometryFactory factory = geometry.getFactory();
    if (geometry instanceof MultiPoint) {
      return factory.createMultiPoint(parts.toArray(new Point[0]));
    }
    if (geometry instanceof MultiLineString) {
      return factory.createMultiLineString(parts.toArray(new LineString[0]));
    }
    if (geometry instanceof MultiPolygon) {
      return factory.createMultiPolygon(parts.toArray(new Polygon[0]));
    }
    return factory.createGeometryCollection(parts.toArray(new Geometry[0]));
  }

  @PassEmpty
  public static Geometry[] getSubGeometries(Geometry geom) {
    Geometry[] geometries = new Geometry[geom.getNumGeometries()];
    for (int i = 0; i < geom.getNumGeometries(); i++) {
      geometries[i] = geom.getGeometryN(i);
    }
    return geometries;
  }

  @PassEmpty
  public static int getPolygonNumRings(Polygon polygon) {
    LinearRing shell = polygon.getExteriorRing();
    if (shell == null || shell.isEmpty()) {
      return 0;
    } else {
      return 1 + polygon.getNumInteriorRing();
    }
  }

  @PassEmpty
  public static void translateGeom(Geometry geometry, double deltaX, double deltaY, double deltaZ) {
    Coordinate[] coordinates = geometry.getCoordinates();
    for (int i = 0; i < coordinates.length; i++) {
      Coordinate currCoordinate = coordinates[i];
      currCoordinate.setX(currCoordinate.getX() + deltaX);
      currCoordinate.setY(currCoordinate.getY() + deltaY);
      if (!Double.isNaN(currCoordinate.z)) {
        currCoordinate.setZ(currCoordinate.getZ() + deltaZ);
      }
    }
    if (deltaX != 0 || deltaY != 0 || deltaZ != 0) {
      geometry.geometryChanged();
    }
  }

  @PassEmpty
  public static boolean isAnyGeomEmpty(Geometry... geometries) {
    for (Geometry geometry : geometries) {
      if (geometry != null) if (geometry.isEmpty()) return true;
    }
    return false;
  }

  @PassEmpty
  public static Coordinate[] getStartEndCoordinates(Geometry line) {
    if (line.getNumPoints() < 2) return null;
    Coordinate[] coordinates = line.getCoordinates();
    return new Coordinate[] {coordinates[0], coordinates[coordinates.length - 1]};
  }

  /**
   * Gives the vertices that JTS's Densifier added an M value, interpolated along the segment they
   * were added to. The Densifier interpolates Z for them but leaves M at 0. {@code densified} is
   * changed in place; {@code original} is not.
   */
  @PassEmpty
  public static void interpolateAddedMeasures(Geometry original, Geometry densified) {
    List<CoordinateSequence> sources = lineSequences(original);
    List<CoordinateSequence> targets = lineSequences(densified);
    if (sources.size() != targets.size()) {
      return;
    }
    for (int i = 0; i < sources.size(); i++) {
      interpolateAddedMeasures(sources.get(i), targets.get(i));
    }
  }

  private static void interpolateAddedMeasures(
      CoordinateSequence source, CoordinateSequence target) {
    if (!target.hasM() || source.size() == 0) {
      return;
    }
    // The measures are set only once target is known to be source with vertices added on its
    // segments. It is not when the Densifier had to repair a polygon.
    Map<Integer, Double> measures = new HashMap<>();
    Coordinate start = source.getCoordinate(0);
    int t = 0;
    if (!target.getCoordinate(t).equals2D(start)) {
      return;
    }
    for (int i = 1; i < source.size(); i++) {
      Coordinate end = source.getCoordinate(i);
      if (end.equals2D(start)) {
        // the Densifier leaves a repeated point out, and the next segment starts at its measure
        start = end;
        continue;
      }
      for (t++; t < target.size() && !target.getCoordinate(t).equals2D(end); t++) {
        double fraction = start.distance(target.getCoordinate(t)) / start.distance(end);
        measures.put(t, start.getM() + fraction * (end.getM() - start.getM()));
      }
      if (t == target.size()) {
        return;
      }
      start = end;
    }
    if (t != target.size() - 1) {
      return;
    }
    int measureIndex = target.getDimension() - target.getMeasures();
    measures.forEach((index, measure) -> target.setOrdinate(index, measureIndex, measure));
  }

  private static List<CoordinateSequence> lineSequences(Geometry geometry) {
    List<CoordinateSequence> sequences = new ArrayList<>();
    geometry.apply(
        (GeometryComponentFilter)
            component -> {
              if (component instanceof LineString) {
                sequences.add(((LineString) component).getCoordinateSequence());
              }
            });
    return sequences;
  }

  public static double calcAngle(
      Coordinate start1, Coordinate end1, Coordinate start2, Coordinate end2) {
    double angle1 = normalizeAngle(Angle.angle(start1, end1));
    double angle2 = normalizeAngle(Angle.angle(start2, end2));
    return normalizeAngle(angle1 - angle2);
  }

  private static double normalizeAngle(double angle) {
    if (angle < 0) {
      return 2 * Math.PI - Math.abs(angle);
    }
    return angle;
  }

  public static double toDegrees(double angleInRadian) {
    return Angle.toDegrees(angleInRadian);
  }

  @PassEmpty
  public static void affineGeom(
      Geometry geometry,
      Double a,
      Double b,
      Double c,
      Double d,
      Double e,
      Double f,
      Double g,
      Double h,
      Double i,
      Double xOff,
      Double yOff,
      Double zOff) {

    Coordinate[] coordinates = geometry.getCoordinates();
    for (Coordinate currCoordinate : coordinates) {
      double x = currCoordinate.getX(),
          y = currCoordinate.getY(),
          z = Double.isNaN(currCoordinate.getZ()) ? 0 : currCoordinate.getZ();
      double newX = a * x + b * y + xOff;
      if (c != null) newX += c * z;
      double newY = d * x + e * y + yOff;
      if (f != null) newY += f * z;
      currCoordinate.setX(newX);
      currCoordinate.setY(newY);

      if (g != null && h != null && i != null && !Double.isNaN(currCoordinate.getZ())) {
        double newZ = g * x + h * y + i * z + zOff;
        currCoordinate.setZ(newZ);
      }
    }
    geometry.geometryChanged();
  }

  @NullOnEmpty
  public static Double getFrechetDistance(Geometry g1, Geometry g2) {
    return DiscreteFrechetDistance.distance(g1, g2);
  }

  @NullOnEmpty
  public static Double getHausdorffDistance(Geometry g1, Geometry g2, double densityFrac) {
    DiscreteHausdorffDistance hausdorffDistanceObj =
        new DiscreteHausdorffDistance(withoutEmptyComponents(g1), withoutEmptyComponents(g2));
    if (densityFrac != -1) {
      hausdorffDistanceObj.setDensifyFraction(densityFrac);
    }
    return hausdorffDistanceObj.distance();
  }

  @PassEmpty
  public static Geometry addMeasure(Geometry geom, double measure_start, double measure_end) {
    if (!(geom instanceof LineString) && !(geom instanceof MultiLineString)) {
      throw new IllegalArgumentException("Geometry must be a LineString or MultiLineString.");
    }

    if (geom instanceof LineString) {
      return addMeasure(
          (LineString) geom,
          measure_start,
          measure_end,
          GeometrySerializer.getCoordinateType(geom).hasZ);
    } else { // MultiLineString
      return addMeasure((MultiLineString) geom, measure_start, measure_end);
    }
  }

  private static Geometry addMeasure(
      LineString geom, double measureStart, double measureEnd, boolean hasZ) {
    Coordinate[] coordinates = geom.getCoordinates();
    if (coordinates.length == 0) {
      // As in PostGIS: an empty line gives an empty line with measures
      return geom.getFactory()
          .createLineString(
              geom.getFactory().getCoordinateSequenceFactory().create(0, hasZ ? 4 : 3, 1));
    }
    double totalLength = geom.getLength();
    CoordinateList newCoordinates = new CoordinateList();

    Coordinate c1 = coordinates[0];
    double length = 0, measure, measureRange = measureEnd - measureStart;
    int numCoordinates = coordinates.length;

    for (int i = 0; i < numCoordinates; i++) {
      Coordinate c2 = coordinates[i];
      length += c1.distance(c2);
      c1 = c2;

      if (totalLength > 0.0) {
        measure = measureStart + measureRange * (length / totalLength);
      } else if (totalLength == 0.0 && numCoordinates > 1) { // valid zero length LineStrings
        measure = measureStart + measureRange * i / (numCoordinates - 1);
      } else {
        measure = 0.0;
      }

      Coordinate newCoordinate =
          hasZ
              ? new CoordinateXYZM(c2.getX(), c2.getY(), c2.getZ(), measure)
              : new CoordinateXYM(c2.getX(), c2.getY(), measure);
      newCoordinates.add(newCoordinate);
    }

    return geom.getFactory().createLineString(newCoordinates.toCoordinateArray());
  }

  private static Geometry addMeasure(MultiLineString geom, double measureStart, double measureEnd) {
    double totalLength = 0, measureRange = measureEnd - measureStart;
    // The members share one layout, and an empty member's own sequence may not show its Z
    boolean hasZ = GeometrySerializer.getCoordinateType(geom).hasZ;
    for (int i = 0; i < geom.getNumGeometries(); i++) {
      LineString linestring = (LineString) geom.getGeometryN(i);
      if (linestring.getCoordinates().length > 1) totalLength += linestring.getLength();
    }
    LineString[] newLineStrings = new LineString[geom.getNumGeometries()];
    double length = 0;
    for (int i = 0; i < geom.getNumGeometries(); i++) {
      double subMeasureStart, subMeasureEnd, subLength = 0;
      LineString lineString = (LineString) geom.getGeometryN(i);
      if (lineString.getCoordinates().length > 1) subLength = lineString.getLength();

      subMeasureStart = measureStart + measureRange * length / totalLength;
      subMeasureEnd = measureStart + measureRange * (length + subLength) / totalLength;

      newLineStrings[i] = (LineString) addMeasure(lineString, subMeasureStart, subMeasureEnd, hasZ);

      length += subLength;
    }

    return geom.getFactory().createMultiLineString(newLineStrings);
  }

  @PassEmpty
  public static Boolean isMeasuredGeometry(Geometry geom) {
    Coordinate coordinate = geom.getCoordinate();
    if (coordinate == null) {
      return false; // Empty geometries are not measured
    }
    return !Double.isNaN(coordinate.getM());
  }

  /**
   * Returns a geometry that does not cross the anti meridian. If the given geometry crosses the
   * anti-meridian, it will be split up into multiple geometries.
   *
   * @param geom the geometry to convert
   * @return a geometry that does not cross the anti meridian
   */
  @PassEmpty
  public static Geometry antiMeridianSafeGeom(Geometry geom) {
    try {
      JtsGeometry jtsGeom = new JtsGeometry(geom, JtsSpatialContext.GEO, true, true);
      return jtsGeom.getGeom();
    } catch (TopologyException e) {
      return geom;
    }
  }
}
