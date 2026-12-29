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

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Deque;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.NavigableMap;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import org.apache.sedona.common.annotations.PassEmpty;
import org.locationtech.jts.geom.*;

public class GeometryDuplicateCoordinateRemover {

  public static Coordinate[] removeDuplicates(
      Coordinate[] coords, int minPoints, double tolerance) {
    Coordinate currentPoint;
    int numPoint = coords.length;
    int totalPointsOut = 1;

    double distance = Double.MAX_VALUE;

    if (numPoint < minPoints) return new Coordinate[0];

    Coordinate lastPoint = coords[0];
    int writeIndex = 1;

    for (int i = 1; i < numPoint; i++) {
      boolean isLastPoint = (i == numPoint - 1);

      currentPoint = coords[i];

      if (numPoint + totalPointsOut > minPoints + i) {
        if (tolerance > 0.0) {
          distance = currentPoint.distance(lastPoint);
          if (!isLastPoint && distance <= tolerance) {
            continue;
          }
        } else {
          if (currentPoint.equals2D(lastPoint)) {
            continue;
          }
        }

        if (isLastPoint && totalPointsOut > 1 && tolerance > 0.0 && distance <= tolerance) {
          totalPointsOut--;
          writeIndex--;
        }
      }

      coords[writeIndex] = currentPoint;
      totalPointsOut++;
      writeIndex++;
      lastPoint = currentPoint;
    }
    Coordinate[] newCoordinates = new Coordinate[totalPointsOut];
    System.arraycopy(coords, 0, newCoordinates, 0, totalPointsOut);

    return newCoordinates;
  }

  public static Coordinate[] removeDuplicatePointsMultiPoint(
      Coordinate[] coords, boolean recursion, double tolerance) {
    if (tolerance == 0 || recursion) {
      Set<Coordinate> uniqueCoords = new LinkedHashSet<>(Arrays.asList(coords));
      return uniqueCoords.toArray(new Coordinate[0]);
    }
    Coordinate[] deduplicated =
        Arrays.stream(removeDuplicatePointsMultiPoint(coords, true, tolerance))
            .sorted()
            .toArray(Coordinate[]::new);

    // A negative or NaN tolerance never removes a point.
    if (!(tolerance > 0)) return deduplicated;

    // The distance from a point with a NaN or infinite ordinate to any other point is never
    // below the tolerance, so those points are kept and only finite points are searched.
    List<Coordinate> finitePoints = new ArrayList<>(deduplicated.length);
    double previousX = Double.NEGATIVE_INFINITY;
    for (Coordinate point : deduplicated) {
      if (Double.isNaN(point.x)) continue;
      // Coordinate.compareTo does not order NaN X values, so other points can be out of X order.
      if (point.x < previousX) return removeDuplicatePointsByScanning(deduplicated, tolerance);
      previousX = point.x;
      if (isFinite(point)) finitePoints.add(point);
    }
    if (finitePoints.size() == deduplicated.length) {
      return removeDuplicatePointsByIndex(deduplicated, tolerance);
    }

    Coordinate[] kept =
        removeDuplicatePointsByIndex(finitePoints.toArray(new Coordinate[0]), tolerance);
    List<Coordinate> result = new ArrayList<>();
    int nextKept = 0;
    for (Coordinate point : deduplicated) {
      if (!isFinite(point)) {
        result.add(point);
      } else if (nextKept < kept.length && kept[nextKept] == point) {
        result.add(point);
        nextKept++;
      }
    }
    return result.toArray(new Coordinate[0]);
  }

  private static boolean isFinite(Coordinate point) {
    return Double.isFinite(point.x) && Double.isFinite(point.y);
  }

  private static Coordinate[] removeDuplicatePointsByIndex(
      Coordinate[] deduplicated, double tolerance) {
    Deque<Coordinate> active = new ArrayDeque<>();
    NavigableMap<Double, Deque<Coordinate>> byY = new TreeMap<>();
    List<Coordinate> result = new ArrayList<>();
    for (Coordinate point : deduplicated) {
      while (!active.isEmpty() && point.x - active.peekFirst().x >= tolerance) {
        Coordinate expired = active.removeFirst();
        Deque<Coordinate> sameY = byY.get(expired.y);
        sameY.removeFirst();
        if (sameY.isEmpty()) byY.remove(expired.y);
      }

      boolean duplicate = false;
      // Include rounded boundary values; the distance check still uses strict tolerance.
      double minY = Math.nextDown(point.y - tolerance);
      double maxY = Math.nextUp(point.y + tolerance);
      for (Deque<Coordinate> candidates : byY.subMap(minY, true, maxY, true).values()) {
        for (Coordinate candidate : candidates) {
          if (candidate.distance(point) < tolerance) {
            duplicate = true;
            break;
          }
        }
        if (duplicate) break;
      }
      if (!duplicate) {
        result.add(point);
        active.addLast(point);
        byY.computeIfAbsent(point.y, y -> new ArrayDeque<>()).addLast(point);
      }
    }
    return result.toArray(new Coordinate[0]);
  }

  private static Coordinate[] removeDuplicatePointsByScanning(
      Coordinate[] deduplicated, double tolerance) {
    for (int i = 0; i < deduplicated.length; i++) {
      if (deduplicated[i] == null) continue;
      for (int j = i + 1; j < deduplicated.length; j++) {
        if (deduplicated[j] == null) continue;
        // Only X distance is monotonic in the sorted coordinates.
        if (deduplicated[j].getX() - deduplicated[i].getX() >= tolerance) {
          break;
        }
        if (deduplicated[i].distance(deduplicated[j]) < tolerance) {
          deduplicated[j] = null;
        }
      }
    }

    return Arrays.stream(deduplicated).filter(Objects::nonNull).toArray(Coordinate[]::new);
  }

  @PassEmpty
  public static Geometry process(Geometry geometry, double tolerance) {

    if (geometry.isEmpty()) return geometry;

    if (geometry.getGeometryType().equals(Geometry.TYPENAME_POINT)) return geometry;
    if (geometry.getGeometryType().equals(Geometry.TYPENAME_MULTIPOINT))
      return processMultiPoint((MultiPoint) geometry, tolerance);
    if (geometry.getGeometryType().equals(Geometry.TYPENAME_LINEARRING))
      return processLinearRing((LinearRing) geometry, tolerance);
    if (geometry.getGeometryType().equals(Geometry.TYPENAME_LINESTRING))
      return processLineString((LineString) geometry, tolerance);
    if (geometry.getGeometryType().equals(Geometry.TYPENAME_MULTILINESTRING))
      return processMultiLineString((MultiLineString) geometry, tolerance);
    if (geometry.getGeometryType().equals(Geometry.TYPENAME_POLYGON))
      return processPolygon((Polygon) geometry, tolerance);
    if (geometry.getGeometryType().equals(Geometry.TYPENAME_MULTIPOLYGON))
      return processMultiPolygon((MultiPolygon) geometry, tolerance);
    if (geometry.getGeometryType().equals(Geometry.TYPENAME_GEOMETRYCOLLECTION))
      return processGeometryCollection((GeometryCollection) geometry, tolerance);

    throw new IllegalArgumentException(
        "Unknown Geometry subtype: " + geometry.getClass().getName());
  }

  private static MultiPoint processMultiPoint(MultiPoint geometry, double tolerance) {
    Coordinate[] coords = geometry.getCoordinates();
    return geometry
        .getFactory()
        .createMultiPointFromCoords(removeDuplicatePointsMultiPoint(coords, false, tolerance));
  }

  private static LinearRing processLinearRing(LinearRing geometry, double tolerance) {
    Coordinate[] coords = geometry.getCoordinates();
    return geometry.getFactory().createLinearRing(removeDuplicates(coords, 4, tolerance));
  }

  private static LineString processLineString(LineString geometry, double tolerance) {
    if (geometry.getNumPoints() <= 2) return geometry;

    Coordinate[] coords = geometry.getCoordinates();
    return geometry.getFactory().createLineString(removeDuplicates(coords, 2, tolerance));
  }

  private static MultiLineString processMultiLineString(
      MultiLineString geometry, double tolerance) {
    LineString[] lineStrings = new LineString[geometry.getNumGeometries()];
    for (int i = 0; i < lineStrings.length; i++) {
      lineStrings[i] = processLineString((LineString) geometry.getGeometryN(i), tolerance);
    }
    return geometry.getFactory().createMultiLineString(lineStrings);
  }

  private static Polygon processPolygon(Polygon geometry, double tolerance) {
    LinearRing shell = processLinearRing(geometry.getExteriorRing(), tolerance);

    LinearRing[] holes = new LinearRing[geometry.getNumInteriorRing()];
    for (int i = 0; i < holes.length; i++) {
      holes[i] = processLinearRing(geometry.getInteriorRingN(i), tolerance);
    }
    return geometry.getFactory().createPolygon(shell, holes);
  }

  private static MultiPolygon processMultiPolygon(MultiPolygon geometry, double tolerance) {
    Polygon[] polygons = new Polygon[geometry.getNumGeometries()];
    for (int i = 0; i < polygons.length; i++) {
      polygons[i] = processPolygon((Polygon) geometry.getGeometryN(i), tolerance);
    }
    return geometry.getFactory().createMultiPolygon(polygons);
  }

  private static GeometryCollection processGeometryCollection(
      GeometryCollection geometry, double tolerance) {
    Geometry[] geometries = new Geometry[geometry.getNumGeometries()];
    for (int i = 0; i < geometries.length; i++) {
      geometries[i] = process(geometry.getGeometryN(i), tolerance);
    }
    return geometry.getFactory().createGeometryCollection(geometries);
  }
}
