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
import java.util.Iterator;
import java.util.List;
import org.apache.sedona.common.annotations.PassEmpty;
import org.locationtech.jts.geom.Coordinate;
import org.locationtech.jts.geom.Geometry;
import org.locationtech.jts.geom.GeometryCollection;
import org.locationtech.jts.geom.GeometryFactory;
import org.locationtech.jts.geom.LineString;
import org.locationtech.jts.geom.MultiLineString;
import org.locationtech.jts.geom.MultiPoint;
import org.locationtech.jts.geom.MultiPolygon;
import org.locationtech.jts.geom.Point;
import org.locationtech.jts.geom.Polygon;
import org.locationtech.jts.geom.util.LineStringExtracter;
import org.locationtech.jts.geom.util.PolygonExtracter;
import org.locationtech.jts.linearref.LinearGeometryBuilder;
import org.locationtech.jts.operation.polygonize.Polygonizer;

/** Class to split geometry by other geometry. */
public final class GeometrySplitter {
  private final GeometryFactory geometryFactory;

  public GeometrySplitter(GeometryFactory geometryFactory) {
    this.geometryFactory = geometryFactory;
  }

  /**
   * Split input geometry by the blade geometry. Input geometry can be lineal (LineString or
   * MultiLineString), polygonal (Polygon or MultiPolygon), or puntal (Point or MultiPoint). A
   * GeometryCollection can also be used as an input, but it must be homogeneous. For lineal
   * geometry refer to the {@link splitLines(Geometry, Geometry) splitLines} method for restrictions
   * on the blade. Refer to {@link splitPolygons(Geometry, Geometry) splitPolygons} for restrictions
   * on the blade for polygonal input geometry. Puntal input is partitioned by polygon coverage —
   * see {@link splitPoints(Geometry, Geometry) splitPoints}.
   *
   * <p>The result will be null if the input geometry and blade are either invalid in general or in
   * relation to each other. Otherwise the result is a MultiLineString for lineal input, a
   * MultiPolygon for polygonal input, or a GeometryCollection of MultiPoints for puntal input.
   *
   * @param input input geometry
   * @param blade geometry to use as a blade
   * @return multi-geometry resulting from the split or null if invalid
   */
  @PassEmpty
  public GeometryCollection split(Geometry input, Geometry blade) {
    GeometryCollection result = null;

    if (GeomUtils.geometryIsLineal(input)) {
      result = splitLines(input, blade);
    } else if (GeomUtils.geometryIsPolygonal(input)) {
      result = splitPolygons(input, blade);
    } else if (GeomUtils.geometryIsPuntal(input)) {
      result = splitPoints(input, blade);
    }

    return result;
  }

  /**
   * Split puntal input geometry by the blade geometry. Sedona-specific extension on top of the
   * lineal/polygonal cases described in the PostGIS docs: partition the input points into those
   * covered by the polygonal blade and those that are not, and return both groups as MULTIPOINTs
   * wrapped in a GEOMETRYCOLLECTION. The union of the two MULTIPOINTs reconstructs the input.
   *
   * <p>Only polygonal blades are supported. The input may be a Point, MultiPoint, or a homogeneous
   * GeometryCollection of points — nested puntal collections are flattened by walking coordinates.
   *
   * @param input puntal input geometry
   * @param blade blade geometry; must be polygonal
   * @return result of the split, or {@code null} if the blade type is unsupported
   */
  @PassEmpty
  public GeometryCollection splitPoints(Geometry input, Geometry blade) {
    if (!GeomUtils.geometryIsPolygonal(blade)) {
      return null;
    }
    return splitPointsByPolygon(input, blade);
  }

  private GeometryCollection splitPointsByPolygon(Geometry points, Geometry polygons) {
    List<Point> inside = new ArrayList<>();
    List<Point> outside = new ArrayList<>();

    // Walk coordinates so homogeneous puntal collections (including nested ones like
    // GEOMETRYCOLLECTION(MULTIPOINT(...), POINT(...))) are flattened without a class cast.
    for (Coordinate c : points.getCoordinates()) {
      Point p = geometryFactory.createPoint(c);
      if (polygons.covers(p)) {
        inside.add(p);
      } else {
        outside.add(p);
      }
    }

    List<Geometry> parts = new ArrayList<>();
    if (!inside.isEmpty()) {
      parts.add(geometryFactory.createMultiPoint(inside.toArray(new Point[0])));
    }
    if (!outside.isEmpty()) {
      parts.add(geometryFactory.createMultiPoint(outside.toArray(new Point[0])));
    }
    return geometryFactory.createGeometryCollection(parts.toArray(new Geometry[0]));
  }

  /**
   * Split linear input geometry by the blade geometry. Input geometry is assumed to be either a
   * LineString, MultiLineString, or a homogeneous collection of lines in a GeometryCollection. The
   * blade geometry can be any individual puntal, lineal, or polygonal geometry or homogeneous
   * collection of those geometries. Blades that are polygonal will use their boundary for the
   * split. Will always return a MultiLineString.
   *
   * @param input input geometry to be split that must be lineal
   * @param blade blade geometry to use for split
   * @return input geometry split by blade
   */
  @PassEmpty
  public MultiLineString splitLines(Geometry input, Geometry blade) {
    MultiLineString result = null;

    if (GeomUtils.geometryIsPolygonal(blade)) {
      blade = getPolygonalBoundary(blade);
    }

    if (GeomUtils.geometryIsPuntal(blade)) {
      result = splitLinesByPoints(input, blade);
    } else if (GeomUtils.geometryIsLineal(blade)) {
      result = splitLinesByLines(input, blade);
    }

    return result;
  }

  /**
   * Split polygonal input geometry by the blade geometry. Input geometry is assumed to be either a
   * Polygon, MultiPolygon, or a GeometryCollection of only polygons. The blade geometry can be any
   * individual lineal or polygonal geometry or homogeneous collection of those geometries. Blades
   * that are polygonal will use their boundary for the split. Will always return a MultiPolygon.
   *
   * @param input input polygonal geometry to split
   * @param blade geometry to split the input by
   * @return input geometry split by the blade
   */
  @PassEmpty
  public MultiPolygon splitPolygons(Geometry input, Geometry blade) {
    MultiPolygon result = null;

    if (GeomUtils.geometryIsPolygonal(blade)) {
      blade = getPolygonalBoundary(blade);
    }

    if (GeomUtils.geometryIsLineal(blade)) {
      result = splitPolygonsByLines(input, blade);
    }

    return result;
  }

  private Geometry getPolygonalBoundary(Geometry blade) {
    if (blade instanceof GeometryCollection && !(blade instanceof MultiPolygon)) {
      // JTS does not support getBoundary() on a generic GeometryCollection.
      List<Polygon> polygons = PolygonExtracter.getPolygons(blade);
      blade = geometryFactory.createMultiPolygon(polygons.toArray(new Polygon[0]));
    }
    return blade.getBoundary();
  }

  private MultiLineString splitLinesByPoints(Geometry lines, Geometry points) {
    // coords must be ordered for the algorithm in splitLineStringAtCoordinates
    // do it here so the sorting is only done once per split operation
    // use a deque for easy forward and reverse iteration
    Deque<Coordinate> pointCoords = getOrderedCoords(points);

    LinearGeometryBuilder lineBuilder = new LinearGeometryBuilder(geometryFactory);
    lineBuilder.setIgnoreInvalidLines(true);

    List<LineString> lineStrings = LineStringExtracter.getLines(lines);
    for (LineString line : lineStrings) {
      splitLineStringAtCoordinates(line, pointCoords, lineBuilder);
    }

    MultiLineString result =
        (MultiLineString) ensureMultiGeometryOfDimensionN(lineBuilder.getGeometry(), 1);

    return result;
  }

  private MultiLineString splitLinesByLines(Geometry inputLines, Geometry blade) {
    Geometry diff = inputLines.difference(blade);
    Geometry merged =
        LineStringMerger.mergeDifferenceSplit(diff, inputLines, blade, geometryFactory);
    if (merged instanceof MultiLineString) {
      return (MultiLineString) merged;
    } else if (merged instanceof LineString) {
      return geometryFactory.createMultiLineString(new LineString[] {(LineString) merged});
    } else if (merged instanceof GeometryCollection) {
      List<LineString> lineStrings = new ArrayList<>();
      GeometryCollection gc = (GeometryCollection) merged;
      for (int i = 0; i < gc.getNumGeometries(); i++) {
        Geometry g = gc.getGeometryN(i);
        if (g instanceof LineString) {
          lineStrings.add((LineString) g);
        } else if (g instanceof MultiLineString) {
          MultiLineString mls = (MultiLineString) g;
          for (int j = 0; j < mls.getNumGeometries(); j++) {
            lineStrings.add((LineString) mls.getGeometryN(j));
          }
        }
      }
      return geometryFactory.createMultiLineString(lineStrings.toArray(new LineString[0]));
    } else {
      return geometryFactory.createMultiLineString(new LineString[] {(LineString) inputLines});
    }
  }

  private MultiPolygon splitPolygonsByLines(Geometry polygons, Geometry blade) {
    ArrayList<Polygon> validResults = new ArrayList<>();

    for (int polygonIndex = 0; polygonIndex < polygons.getNumGeometries(); polygonIndex++) {
      Geometry originalPolygon = polygons.getGeometryN(polygonIndex);
      Geometry candidatePolygons = generateCandidatePolygons(originalPolygon, blade);
      addValidPolygonsToList(candidatePolygons, originalPolygon, validResults);
    }

    return geometryFactory.createMultiPolygon(validResults.toArray(new Polygon[0]));
  }

  private Deque<Coordinate> getOrderedCoords(Geometry geometry) {
    Coordinate[] pointCoords = geometry.getCoordinates();
    ArrayDeque<Coordinate> coordsDeque = new ArrayDeque<>(pointCoords.length);

    // coords are ordered from left to right, bottom to top
    Arrays.sort(pointCoords);
    coordsDeque.addAll(Arrays.asList(pointCoords));

    return coordsDeque;
  }

  private void splitLineStringAtCoordinates(
      LineString line, Deque<Coordinate> pointCoords, LinearGeometryBuilder lineBuilder) {
    Coordinate[] lineCoords = line.getCoordinates();
    if (lineCoords.length > 1) {
      lineBuilder.add(lineCoords[0]);

      for (int endCoordIndex = 1; endCoordIndex < lineCoords.length; endCoordIndex++) {
        Coordinate endCoord = lineCoords[endCoordIndex];
        Iterator<Coordinate> coordIterator =
            getIteratorForSegmentDirection(pointCoords, lineBuilder.getLastCoordinate(), endCoord);

        // line.getPrecisionModel()
        applyCoordsToLineSegment(lineBuilder, coordIterator, endCoord);
      }

      lineBuilder.endLine();
    }
  }

  private Iterator<Coordinate> getIteratorForSegmentDirection(
      Deque<Coordinate> coords, Coordinate startCoord, Coordinate endCoord) {
    // line segments are assumed to be left to right, bottom to top
    // and coords is also ordered that way
    // however, if the line segment is backwards then coords will
    // need to be iterated in reverse
    Iterator<Coordinate> coordIterator;

    if (endCoord.compareTo(startCoord) == -1) {
      coordIterator = coords.descendingIterator();
    } else {
      coordIterator = coords.iterator();
    }

    return coordIterator;
  }

  private void applyCoordsToLineSegment(
      LinearGeometryBuilder lineBuilder, Iterator<Coordinate> coordIterator, Coordinate endCoord) {

    while (coordIterator.hasNext()) {
      Coordinate pointCoord = coordIterator.next();
      Coordinate lastCoord = lineBuilder.getLastCoordinate();

      // Match vertices before checking the slope and keep the line's Z and M.
      if (pointCoord.equals2D(lastCoord)) {
        splitOnCoord(lineBuilder, lastCoord);
      } else if (pointCoord.equals2D(endCoord)) {
        splitOnCoord(lineBuilder, endCoord);
      } else if (coordIsOnLineSegment(pointCoord, lastCoord, endCoord)) {
        splitOnCoord(lineBuilder, pointCoord);
      }
    }

    lineBuilder.add(endCoord, false);
  }

  private boolean coordIsOnLineSegment(
      Coordinate coord, Coordinate startCoord, Coordinate endCoord) {
    boolean result = false;
    boolean segmentIsVertical = startCoord.x == endCoord.x;
    boolean coordIsWithinVerticalRange =
        Math.min(startCoord.y, endCoord.y) <= coord.y
            && coord.y <= Math.max(startCoord.y, endCoord.y);
    // the vertical range of a horizontal segment is a single value, so it can't tell if the coord
    // is past either end of the segment
    boolean coordIsWithinHorizontalRange =
        Math.min(startCoord.x, endCoord.x) <= coord.x
            && coord.x <= Math.max(startCoord.x, endCoord.x);

    if (coordIsWithinVerticalRange && coordIsWithinHorizontalRange) {
      if (segmentIsVertical) {
        if (coord.x == startCoord.x) {
          result = true;
        }
      } else {
        double m = (startCoord.y - endCoord.y) / (startCoord.x - endCoord.x);
        double yInt = startCoord.y - startCoord.x * m;
        if (coord.y == coord.x * m + yInt) {
          result = true;
        }
      }
    }

    return result;
  }

  private void splitOnCoord(LinearGeometryBuilder lineBuilder, Coordinate coord) {
    lineBuilder.add(coord, false);
    lineBuilder.endLine();
    lineBuilder.add(coord, true);
  }

  private Geometry generateCandidatePolygons(Geometry polygons, Geometry blade) {
    // a union will node all the lines at intersections
    // these nodes are required for Polygonizer to work correctly
    Geometry totalLineWork = polygons.getBoundary().union(blade);

    Polygonizer polygonizer = new Polygonizer();
    polygonizer.add(totalLineWork);

    return polygonizer.getGeometry();
  }

  private void addValidPolygonsToList(Geometry polygons, Geometry original, List<Polygon> list) {
    // polygons must be checked to make sure they are contained within the
    // original geometry to ensure holes in the original geometry are excluded
    for (int i = 0; i < polygons.getNumGeometries(); i++) {
      Geometry candidateResult = polygons.getGeometryN(i);
      if (!(candidateResult instanceof Polygon)) {
        continue;
      }

      Point pointOnSurface = candidateResult.getInteriorPoint();
      // getInteriorPoint() may return null for degenerate or empty polygonal geometries,
      // so guard against null before using the point.
      if (pointOnSurface == null) {
        continue;
      }

      if (original.covers(pointOnSurface)) {
        list.add((Polygon) candidateResult);
      }
    }
  }

  private GeometryCollection ensureMultiGeometryOfDimensionN(Geometry geometry, int dimension) {
    GeometryCollection result = null;

    if (geometry != null) {
      if (dimension == 0 && geometry instanceof MultiPoint) {
        result = (MultiPoint) geometry;
      } else if (dimension == 1 && geometry instanceof MultiLineString) {
        result = (MultiLineString) geometry;
      } else if (dimension == 2 && geometry instanceof MultiPolygon) {
        result = (MultiPolygon) geometry;
      } else {
        ArrayList<Geometry> validGeometries = new ArrayList<>();

        for (int n = 0; n < geometry.getNumGeometries(); n++) {
          Geometry candidateGeometry = geometry.getGeometryN(n);
          if (candidateGeometry.getDimension() == dimension) {
            validGeometries.add(candidateGeometry);
          }
        }

        switch (dimension) {
          case 0:
            result =
                (GeometryCollection)
                    geometryFactory.createMultiPoint(validGeometries.toArray(new Point[0]));
            break;
          case 1:
            result =
                (GeometryCollection)
                    geometryFactory.createMultiLineString(
                        validGeometries.toArray(new LineString[0]));
            break;
          case 2:
            result =
                (GeometryCollection)
                    geometryFactory.createMultiPolygon(validGeometries.toArray(new Polygon[0]));
            break;
        }
      }
    }

    return result;
  }
}
