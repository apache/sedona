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

import static org.apache.sedona.common.utils.RasterUtils.getRasterScaleY;
import static org.apache.sedona.common.utils.RasterUtils.getRasterUpperLeftY;

import com.github.benmanes.caffeine.cache.Caffeine;
import com.github.benmanes.caffeine.cache.LoadingCache;
import java.awt.image.DataBuffer;
import java.awt.image.Raster;
import java.awt.image.WritableRaster;
import java.math.BigDecimal;
import java.math.RoundingMode;
import java.util.*;
import javax.media.jai.RasterFactory;
import org.apache.sedona.common.Functions;
import org.apache.sedona.common.FunctionsGeoTools;
import org.apache.sedona.common.utils.CachedCRSTransformFinder;
import org.apache.sedona.common.utils.RasterUtils;
import org.geotools.api.geometry.BoundingBox;
import org.geotools.api.referencing.FactoryException;
import org.geotools.api.referencing.crs.CoordinateReferenceSystem;
import org.geotools.api.referencing.datum.PixelInCell;
import org.geotools.api.referencing.operation.MathTransform;
import org.geotools.api.referencing.operation.TransformException;
import org.geotools.coverage.grid.GridCoverage2D;
import org.geotools.coverage.grid.GridEnvelope2D;
import org.geotools.coverage.grid.GridGeometry2D;
import org.geotools.geometry.jts.JTS;
import org.geotools.geometry.jts.ReferencedEnvelope;
import org.geotools.referencing.crs.DefaultEngineeringCRS;
import org.geotools.referencing.crs.DefaultGeographicCRS;
import org.geotools.referencing.operation.transform.AffineTransform2D;
import org.locationtech.jts.algorithm.Orientation;
import org.locationtech.jts.geom.*;
import org.locationtech.jts.geom.util.PolygonExtracter;
import org.locationtech.jts.operation.union.UnaryUnionOp;

public class Rasterization {
  protected static List<Object> rasterize(
      Geometry geom,
      GridCoverage2D raster,
      String pixelType,
      double value,
      boolean useGeometryExtent,
      boolean allTouched)
      throws FactoryException {
    return rasterize(geom, raster, pixelType, value, useGeometryExtent, allTouched, null);
  }

  protected static List<Object> rasterize(
      Geometry geom,
      GridCoverage2D raster,
      String pixelType,
      double value,
      boolean useGeometryExtent,
      boolean allTouched,
      Double backgroundValue)
      throws FactoryException {
    return rasterizeInRasterCRS(
        RasterUtils.transformToRasterCRS(raster, geom),
        raster,
        pixelType,
        value,
        useGeometryExtent,
        allTouched,
        backgroundValue);
  }

  /**
   * Rasterizes a geometry that is in the raster's CRS already, such as the one {@link #inRasterCRS}
   * returns: its coordinates are burned as they are.
   */
  static List<Object> rasterizeInRasterCRS(
      Geometry geom,
      GridCoverage2D raster,
      String pixelType,
      double value,
      boolean useGeometryExtent,
      boolean allTouched,
      Double backgroundValue)
      throws FactoryException {
    RasterizationParams params =
        burn(
            geom,
            raster,
            pixelType,
            value,
            useGeometryExtent ? Output.CROPPED : Output.FULL_EXTENT,
            allTouched,
            backgroundValue);
    if (params == null) {
      return null;
    }

    // Create a GridCoverage2D for the rasterized result, on the reference raster's grid. The rows
    // of a bottom-up raster were written in its own order, so the grid needs no flipping.
    GridCoverage2D rasterized =
        RasterUtils.create(
            params.writableRaster,
            outputGridGeometry(raster, params.grid, params, useGeometryExtent),
            null,
            null);

    // Return results compatible with the original function
    List<Object> objects = new ArrayList<>();
    objects.add(params.writableRaster);
    objects.add(rasterized);

    return objects;
  }

  /**
   * The pixels of a raster that a geometry selects, as a mask over the part of the raster that
   * holds them.
   *
   * <p>This is for a function that reads the raster's pixels under a geometry: it goes through the
   * mask and the same part of the raster's band, not through the whole raster.
   */
  static final class Selection {
    /**
     * One sample per pixel, non-zero where the geometry selects the pixel. Rows are in the raster's
     * own pixel order, and the first sample is at (0, 0).
     */
    final Raster mask;

    /** The column of the mask's first pixel, counted from the raster's first pixel. */
    final int x;

    /** The row of the mask's first pixel, counted from the raster's first pixel in its order. */
    final int y;

    private Selection(Raster mask, int x, int y) {
      this.mask = mask;
      this.x = x;
      this.y = y;
    }
  }

  /**
   * Selects the pixels of a raster under a geometry: the pixels that {@link #rasterize} burns at
   * the raster's full extent, see {@link Output#SPANS}.
   *
   * @param geom the geometry, in any CRS
   * @param raster the raster
   * @param allTouched whether to select every pixel the geometry touches
   * @return the selection, or null when the geometry selects no pixel
   * @throws IllegalArgumentException if the geometry does not intersect the raster
   */
  static Selection select(Geometry geom, GridCoverage2D raster, boolean allTouched)
      throws FactoryException {
    return burn(
            RasterUtils.transformToRasterCRS(raster, geom),
            raster,
            "B",
            1,
            Output.SPANS,
            allTouched,
            null)
        .spans
        .selection();
  }

  /** Where the pixels that a geometry burns go. */
  private enum Output {
    /** Into a band as large as the reference raster. */
    FULL_EXTENT,

    /** Into a band as large as the geometry's window, for an output raster of its own. */
    CROPPED,

    /**
     * Into no band. The geometry is burned as for {@link #FULL_EXTENT}, by the same code at the
     * same columns and rows, and the pixels are kept as a list of spans, see {@link Spans}.
     */
    SPANS
  }

  /**
   * Burns a geometry on the grid of a raster.
   *
   * @param geom the geometry in the raster's CRS
   * @return the band or the spans it was burned into, or null when the output would be cropped to
   *     the geometry's window and the geometry neither burns nor overlaps any pixel
   */
  private static RasterizationParams burn(
      Geometry geom,
      GridCoverage2D raster,
      String pixelType,
      double value,
      Output output,
      boolean allTouched,
      Double backgroundValue)
      throws FactoryException {
    boolean useGeometryExtent = output == Output.CROPPED;

    // Validate the input geometry and raster metadata
    double[] rasterMetadata = RasterAccessors.metadata(raster);
    validateRasterMetadata(rasterMetadata);
    ReferenceGrid grid = ReferenceGrid.of(raster, rasterMetadata);
    Polygon outline = grid.outline(geom.getFactory());
    if (!outline.intersects(geom)) {
      throw new IllegalArgumentException("Geometry does not intersect Raster.");
    }

    ReferencedEnvelope rasterExtent =
        new ReferencedEnvelope(
            outline.getEnvelopeInternal(), raster.getCoordinateReferenceSystem2D());

    ReferencedEnvelope geomExtent = rasterizeGeomExtent(geom, raster, grid, allTouched);
    if (geomExtent == null && useGeometryExtent) {
      // The geometry's window holds no cell of the raster, for example a point on the raster's
      // right or bottom edge or a polygon that only touches one of its edges, so there is no
      // extent to crop the output to.
      return null;
    }

    // The geometry is burned within its window. The output can start a cell before it.
    ReferencedEnvelope outputExtent =
        useGeometryExtent ? startOnStorableLines(geomExtent, grid) : geomExtent;
    RasterizationParams params =
        calculateRasterizationParams(raster, output, grid, outputExtent, pixelType);

    if (params.writableRaster != null) {
      fillBackground(params.writableRaster, backgroundValue);
    }

    rasterizeGeometry(raster, grid, geom, params, geomExtent, value, allTouched);

    if (useGeometryExtent && !params.anyBurned && !overlapsRasterArea(geom, rasterExtent)) {
      // The window can hold cells that the geometry only touches, for example the corner cell of a
      // polygon meeting the raster at that corner, or the edge column of a line along the
      // raster's right edge. Under GDAL's half-open rule it burns none of them and it overlaps no
      // pixel's area, so there is nothing to crop the output to either. A polygon that overlaps a
      // pixel without covering its centre keeps its cropped, unburned output.
      return null;
    }
    return params;
  }

  /**
   * Whether a geometry reaches the raster, on the footprint {@link #rasterize} rejects a geometry
   * by: the outline of the grid that cells are located on, see {@link ReferenceGrid}. A function
   * that returns early for a geometry outside the raster and rasterizes the others has to decide
   * that with this test. The raster's convex hull is not the same rectangle before the raster is
   * stored: for a raster made with the corner 0.1 and a pixel size of 0.1 the hull starts at 0.1
   * and the outline at 0.10000000000000002. A point at 0.1 passed a test on the hull and was
   * rejected by the rasterizer, and the same point on the same raster read back from a shuffle
   * failed both.
   *
   * <p>The two are compared as {@link RasterPredicates#rsIntersects(GridCoverage2D, Geometry)}
   * compares them: as they are when the geometry is in the raster's CRS, which is then the test of
   * the rasterizer itself, with a point transformed into the raster's CRS, and in WGS84 otherwise.
   *
   * @param raster the raster
   * @param geom the geometry, in any CRS
   * @return true if the geometry intersects the outline of the raster's grid
   */
  static boolean intersects(GridCoverage2D raster, Geometry geom) throws FactoryException {
    double[] rasterMetadata = RasterAccessors.metadata(raster);
    if (!canLocateCells(rasterMetadata)) {
      // No grid is read from such a raster, and rasterize rejects it for every geometry.
      return RasterPredicates.rsIntersects(raster, geom);
    }
    Polygon outline = ReferenceGrid.of(raster, rasterMetadata).outline(geom.getFactory());
    return RasterPredicates.intersects(outline, raster.getCoordinateReferenceSystem(), geom);
  }

  /**
   * Whether a geometry that a caller has burned on the raster reaches it. What is burned is the
   * geometry as it is in the raster's CRS, its vertices there and straight sides between them, so
   * that is what is tested, as {@link #burn} tests it: against the outline of the grid, the two as
   * they are. No predicate of two CRSs has a part in that. A geometry that cannot be moved into the
   * raster's CRS is compared with the raster in WGS84 instead, see {@link
   * RasterPredicates#intersectsInWGS84}.
   *
   * @param raster the raster
   * @param geom the geometry in its own CRS
   * @param burned the geometry as it is burned, see {@link #inRasterCRS}, or null if it cannot be
   *     moved into the raster's CRS
   */
  static boolean reaches(GridCoverage2D raster, Geometry geom, Geometry burned)
      throws FactoryException {
    double[] rasterMetadata = RasterAccessors.metadata(raster);
    Geometry footprint;
    if (canLocateCells(rasterMetadata)) {
      footprint = ReferenceGrid.of(raster, rasterMetadata).outline(geom.getFactory());
    } else {
      // No grid is read from such a raster, and burn rejects it for every geometry.
      try {
        footprint = GeometryFunctions.convexHull(raster);
      } catch (TransformException e) {
        throw new RuntimeException("Failed to calculate the convex hull of the raster", e);
      }
    }
    if (burned == null) {
      return RasterPredicates.intersectsInWGS84(
          footprint, raster.getCoordinateReferenceSystem(), geom);
    }
    return footprint.intersects(burned);
  }

  /**
   * The geometry that is burned on a raster, in the raster's CRS: its vertices moved there, with
   * straight sides between them. It depends on the geometry and the raster's CRS, and not on the
   * raster's extent, so a tile of a raster burns what the raster burns. A function that tests
   * whether a geometry reaches a raster before it burns it tests this geometry, see {@link
   * #reaches}, and burns it with {@link #rasterizeInRasterCRS}.
   *
   * <p>A geometry in the raster's CRS is burned as it is. A geometry without an SRID is in
   * longitude and latitude, and so is a raster without a CRS.
   *
   * <p>A vertex that a projection is not made for gets coordinates there that mean nothing:
   * GeoTools throws for it in some cases, and in most returns coordinates by which a triangle
   * between three other continents has a tile of a UTM zone inside it. So the geometry is moved
   * part by part, a part being a point, a line or a polygon. A part whose vertices are all in the
   * area where the raster's CRS has places, see {@link AreaOfPlaces}, is moved vertex by vertex. Of
   * a part with a vertex outside it, the part in the area is, see {@link Cut}. The other parts keep
   * their vertices.
   *
   * @param raster the raster
   * @param geometry the geometry in its own CRS
   * @return the geometry in the raster's CRS: the geometry itself if it is in that CRS
   * @throws RuntimeException with a TransformException as its cause if GeoTools cannot move the
   *     geometry
   */
  static Geometry inRasterCRS(GridCoverage2D raster, Geometry geometry) {
    CoordinateReferenceSystem rasterCRS = raster.getCoordinateReferenceSystem();
    if (rasterCRS == null || rasterCRS instanceof DefaultEngineeringCRS) {
      rasterCRS = DefaultGeographicCRS.WGS84;
    }
    int srid = geometry.getSRID() <= 0 ? 4326 : geometry.getSRID();
    if (RasterPredicates.isCRSMatchesSRID(rasterCRS, srid)) {
      return geometry;
    }
    CoordinateReferenceSystem crs = FunctionsGeoTools.sridToCRS(srid);
    MathTransform move = CachedCRSTransformFinder.findTransform(crs, rasterCRS);
    if (move.isIdentity()) {
      return geometry;
    }
    CoordinateReferenceSystem wgs84 = FunctionsGeoTools.sridToCRS(4326);
    try {
      Cut cut =
          new Cut(
              AREAS_OF_PLACES.get(rasterCRS),
              srid == 4326 ? null : CachedCRSTransformFinder.findTransform(crs, wgs84),
              geometry.getFactory());
      List<Geometry> parts = new ArrayList<>();
      addParts(geometry, parts);
      boolean[] inArea = new boolean[parts.size()];
      boolean all = true;
      for (int i = 0; i < inArea.length; i++) {
        inArea[i] = cut.isInArea(parts.get(i));
        all &= inArea[i];
      }
      if (all) {
        return JTS.transform(geometry, move);
      }
      MathTransform moveFromWGS84 = CachedCRSTransformFinder.findTransform(wgs84, rasterCRS);
      List<Geometry> moved = new ArrayList<>();
      for (int i = 0; i < inArea.length; i++) {
        Geometry part = parts.get(i);
        if (inArea[i]) {
          moved.add(JTS.transform(part, move));
        } else if (!cut.mayReach(part)) {
          continue;
        } else if (part instanceof Polygon) {
          addParts(JTS.transform(cut.polygon((Polygon) part), moveFromWGS84), moved);
        } else if (part instanceof LineString) {
          addParts(JTS.transform(cut.line((LineString) part), move), moved);
        }
        // A point outside the area is left out.
      }
      return geometry.getFactory().buildGeometry(moved);
    } catch (TransformException e) {
      throw new RuntimeException("Cannot transform CRS of query window", e);
    }
  }

  /** Adds the points, lines and polygons of a geometry that are not empty to a list. */
  private static void addParts(Geometry geometry, List<Geometry> parts) {
    if (geometry instanceof GeometryCollection) {
      for (int i = 0; i < geometry.getNumGeometries(); i++) {
        addParts(geometry.getGeometryN(i), parts);
      }
    } else if (!geometry.isEmpty()) {
      parts.add(geometry);
    }
  }

  /**
   * The part of a line or a polygon in the area where a CRS has places. A side between two vertices
   * in the area is kept as it is: straight in the raster's CRS, as every other side. A side with a
   * vertex outside the area is followed along the path it has in the CRS of the geometry, where it
   * is straight, to where it leaves the area: its points there are kept, at most {@link #STEP}
   * apart, so the part of it in the area is where the side is.
   *
   * <p>A line is cut side by side, in its order: it is not split where it crosses itself. A polygon
   * is cut in longitude and latitude, as the intersection of it and the area, see {@link
   * AreaOfPlaces#polygon}. A polygon in another CRS is moved there first, its holes in the
   * longitudes of its shell. A ring that goes around a pole there is closed over that pole.
   */
  private static final class Cut {
    /** The longest step in longitude or latitude, in degrees, between two points of a side. */
    private static final double STEP = 0.25;

    private final AreaOfPlaces area;

    /** From the CRS of the geometry into longitude and latitude on WGS84, or null if in them. */
    private final MathTransform toWGS84;

    private final GeometryFactory factory;

    Cut(AreaOfPlaces area, MathTransform toWGS84, GeometryFactory factory) {
      this.area = area;
      this.toWGS84 = toWGS84;
      this.factory = factory;
    }

    /**
     * A point of a side: how far along it, where in the CRS of the geometry and in longitude and
     * latitude, and whether in the area.
     */
    private final class Sample {
      final double t;
      final Coordinate point;
      final Coordinate lonLat;
      final boolean in;

      Sample(double t, Coordinate point) throws TransformException {
        this.t = t;
        this.point = point;
        this.lonLat = toWGS84 == null ? point : inLongitudeAndLatitude(point);
        this.in = area.holds(lonLat.x, lonLat.y);
      }

      private Sample(Sample sample, double t) {
        this.t = t;
        this.point = sample.point;
        this.lonLat = sample.lonLat;
        this.in = sample.in;
      }
    }

    /**
     * A point of the geometry in longitude and latitude. A CRS with a height, such as EPSG:4979,
     * takes three ordinates, and the height of a point without one is 0.
     */
    private Coordinate inLongitudeAndLatitude(Coordinate point) throws TransformException {
      double[] source = new double[toWGS84.getSourceDimensions()];
      double[] target = new double[toWGS84.getTargetDimensions()];
      source[0] = point.x;
      source[1] = point.y;
      if (source.length > 2 && !Double.isNaN(point.getZ())) {
        source[2] = point.getZ();
      }
      toWGS84.transform(source, 0, target, 0, 1);
      return new Coordinate(target[0], target[1]);
    }

    /**
     * Whether a part can have points in the area. A part in longitude and latitude, whose sides are
     * straight there, has none if no cell under its envelope has.
     */
    boolean mayReach(Geometry part) {
      return toWGS84 != null || area.reaches(part.getEnvelopeInternal());
    }

    boolean isInArea(Geometry part) throws TransformException {
      if (toWGS84 == null) {
        return area.holds(part);
      }
      for (Coordinate vertex : part.getCoordinates()) {
        if (!new Sample(0, vertex).in) {
          return false;
        }
      }
      return true;
    }

    /** The part of a line in the area, in the CRS of the line. */
    Geometry line(LineString line) throws TransformException {
      CoordinateSequence sequence = line.getCoordinateSequence();
      List<LineString> runs = new ArrayList<>();
      List<Coordinate> run = new ArrayList<>();
      Sample previous = null;
      for (int i = 0; i < sequence.size(); i++) {
        Coordinate b = sequence.getCoordinate(i);
        Sample next = new Sample(1, b);
        if (previous == null) {
          if (next.in) {
            run.add(b);
          }
        } else if (previous.in && next.in) {
          add(run, b);
        } else {
          Coordinate a = previous.point;
          Sample from = new Sample(previous, 0);
          for (Sample to : follow(from, next, a, b)) {
            if (from.in && to.in) {
              add(run, to.point);
            } else if (from.in) {
              add(run, edge(a, b, from.t, to.t));
              close(run, runs);
            } else if (to.in) {
              add(run, edge(a, b, to.t, from.t));
              add(run, to.point);
            }
            from = to;
          }
        }
        previous = next;
      }
      close(run, runs);
      return factory.buildGeometry(runs);
    }

    private static void add(List<Coordinate> run, Coordinate point) {
      if (run.isEmpty() || !run.get(run.size() - 1).equals2D(point)) {
        run.add(point);
      }
    }

    private void close(List<Coordinate> run, List<LineString> runs) {
      if (run.size() > 1) {
        runs.add(factory.createLineString(run.toArray(new Coordinate[0])));
      }
      run.clear();
    }

    /** The part of a polygon in the area, in longitude and latitude. */
    Geometry polygon(Polygon polygon) throws TransformException {
      LinearRing shell = ring(polygon.getExteriorRing(), Double.NaN);
      Envelope ofShell = shell.getEnvelopeInternal();
      LinearRing[] holes = new LinearRing[polygon.getNumInteriorRing()];
      for (int i = 0; i < holes.length; i++) {
        holes[i] = ring(polygon.getInteriorRingN(i), (ofShell.getMinX() + ofShell.getMaxX()) / 2);
      }
      Polygon inLongitudeAndLatitude = factory.createPolygon(shell, holes);
      if (!area.reaches(inLongitudeAndLatitude.getEnvelopeInternal())) {
        return factory.createPolygon();
      }
      return inLongitudeAndLatitude.intersection(area.polygon);
    }

    /**
     * A ring in longitude and latitude. Of a ring in another CRS, each vertex has the longitude of
     * the ones a turn apart that is nearest to the point of the side before it; a side between two
     * vertices in the area is not followed, and has the longitude of its middle for that. A hole is
     * put in the longitudes of its shell.
     *
     * @param middle the middle longitude of the shell, for a hole
     */
    private LinearRing ring(LineString ring, double middle) throws TransformException {
      CoordinateSequence sequence = ring.getCoordinateSequence();
      List<Coordinate> coordinates = new ArrayList<>();
      double longitude = Double.NaN;
      Sample previous = null;
      for (int i = 0; i < sequence.size(); i++) {
        Coordinate b = sequence.getCoordinate(i);
        Sample next = new Sample(1, b);
        if (previous != null) {
          Coordinate a = previous.point;
          if (previous.in && next.in) {
            if (toWGS84 != null) {
              longitude = nearest(new Sample(0.5, along(a, b, 0.5)).lonLat.x, longitude);
            }
          } else {
            List<Sample> samples = follow(new Sample(previous, 0), next, a, b);
            for (Sample sample : samples.subList(0, samples.size() - 1)) {
              longitude = add(coordinates, sample.lonLat, longitude);
            }
          }
        }
        longitude = add(coordinates, next.lonLat, longitude);
        previous = next;
      }
      if (toWGS84 != null && !coordinates.isEmpty()) {
        Coordinate first = coordinates.get(0);
        double turns = Math.round((longitude - first.x) / 360);
        if (Math.abs(turns) > 1) {
          throw new TransformException("A ring of the geometry goes around a pole more than once");
        }
        if (turns != 0) {
          // The ring goes once around a pole, the one on the side of its vertices.
          double latitudes = 0;
          for (Coordinate coordinate : coordinates) {
            latitudes += coordinate.y;
          }
          double pole = latitudes > 0 ? 90 : -90;
          coordinates.add(new Coordinate(longitude, pole));
          coordinates.add(new Coordinate(first.x, pole));
          coordinates.add(new Coordinate(first.x, first.y));
        }
        if (!Double.isNaN(middle)) {
          Envelope envelope = new Envelope();
          for (Coordinate coordinate : coordinates) {
            envelope.expandToInclude(coordinate);
          }
          double turn =
              360 * Math.round((middle - (envelope.getMinX() + envelope.getMaxX()) / 2) / 360);
          for (Coordinate coordinate : coordinates) {
            coordinate.x += turn;
          }
        }
      }
      return factory.createLinearRing(coordinates.toArray(new Coordinate[0]));
    }

    private double add(List<Coordinate> coordinates, Coordinate lonLat, double longitude) {
      double x =
          toWGS84 == null || Double.isNaN(longitude) ? lonLat.x : nearest(lonLat.x, longitude);
      coordinates.add(new Coordinate(x, lonLat.y));
      return x;
    }

    /**
     * The points of the side from a to b after the first, along its path in the CRS of the
     * geometry, each at most {@link #STEP} from the one before it in longitude and latitude. A side
     * in another CRS is halved at least once, so that one as wide as the world, from a meridian to
     * the same one, is followed as well.
     */
    private List<Sample> follow(Sample first, Sample last, Coordinate a, Coordinate b)
        throws TransformException {
      List<Sample> samples = new ArrayList<>();
      follow(first, last, a, b, 0, samples);
      return samples;
    }

    private void follow(
        Sample from, Sample to, Coordinate a, Coordinate b, int depth, List<Sample> samples)
        throws TransformException {
      if (depth < 40 && ((depth == 0 && toWGS84 != null) || step(from.lonLat, to.lonLat) > STEP)) {
        double t = (from.t + to.t) / 2;
        Sample middle = new Sample(t, along(a, b, t));
        follow(from, middle, a, b, depth + 1, samples);
        follow(middle, to, a, b, depth + 1, samples);
      } else {
        samples.add(to);
      }
    }

    /** The step between two points; a turn of longitude is no step in another CRS. */
    private double step(Coordinate from, Coordinate to) {
      double dx = Math.abs(to.x - from.x);
      if (toWGS84 != null) {
        dx %= 360;
        dx = Math.min(dx, 360 - dx);
      }
      return Math.max(dx, Math.abs(to.y - from.y));
    }

    /** Where the side from a to b leaves the area, between a point of it in and one out. */
    private Coordinate edge(Coordinate a, Coordinate b, double in, double out)
        throws TransformException {
      for (int i = 0; i < 40; i++) {
        double t = (in + out) / 2;
        if (new Sample(t, along(a, b, t)).in) {
          in = t;
        } else {
          out = t;
        }
      }
      return along(a, b, in);
    }

    /** The point that is a part t of the way from a to b, in the CRS where the side is straight. */
    private static Coordinate along(Coordinate a, Coordinate b, double t) {
      Coordinate point = new Coordinate(a.x + t * (b.x - a.x), a.y + t * (b.y - a.y));
      point.setZ(a.getZ() + t * (b.getZ() - a.getZ()));
      return point;
    }
  }

  /** Of the longitudes a whole number of turns from a longitude, the one nearest to another. */
  private static double nearest(double longitude, double to) {
    return longitude + 360 * Math.round((to - longitude) / 360);
  }

  private static final LoadingCache<CoordinateReferenceSystem, AreaOfPlaces> AREAS_OF_PLACES =
      Caffeine.newBuilder().maximumSize(100).build(Rasterization::findAreaOfPlaces);

  /**
   * How close a place of a CRS returns from it, in degrees: about 10 cm. A UTM zone keeps that up
   * to 11 to 14 degrees from its meridian. GeoTools checks its transformations when JVM assertions
   * are enabled, and throws for some points further away, so what is burned of a geometry is moved
   * alike with and without assertions.
   */
  private static final double AREA_TOLERANCE = 1e-6;

  /**
   * The area where a CRS has places, in longitude and latitude: the points that return from the CRS
   * within {@link #AREA_TOLERANCE}. It is found on a grid of one degree: a cell whose four corners
   * return is in the area, a cell none of whose corners return is not, and in a cell with some
   * corners that return, such as one on the horizon of a projection, a point is in the area if it
   * returns itself. A longitude is the same a turn away.
   */
  private static final class AreaOfPlaces {
    /** Whether each corner of the grid returns: by row from 90 degrees south, then by column. */
    private final boolean[][] corners;

    /** Whether each cell is in the area: by row from 90 degrees south, by column from 180 west. */
    private final boolean[][] cells;

    /** Into the CRS and back. */
    private final MathTransform there;

    private final MathTransform back;

    /**
     * The cells in the area, repeated a turn of longitude to the west and to the east, where a
     * geometry across the antimeridian can have its vertices, and which a CRS takes to the places a
     * turn away. A polygon is cut to it.
     */
    final Geometry polygon;

    private AreaOfPlaces(
        boolean[][] corners,
        boolean[][] cells,
        MathTransform there,
        MathTransform back,
        Geometry polygon) {
      this.corners = corners;
      this.cells = cells;
      this.there = there;
      this.back = back;
      this.polygon = polygon;
    }

    /** Whether a point in longitude and latitude is in the area. */
    boolean holds(double longitude, double latitude) {
      if (!Double.isFinite(longitude) || !(Math.abs(latitude) <= 90)) {
        return false;
      }
      double x = longitude + 180 - 360 * Math.floor((longitude + 180) / 360);
      double y = latitude + 90;
      int column = Math.min((int) x, 359);
      int row = Math.min((int) y, 179);
      // A point on the line between two cells is in each of them.
      int west = column == x ? column - 1 : column;
      int south = row == y && row > 0 ? row - 1 : row;
      boolean someCornerReturns = false;
      for (int r = south; r <= row; r++) {
        for (int c = west; c <= column; c++) {
          int wrapped = (c + 360) % 360;
          if (cells[r][wrapped]) {
            return true;
          }
          someCornerReturns |=
              corners[r][wrapped]
                  || corners[r][wrapped + 1]
                  || corners[r + 1][wrapped]
                  || corners[r + 1][wrapped + 1];
        }
      }
      return someCornerReturns && returns(x - 180, latitude, there, back);
    }

    /** Whether every vertex of a geometry in longitude and latitude on WGS84 is in the area. */
    boolean holds(Geometry geometry) {
      CoordinateSequenceFilter filter =
          new CoordinateSequenceFilter() {
            private boolean outside;

            @Override
            public void filter(CoordinateSequence sequence, int i) {
              outside = !holds(sequence.getX(i), sequence.getY(i));
            }

            @Override
            public boolean isDone() {
              return outside;
            }

            @Override
            public boolean isGeometryChanged() {
              return false;
            }
          };
      geometry.apply(filter);
      return !filter.isDone();
    }

    /**
     * Whether an envelope in longitude and latitude has a cell under it that is in the area or has
     * a corner that returns, a cell it touches included.
     */
    boolean reaches(Envelope envelope) {
      if (envelope.isNull()) {
        return false;
      }
      int south = (int) Math.max(0, Math.ceil(envelope.getMinY() + 90) - 1);
      int north = (int) Math.min(179, Math.floor(envelope.getMaxY() + 90));
      long west = (long) Math.ceil(envelope.getMinX() + 180) - 1;
      long east =
          envelope.getWidth() >= 359 ? west + 361 : (long) Math.floor(envelope.getMaxX() + 180);
      for (int row = south; row <= north; row++) {
        for (long column = west; column <= east; column++) {
          int c = (int) Math.floorMod(column, 360L);
          if (cells[row][c]
              || corners[row][c]
              || corners[row][c + 1]
              || corners[row + 1][c]
              || corners[row + 1][c + 1]) {
            return true;
          }
        }
      }
      return false;
    }
  }

  /** Whether a point in longitude and latitude returns from a CRS within the tolerance. */
  private static boolean returns(
      double longitude, double latitude, MathTransform there, MathTransform back) {
    double[] point = {longitude, latitude};
    try {
      there.transform(point, 0, point, 0, 1);
      back.transform(point, 0, point, 0, 1);
    } catch (TransformException | RuntimeException e) {
      return false;
    }
    double dx = Math.abs(point[0] - longitude) % 360;
    dx = Math.min(dx, 360 - dx) * Math.cos(Math.toRadians(latitude));
    // False for a coordinate that is not a number as well.
    return Math.max(dx, Math.abs(point[1] - latitude)) <= AREA_TOLERANCE;
  }

  private static AreaOfPlaces findAreaOfPlaces(CoordinateReferenceSystem crs) {
    MathTransform there = CachedCRSTransformFinder.findTransform(DefaultGeographicCRS.WGS84, crs);
    MathTransform back = CachedCRSTransformFinder.findTransform(crs, DefaultGeographicCRS.WGS84);
    boolean[][] places = new boolean[181][361];
    for (int row = 0; row <= 180; row++) {
      for (int column = 0; column <= 360; column++) {
        places[row][column] = returns(column - 180, row - 90, there, back);
      }
    }
    boolean[][] inArea = new boolean[180][360];
    GeometryFactory factory = new GeometryFactory();
    List<Geometry> cells = new ArrayList<>();
    for (int row = 0; row < 180; row++) {
      int column = 0;
      while (column < 360) {
        int first = column;
        while (column < 360
            && places[row][column]
            && places[row][column + 1]
            && places[row + 1][column]
            && places[row + 1][column + 1]) {
          inArea[row][column] = true;
          column++;
        }
        if (column == first) {
          column++;
          continue;
        }
        for (int turn = -360; turn <= 360; turn += 360) {
          cells.add(
              factory.toGeometry(
                  new Envelope(first - 180 + turn, column - 180 + turn, row - 90, row - 89)));
        }
      }
    }
    return new AreaOfPlaces(places, inArea, there, back, UnaryUnionOp.union(cells, factory));
  }

  /**
   * The grid of the reference raster as cells are located on it: the origin and the pixel size
   * every function reads from the raster once it has been stored, with the origin moved to the
   * raster's first cell.
   *
   * <p><b>The stored origin.</b> Spark serializes a raster when it passes from one projection to
   * the next, but not between two functions nested in one expression, and which of the two happens
   * is the optimizer's choice. The serializer keeps the cell-centre transform, and the corner a
   * raster reports afterwards is derived from it in floating point, see {@link #storedCorner}. That
   * is not always the corner the raster was made with: a raster made with the corner 0.1 and a
   * pixel size of 0.1 reports 0.10000000000000002. On the decimal values that decide which cell a
   * coordinate is in, those are two grids. The coordinate 0.3 is on a row line of the first and
   * inside a row of the second. Cells are located on the second whether the raster has been stored
   * yet or not, so a geometry selects the same cells at every step of a query.
   *
   * <p><b>The first cell.</b> The grid range of a raster does not have to start at zero. A GeoTools
   * crop keeps the grid-to-world transform of its source and starts its range at the first cell it
   * keeps, so the origin the metadata report is the corner of grid cell (0, 0), while the first
   * cell of the raster's data is cell (range.x, range.y). Cells are counted from that first cell.
   * Its corner, origin + range * scale, is kept in decimal because it need not be a double. Rounded
   * to one, it would move every grid line of the raster by the rounding error, and a coordinate
   * that close to a grid line would select another cell than on the raster the crop was made from.
   */
  static final class ReferenceGrid {
    /** The raster's metadata, with the origin replaced by the doubles nearest to the two below. */
    final double[] metadata;

    /** World x of the first column line of the raster's first cell. */
    final BigDecimal originX;

    /** World y of the first row line, in pixel order, of the raster's first cell. */
    final BigDecimal originY;

    private ReferenceGrid(double[] metadata, BigDecimal originX, BigDecimal originY) {
      this.metadata = metadata;
      this.originX = originX;
      this.originY = originY;
    }

    /**
     * @param raster the reference raster
     * @param rasterMetadata its metadata, as {@link RasterAccessors#metadata} returns them
     */
    static ReferenceGrid of(GridCoverage2D raster, double[] rasterMetadata) {
      GridEnvelope2D range = raster.getGridGeometry().getGridRange2D();
      BigDecimal originX = firstLine(range.x, rasterMetadata[4], rasterMetadata[0]);
      BigDecimal originY = firstLine(range.y, rasterMetadata[5], rasterMetadata[1]);
      double[] metadata = rasterMetadata.clone();
      metadata[0] = originX.doubleValue();
      metadata[1] = originY.doubleValue();
      return new ReferenceGrid(metadata, originX, originY);
    }

    private static BigDecimal firstLine(int firstCell, double scale, double corner) {
      BigDecimal origin = BigDecimal.valueOf(storedCorner(corner, scale));
      return firstCell == 0 ? origin : gridLine(firstCell, scale, origin).stripTrailingZeros();
    }

    /**
     * The raster's rectangle as this grid places it, to tell whether a geometry reaches the raster
     * at all. The corners are computed as the raster's grid-to-world transform computes them, so
     * for a raster that reports the corner it was made with this is its convex hull.
     */
    Polygon outline(GeometryFactory factory) {
      double x0 = metadata[0];
      double y0 = metadata[1];
      double x1 = metadata[2] * metadata[4] + x0;
      double y1 = metadata[3] * metadata[5] + y0;
      return factory.createPolygon(
          new Coordinate[] {
            new Coordinate(x0, y0),
            new Coordinate(x1, y0),
            new Coordinate(x1, y1),
            new Coordinate(x0, y1),
            new Coordinate(x0, y0)
          });
    }
  }

  /**
   * The corner that a raster with the given corner and pixel size reports once it has been stored.
   * The serializer keeps the cell centre, corner + scale / 2, and the corner is read back from it
   * as centre - scale / 2, both rounded. A raster made with a corner that was read back this way
   * reports that corner again: in binary floating point with rounding to nearest, adding a number,
   * subtracting it and adding it again gives what the first addition gave, so the centre is the
   * same one.
   */
  static double storedCorner(double corner, double scale) {
    double half = scale / 2;
    return (corner + half) - half;
  }

  /**
   * The grid of the output raster, which is the reference raster's grid: its pixel size, and an
   * origin on one of its grid lines.
   *
   * <p>An output at full extent takes the reference raster's grid geometry as it is, when its grid
   * range starts at zero as the output's does. Stored, the two report the same origin, the one
   * cells were located from, see {@link ReferenceGrid}. A cropped output starts a whole number of
   * cells into the reference grid, and its origin is that grid line, computed in decimal as {@link
   * GridLineWalker} and {@link #floorPixelIndex} read the grid. See {@link #startOnStorableLines}
   * for the lines a cropped output starts on. The output for a reference raster whose grid range
   * does not start at zero is placed like a cropped one, at the raster's first cell.
   *
   * <p>When the reference raster's origin and pixel size are short decimals, so are its grid lines,
   * and the output's grid lines are the same numbers. Otherwise a grid line is not a double. The
   * output then starts at the double next to it, see {@link #firstCoordinateOfCell}, and all its
   * grid lines are less than a unit in the last place of that origin away from the reference
   * raster's. A coordinate that close to a grid line, such as a grid node computed from the origin
   * and the pixel size in floating point, can be in the neighbouring cell on the output. No origin
   * avoids that: a raster with a double origin cannot repeat the grid lines of another raster from
   * a line of it that is not a double. Only the output that takes the reference raster's grid
   * geometry is exact on such a grid.
   *
   * <p>A grid derived from the output's envelope, as (max - min) / cells, has a pixel size one
   * rounding error away from the reference raster's: 0.10000000000000002 for six rows of 0.1 down
   * from 0.7. A coordinate on a grid line of the reference raster is then beside that line on the
   * output, and a geometry rasterized onto the output, or counted on it, selects other cells than
   * the ones it burned.
   */
  private static GridGeometry2D outputGridGeometry(
      GridCoverage2D raster, ReferenceGrid grid, RasterizationParams params, boolean cropped) {
    double[] metadata = grid.metadata;
    GridGeometry2D referenceGrid = raster.getGridGeometry();
    GridEnvelope2D referenceRange = referenceGrid.getGridRange2D();
    if (!cropped && referenceRange.x == 0 && referenceRange.y == 0) {
      return referenceGrid;
    }
    int width = params.writableRaster.getWidth();
    int height = params.writableRaster.getHeight();
    // The offsets count cells from the reference raster's left and from its geographic top. Rows
    // are stored in the raster's own order, so the first row of a bottom-up output is the bottom
    // row of the window.
    int firstRow =
        params.bottomUp ? params.rasterHeight - params.rowOffset - height : params.rowOffset;
    AffineTransform2D gridToWorld =
        new AffineTransform2D(
            metadata[4],
            0,
            0,
            metadata[5],
            firstCoordinateOfCell(params.colOffset, metadata[4], grid.originX),
            firstCoordinateOfCell(firstRow, metadata[5], grid.originY));
    return new GridGeometry2D(
        new GridEnvelope2D(0, 0, width, height),
        PixelInCell.CELL_CORNER,
        gridToWorld,
        raster.getCoordinateReferenceSystem2D(),
        null);
  }

  /** The grid line origin + index * scale, in decimal. */
  private static BigDecimal gridLine(long index, double scale, BigDecimal origin) {
    return BigDecimal.valueOf(index).multiply(BigDecimal.valueOf(scale)).add(origin);
  }

  /**
   * The first coordinate, in pixel order, that belongs to a cell of the raster's grid: the grid
   * line origin + index * scale when a double has that decimal value, and otherwise the double next
   * to it on the cell's side.
   *
   * <p>With that double as its origin, the first grid line of a cropped output separates all
   * doubles exactly as the reference raster's grid line does. The double on the other side of the
   * line would itself be on the output's first grid line while it is before the line on the
   * reference raster, and it is often a coordinate that matters. A raster that reports the corner
   * 0.10000000000000002 for a pixel size of 0.1, as the one made with the corner 0.1 does once it
   * is serialized, has its grid line 1 at 0.20000000000000002. The nearest double is 0.2, which
   * lies before that line: as the origin it would put the coordinate 0.3 on the output's row line
   * 1, while on this raster 0.3 is inside row 1.
   */
  private static double firstCoordinateOfCell(long index, double scale, BigDecimal origin) {
    BigDecimal line = gridLine(index, scale, origin);
    double nearest = line.doubleValue();
    int side = BigDecimal.valueOf(nearest).compareTo(line);
    if (scale > 0 && side < 0) {
      return Math.nextUp(nearest);
    }
    if (scale < 0 && side > 0) {
      return Math.nextDown(nearest);
    }
    return nearest;
  }

  /**
   * Moves the first column line and the first row line of a window, in the raster's own pixel
   * order, back to lines that a stored raster can start on.
   *
   * <p>A cropped output starts on those two lines, and Spark serializes it when it passes from one
   * projection to the next. The serializer keeps the cell-centre transform, and the corner a raster
   * reports is derived from that in floating point, as centre - scale / 2. Not every corner comes
   * out of that: for a pixel size of 0.1 the centres 0.15 and 0.15000000000000002 give the corners
   * 0.09999999999999999 and 0.10000000000000002, and no centre gives 0.1. An output starting on
   * such a line would report another origin once it is stored, and a segment lying on one of the
   * reference raster's grid lines would then be beside the grid lines of the output. Whichever
   * neighbouring corner the output took instead, either such a segment or one that ends on a grid
   * line would select other cells on the output than it burned.
   *
   * <p>So the window starts a cell earlier instead. The output stays on the reference grid, with a
   * first row or column that the geometry does not reach.
   */
  private static ReferencedEnvelope startOnStorableLines(
      ReferencedEnvelope window, ReferenceGrid grid) {
    double[] metadata = grid.metadata;
    boolean bottomUp = metadata[5] > 0;
    double firstY = bottomUp ? window.getMinY() : window.getMaxY();
    long column = Math.round((window.getMinX() - metadata[0]) / metadata[4]);
    long row = Math.round((firstY - metadata[1]) / metadata[5]);
    long storableColumn = storableLine(column, metadata[4], grid.originX);
    long storableRow = storableLine(row, metadata[5], grid.originY);
    if (storableColumn == column && storableRow == row) {
      return window;
    }
    double minX =
        storableColumn == column
            ? window.getMinX()
            : toWorldCoordinate(storableColumn, metadata[4], metadata[0]);
    double y =
        storableRow == row ? firstY : toWorldCoordinate(storableRow, metadata[5], metadata[1]);
    return new ReferencedEnvelope(
        minX,
        window.getMaxX(),
        bottomUp ? y : window.getMinY(),
        bottomUp ? window.getMaxY() : y,
        window.getCoordinateReferenceSystem());
  }

  /**
   * The last grid line at or before the given one, in pixel order, that a stored raster can start
   * on. A line that is not a double is left as it is: the raster's corner is not a short decimal
   * then, and no line of its grid is one. Line 0 is the raster's own origin.
   */
  private static long storableLine(long index, double scale, BigDecimal origin) {
    while (index > 0) {
      BigDecimal line = gridLine(index, scale, origin);
      double corner = line.doubleValue();
      boolean lineIsDouble = BigDecimal.valueOf(corner).compareTo(line) == 0;
      if (!lineIsDouble || storedCorner(corner, scale) == corner) {
        break;
      }
      index--;
    }
    return index;
  }

  /**
   * Fills every pixel of the freshly-allocated raster with the background value, so pixels never
   * covered by the geometry read back as that value instead of the allocation default of 0.
   *
   * <p>A null background, or a background of positive zero, keeps the zero-initialized allocation
   * as-is. Negative zero, however, must still be filled: it is a legitimate noDataValue that is
   * distinct from the allocation's {@code +0.0}. RS_Count (and other nodata-aware readers) compare
   * pixels against the band's nodata metadata with {@link Double#compare}, which orders {@code
   * -0.0} before {@code +0.0}, so a {@code -0.0} nodata left unfilled would leave the untouched
   * pixels as {@code +0.0} and be miscounted as data. Filling makes the pixel value and the nodata
   * metadata agree on the sign of zero.
   */
  private static void fillBackground(WritableRaster writableRaster, Double backgroundValue) {
    // Double.compare(x, 0.0) == 0 is true only for +0.0; -0.0 compares as -1 and is filled.
    if (backgroundValue == null || Double.compare(backgroundValue, 0.0) == 0) {
      return;
    }
    int width = writableRaster.getWidth();
    double[] row = new double[width];
    Arrays.fill(row, backgroundValue);
    for (int y = 0; y < writableRaster.getHeight(); y++) {
      writableRaster.setSamples(0, y, width, 1, 0, row);
    }
  }

  private static void rasterizeGeometry(
      GridCoverage2D raster,
      ReferenceGrid grid,
      Geometry geom,
      RasterizationParams params,
      ReferencedEnvelope geomExtent,
      double value,
      boolean allTouched) {

    // For instances where sub geometry is completely outside raster
    if (geomExtent == null) {
      return;
    }

    switch (geom.getGeometryType()) {
      case "GeometryCollection":
      case "MultiPolygon":
      case "MultiPoint":
        rasterizeGeometryCollection(raster, grid, geom, params, value, allTouched);
        break;
      case "Point":
        rasterizePoint(geom, grid, params, value);
        break;
      case "LineString":
      case "MultiLineString":
      case "LinearRing":
        rasterizeLineString(geom, params, value, allTouched);
        break;
      default:
        rasterizePolygon(raster, grid, geom, params, geomExtent, value, allTouched);
        break;
    }
  }

  private static void rasterizeGeometryCollection(
      GridCoverage2D raster,
      ReferenceGrid grid,
      Geometry geom,
      RasterizationParams params,
      double value,
      boolean allTouched) {

    for (int i = 0; i < geom.getNumGeometries(); i++) {
      Geometry subGeom = geom.getGeometryN(i);
      ReferencedEnvelope subGeomExtent = rasterizeGeomExtent(subGeom, raster, grid, allTouched);
      rasterizeGeometry(raster, grid, subGeom, params, subGeomExtent, value, allTouched);
    }
  }

  /** Folds a pixel index that overshot the grid by a rounding artifact back onto the edge pixel. */
  private static int clampToGrid(int index, int size) {
    return Math.max(0, Math.min(index, size - 1));
  }

  /**
   * Burns the single cell that contains the point under GDAL's half-open rule, whatever allTouched
   * is: a point on a grid line or a grid corner burns exactly one cell, and a point on the raster's
   * far edge burns none. See {@link #halfOpenCell}.
   */
  private static void rasterizePoint(
      Geometry geom, ReferenceGrid grid, RasterizationParams params, double value) {
    if (geom.isEmpty()) {
      return;
    }
    int[] cell = halfOpenCell(geom.getCoordinate(), grid);
    if (cell == null) {
      return;
    }

    // Where the output grid sits within the reference raster's grid: zero unless the output was
    // cropped to the geometry extent. The cell is resolved on the reference grid and only the
    // write index is crop-local, so a cropped output burns the same cell as a full-extent one.
    int colOffset = (int) Math.round((params.upperLeftX - params.rasterUpperLeftX) / params.scaleX);
    int rowOffset = (int) Math.round((params.upperLeftY - params.rasterUpperLeftY) / params.scaleY);
    int col = cell[0] - colOffset;
    int row = cell[1] - rowOffset;

    int width = params.width;
    int height = params.height;
    if (col < 0 || col >= width || row < 0 || row >= height) {
      return;
    }
    // Rows count down from the geographic top here; reverse them for bottom-up rasters.
    int yIndex = params.bottomUp ? height - 1 - row : row;
    params.burn(col, yIndex, value);
  }

  /**
   * Returns the cell {col, row} containing the coordinate under GDAL's half-open rule, with the row
   * counted down from the raster's geographic top, or null when the coordinate is off the raster.
   *
   * <p>A cell contains its first edge in pixel order but not its last, so a coordinate on a grid
   * line belongs to the cell after the line, and one on the raster's right or bottom edge (in pixel
   * order) belongs to no cell. The index is computed in the raster's own pixel order, so on a
   * bottom-up raster a point on a horizontal grid line falls in the cell above it, as in GDAL.
   */
  private static int[] halfOpenCell(Coordinate coord, ReferenceGrid grid) {
    double[] metadata = grid.metadata;
    int width = (int) metadata[2];
    int height = (int) metadata[3];
    int col = floorPixelIndex(coord.x, grid.originX, metadata[4]);
    int row = floorPixelIndex(coord.y, grid.originY, metadata[5]);
    if (col < 0 || col >= width || row < 0 || row >= height) {
      return null;
    }
    return new int[] {col, metadata[5] > 0 ? height - 1 - row : row};
  }

  /**
   * Computes floor((coord - upperLeft) / scale) exactly, on the same decimal values that {@link
   * GridLines#enclosing} snaps extents with, so a coordinate on a grid line is not pushed across it
   * by floating-point error. Saturates at the int range for coordinates far off the raster.
   */
  private static int floorPixelIndex(double coord, BigDecimal upperLeft, double scale) {
    BigDecimal index =
        BigDecimal.valueOf(coord)
            .subtract(upperLeft)
            .divide(BigDecimal.valueOf(scale), 0, RoundingMode.FLOOR);
    if (index.compareTo(BigDecimal.valueOf(Integer.MAX_VALUE)) > 0) {
      return Integer.MAX_VALUE;
    }
    if (index.compareTo(BigDecimal.valueOf(Integer.MIN_VALUE)) < 0) {
      return Integer.MIN_VALUE;
    }
    return index.intValue();
  }

  /**
   * Burns the cells of a line as GDAL does.
   *
   * <p>Without allTouched, each segment burns the integer line between the cell of one of its ends
   * and the cell of the other: one cell in every column between the two, or in every row when the
   * ends are more rows apart than columns. An end on a grid line is in the half-open cell after it,
   * in the raster's own pixel order. The segment need not pass through every cell of that line, and
   * can pass through cells that are not of it. GDAL takes the points of a line from the last to the
   * first, and the integer line stays beside the end it starts from where it could go either way,
   * so a line and its reverse can burn different cells.
   *
   * <p>With allTouched, a line burns every cell it passes through over a positive length, and a
   * cell it meets only at a point when the point belongs to that cell under the half-open rule, as
   * GDAL's ALL_TOUCHED does: the cell after a grid corner that a segment crosses exactly, and the
   * cell containing a segment's first point in pixel order. A segment lying exactly on a grid line
   * burns the half-open cells after the line.
   *
   * <p>See {@link GridLineWalker} for the exact rules, for how a coordinate is matched to a grid
   * line, and for segments that leave the raster.
   */
  private static void rasterizeLineString(
      Geometry geom, RasterizationParams params, double value, boolean allTouched) {
    GridLineWalker walker = params.lineWalker();
    GridLineWalker.CellVisitor burn = (col, row) -> params.burnRasterCell(col, row, value);
    for (int i = 0; i < geom.getNumGeometries(); i++) {
      Coordinate[] coords = geom.getGeometryN(i).getCoordinates();
      if (allTouched) {
        for (int j = 0; j < coords.length - 1; j++) {
          walker.walkTouched(coords[j].x, coords[j].y, coords[j + 1].x, coords[j + 1].y, burn);
        }
      } else {
        for (int j = coords.length - 1; j > 0; j--) {
          walker.walkBetweenEndCells(
              coords[j].x, coords[j].y, coords[j - 1].x, coords[j - 1].y, burn);
        }
      }
    }
  }

  static ReferencedEnvelope rasterizeGeomExtent(
      Geometry geom, GridCoverage2D raster, double[] metadata, boolean allTouched) {
    validateRasterMetadata(metadata);
    return rasterizeGeomExtent(geom, raster, ReferenceGrid.of(raster, metadata), allTouched);
  }

  private static ReferencedEnvelope rasterizeGeomExtent(
      Geometry geom, GridCoverage2D raster, ReferenceGrid grid, boolean allTouched) {
    double[] metadata = grid.metadata;

    // A point burns exactly the half-open cell it lies in, so its extent is that cell.
    if (geom instanceof Puntal) {
      return pointCellsExtent(geom, raster, grid);
    }
    // A mixed collection's window is the union of its members' windows, so each member keeps the
    // cells it burns.
    if (geom.getClass() == GeometryCollection.class) {
      ReferencedEnvelope union = null;
      for (int i = 0; i < geom.getNumGeometries(); i++) {
        ReferencedEnvelope member =
            rasterizeGeomExtent(geom.getGeometryN(i), raster, grid, allTouched);
        if (member == null) {
          continue;
        }
        if (union == null) {
          union = new ReferencedEnvelope(member);
        } else {
          union.expandToInclude(member);
        }
      }
      return union;
    }

    if (geom.isEmpty()) {
      return null;
    }

    // The window is found on the raster's own grid, from its origin and signed pixel size: the
    // grid, and the decimal values, that also decide which cells a point or a line burns. A
    // bottom-up raster does not store its top edge. That is origin + height * scale in floating
    // point, and a row line located from there can be one rounding error away from the row line
    // GridLineWalker sees, which would leave the cells it burns outside the window.
    Envelope bounds = geom.getEnvelopeInternal();
    int width = (int) metadata[2];
    int height = (int) metadata[3];
    boolean bottomUp = metadata[5] > 0;
    GridLines columns =
        GridLines.enclosing(bounds.getMinX(), bounds.getMaxX(), grid.originX, metadata[4]);
    // Pixel rows grow with world y only on a bottom-up raster.
    GridLines rows =
        bottomUp
            ? GridLines.enclosing(bounds.getMinY(), bounds.getMaxY(), grid.originY, metadata[5])
            : GridLines.enclosing(bounds.getMaxY(), bounds.getMinY(), grid.originY, metadata[5]);

    // This only sizes the search window and the cropped output; which cells a line burns is decided
    // by GridLineWalker.
    if (geom instanceof Lineal && !allTouched) {
      // Without allTouched a line burns cells between the cells of its vertices, and a vertex on a
      // grid line is in the cell after it. Those are the cells from the one that holds the
      // smallest coordinates of the line to the one that holds the largest.
      columns.endAfterTheCellOfTheLastCoordinate();
      rows.endAfterTheCellOfTheLastCoordinate();
    } else {
      // Ensure the snapped AOI window is at least one pixel wide/tall.
      // After snapping the continuous bbox to pixel edges, a thin line can
      // collapse to first == last along an axis (i.e., a degenerate 0-width/0-height window).
      // That would produce an empty search region and skip rasterization entirely.
      //
      // We grow the window by exactly one pixel on each side. This yields at least a
      // 1-pixel-wide/1-pixel-tall search window and guarantees we visit the pixel(s)
      // the geometry lies in.
      columns.growIfCollapsed();
      rows.growIfCollapsed();

      // With allTouched, a segment lying on a grid line burns the cells after it, which sit outside
      // the snapped window when that line is the window's last edge in pixel order, and so does a
      // segment that starts on that line. The window of a line is widened by one pixel on every
      // side that lies exactly on a grid line. A polygon or point never burns a cell it touches
      // only on its boundary, as in GDAL, so its window is not widened.
      if (geom instanceof Lineal) {
        columns.widenWhereOnLine();
        rows.widenWhereOnLine();
      }
    }

    // Quick bbox intersection test for when rasterizeGeomExtent gets called independently
    // return null if they do not intersect
    if (columns.misses(width) || rows.misses(height)) {
      return null;
    }

    // The window in world coordinates, kept within the raster. Its rows are counted down from the
    // raster's geographic top, as the output grid counts them. The edges of the raster are lines
    // of the same grid as the rest of the window. The raster's envelope is not used for them: it
    // starts at the corner the raster has in memory, which is not always the corner the grid
    // starts at, see ReferenceGrid.
    double upperLeftX = metadata[0];
    double upperLeftY = getRasterUpperLeftY(metadata);
    double scaleX = metadata[4];
    double scaleY = getRasterScaleY(metadata);
    long left = Math.max(columns.first, 0);
    long right = Math.min(columns.last, width);
    long top = Math.max(bottomUp ? height - rows.last : rows.first, 0);
    long bottom = Math.min(bottomUp ? height - rows.first : rows.last, height);
    double alignedMinX = toWorldCoordinate(left, scaleX, upperLeftX);
    double alignedMaxX = toWorldCoordinate(right, scaleX, upperLeftX);
    double alignedMaxY = toWorldCoordinate(top, scaleY, upperLeftY);
    double alignedMinY = toWorldCoordinate(bottom, scaleY, upperLeftY);

    // Create the aligned raster extent
    return new ReferencedEnvelope(
        alignedMinX,
        alignedMaxX,
        alignedMinY,
        alignedMaxY,
        raster.getCoordinateReferenceSystem2D());
  }

  /**
   * A run of grid lines along one axis of a raster, in its own pixel order: line 0 is at the origin
   * of the raster's {@link ReferenceGrid} and line k at origin + k * scale.
   */
  private static final class GridLines {
    // Lines far beyond any raster are folded onto these, which compare against a raster the same.
    private static final BigDecimal FAR = BigDecimal.valueOf(1L << 60);

    long first;
    long last;
    // Whether the coordinate each of the two lines was snapped from lies exactly on it.
    boolean firstOnLine;
    boolean lastOnLine;

    /**
     * The grid lines that enclose two world coordinates: the last line at or before {@code low} and
     * the first line at or after {@code high}, where {@code low} is the coordinate with the smaller
     * pixel coordinate. Decided on decimal values, as in {@link Rasterization#floorPixelIndex}.
     */
    static GridLines enclosing(double low, double high, BigDecimal decimalOrigin, double scale) {
      BigDecimal decimalScale = BigDecimal.valueOf(scale);
      BigDecimal lowOffset = BigDecimal.valueOf(low).subtract(decimalOrigin);
      BigDecimal highOffset = BigDecimal.valueOf(high).subtract(decimalOrigin);
      BigDecimal before = lowOffset.divide(decimalScale, 0, RoundingMode.FLOOR);
      BigDecimal after = highOffset.divide(decimalScale, 0, RoundingMode.CEILING);
      GridLines lines = new GridLines();
      lines.first = before.max(FAR.negate()).min(FAR).longValue();
      lines.last = after.max(FAR.negate()).min(FAR).longValue();
      lines.firstOnLine = before.multiply(decimalScale).compareTo(lowOffset) == 0;
      lines.lastOnLine = after.multiply(decimalScale).compareTo(highOffset) == 0;
      return lines;
    }

    void growIfCollapsed() {
      if (first == last) {
        first--;
        last++;
        // Neither edge of the window is the line the coordinates lie on any more.
        firstOnLine = false;
        lastOnLine = false;
      }
    }

    /** Whether no cell of an axis with {@code size} cells lies between the two lines. */
    boolean misses(int size) {
      return first >= size || last <= 0;
    }

    /**
     * Makes the run the cells that hold the two coordinates, from the first line of the first cell
     * to the last line of the last one. A coordinate on a line is in the cell after it.
     */
    void endAfterTheCellOfTheLastCoordinate() {
      if (lastOnLine) {
        last++;
        lastOnLine = false;
      }
      firstOnLine = false;
    }

    void widenWhereOnLine() {
      if (firstOnLine) {
        first--;
      }
      if (lastOnLine) {
        last++;
      }
    }
  }

  /**
   * The extent of the half-open cells the points fall in, or null when none of them lies on the
   * raster. See {@link #halfOpenCell}.
   */
  private static ReferencedEnvelope pointCellsExtent(
      Geometry geom, GridCoverage2D raster, ReferenceGrid grid) {
    double[] metadata = grid.metadata;
    double upperLeftX = metadata[0];
    double upperLeftY = getRasterUpperLeftY(metadata);
    double scaleX = metadata[4];
    double scaleY = getRasterScaleY(metadata);

    Envelope cells = new Envelope();
    for (Coordinate coord : geom.getCoordinates()) {
      int[] cell = halfOpenCell(coord, grid);
      if (cell == null) {
        continue;
      }
      cells.expandToInclude(
          toWorldCoordinate(cell[0], scaleX, upperLeftX),
          toWorldCoordinate(cell[1], scaleY, upperLeftY));
      cells.expandToInclude(
          toWorldCoordinate(cell[0] + 1, scaleX, upperLeftX),
          toWorldCoordinate(cell[1] + 1, scaleY, upperLeftY));
    }
    return cells.isNull()
        ? null
        : new ReferencedEnvelope(cells, raster.getCoordinateReferenceSystem2D());
  }

  private static double toWorldCoordinate(double pixelIndex, double scale, double upperLeft) {
    return BigDecimal.valueOf(pixelIndex)
        .multiply(BigDecimal.valueOf(scale))
        .add(BigDecimal.valueOf(upperLeft))
        .doubleValue();
  }

  private static RasterizationParams calculateRasterizationParams(
      GridCoverage2D raster,
      Output output,
      ReferenceGrid grid,
      ReferencedEnvelope geomExtent,
      String pixelType) {

    double[] metadata = grid.metadata;
    boolean useGeometryExtent = output == Output.CROPPED;
    double upperLeftX = 0;
    double upperLeftY = 0;
    if (useGeometryExtent) {
      upperLeftX = geomExtent.getMinX();
      upperLeftY = geomExtent.getMaxY();
    } else {
      upperLeftX = metadata[0];
      upperLeftY = getRasterUpperLeftY(metadata);
    }

    int width;
    int height;
    if (useGeometryExtent) {
      width = (int) (Math.round(geomExtent.getWidth() / metadata[4]));
      height = (int) (Math.round(geomExtent.getHeight() / -getRasterScaleY(metadata)));
    } else {
      width = (int) raster.getGridGeometry().getGridRange2D().getWidth();
      height = (int) raster.getGridGeometry().getGridRange2D().getHeight();
    }
    // Spans are burned as on a band of the full extent, which is not made for them.
    WritableRaster writableRaster =
        output == Output.SPANS
            ? null
            : RasterFactory.createBandedRaster(
                RasterUtils.getDataTypeCode(pixelType), width, height, 1, null);

    boolean bottomUp = metadata[5] > 0;

    return new RasterizationParams(
        writableRaster,
        width,
        height,
        pixelType,
        metadata[4],
        getRasterScaleY(metadata),
        upperLeftX,
        upperLeftY,
        metadata[0],
        getRasterUpperLeftY(metadata),
        bottomUp,
        grid);
  }

  /** Whether {@link #validateRasterMetadata} accepts the raster. */
  private static boolean canLocateCells(double[] rasterMetadata) {
    return !(rasterMetadata[4] < 0 || rasterMetadata[6] != 0 || rasterMetadata[7] != 0);
  }

  private static void validateRasterMetadata(double[] rasterMetadata) {
    if (rasterMetadata[4] < 0) {
      throw new IllegalArgumentException(
          String.format(
              "Invalid raster metadata: scaleX is negative (%.2f). Right-to-left rasters are not supported.",
              rasterMetadata[4]));
    }
    if (rasterMetadata[6] != 0 || rasterMetadata[7] != 0) {
      throw new IllegalArgumentException(
          String.format(
              "Invalid raster metadata: skewX is %.2f and skewY is %.2f. Both values must be zero.",
              rasterMetadata[6], rasterMetadata[7]));
    }
  }

  /**
   * The pixels a geometry burns on a raster, as horizontal spans instead of samples of a band as
   * large as the raster.
   *
   * <p>The spans come from the code that burns a band at full extent, called with the size and the
   * origin of that band, so they are its pixels whatever the geometry and the grid are. That
   * includes the pixels the polygon fill burns beside a polygon: the pixel of an unpaired
   * x-intercept, and rows beyond the ends of an edge whose northings are ten million or more, which
   * are written with an exponent and make the fill round the rows of the edge to tens of rows.
   * Nothing is assumed about where the pixels of a geometry are. The mask of a {@link Selection} is
   * as large as the spans reach.
   *
   * <p>A span takes three integers. Once the spans would take more memory than a mask of the whole
   * raster, such a mask is made, the spans are written into it, and the rest is burned into it as
   * into a band.
   */
  private static final class Spans {
    private final int rasterWidth;
    private final int rasterHeight;
    // The first column, the last column and the row of each span, one span after the other.
    private int[] spans = new int[3 * 16];
    private int used;
    private int minX = Integer.MAX_VALUE;
    private int minY = Integer.MAX_VALUE;
    private int maxX = Integer.MIN_VALUE;
    private int maxY = Integer.MIN_VALUE;
    // The mask of the whole raster, once the spans have been given up for it.
    private WritableRaster whole;

    Spans(int rasterWidth, int rasterHeight) {
      this.rasterWidth = rasterWidth;
      this.rasterHeight = rasterHeight;
    }

    /** Adds the pixels from xStart to xEnd, both included, of row y. */
    void add(int xStart, int xEnd, int y) {
      if (whole == null && used == spans.length) {
        if ((long) spans.length * 2 * Integer.BYTES > (long) rasterWidth * rasterHeight) {
          whole = mask(0, 0, rasterWidth, rasterHeight);
          spans = null;
        } else {
          spans = Arrays.copyOf(spans, spans.length * 2);
        }
      }
      if (whole != null) {
        for (int x = xStart; x <= xEnd; x++) {
          whole.setSample(x, y, 0, 1);
        }
        return;
      }
      spans[used++] = xStart;
      spans[used++] = xEnd;
      spans[used++] = y;
      minX = Math.min(minX, xStart);
      maxX = Math.max(maxX, xEnd);
      minY = Math.min(minY, y);
      maxY = Math.max(maxY, y);
    }

    /** The pixels of the spans, or null when there is none. */
    Selection selection() {
      if (whole != null) {
        return new Selection(whole, 0, 0);
      }
      if (used == 0) {
        return null;
      }
      return new Selection(mask(minX, minY, maxX - minX + 1, maxY - minY + 1), minX, minY);
    }

    /** A mask of the given part of the raster with the pixels of the spans set. */
    private WritableRaster mask(int x0, int y0, int width, int height) {
      WritableRaster mask =
          RasterFactory.createBandedRaster(DataBuffer.TYPE_BYTE, width, height, 1, null);
      for (int i = 0; i < used; i += 3) {
        for (int x = spans[i]; x <= spans[i + 1]; x++) {
          mask.setSample(x - x0, spans[i + 2] - y0, 0, 1);
        }
      }
      return mask;
    }
  }

  private static class RasterizationParams {
    // The band the geometry is burned into, or null when its pixels are kept as spans.
    WritableRaster writableRaster;
    final Spans spans;
    // The size of the band, or of the band the spans are burned as on.
    final int width;
    final int height;
    final ReferenceGrid grid;
    String pixelType;
    double scaleX;
    double scaleY;
    double upperLeftX;
    double upperLeftY;
    // Origin of the reference raster's grid. Equal to upperLeftX/Y unless the output is cropped to
    // the geometry extent. Cell envelopes are built from this origin because it is the grid the
    // geometry extent was snapped against, so cell edges and snapped extents agree bit for bit.
    double rasterUpperLeftX;
    double rasterUpperLeftY;
    boolean bottomUp;
    // The reference raster's grid in its own pixel order: its size, the world coordinates of its
    // first column and row lines, and its signed pixel size.
    int rasterWidth;
    int rasterHeight;
    BigDecimal rasterOriginX;
    BigDecimal rasterOriginY;
    double rasterPixelScaleX;
    double rasterPixelScaleY;
    // Where the output grid sits within the reference raster's grid, in cells from its left and
    // from its geographic top: zero unless the output is cropped to the geometry extent.
    int colOffset;
    int rowOffset;
    // Whether any cell has been burned; a cropped output with nothing burned may have nothing in
    // it.
    boolean anyBurned;
    private GridLineWalker lineWalker;

    /** The walker for line segments over the reference raster's grid. */
    GridLineWalker lineWalker() {
      if (lineWalker == null) {
        lineWalker =
            new GridLineWalker(
                rasterWidth,
                rasterHeight,
                rasterOriginX,
                rasterOriginY,
                rasterPixelScaleX,
                rasterPixelScaleY);
      }
      return lineWalker;
    }

    /**
     * Burns a cell given by its column and row on the reference raster, in the raster's own pixel
     * order, if the output grid holds it. The cell is resolved on the reference grid and only the
     * write index is local to the output, so a cropped output burns the same cells as a full-extent
     * one.
     */
    void burnRasterCell(int col, int row, double value) {
      // Count the row down from the geographic top, then move the cell onto the output grid.
      int rowFromTop = bottomUp ? rasterHeight - 1 - row : row;
      int x = col - colOffset;
      int y = rowFromTop - rowOffset;
      if (x < 0 || x >= width || y < 0 || y >= height) {
        return;
      }
      // Rows are written in the raster's own order; reverse them for bottom-up rasters.
      burn(x, bottomUp ? height - 1 - y : y, value);
    }

    /** Burns one cell of the output raster. */
    void burn(int x, int y, double value) {
      if (spans != null) {
        spans.add(x, x, y);
      } else {
        writableRaster.setSample(x, y, 0, value);
      }
      anyBurned = true;
    }

    /** Burns an inclusive horizontal span, recording the burn once for the entire span. */
    void burnSpan(int xStart, int xEnd, int y, double value) {
      if (xStart > xEnd) {
        return;
      }
      if (spans != null) {
        spans.add(xStart, xEnd, y);
      } else {
        for (int x = xStart; x <= xEnd; x++) {
          writableRaster.setSample(x, y, 0, value);
        }
      }
      anyBurned = true;
    }

    RasterizationParams(
        WritableRaster writableRaster,
        int width,
        int height,
        String pixelType,
        double scaleX,
        double scaleY,
        double upperLeftX,
        double upperLeftY,
        double rasterUpperLeftX,
        double rasterUpperLeftY,
        boolean bottomUp,
        ReferenceGrid grid) {
      double[] metadata = grid.metadata;
      this.rasterWidth = (int) metadata[2];
      this.rasterHeight = (int) metadata[3];
      this.rasterOriginX = grid.originX;
      this.rasterOriginY = grid.originY;
      this.rasterPixelScaleX = metadata[4];
      this.rasterPixelScaleY = metadata[5];
      this.colOffset = (int) Math.round((upperLeftX - rasterUpperLeftX) / scaleX);
      this.rowOffset = (int) Math.round((upperLeftY - rasterUpperLeftY) / scaleY);
      this.writableRaster = writableRaster;
      this.spans = writableRaster == null ? new Spans(width, height) : null;
      this.width = width;
      this.height = height;
      this.grid = grid;
      this.pixelType = pixelType;
      this.scaleX = scaleX;
      this.scaleY = scaleY;
      this.upperLeftX = upperLeftX;
      this.upperLeftY = upperLeftY;
      this.rasterUpperLeftX = rasterUpperLeftX;
      this.rasterUpperLeftY = rasterUpperLeftY;
      this.bottomUp = bottomUp;
    }
  }

  private static void rasterizePolygon(
      GridCoverage2D raster,
      ReferenceGrid grid,
      Geometry geom,
      RasterizationParams params,
      ReferencedEnvelope geomExtent,
      double value,
      boolean allTouched) {
    if (!(geom instanceof Polygon)) {
      throw new IllegalArgumentException("Only Polygon geometry is supported");
    }

    // Using buffer(0) to avoid TopologyException : found non-noded intersection.
    Geometry valid = Functions.buffer(geom, 0);

    if (allTouched) {
      // The outline is walked along the polygon's own edges, which GridLineWalker clips to the
      // raster cell by cell. The copy clipped below gets new vertices where an edge crosses the
      // window, and those are rounded: an edge passing exactly through a grid corner would then
      // pass beside it, and burn a cell the polygon only touches there.
      burnOutlines(valid, params, value);
    }

    // Clip polygon to rasterExtent, for the fill. The outline is burned by now, so the clipped
    // parts are filled without allTouched.
    Geometry clippedGeom = Functions.intersection(JTS.toGeometry((BoundingBox) geomExtent), valid);

    if (allTouched) {
      // Where the polygon continues beyond the window, the clip closes it with edges along the
      // window's sides. The polygon overlaps the cells beside those edges, and they are burned
      // here whether or not the scanline fill below reaches them.
      burnWindowEdges(clippedGeom, geomExtent, params, value);
    }

    if (clippedGeom instanceof MultiPolygon) {
      for (int i = 0; i < clippedGeom.getNumGeometries(); i++) {
        Geometry subGeom = clippedGeom.getGeometryN(i);
        rasterizePolygon(raster, grid, subGeom, params, geomExtent, value, false);
      }
    } else if (clippedGeom instanceof Polygon) {
      Polygon polygon = (Polygon) clippedGeom;

      // Compute scanline X-intercepts
      Map<Double, List<Double>> scanlineIntersections =
          computeScanlineIntersections(polygon, params);

      // Process intersections to get startXs and endXs for each scanline
      Map<Integer, List<int[]>> scanlineFillRanges = computeFillRanges(scanlineIntersections);

      // Burn values between startX and endX pairs
      fillPolygon(scanlineFillRanges, params, value);
    } else {
      // Clipped geometry could be anything, such as a GeometryCollection, although such cases are
      // rare. Delegate to rasterizeGeometry to handle all these cases.
      //
      // Points and lines left behind by the clip - where the polygon only touches the raster or the
      // window - are boundary contact: they overlap no cell. As in GDAL, a polygon never burns a
      // cell it touches only on its boundary, allTouched or not, so keep only the areal parts.
      Geometry toRasterize = arealComponents(clippedGeom);
      if (!toRasterize.isEmpty()) {
        rasterizeGeometry(raster, grid, toRasterize, params, geomExtent, value, false);
      }
    }
  }

  /**
   * Whether the geometry's polygonal parts overlap the raster's area, rather than only touching its
   * boundary or lying outside it. Points and lines have no area, so they never do.
   */
  private static boolean overlapsRasterArea(Geometry geom, ReferencedEnvelope rasterExtent) {
    List<?> polygons = PolygonExtracter.getPolygons(geom);
    if (polygons.isEmpty()) {
      return false;
    }
    Geometry rasterArea = null;
    for (Object polygon : polygons) {
      Polygon polygonal = (Polygon) polygon;
      try {
        // A valid polygon with positive area wholly inside the raster must overlap its area. This
        // avoids constructing the raster polygon and relating it for unburned subpixel polygons.
        if (rasterExtent.contains(polygonal.getEnvelopeInternal())
            && polygonal.getArea() > 0
            && polygonal.isValid()) {
          return true;
        }
        if (rasterArea == null) {
          rasterArea = JTS.toGeometry((BoundingBox) rasterExtent);
        }
        if (polygonal.relate(rasterArea, "T********")) {
          return true;
        }
      } catch (TopologyException e) {
        // An invalid polygon cannot be related exactly. Assume it overlaps, which keeps the
        // cropped output as it was before rather than dropping it.
        return true;
      }
    }
    return false;
  }

  /** Keeps only the polygonal parts of a geometry, dropping any point or line components. */
  private static Geometry arealComponents(Geometry geom) {
    List<Geometry> polygons = new ArrayList<>();
    for (int i = 0; i < geom.getNumGeometries(); i++) {
      Geometry part = geom.getGeometryN(i);
      if (part instanceof Polygon) {
        polygons.add(part);
      }
    }
    return geom.getFactory().buildGeometry(polygons);
  }

  /**
   * Computes scanline intersections by iterating over polygon edges.
   *
   * <p>Every intercept of an edge is kept, also one that equals another and one at the side of the
   * window the polygon was clipped to. An edge has the scanlines after its upper end, up to and
   * including one its lower end is on, so the edges of a ring give a scanline an even number of
   * intercepts: one where the outline passes through a vertex on it, two where it turns back there
   * from above, none where it turns back from below. A scanline that loses one of them is left with
   * an unpaired intercept, and its pixels after that one are not filled.
   */
  private static Map<Double, List<Double>> computeScanlineIntersections(
      Polygon polygon, RasterizationParams params) {

    Map<Double, List<Double>> scanlineIntersections = new HashMap<>();
    List<LineString> allRings = new ArrayList<>();
    allRings.add(polygon.getExteriorRing());

    for (int i = 0; i < polygon.getNumInteriorRing(); i++) {
      allRings.add(polygon.getInteriorRingN(i));
    }

    for (int r = 0; r < allRings.size(); r++) {
      LineString ring = allRings.get(r);
      Coordinate[] coords = ring.getCoordinates();
      int numPoints = coords.length;

      for (int i = 0; i < numPoints - 1; i++) {
        Coordinate worldP1 = coords[i];
        Coordinate worldP2 = coords[i + 1];

        // Ensure worldP1.y ≤ worldP2.y
        if (worldP1.y > worldP2.y) {
          Coordinate temp = worldP1;
          worldP1 = worldP2;
          worldP2 = temp;
        }

        if (worldP1.y == worldP2.y) {
          continue; // Skip horizontal edges
        }

        // Calculate scan line limits to iterate between for each segment
        double yStart = nearestRowLine(worldP1.y, params);
        double yEnd = nearestRowLine(worldP2.y, params);

        // Contain y range within geomExtent; Use centroid y line as scan line
        yEnd = Math.max(0.5, yEnd + 0.5);
        yStart = Math.min((params.height - 0.5), yStart - 0.5);

        double p1X = (worldP1.x - params.upperLeftX) / params.scaleX;
        double p1Y = (worldP1.y - params.upperLeftY) / params.scaleY;

        if (worldP1.x == worldP2.x) {
          // Vertical line case: directly set xIntercept. Avoid divide by zero error when
          // calculating slope
          for (double y = yStart; y >= yEnd; y--) {
            double xIntercept = p1X; // Vertical line, xIntercept is constant
            scanlineIntersections.computeIfAbsent(y, k -> new ArrayList<>()).add(xIntercept);
          }
        } else {
          double slope = (worldP2.y - worldP1.y) / (worldP2.x - worldP1.x);

          for (double y = yStart; y >= yEnd; y--) {
            // p1X, p1Y and y are in pixel units while slope is world-units dy
            // over dx, so converting the pixel dy to world units (scaleY) and
            // the resulting world dx back to pixels (scaleX) keeps the
            // intercept in pixel space for any pixel aspect ratio.
            double xIntercept = p1X + ((y - p1Y) * params.scaleY / slope / params.scaleX);
            scanlineIntersections.computeIfAbsent(y, k -> new ArrayList<>()).add(xIntercept);
          }
        }
      }
    }
    return scanlineIntersections;
  }

  /**
   * The row line nearest to a world y, counted from the top of the output, and the later one of two
   * that are as near. An edge that ends at this y has its last scanline, the centre line of a row,
   * half a row before that line, and one that starts here has its first scanline half a row after
   * it.
   *
   * <p>The quotient of the two decimals is rounded once, to a whole number. Rounded first at the
   * scale of the y, as {@link BigDecimal#divide(BigDecimal, RoundingMode)} does, a row a little
   * before a centre line becomes one on it, and a y of ten million or more, which is written with
   * an exponent and has a negative scale, gives a multiple of ten rows.
   */
  private static double nearestRowLine(double worldY, RasterizationParams params) {
    return BigDecimal.valueOf(worldY)
        .subtract(BigDecimal.valueOf(params.upperLeftY))
        .divide(BigDecimal.valueOf(params.scaleY), 0, RoundingMode.HALF_UP)
        .abs()
        .doubleValue();
  }

  /** Burns the outline of every polygon of a polygonal geometry, for allTouched. */
  private static void burnOutlines(Geometry polygonal, RasterizationParams params, double value) {
    for (int i = 0; i < polygonal.getNumGeometries(); i++) {
      Geometry part = polygonal.getGeometryN(i);
      if (!(part instanceof Polygon) || part.isEmpty()) {
        continue;
      }
      Polygon polygon = (Polygon) part;
      burnRingOutline(polygon.getExteriorRing().getCoordinates(), true, params, value);
      for (int r = 0; r < polygon.getNumInteriorRing(); r++) {
        burnRingOutline(polygon.getInteriorRingN(r).getCoordinates(), false, params, value);
      }
    }
  }

  /**
   * Burns the cells beside the edges of a clipped polygon that run along a side of the window it
   * was clipped to, for allTouched. Such an edge lies on a grid line, and the polygon is on the
   * window's side of it.
   */
  private static void burnWindowEdges(
      Geometry clipped, ReferencedEnvelope window, RasterizationParams params, double value) {
    GridLineWalker walker = params.lineWalker();
    GridLineWalker.CellVisitor burn = (col, row) -> params.burnRasterCell(col, row, value);
    for (Object polygon : PolygonExtracter.getPolygons(clipped)) {
      Polygon part = (Polygon) polygon;
      for (int r = -1; r < part.getNumInteriorRing(); r++) {
        Coordinate[] coords =
            (r < 0 ? part.getExteriorRing() : part.getInteriorRingN(r)).getCoordinates();
        for (int i = 0; i < coords.length - 1; i++) {
          Coordinate a = coords[i];
          Coordinate b = coords[i + 1];
          if (a.x == b.x && (a.x == window.getMinX() || a.x == window.getMaxX())) {
            walker.walk(a.x, a.y, b.x, b.y, a.x == window.getMaxX(), false, burn);
          } else if (a.y == b.y && (a.y == window.getMinY() || a.y == window.getMaxY())) {
            // Pixel y grows with world y only on a bottom-up raster.
            boolean windowTowardsPositiveWorldY = a.y == window.getMinY();
            walker.walk(
                a.x, a.y, b.x, b.y, false, windowTowardsPositiveWorldY != params.bottomUp, burn);
          }
        }
      }
    }
  }

  /**
   * Burns every cell a polygon ring's outline passes through, for allTouched.
   *
   * <p>An outline edge that lies exactly on a grid line touches the cells on both sides of it but
   * overlaps only the one on the polygon's side. Burning the half-open default instead would burn a
   * cell outside a grid-aligned polygon along its right and bottom edges. As in GDAL, a polygon
   * never burns a cell it touches only on its boundary, so such an edge burns the cell on the
   * polygon's side, found from the ring's orientation.
   */
  private static void burnRingOutline(
      Coordinate[] coords, boolean isShell, RasterizationParams params, double value) {
    if (coords.length < 4) {
      return;
    }
    // The polygon's interior is on the left of a counter-clockwise shell, and on the right of a
    // counter-clockwise hole.
    boolean interiorOnLeft = Orientation.isCCW(coords) == isShell;
    double side = interiorOnLeft ? 1 : -1;

    GridLineWalker walker = params.lineWalker();
    GridLineWalker.CellVisitor burn = (col, row) -> params.burnRasterCell(col, row, value);
    for (int i = 0; i < coords.length - 1; i++) {
      // The left normal of the direction of travel is (-dy, dx) in world space. Pixel x grows with
      // world x, and pixel y grows with world y only on a bottom-up raster.
      double worldDx = coords[i + 1].x - coords[i].x;
      double worldDy = coords[i + 1].y - coords[i].y;
      boolean flatTowardsNegativeX = -worldDy * side < 0;
      boolean interiorTowardsPositiveWorldY = worldDx * side > 0;
      boolean flatTowardsNegativeY = interiorTowardsPositiveWorldY != params.bottomUp;
      walker.walk(
          coords[i].x,
          coords[i].y,
          coords[i + 1].x,
          coords[i + 1].y,
          flatTowardsNegativeX,
          flatTowardsNegativeY,
          burn);
    }
  }

  /** Computes startX and endX pairs for each scanline by leveraging sorted X-intercepts. */
  private static Map<Integer, List<int[]>> computeFillRanges(
      Map<Double, List<Double>> scanlineIntersections) {

    Map<Integer, List<int[]>> scanlineFillRanges = new HashMap<>();

    for (Map.Entry<Double, List<Double>> entry : scanlineIntersections.entrySet()) {
      double y = entry.getKey();
      List<Double> xIntercepts = entry.getValue();
      Collections.sort(xIntercepts);
      List<int[]> ranges = new ArrayList<>();

      Iterator<Double> it = xIntercepts.iterator();
      while (it.hasNext()) {
        double x1 = it.next();
        if (!it.hasNext()) {
          ranges.add(new int[] {(int) Math.floor(x1)});
          continue;
        }
        double x2 = it.next();

        // Compute centroids
        double firstCentroid = Math.ceil(x1 - 0.5) + 0.5;
        double lastCentroid = Math.floor(x2 + 0.5) - 0.5;

        if (lastCentroid < firstCentroid) {
          continue; // No valid pixel to include
        }
        if (lastCentroid == firstCentroid) {
          ranges.add(new int[] {(int) Math.floor(firstCentroid)});
        } else {
          ranges.add(new int[] {(int) Math.floor(firstCentroid), (int) Math.floor(lastCentroid)});
        }
      }

      scanlineFillRanges.put((int) Math.floor(y), ranges);
    }

    return scanlineFillRanges;
  }

  /** Burns pixels between startX and endX for each scanline. */
  private static void fillPolygon(
      Map<Integer, List<int[]>> scanlineFillRanges, RasterizationParams params, double value) {

    for (Map.Entry<Integer, List<int[]>> entry : scanlineFillRanges.entrySet()) {
      int y = entry.getKey();

      // Adjust for bottom-up rasters
      // Reverse the y index
      if (params.bottomUp) {
        y = params.height - 1 - y;
      }

      int width = params.width;

      for (int[] range : entry.getValue()) {
        if (range.length == 1) {
          // A scanline with an odd number of intercepts leaves an unpaired one, burned as a single
          // pixel. The rings of a polygon give a scanline an even number, so none is expected.
          // One at the extent maximum lands one past the grid. Discard it rather than folding it
          // onto the edge pixel: unlike the point path there is no per-cell intersection test
          // here, so folding would burn a pixel the polygon does not reach.
          if (range[0] >= 0 && range[0] < width) {
            params.burn(range[0], y, value);
          }
          continue;
        }
        int xStart = clampToGrid(range[0], width);
        int xEnd = clampToGrid(range[1], width);

        params.burnSpan(xStart, xEnd, y, value);
      }
    }
  }
}
