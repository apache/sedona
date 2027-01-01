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
package org.apache.sedona.common.geography;

import com.google.common.geometry.*;
import java.io.IOException;
import java.util.*;
import java.util.function.Function;
import org.apache.sedona.common.S2Geography.*;
import org.apache.sedona.common.S2Geography.Geography;
import org.apache.sedona.common.utils.GeoHashDecoder;
import org.locationtech.jts.geom.*;
import org.locationtech.jts.io.ParseException;
import org.locationtech.jts.io.WKTReader;

public class Constructors {

  /**
   * WKT of the full sphere. S2 stores it as a loop with one vertex at the south pole, which S2
   * Geography WKB, SedonaDB and s2geography all write as this one-vertex ring.
   */
  static final String FULL_SPHERE_WKT = "POLYGON ((0 -90, 0 -90))";

  /** Returns the full sphere, stored as the WKB of {@link #FULL_SPHERE_WKT}. */
  static Geography fullSphere(int srid) {
    PolygonGeography fullSphere = new PolygonGeography(new S2Polygon(S2Loop.full()));
    fullSphere.setSRID(srid);
    return WKBGeography.fromS2Geography(fullSphere);
  }

  /**
   * Returns whether a JTS polygon is the full sphere: one ring whose every vertex is (0, -90). JTS
   * pads the one-vertex ring of {@link #FULL_SPHERE_WKT} to four such points.
   */
  static boolean isFullSphere(Geometry geometry) {
    if (!(geometry instanceof Polygon) || geometry.isEmpty()) return false;
    Polygon polygon = (Polygon) geometry;
    if (polygon.getNumInteriorRing() != 0) return false;
    for (Coordinate coordinate : polygon.getExteriorRing().getCoordinates()) {
      if (coordinate.x != 0.0 || coordinate.y != -90.0) return false;
    }
    return true;
  }

  public static Geography geogFromWKB(byte[] wkb) throws ParseException {
    int srid = extractSRIDFromEWKB(wkb);
    return WKBGeography.fromWKB(wkb, srid);
  }

  public static Geography geogFromWKB(byte[] wkb, int SRID) throws ParseException {
    return WKBGeography.fromWKB(wkb, SRID);
  }

  /**
   * Extract SRID from EWKB bytes if the SRID flag is set. Returns 0 if no SRID is embedded.
   * Supports both little-endian (0x01) and big-endian (0x00) byte order.
   */
  private static int extractSRIDFromEWKB(byte[] wkb) {
    if (wkb == null || wkb.length < 5) return 0;
    boolean littleEndian = (wkb[0] == 0x01);
    int typeInt;
    if (littleEndian) {
      typeInt =
          (wkb[1] & 0xFF)
              | ((wkb[2] & 0xFF) << 8)
              | ((wkb[3] & 0xFF) << 16)
              | ((wkb[4] & 0xFF) << 24);
    } else {
      typeInt =
          ((wkb[1] & 0xFF) << 24)
              | ((wkb[2] & 0xFF) << 16)
              | ((wkb[3] & 0xFF) << 8)
              | (wkb[4] & 0xFF);
    }
    boolean hasSRID = (typeInt & 0x20000000) != 0;
    if (!hasSRID || wkb.length < 9) return 0;
    if (littleEndian) {
      return (wkb[5] & 0xFF)
          | ((wkb[6] & 0xFF) << 8)
          | ((wkb[7] & 0xFF) << 16)
          | ((wkb[8] & 0xFF) << 24);
    } else {
      return ((wkb[5] & 0xFF) << 24)
          | ((wkb[6] & 0xFF) << 16)
          | ((wkb[7] & 0xFF) << 8)
          | (wkb[8] & 0xFF);
    }
  }

  public static Geography geogFromWKT(String wkt, int srid) throws ParseException {
    try {
      // Keep WKB as the structural source of truth. The S2 view is built lazily for spherical
      // operations and may canonicalize degenerate edges without changing stored coordinates.
      GeometryFactory factory = new GeometryFactory(new PrecisionModel(), srid);
      Geometry geometry;
      try {
        geometry = new WKTReader(factory).read(wkt);
      } catch (IllegalArgumentException e) {
        // JTS rejects the two-point ring of FULL_SPHERE_WKT. Accept that ring only.
        WKTReader paddingReader = new WKTReader(factory);
        paddingReader.setFixStructure(true);
        if (!isFullSphere(paddingReader.read(wkt))) throw e;
        return fullSphere(srid);
      }
      return WKBGeography.fromJTS(geometry);
    } catch (ParseException e) {
      String message = e.getMessage();
      if (message != null) {
        message = message.replace("Unknown geometry type", "Unknown geography type");
      }
      throw new ParseException(message, e);
    }
  }

  public static Geography geogFromEWKT(String ewkt) throws ParseException {
    if (ewkt == null) {
      return null;
    }
    int SRID = 0;
    String wkt = ewkt;

    int index = ewkt.indexOf("SRID=");
    if (index != -1) {
      int semicolonIndex = ewkt.indexOf(';', index);
      if (semicolonIndex != -1) {
        SRID = Integer.parseInt(ewkt.substring(index + 5, semicolonIndex));
        wkt = ewkt.substring(semicolonIndex + 1);
      } else {
        throw new ParseException("Invalid EWKT string");
      }
    }
    return geogFromWKT(wkt, SRID);
  }

  public static Geography geogCollFromText(String wkt, int srid) throws ParseException {
    if (wkt == null || !wkt.startsWith("GEOMETRYCOLLECTION")) {
      return null;
    }
    return geogFromWKT(wkt, srid);
  }

  public static Geography geogFromGeoHash(String geoHash, Integer precision) {
    try {
      return GeoHashDecoder.decodeGeog(geoHash, precision);
    } catch (GeoHashDecoder.InvalidGeoHashException e) {
      return null;
    } catch (IOException e) {
      throw new RuntimeException(e);
    }
  }

  public static Geometry geogToGeometry(Geography geography) {
    if (geography == null) return null;
    if (geography instanceof WKBGeography) {
      return ((WKBGeography) geography).getJTSGeometry();
    }
    GeometryFactory geometryFactory =
        new GeometryFactory(new PrecisionModel(), geography.getSRID());
    return geogToGeometry(geography, geometryFactory);
  }

  public static Geometry geogToGeometry(Geography geography, GeometryFactory geometryFactory) {
    if (geography == null) return null;
    if (geography instanceof WKBGeography) {
      return ((WKBGeography) geography).getJTSGeometry();
    }
    Geography.GeographyKind kind = Geography.GeographyKind.fromKind(geography.getKind());
    switch (kind) {
      case SINGLEPOINT:
      case POINT:
        return pointToGeom(geography, geometryFactory);
      case SINGLEPOLYLINE:
      case POLYLINE:
        return polylineToGeom(geography, geometryFactory);
      case POLYGON:
      case MULTIPOLYGON:
        return polygonToGeom(geography, geometryFactory);
      case GEOGRAPHY_COLLECTION:
        return collectionToGeom(geography, geometryFactory);
      default:
        throw new IllegalArgumentException("Unsupported Geography type: " + kind);
    }
  }

  // POINT/SINGLEPOINT
  private static Geometry pointToGeom(Geography g, GeometryFactory gf) {
    if (g instanceof SinglePointGeography) {
      S2Point p = ((SinglePointGeography) g).getPoints().get(0);
      S2LatLng ll = S2LatLng.fromPoint(p);
      return gf.createPoint(new Coordinate(ll.lngDegrees(), ll.latDegrees()));
    } else if (g instanceof PointGeography) {
      List<S2Point> pts = ((PointGeography) g).getPoints();
      Coordinate[] cs = new Coordinate[pts.size()];
      for (int i = 0; i < pts.size(); i++) {
        S2LatLng ll = S2LatLng.fromPoint(pts.get(i));
        cs[i] = new Coordinate(ll.lngDegrees(), ll.latDegrees());
      }
      return gf.createMultiPointFromCoords(cs);
    }
    return null;
  }

  // POLYLINE/SINGLEPOLYLINE
  private static Geometry polylineToGeom(Geography g, GeometryFactory gf) {
    if (g instanceof SinglePolylineGeography) {
      S2Polyline line = ((SinglePolylineGeography) g).getPolylines().get(0);
      int n = line.numVertices();
      Coordinate[] cs = new Coordinate[n];
      for (int k = 0; k < n; k++) {
        S2LatLng ll = S2LatLng.fromPoint(line.vertex(k));
        cs[k] = new Coordinate(ll.lngDegrees(), ll.latDegrees());
      }
      return gf.createLineString(cs);
    } else if (g instanceof PolylineGeography) {
      List<S2Polyline> lines = ((PolylineGeography) g).getPolylines();
      LineString[] lss = new LineString[lines.size()];
      for (int i = 0; i < lines.size(); i++) {
        S2Polyline pl = lines.get(i);
        int n = pl.numVertices();
        Coordinate[] cs = new Coordinate[n];
        for (int k = 0; k < n; k++) {
          S2LatLng ll = S2LatLng.fromPoint(pl.vertex(k));
          cs[k] = new Coordinate(ll.lngDegrees(), ll.latDegrees());
        }
        lss[i] = gf.createLineString(cs);
      }
      return gf.createMultiLineString(lss);
    }
    return null;
  }

  // POLYGON / MULTIPOLYGON
  private static Geometry polygonToGeom(Geography g, GeometryFactory gf) {
    if (g instanceof PolygonGeography) {
      S2Polygon s2p = ((PolygonGeography) g).polygon;
      return s2PolygonToGeometry(s2p, gf, Constructors::toCoordinate);
    } else if (g instanceof MultiPolygonGeography) {
      List<Geography> parts = ((MultiPolygonGeography) g).getFeatures();
      Polygon[] polys = new Polygon[parts.size()];
      for (int i = 0; i < parts.size(); i++) {
        polys[i] =
            (Polygon)
                s2PolygonToGeometry(
                    ((PolygonGeography) parts.get(i)).polygon, gf, Constructors::toCoordinate);
      }
      return gf.createMultiPolygon(polys);
    }
    return null;
  }

  static Geometry s2PolygonToGeometry(
      S2Polygon s2Polygon, GeometryFactory gf, Function<S2Point, Coordinate> coordinateFactory) {
    List<S2Loop> loops = s2Polygon.getLoops();
    if (loops == null || loops.isEmpty()) return gf.createPolygon();

    List<LinearRing> shells = new ArrayList<>();
    List<List<LinearRing>> holesPerShell = new ArrayList<>();

    // Stack of current ancestor shells: each frame = {shellIndex, depth}
    //    depth 0: Shell A
    //          depth 1: Hole H1  (a lake in A)
    //          depth 2: Shell S2 (an island in that lake A)
    //                depth 3: Hole H3 (a pond on that island)
    //    depth 0: Shell B     (disjoint area)
    //          depth 1: Hole H2   (a lake in B)
    List<int[]> shellStack = new ArrayList<>();

    for (S2Loop L : loops) {
      int n = L.numVertices();
      if (n < 3) continue;

      // Build & close ring once (x=lng, y=lat)
      Coordinate[] cs = new Coordinate[n + 1];
      for (int i = 0; i < n; i++) {
        cs[i] = coordinateFactory.apply(L.vertex(i));
      }
      cs[n] = cs[0];

      // Guard against degenerate collapse
      if (cs.length < 4 || cs[0].equals2D(cs[1]) || cs[1].equals2D(cs[2])) continue;

      LinearRing ring = gf.createLinearRing(cs);

      boolean isShell = (L.depth() & 1) == 0;
      int depth = L.depth();

      // Unwind ancestors until parent depth < current depth
      while (!shellStack.isEmpty() && shellStack.get(shellStack.size() - 1)[1] >= depth) {
        shellStack.remove(shellStack.size() - 1);
      }

      if (isShell) {
        // New shell => new polygon component
        shells.add(ring);
        holesPerShell.add(new ArrayList<>());
        shellStack.add(new int[] {shells.size() - 1, depth});
      } else {
        ring = ensureOrientation(ring, /*wantCCW=*/ false, gf);
        // Attach hole to nearest even-depth ancestor shell
        if (!shellStack.isEmpty()) {
          int[] shellContainer = shellStack.get(shellStack.size() - 1);
          holesPerShell.get(shellContainer[0]).add(ring);
        }
        // If no ancestor shell (invalid structure), ignore the hole.
      }
    }

    if (shells.isEmpty()) return gf.createPolygon();
    if (shells.size() == 1) {
      Polygon polygon =
          gf.createPolygon(shells.get(0), holesPerShell.get(0).toArray(new LinearRing[0]));
      return polygon;
    }
    Polygon[] polys = new Polygon[shells.size()];
    for (int i = 0; i < shells.size(); i++) {
      polys[i] = gf.createPolygon(shells.get(i), holesPerShell.get(i).toArray(new LinearRing[0]));
    }
    return gf.createMultiPolygon(polys);
  }

  private static Coordinate toCoordinate(S2Point point) {
    S2LatLng latLng = S2LatLng.fromPoint(point).normalized();
    return new Coordinate(latLng.lngDegrees(), latLng.latDegrees());
  }

  private static LinearRing ensureOrientation(
      LinearRing ring, boolean wantCCW, GeometryFactory gf) {
    boolean isCCW = org.locationtech.jts.algorithm.Orientation.isCCW(ring.getCoordinates());
    // If the actual orientation doesn't match the desired orientation, fix it.
    if (isCCW != wantCCW) {
      Coordinate[] cs = CoordinateArrays.copyDeep(ring.getCoordinates());
      CoordinateArrays.reverse(cs);
      return gf.createLinearRing(cs);
    }
    // Otherwise, the ring is already correctly oriented, so return it as is.
    return ring;
  }

  // COLLECTION
  private static Geometry collectionToGeom(Geography g, GeometryFactory gf) {
    List<Geography> parts = ((GeographyCollection) g).getFeatures();
    Geometry[] gs = new Geometry[parts.size()];
    for (int i = 0; i < parts.size(); i++) {
      gs[i] = geogToGeometry(parts.get(i));
    }
    return gf.createGeometryCollection(gs);
  }

  public static Geography geomToGeography(Geometry geom) {
    if (geom == null) {
      return null;
    }
    // Keep the input WKB as the structural source of truth. S2 is derived lazily when a spherical
    // operation needs it; converting through S2 here would alter coordinates, collapse repeated
    // vertices, and fail to serialize empty polygons.
    return WKBGeography.fromJTS(geom);
  }

  /**
   * Convert a JTS Geometry to an S2 Geography by building S2 shapes directly. This is used
   * internally when S2 objects are needed (e.g., for predicate operations).
   */
  static Geography geomToS2Geography(Geometry geom) {
    return geomToS2Geography(geom, false);
  }

  /**
   * Convert a JTS Geometry to an S2 Geography by building S2 shapes directly.
   *
   * @param geom the geometry, in longitude and latitude
   * @param oriented whether a polygon is the side its rings are drawn around: what is on the left
   *     of a shell that runs counterclockwise and of a hole that runs clockwise. Such a polygon can
   *     be larger than half the globe. Without it every ring is turned to its smaller side,
   *     whichever way it is drawn.
   * @return the geography
   */
  public static Geography geomToS2Geography(Geometry geom, boolean oriented) {
    if (geom == null) {
      return null;
    }
    Geography geography;
    if (geom instanceof Point) {
      geography = pointToGeog((Point) geom);
    } else if (geom instanceof MultiPoint) {
      geography = mPointToGeog((MultiPoint) geom);
    } else if (geom instanceof LineString) {
      geography = lineToGeog((LineString) geom);
    } else if (geom instanceof MultiLineString) {
      geography = mLineToGeog((MultiLineString) geom);
    } else if (geom instanceof Polygon) {
      geography = polyToGeog((Polygon) geom, oriented);
    } else if (geom instanceof MultiPolygon) {
      geography = mPolyToGeog((MultiPolygon) geom, oriented);
    } else if (geom instanceof GeometryCollection) {
      geography = geomCollToGeog((GeometryCollection) geom, oriented);
    } else {
      throw new UnsupportedOperationException(
          "Geometry type is not supported: " + geom.getClass().getSimpleName());
    }
    geography.setSRID(geom.getSRID());
    return geography;
  }

  private static Geography pointToGeog(Point geom) throws IllegalArgumentException {
    Coordinate[] pts = geom.getCoordinates();
    if (pts.length == 0 || Double.isNaN(pts[0].x) || Double.isNaN(pts[0].y)) {
      return new SinglePointGeography(); // Return empty geography
    }
    double lon = pts[0].x;
    double lat = pts[0].y;

    // Just create the point directly. No builder needed.
    S2Point s2Point = S2LatLng.fromDegrees(lat, lon).toPoint();
    return new SinglePointGeography(s2Point);
  }

  private static Geography mPointToGeog(MultiPoint geom) throws IllegalArgumentException {
    Coordinate[] pts = geom.getCoordinates();
    List<S2Point> points = toS2Points(pts);
    // Build via S2Builder + S2PointVectorLayer
    S2Builder builder = new S2Builder.Builder().build();
    S2PointVectorLayer layer = new S2PointVectorLayer();
    builder.startLayer(layer);
    // must call build() before reading out the points
    for (S2Point pt : points) {
      builder.addPoint(pt);
    }
    S2Error error = new S2Error();
    if (!builder.build(error)) {
      throw new IllegalArgumentException("Failed to build S2 point layer: " + error.text());
    }
    return new PointGeography(layer.getPointVector());
  }

  private static Geography lineToGeog(LineString geom) throws IllegalArgumentException {
    // Build S2 points
    List<S2Point> pts = toS2Points(geom.getCoordinates());
    if (pts.size() < 2) {
      // empty or degenerate → empty single polyline
      return new SinglePolylineGeography();
    }

    S2Builder builder = new S2Builder.Builder().build();
    S2PolylineLayer layer = new S2PolylineLayer();
    builder.startLayer(layer);
    builder.addPolyline(new S2Polyline(pts));

    S2Error error = new S2Error();
    if (!builder.build(error)) {
      throw new IllegalArgumentException("Failed to build S2 polyline: " + error.text());
    }
    S2Polyline s2poly = layer.getPolyline();
    return new SinglePolylineGeography(s2poly);
  }

  private static Geography mLineToGeog(MultiLineString geom) throws IllegalArgumentException {
    S2Builder builder = new S2Builder.Builder().build();
    S2PolylineVectorLayer.Options opts =
        new S2PolylineVectorLayer.Options()
            .setDuplicateEdges(
                S2Builder.GraphOptions.DuplicateEdges.MERGE); // reject duplicate segments
    S2PolylineVectorLayer vectorLayer = new S2PolylineVectorLayer(opts);
    builder.startLayer(vectorLayer);
    for (int i = 0; i < geom.getNumGeometries(); i++) {
      LineString ls = (LineString) geom.getGeometryN(i);
      List<S2Point> pts = toS2Points(ls.getCoordinates());
      if (pts.size() >= 2) {
        builder.addPolyline(new S2Polyline(pts));
      }
      // Empty/degenerate parts are skipped
    }
    S2Error error = new S2Error();
    if (!builder.build(error)) {
      throw new IllegalArgumentException("Failed to build S2 polyline: " + error.text());
    }
    return new PolylineGeography(vectorLayer.getPolylines());
  }

  private static Geography polyToGeog(Polygon geom, boolean oriented)
      throws IllegalArgumentException {
    // Construct S2 polygon (parity handles holes automatically)
    S2Polygon s2poly = toS2Polygon(geom, oriented);
    return new PolygonGeography(s2poly);
  }

  private static Geography mPolyToGeog(MultiPolygon geom, boolean oriented)
      throws IllegalArgumentException {
    final List<S2Polygon> polys = new ArrayList<>();
    for (int i = 0; i < geom.getNumGeometries(); i++) {
      Polygon p = (Polygon) geom.getGeometryN(i);
      S2Polygon s2 = toS2Polygon(p, oriented);
      if (s2 != null && !s2.isEmpty()) polys.add(s2);
    }

    return new MultiPolygonGeography(
        Geography.GeographyKind.MULTIPOLYGON, Collections.unmodifiableList(polys));
  }

  private static Geography geomCollToGeog(GeometryCollection geom, boolean oriented) {
    List<Geography> features = new ArrayList<>();
    for (int i = 0; i < geom.getNumGeometries(); i++) {
      Geometry g = geom.getGeometryN(i);
      Geography sub = geomToS2Geography(g, oriented);
      if (sub != null) features.add(sub);
    }
    return new GeographyCollection(features);
  }

  /** Convert JTS coordinates to S2 points; drops NaNs and consecutive duplicates. */
  private static List<S2Point> toS2Points(Coordinate[] coords) throws IllegalArgumentException {
    List<S2Point> points = new ArrayList<>(coords.length);
    for (int i = 0; i < coords.length; i++) {
      double lon = coords[i].x;
      double lat = coords[i].y;
      // 1. Check for and drop NaNs.
      if (Double.isNaN(lat) || Double.isNaN(lon)) {
        continue;
      }
      S2Point s2Point = S2LatLng.fromDegrees(lat, lon).toPoint();
      // 2. Check for and drop consecutive duplicates.
      if (!points.isEmpty() && points.get(points.size() - 1).equals(s2Point)) {
        continue;
      }
      points.add(s2Point);
    }
    return points;
  }

  /**
   * Convert a JTS LinearRing to an S2Loop. Returns null if < 3 distinct vertices.
   *
   * @param normalize whether the loop is turned to the smaller of its two sides. Without it the
   *     loop keeps the side on the left of the ring as it is drawn.
   */
  private static S2Loop toS2Loop(LinearRing ring, boolean normalize)
      throws IllegalArgumentException {
    Coordinate[] coords = ring.getCoordinates();
    if (coords == null || coords.length < 4) { // JTS rings usually have first==last
      return null;
    }

    List<S2Point> pts = toS2Points(coords);

    if (pts.size() < 3) return null;
    if (pts.get(0).equals(pts.get(pts.size() - 1))) {
      pts.remove(pts.size() - 1); // Remove duplicate closing point if it exists
    }

    S2Loop loop = new S2Loop(pts);
    if (normalize) {
      loop.normalize(); // ensure area <= 2π; orientation consistent for S2
    }
    return loop;
  }

  private static S2Polygon toS2Polygon(Polygon poly, boolean oriented)
      throws IllegalArgumentException {
    List<S2Loop> loops = new ArrayList<>();
    S2Loop shell = toS2Loop((LinearRing) poly.getExteriorRing(), !oriented);
    if (shell != null) loops.add(shell);
    for (int i = 0; i < poly.getNumInteriorRing(); i++) {
      S2Loop hole = toS2Loop((LinearRing) poly.getInteriorRingN(i), !oriented);
      if (hole != null) loops.add(hole);
    }
    if (loops.isEmpty()) return null;
    if (oriented && loops.size() == 1 && loops.get(0).isValid()) {
      // One ring that is a loop as it stands is the polygon: the builder would make the same of
      // it. Any other ring goes through the builder.
      return new S2Polygon(loops.get(0));
    }
    // Now feed those loops into S2Builder + S2PolygonLayer:
    S2Builder builder = new S2Builder.Builder().build();
    S2PolygonLayer polyLayer = new S2PolygonLayer();
    builder.startLayer(polyLayer);
    // add shell + holes
    for (S2Loop loop : loops) {
      builder.addLoop(loop);
    }
    // build
    S2Error error = new S2Error();
    if (!builder.build(error)) {
      throw new IllegalArgumentException("S2Builder failed: " + error.text());
    }

    // extract the stitched polygon
    return polyLayer.getPolygon(); // even–odd handles holes
  }
}
