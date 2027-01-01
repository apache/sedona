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
package org.apache.sedona.sql.utils;

import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.nio.ByteOrder;
import org.datasyslab.jts.geom.impl.DeclaredCoordinateSequence;
import org.datasyslab.jts.geom.impl.DeclaredCoordinateSequenceFactory;
import org.locationtech.jts.geom.Coordinate;
import org.locationtech.jts.geom.CoordinateSequence;
import org.locationtech.jts.geom.Geometry;
import org.locationtech.jts.geom.GeometryCollection;
import org.locationtech.jts.geom.GeometryFactory;
import org.locationtech.jts.geom.LineString;
import org.locationtech.jts.geom.LinearRing;
import org.locationtech.jts.geom.MultiLineString;
import org.locationtech.jts.geom.MultiPoint;
import org.locationtech.jts.geom.MultiPolygon;
import org.locationtech.jts.geom.Point;
import org.locationtech.jts.geom.Polygon;
import org.locationtech.jts.geom.PrecisionModel;

/**
 * Writes and reads the SQL geometry payload: a little-endian SRID followed by little-endian ISO
 * WKB.
 *
 * <p>{@link #write} produces the bytes of the patched JTS {@code WKBWriter} (output dimension 4,
 * little-endian, coordinate dimensions preserved) followed by {@code
 * PublicWkbHeaderAdapter.toIsoWkb}, writing them once into an array of the exact size instead of
 * through a stream, a header rewrite and copies. {@link #readCanonical} reads the payloads that
 * method writes for geometries with no empty parts, returning what the JTS {@code WKBReader}
 * returns for them, and returns null for any other input.
 */
public final class GeometryWkbCodec {
  private static final VarHandle INT =
      MethodHandles.byteArrayViewVarHandle(int[].class, ByteOrder.LITTLE_ENDIAN);
  private static final VarHandle LONG =
      MethodHandles.byteArrayViewVarHandle(long[].class, ByteOrder.LITTLE_ENDIAN);
  private static final VarHandle DOUBLE =
      MethodHandles.byteArrayViewVarHandle(double[].class, ByteOrder.LITTLE_ENDIAN);

  // Coordinate layouts as bit sets: the ISO type code is the base type plus 1000 times the layout.
  private static final int Z = 1;
  private static final int M = 2;
  private static final int ZM = Z | M;

  private static final int GEOMETRY_COLLECTION = 7;

  // The smallest member a collection read here can have: an XY point.
  private static final int MIN_MEMBER_BYTES = 5 + 16;

  // Collections nested deeper than this are left to the JTS reader.
  private static final int MAX_DEPTH = 64;

  private GeometryWkbCodec() {}

  /**
   * Returns the SRID-prefixed ISO WKB of a geometry. The caller checks the coordinate layout first;
   * this method writes what the JTS writer would write for any geometry.
   */
  public static byte[] write(Geometry geometry) {
    int layout = layout(geometry, 0);
    byte[] out = new byte[Math.toIntExact(Integer.BYTES + size(geometry, layout))];
    INT.set(out, 0, geometry.getSRID());
    new Writer(out).write(geometry, layout);
    return out;
  }

  /**
   * Reads a payload that {@link #write} wrote for a geometry with no empty parts, returning the
   * geometry the JTS {@code WKBReader} returns for it. Returns null for any other input: another
   * byte order, EWKB flags, empty parts, lines and rings that reader extends, or malformed or
   * truncated values. The caller reads those with the JTS reader.
   */
  public static Geometry readCanonical(byte[] value) {
    if (value.length < Integer.BYTES + 5) return null;
    // Like the JTS reader, ignores bytes after the geometry.
    return new Reader(value).read(0);
  }

  // Which of Z and M the JTS writer outputs: the union over the geometry's sequences. Declared and
  // measured sequences contribute the ordinates they declare; any other sequence contributes Z
  // when one of its Z values is not NaN.
  private static int layout(Geometry geometry, int found) {
    if (found == ZM) return found;
    if (geometry instanceof Point) {
      return layout(((Point) geometry).getCoordinateSequence(), found);
    }
    if (geometry instanceof LineString) {
      return layout(((LineString) geometry).getCoordinateSequence(), found);
    }
    if (geometry instanceof Polygon) {
      Polygon polygon = (Polygon) geometry;
      found = layout(polygon.getExteriorRing().getCoordinateSequence(), found);
      for (int i = 0; i < polygon.getNumInteriorRing(); i++) {
        found = layout(polygon.getInteriorRingN(i).getCoordinateSequence(), found);
      }
      return found;
    }
    for (int i = 0; i < geometry.getNumGeometries(); i++) {
      found = layout(geometry.getGeometryN(i), found);
    }
    return found;
  }

  private static int layout(CoordinateSequence sequence, int found) {
    if (sequence instanceof DeclaredCoordinateSequence || sequence.getMeasures() > 0) {
      if (sequence.hasZ()) found |= Z;
      if (sequence.hasM()) found |= M;
      return found;
    }
    if (!sequence.hasZ() || (found & Z) != 0) return found;
    for (int i = 0; i < sequence.size(); i++) {
      if (!Double.isNaN(sequence.getZ(i))) return found | Z;
    }
    return found;
  }

  private static int dimensions(int layout) {
    return 2 + (layout & Z) + (layout >> 1);
  }

  private static int collectionType(Geometry collection) {
    if (collection instanceof MultiPoint) return 4;
    if (collection instanceof MultiLineString) return 5;
    if (collection instanceof MultiPolygon) return 6;
    return GEOMETRY_COLLECTION;
  }

  // Multipart members share their parent's layout; general collection members have their own.
  private static int memberLayout(int collectionType, Geometry member, int layout) {
    return collectionType == GEOMETRY_COLLECTION ? layout(member, 0) : layout;
  }

  private static long size(Geometry geometry, int layout) {
    long coordinateBytes = 8L * dimensions(layout);
    if (geometry instanceof Point) {
      // An empty point is written as one coordinate of NaN.
      int n = ((Point) geometry).getCoordinateSequence().size();
      return 5 + coordinateBytes * Math.max(n, 1);
    }
    if (geometry instanceof LineString) {
      return 9 + coordinateBytes * ((LineString) geometry).getCoordinateSequence().size();
    }
    if (geometry instanceof Polygon) {
      Polygon polygon = (Polygon) geometry;
      if (polygon.isEmpty()) return 9;
      long size = 13 + coordinateBytes * polygon.getExteriorRing().getCoordinateSequence().size();
      for (int i = 0; i < polygon.getNumInteriorRing(); i++) {
        size += 4 + coordinateBytes * polygon.getInteriorRingN(i).getCoordinateSequence().size();
      }
      return size;
    }
    if (!(geometry instanceof GeometryCollection)) {
      throw new IllegalArgumentException("Unknown geometry type: " + geometry.getGeometryType());
    }
    int type = collectionType(geometry);
    long size = 9;
    for (int i = 0; i < geometry.getNumGeometries(); i++) {
      Geometry member = geometry.getGeometryN(i);
      size += size(member, memberLayout(type, member, layout));
    }
    return size;
  }

  private static final class Writer {
    private final byte[] out;
    private int pos = Integer.BYTES;

    Writer(byte[] out) {
      this.out = out;
    }

    void write(Geometry geometry, int layout) {
      if (geometry instanceof Point) {
        header(1, layout);
        CoordinateSequence sequence = ((Point) geometry).getCoordinateSequence();
        if (sequence.size() == 0) {
          for (int i = 0; i < dimensions(layout); i++) putDouble(Double.NaN);
        } else {
          coordinates(sequence, layout);
        }
      } else if (geometry instanceof LineString) {
        header(2, layout);
        sizedCoordinates(((LineString) geometry).getCoordinateSequence(), layout);
      } else if (geometry instanceof Polygon) {
        Polygon polygon = (Polygon) geometry;
        header(3, layout);
        if (polygon.isEmpty()) {
          putInt(0);
          return;
        }
        putInt(polygon.getNumInteriorRing() + 1);
        sizedCoordinates(polygon.getExteriorRing().getCoordinateSequence(), layout);
        for (int i = 0; i < polygon.getNumInteriorRing(); i++) {
          sizedCoordinates(polygon.getInteriorRingN(i).getCoordinateSequence(), layout);
        }
      } else {
        int type = collectionType(geometry);
        header(type, layout);
        putInt(geometry.getNumGeometries());
        for (int i = 0; i < geometry.getNumGeometries(); i++) {
          Geometry member = geometry.getGeometryN(i);
          write(member, memberLayout(type, member, layout));
        }
      }
    }

    private void header(int type, int layout) {
      out[pos] = 1; // little-endian
      INT.set(out, pos + 1, type + 1000 * layout);
      pos += 5;
    }

    private void putInt(int value) {
      INT.set(out, pos, value);
      pos += 4;
    }

    // Doubles go through Double.doubleToLongBits, as in the JTS writer, which gives every NaN the
    // same bits. coordinates() writes them the same way.
    private void putDouble(double value) {
      LONG.set(out, pos, Double.doubleToLongBits(value));
      pos += 8;
    }

    private void sizedCoordinates(CoordinateSequence sequence, int layout) {
      putInt(sequence.size());
      coordinates(sequence, layout);
    }

    private void coordinates(CoordinateSequence sequence, int layout) {
      // Written inline rather than through putDouble, with the position in a local.
      boolean z = (layout & Z) != 0;
      boolean m = (layout & M) != 0;
      byte[] out = this.out;
      int p = pos;
      int n = sequence.size();
      for (int i = 0; i < n; i++) {
        LONG.set(out, p, Double.doubleToLongBits(sequence.getX(i)));
        LONG.set(out, p + 8, Double.doubleToLongBits(sequence.getY(i)));
        p += 16;
        if (z) {
          LONG.set(out, p, Double.doubleToLongBits(sequence.getZ(i)));
          p += 8;
        }
        if (m) {
          LONG.set(out, p, Double.doubleToLongBits(sequence.getM(i)));
          p += 8;
        }
      }
      pos = p;
    }
  }

  private static final class Reader {
    private final byte[] in;
    private final GeometryFactory factory;
    private int pos = Integer.BYTES;

    Reader(byte[] in) {
      this.in = in;
      // The factory WKBReader.forDeclaredDimensions(srid) reads with.
      this.factory =
          new GeometryFactory(
              new PrecisionModel(),
              (int) INT.get(in, 0),
              DeclaredCoordinateSequenceFactory.instance());
    }

    private int remaining() {
      return in.length - pos;
    }

    // A count, or -1 when fewer than four bytes remain.
    private int count() {
      if (remaining() < 4) return -1;
      int n = (int) INT.get(in, pos);
      pos += 4;
      return n;
    }

    Geometry read(int depth) {
      if (depth > MAX_DEPTH || remaining() < 5 || in[pos] != 1) return null;
      int code = (int) INT.get(in, pos + 1);
      pos += 5;
      int type = code % 1000;
      int layout = code / 1000;
      if (code < 1 || layout > ZM || type < 1 || type > GEOMETRY_COLLECTION) return null;
      switch (type) {
        case 1:
          return point(layout);
        case 2:
          {
            // The JTS reader extends one-point lines; it reads lines without points as empty.
            DeclaredCoordinateSequence sequence = sequence(count(), layout, 2);
            return sequence == null ? null : factory.createLineString(sequence);
          }
        case 3:
          return polygon(layout);
        default:
          return collection(type, depth);
      }
    }

    // n coordinates, or null when n is below min or the bytes are not there.
    private DeclaredCoordinateSequence sequence(int n, int layout, int min) {
      int dimension = dimensions(layout);
      if (n < min || (long) n * dimension * 8 > remaining()) return null;
      DeclaredCoordinateSequence sequence =
          new DeclaredCoordinateSequence(n, dimension, layout >> 1);
      byte[] in = this.in;
      int p = pos;
      for (int i = 0; i < n; i++) {
        // What sequence.setOrdinate(i, j, value), which the JTS reader calls, does: X and Y are
        // fields of the sequence's own coordinate, and the coordinate sets any other ordinate.
        Coordinate coordinate = sequence.getCoordinate(i);
        coordinate.x = (double) DOUBLE.get(in, p);
        coordinate.y = (double) DOUBLE.get(in, p + 8);
        p += 16;
        for (int j = 2; j < dimension; j++) {
          coordinate.setOrdinate(j, (double) DOUBLE.get(in, p));
          p += 8;
        }
      }
      pos = p;
      return sequence;
    }

    private Point point(int layout) {
      DeclaredCoordinateSequence sequence = sequence(1, layout, 1);
      // The JTS reader reads a point whose X and Y are NaN as empty.
      if (sequence == null || (Double.isNaN(sequence.getX(0)) && Double.isNaN(sequence.getY(0)))) {
        return null;
      }
      return factory.createPoint(sequence);
    }

    private Polygon polygon(int layout) {
      int rings = count();
      // Every ring starts with a four-byte count.
      if (rings < 1 || rings > remaining() / 4) return null;
      LinearRing shell = ring(layout);
      if (shell == null) return null;
      LinearRing[] holes = new LinearRing[rings - 1];
      for (int i = 0; i < holes.length; i++) {
        holes[i] = ring(layout);
        if (holes[i] == null) return null;
      }
      return factory.createPolygon(shell, holes);
    }

    private LinearRing ring(int layout) {
      DeclaredCoordinateSequence sequence = sequence(count(), layout, 4);
      if (sequence == null) return null;
      // The JTS reader closes rings that CoordinateSequences.isRing rejects.
      int last = sequence.size() - 1;
      if (sequence.getOrdinate(0, CoordinateSequence.X)
              != sequence.getOrdinate(last, CoordinateSequence.X)
          || sequence.getOrdinate(0, CoordinateSequence.Y)
              != sequence.getOrdinate(last, CoordinateSequence.Y)) {
        return null;
      }
      return factory.createLinearRing(sequence);
    }

    private static boolean fits(int type, Geometry member) {
      switch (type) {
        case 4:
          return member instanceof Point;
        case 5:
          return member instanceof LineString;
        case 6:
          return member instanceof Polygon;
        default:
          return true;
      }
    }

    private Geometry collection(int type, int depth) {
      int n = count();
      if (n < 1 || n > remaining() / MIN_MEMBER_BYTES) return null;
      Geometry[] members;
      switch (type) {
        case 4:
          members = new Point[n];
          break;
        case 5:
          members = new LineString[n];
          break;
        case 6:
          members = new Polygon[n];
          break;
        default:
          members = new Geometry[n];
      }
      for (int i = 0; i < n; i++) {
        Geometry member = read(depth + 1);
        // The JTS reader rejects multipart members of another type.
        if (member == null || !fits(type, member)) {
          return null;
        }
        members[i] = member;
      }
      switch (type) {
        case 4:
          return factory.createMultiPoint((Point[]) members);
        case 5:
          return factory.createMultiLineString((LineString[]) members);
        case 6:
          return factory.createMultiPolygon((Polygon[]) members);
        default:
          return factory.createGeometryCollection(members);
      }
    }
  }
}
