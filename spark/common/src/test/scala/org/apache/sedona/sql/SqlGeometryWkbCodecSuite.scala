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
package org.apache.sedona.sql

import java.nio.{ByteBuffer, ByteOrder}
import java.util.Arrays

import scala.util.{Failure, Random, Success, Try}

import org.apache.sedona.common.geometrySerde.{GeometrySerializer => LayoutPolicy}
import org.apache.sedona.sql.utils.{GeometrySerializer, GeometryWkbCodec}
import org.apache.spark.sql.sedona_sql.types.PublicWkbHeaderAdapter
import org.datasyslab.jts.geom.impl.{DeclaredCoordinateSequence, DeclaredCoordinateSequenceFactory}
import org.datasyslab.jts.io.{WKBReader, WKBWriter, WKTReader}
import org.locationtech.jts.geom._
import org.locationtech.jts.geom.impl.{CoordinateArraySequence, CoordinateArraySequenceFactory, PackedCoordinateSequenceFactory}
import org.locationtech.jts.io.{ByteOrderValues, ParseException}
import org.scalatest.funsuite.AnyFunSuite

/**
 * Compares the SQL geometry serializer with the patched JTS WKB writer and reader it replaced
 * (kept below as the reference): the same bytes for every geometry, and the same geometry or the
 * same exception for every payload.
 */
class SqlGeometryWkbCodecSuite extends AnyFunSuite {
  import SqlGeometryWkbCodecSuite._

  private lazy val corpus = new Corpus(20261128L).geometries(4000)

  test("SQL geometry serialization writes the bytes of the JTS writer for generated geometries") {
    var written = 0
    corpus.foreach { geometry =>
      val expected = Try(referenceSerialize(geometry))
      compareOutcomes(geometry, expected, Try(GeometrySerializer.serialize(geometry)))
      expected.foreach { bytes =>
        written += 1
        assertBytes(geometry, bytes, GeometryWkbCodec.write(geometry))
      }
    }
    // Most generated geometries are valid; the rest exercise the layout errors.
    assert(written > corpus.size / 2)
  }

  test("SQL geometry deserialization matches the JTS reader for payloads and their variants") {
    val random = new Random(7L)
    var payloads = 0
    corpus.foreach { geometry =>
      Try(referenceSerialize(geometry)).foreach { bytes =>
        variants(geometry, bytes, random).foreach { payload =>
          payloads += 1
          compareDecoding(payload)
        }
      }
    }
    assert(payloads > corpus.size * 4)
  }

  test("SQL geometry fast reader handles every non-empty geometry the serializer writes") {
    var canonical = 0
    corpus.foreach { geometry =>
      Try(referenceSerialize(geometry)).foreach { bytes =>
        if (hasCanonicalShape(geometry)) {
          canonical += 1
          val decoded = GeometryWkbCodec.readCanonical(bytes)
          assert(decoded != null, s"fast reader declined ${geometry.toText}")
          assertSameGeometry(referenceDeserialize(bytes), decoded)
        }
      }
    }
    assert(canonical > corpus.size / 4)
  }

  test("SQL geometry serialization matches the JTS writer for geometries from JTS operations") {
    val declared = WKTReader.forDeclaredDimensions()
    val plain = new org.locationtech.jts.io.WKTReader()
    val texts = Seq(
      "POINT (1 2)",
      "POINT Z (1 2 3)",
      "LINESTRING (0 0, 10 10, 20 0)",
      "LINESTRING M (0 0 1, 10 10 2)",
      "POLYGON ((0 0, 10 0, 10 10, 0 10, 0 0), (2 2, 3 2, 3 3, 2 2))",
      "POLYGON Z ((0 0 1, 10 0 2, 10 10 3, 0 0 1))",
      "MULTIPOINT ((0 0), (1 1))",
      "MULTIPOLYGON (((0 0, 1 0, 1 1, 0 0)), ((5 5, 6 5, 6 6, 5 5)))",
      "GEOMETRYCOLLECTION (POINT Z (1 2 3), LINESTRING (0 0, 1 1), POLYGON EMPTY)")
    val geometries = texts.flatMap { text =>
      val inputs = Seq(declared.read(text), plain.read(text))
      inputs ++ inputs.flatMap { g =>
        Seq(
          Try(g.buffer(1.5)),
          Try(g.convexHull()),
          Try(g.getEnvelope),
          Try(g.getCentroid),
          Try(g.getBoundary),
          Try(g.union()),
          Try(g.intersection(g.getEnvelope.buffer(0.5)))).flatMap(_.toOption)
      }
    }
    geometries.foreach { geometry =>
      Seq(0, 4326, -1).foreach { srid =>
        val copy = geometry.copy()
        copy.setSRID(srid)
        val expected = Try(referenceSerialize(copy))
        compareOutcomes(copy, expected, Try(GeometrySerializer.serialize(copy)))
        expected.foreach(compareDecoding)
      }
    }
  }

  test("SQL geometry serialization writes NaN coordinates with the canonical JTS bits") {
    val factory = new GeometryFactory()
    val payloadNaN = java.lang.Double.longBitsToDouble(0x7ff80000deadbeefL)
    val negativeNaN = java.lang.Double.longBitsToDouble(0xfff8000000000000L)
    val seq = new DeclaredCoordinateSequence(1, 4, 1)
    Seq(1.0, payloadNaN, negativeNaN, payloadNaN).zipWithIndex.foreach { case (v, i) =>
      seq.setOrdinate(0, i, v)
    }
    val point = factory.createPoint(seq)
    val bytes = GeometrySerializer.serialize(point)
    assertBytes(point, referenceSerialize(point), bytes)
    val ordinates = ByteBuffer.wrap(bytes, 17, 24).order(ByteOrder.LITTLE_ENDIAN)
    (0 until 3).foreach(_ => assert(ordinates.getLong == 0x7ff8000000000000L))
  }

  test("SQL geometry fast reader takes each member layout from the member header") {
    // A MultiPoint header without Z whose members declare their own layouts, which the JTS reader
    // accepts although the serializer never writes it.
    val bytes = ByteBuffer
      .allocate(4 + 9 + 29 + 21)
      .order(ByteOrder.LITTLE_ENDIAN)
      .putInt(3857)
      .put(1.toByte)
      .putInt(4)
      .putInt(2)
      .put(1.toByte)
      .putInt(1001)
      .putDouble(1)
      .putDouble(2)
      .putDouble(3)
      .put(1.toByte)
      .putInt(1)
      .putDouble(4)
      .putDouble(5)
      .array()
    val decoded = GeometryWkbCodec.readCanonical(bytes)
    assert(decoded != null)
    assertSameGeometry(referenceDeserialize(bytes), decoded)
  }

  test("SQL geometry fast reader leaves non-canonical payloads to the JTS reader") {
    val point = WKBReader.hexToBytes("E61000000101000000000000000000F03F0000000000000040")
    val bigEndian = WKBReader.hexToBytes("E610000000000000013FF00000000000004000000000000000")
    val ewkbZ =
      WKBReader.hexToBytes("E61000000101000080000000000000F03F00000000000000400000000000000840")
    val emptyPoint = WKBReader.hexToBytes("E61000000101000000000000000000F87F000000000000F87F")
    val emptyLine = WKBReader.hexToBytes("E6100000010200000000000000")
    val unclosedRing = ByteBuffer
      .allocate(4 + 9 + 4 + 64)
      .order(ByteOrder.LITTLE_ENDIAN)
      .putInt(0)
      .put(1.toByte)
      .putInt(3)
      .putInt(1)
      .putInt(4)
      .putDouble(0)
      .putDouble(0)
      .putDouble(1)
      .putDouble(0)
      .putDouble(1)
      .putDouble(1)
      .putDouble(0)
      .putDouble(1)
      .array()
    Seq(bigEndian, ewkbZ, emptyPoint, emptyLine, unclosedRing).foreach { bytes =>
      assert(GeometryWkbCodec.readCanonical(bytes) == null)
      compareDecoding(bytes)
    }
    // Like the JTS reader, the fast reader ignores bytes after the geometry.
    Seq(point, point ++ Array[Byte](0, 0)).foreach { bytes =>
      assert(GeometryWkbCodec.readCanonical(bytes) != null)
      compareDecoding(bytes)
    }
  }

  private def compareOutcomes(
      geometry: Geometry,
      expected: Try[Array[Byte]],
      actual: Try[Array[Byte]]): Unit = (expected, actual) match {
    case (Success(e), Success(a)) => assertBytes(geometry, e, a)
    case (Failure(e), Failure(a)) => assertSameException(e, a)
    case _ => fail(s"outcomes differ for ${geometry.toText}: expected $expected, got $actual")
  }

  private def compareDecoding(payload: Array[Byte]): Unit =
    (Try(referenceDeserialize(payload)), Try(GeometrySerializer.deserialize(payload))) match {
      case (Success(e), Success(a)) => assertSameGeometry(e, a)
      case (Failure(e), Failure(a)) => assertSameException(e, a)
      case (e, a) => fail(s"outcomes differ for ${hex(payload)}: expected $e, got $a")
    }

  private def assertBytes(geometry: Geometry, expected: Array[Byte], actual: Array[Byte]): Unit =
    assert(
      Arrays.equals(expected, actual),
      s"bytes differ for ${geometry.toText}: expected ${hex(expected)}, got ${hex(actual)}")

  private def assertSameException(expected: Throwable, actual: Throwable): Unit = {
    assert(expected.getClass == actual.getClass, s"expected $expected, got $actual")
    assert(expected.getMessage == actual.getMessage, s"expected $expected, got $actual")
    assert(
      Option(expected.getCause).map(c => (c.getClass, c.getMessage)) ==
        Option(actual.getCause).map(c => (c.getClass, c.getMessage)))
  }
}

object SqlGeometryWkbCodecSuite {

  // The serializer as it was before the direct codec: patched JTS writer, then the ISO adapter.
  def referenceSerialize(geometry: Geometry): Array[Byte] = {
    referenceValidate(geometry)
    referenceWrite(geometry, ByteOrderValues.LITTLE_ENDIAN, iso = true)
  }

  def referenceWrite(geometry: Geometry, byteOrder: Int, iso: Boolean): Array[Byte] = {
    val writer = new WKBWriter(4, byteOrder, false)
    writer.setPreserveCoordinateDimensions(true)
    val written = writer.write(geometry)
    val wkb = if (iso) PublicWkbHeaderAdapter.toIsoWkb(written) else written
    ByteBuffer
      .allocate(4 + wkb.length)
      .order(ByteOrder.LITTLE_ENDIAN)
      .putInt(geometry.getSRID)
      .put(wkb)
      .array()
  }

  private def referenceValidate(geometry: Geometry): Unit =
    if (geometry.getGeometryType == "GeometryCollection") {
      (0 until geometry.getNumGeometries).foreach(i =>
        referenceValidate(geometry.getGeometryN(i)))
    } else {
      LayoutPolicy.getCoordinateType(geometry)
    }

  def referenceDeserialize(value: Array[Byte]): Geometry = {
    if (value == null) return new GeometryFactory().createGeometryCollection()
    if (value.length < 4) throw new IllegalArgumentException("Truncated spatial SRID header")
    val srid = ByteBuffer.wrap(value).order(ByteOrder.LITTLE_ENDIAN).getInt
    try {
      WKBReader.forDeclaredDimensions(srid).read(Arrays.copyOfRange(value, 4, value.length))
    } catch {
      case e: ParseException =>
        throw new IllegalArgumentException("Invalid serialized Geometry", e)
    }
  }

  def hex(bytes: Array[Byte]): String = WKBWriter.toHex(bytes)

  /** Same class, SRID, factory, sequence class and layout, and bit-identical ordinates. */
  def assertSameGeometry(expected: Geometry, actual: Geometry): Unit = {
    def check(condition: Boolean, what: String): Unit =
      if (!condition) {
        throw new AssertionError(
          s"$what differs: expected ${expected.toText}, got ${actual.toText}")
      }
    check(expected.getClass == actual.getClass, "class")
    check(expected.getSRID == actual.getSRID, "SRID")
    check(expected.getFactory.getSRID == actual.getFactory.getSRID, "factory SRID")
    check(expected.getPrecisionModel == actual.getPrecisionModel, "precision model")
    check(
      expected.getFactory.getCoordinateSequenceFactory.getClass ==
        actual.getFactory.getCoordinateSequenceFactory.getClass,
      "sequence factory")
    check(expected.getUserData == actual.getUserData, "user data")
    (expected, actual) match {
      case (e: Point, a: Point) =>
        assertSameSequence(e.getCoordinateSequence, a.getCoordinateSequence)
      case (e: LineString, a: LineString) =>
        assertSameSequence(e.getCoordinateSequence, a.getCoordinateSequence)
      case (e: Polygon, a: Polygon) =>
        check(e.getNumInteriorRing == a.getNumInteriorRing, "ring count")
        assertSameGeometry(e.getExteriorRing, a.getExteriorRing)
        (0 until e.getNumInteriorRing).foreach(i =>
          assertSameGeometry(e.getInteriorRingN(i), a.getInteriorRingN(i)))
      case (e: GeometryCollection, a: GeometryCollection) =>
        check(e.getNumGeometries == a.getNumGeometries, "member count")
        (0 until e.getNumGeometries).foreach(i =>
          assertSameGeometry(e.getGeometryN(i), a.getGeometryN(i)))
      case _ => check(condition = false, "geometry type")
    }
  }

  private def assertSameSequence(
      expected: CoordinateSequence,
      actual: CoordinateSequence): Unit = {
    assert(expected.getClass == actual.getClass)
    assert(expected.size == actual.size)
    assert(expected.getDimension == actual.getDimension)
    assert(expected.getMeasures == actual.getMeasures)
    (0 until expected.size).foreach { i =>
      assert(expected.getCoordinate(i).getClass == actual.getCoordinate(i).getClass)
      (0 until expected.getDimension).foreach { j =>
        val e = java.lang.Double.doubleToRawLongBits(expected.getOrdinate(i, j))
        val a = java.lang.Double.doubleToRawLongBits(actual.getOrdinate(i, j))
        assert(e == a, s"ordinate $j of coordinate $i: expected $e, got $a")
      }
    }
  }

  /** Whether the serialized geometry is in the form the fast reader handles: nothing empty. */
  def hasCanonicalShape(geometry: Geometry): Boolean = geometry match {
    case p: Point => !p.isEmpty && !(p.getX.isNaN && p.getY.isNaN)
    case l: LineString => !l.isEmpty
    case p: Polygon =>
      !p.isEmpty && (0 until p.getNumInteriorRing).forall(i => !p.getInteriorRingN(i).isEmpty)
    case c: GeometryCollection =>
      c.getNumGeometries > 0 &&
      (0 until c.getNumGeometries).forall(i => hasCanonicalShape(c.getGeometryN(i)))
  }

  /** The payload, its big-endian and EWKB forms, and truncated, extended and corrupted copies. */
  def variants(geometry: Geometry, bytes: Array[Byte], random: Random): Seq[Array[Byte]] = {
    def corrupted(): Array[Byte] = {
      val copy = bytes.clone()
      (0 to random.nextInt(3)).foreach { _ =>
        val at = 4 + random.nextInt(copy.length - 4)
        copy(at) = random.nextInt(5) match {
          case 0 => 0.toByte
          case 1 => 1.toByte
          case 2 => -1.toByte
          case 3 => (copy(at) ^ (1 << random.nextInt(8))).toByte
          case _ => random.nextInt(256).toByte
        }
      }
      copy
    }
    Seq(
      bytes,
      referenceWrite(geometry, ByteOrderValues.BIG_ENDIAN, iso = true),
      referenceWrite(geometry, ByteOrderValues.LITTLE_ENDIAN, iso = false),
      bytes.take(random.nextInt(bytes.length)),
      bytes ++ Array.fill(1 + random.nextInt(8))(random.nextInt(256).toByte),
      corrupted(),
      corrupted(),
      corrupted())
  }

  /**
   * Seeded random geometries: every type, empty or not, nested collections, the four layouts,
   * declared, plain, packed and ambiguous JTS sequences, special values and signed SRIDs.
   */
  final class Corpus(seed: Long) {
    private val random = new Random(seed)
    private val specials = Array(
      Double.NaN,
      -0.0,
      0.0,
      Double.PositiveInfinity,
      Double.NegativeInfinity,
      Double.MinPositiveValue,
      Double.MaxValue,
      -Double.MaxValue,
      java.lang.Double.longBitsToDouble(0x7ff0000000000001L),
      java.lang.Double.longBitsToDouble(0xfff8000000000000L),
      java.lang.Double.longBitsToDouble(0x7ff80000deadbeefL))
    private val srids = Array(0, 4326, 3857, -1, Int.MinValue, Int.MaxValue)

    // A sequence kind and layout (bit 1 = Z, bit 2 = M) for a whole geometry, or per sequence.
    private case class Style(kind: Int, layout: Int, mixed: Boolean)

    private val kinds = 6

    def geometries(count: Int): Seq[Geometry] = (0 until count).map { _ =>
      val srid =
        if (random.nextInt(4) == 0) random.nextInt() else srids(random.nextInt(srids.length))
      val style = newStyle()
      val geometry = next(factory(style.kind, srid), style, depth = 0)
      if (random.nextInt(8) == 0) geometry.setSRID(srids(random.nextInt(srids.length)))
      geometry
    }

    private def newStyle(): Style =
      Style(random.nextInt(kinds), random.nextInt(4), mixed = random.nextInt(6) == 0)

    private def factory(kind: Int, srid: Int): GeometryFactory = {
      val sequences: CoordinateSequenceFactory = kind match {
        case 0 => DeclaredCoordinateSequenceFactory.instance()
        case 2 => PackedCoordinateSequenceFactory.DOUBLE_FACTORY
        case 3 => PackedCoordinateSequenceFactory.FLOAT_FACTORY
        case _ => CoordinateArraySequenceFactory.instance()
      }
      new GeometryFactory(new PrecisionModel(), srid, sequences)
    }

    private def value(): Double = random.nextInt(10) match {
      case 0 => specials(random.nextInt(specials.length))
      case 1 => random.nextInt(2001) - 1000.0
      case _ => random.nextDouble() * 360 - 180
    }

    private def sequence(style: Style, size: Int): CoordinateSequence = {
      val (kind, layout) =
        if (style.mixed) (random.nextInt(kinds), random.nextInt(4))
        else (style.kind, style.layout)
      val dimension = 2 + (layout & 1) + (layout >> 1)
      val measures = layout >> 1
      val seq: CoordinateSequence = kind match {
        case 0 => new DeclaredCoordinateSequence(size, dimension, measures)
        case 1 => new CoordinateArraySequence(size, dimension, measures)
        case 2 => PackedCoordinateSequenceFactory.DOUBLE_FACTORY.create(size, dimension, measures)
        case 3 => PackedCoordinateSequenceFactory.FLOAT_FACTORY.create(size, dimension, measures)
        // JTS's default sequence: dimension 3 whose Z may all be NaN (ambiguous XY) or not.
        case 4 => new CoordinateArraySequence(size)
        // Plain Coordinates declared XYZM: getM reads NaN whatever was set.
        case _ =>
          new CoordinateArraySequence(Array.fill(size)(new Coordinate()), 4, 1)
      }
      val ambiguousXY = kind == 4 && random.nextBoolean()
      (0 until size).foreach { i =>
        (0 until seq.getDimension).foreach { j =>
          val unset = (ambiguousXY && j == 2) || (kind == 5 && j == 3) // Coordinate has no M
          if (!unset) seq.setOrdinate(i, j, value())
        }
      }
      seq
    }

    private def closedRing(f: GeometryFactory, style: Style): LinearRing = {
      val seq = sequence(style, 4 + random.nextInt(4))
      val last = seq.size - 1
      Seq(0, 1).foreach { j =>
        if (seq.getOrdinate(0, j).isNaN) seq.setOrdinate(0, j, random.nextInt(100))
        seq.setOrdinate(last, j, seq.getOrdinate(0, j))
      }
      // Rings closed by comparison only: 0.0 and -0.0.
      if (random.nextInt(20) == 0) {
        seq.setOrdinate(0, 0, 0.0)
        seq.setOrdinate(last, 0, -0.0)
      }
      f.createLinearRing(seq)
    }

    private def ring(f: GeometryFactory, style: Style): LinearRing =
      if (random.nextInt(10) == 0) f.createLinearRing(sequence(style, 0))
      else closedRing(f, style)

    private def point(f: GeometryFactory, style: Style): Point = random.nextInt(10) match {
      case 0 => f.createPoint()
      case 1 => f.createPoint(sequence(style, 0))
      case _ => f.createPoint(sequence(style, 1))
    }

    private def line(f: GeometryFactory, style: Style): LineString = random.nextInt(10) match {
      case 0 => f.createLineString()
      case 1 => f.createLineString(sequence(style, 0))
      case _ => f.createLineString(sequence(style, 2 + random.nextInt(6)))
    }

    private def polygon(f: GeometryFactory, style: Style): Polygon = random.nextInt(10) match {
      case 0 => f.createPolygon()
      case 1 => f.createPolygon(f.createLinearRing(sequence(style, 0)))
      case _ =>
        f.createPolygon(closedRing(f, style), Array.fill(random.nextInt(3))(ring(f, style)))
    }

    private def members(): Int = if (random.nextInt(10) == 0) 0 else 1 + random.nextInt(3)

    private def next(f: GeometryFactory, style: Style, depth: Int): Geometry =
      random.nextInt(if (depth >= 2) 7 else 8) match {
        case 0 => point(f, style)
        case 1 => line(f, style)
        case 2 => ring(f, style)
        case 3 => polygon(f, style)
        case 4 => f.createMultiPoint(Array.fill(members())(point(f, style)))
        case 5 => f.createMultiLineString(Array.fill(members())(line(f, style)))
        case 6 => f.createMultiPolygon(Array.fill(members())(polygon(f, style)))
        case _ =>
          // Collection members may each have their own layout.
          f.createGeometryCollection(Array.fill(members()) {
            next(f, if (random.nextBoolean()) newStyle() else style, depth + 1)
          })
      }
  }
}
