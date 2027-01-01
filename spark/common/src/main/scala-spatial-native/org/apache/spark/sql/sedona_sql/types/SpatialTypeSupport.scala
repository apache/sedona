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
package org.apache.spark.sql.sedona_sql.types

import java.nio.{ByteBuffer, ByteOrder}

import org.apache.sedona.common.Functions
import org.apache.sedona.common.geometrySerde.{GeometrySerializer => LayoutPolicy}
import org.apache.sedona.common.S2Geography.{Geography, WKBGeography, WKBWriter => GeographyWKBWriter}
import org.apache.sedona.sql.utils.{GeographySerializer, GeometrySerializer}
import org.datasyslab.jts.io.WKBReader
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.execution.aggregate.ScalaAggregator
import org.apache.spark.sql.catalyst.analysis.FunctionRegistry.FunctionBuilder
import org.apache.spark.sql.catalyst.expressions.{Expression, Generator, GenericInternalRow, Literal, SpecializedGetters, UnaryExpression}
import org.apache.spark.sql.catalyst.expressions.codegen.CodegenFallback
import org.apache.spark.sql.catalyst.expressions.aggregate.{ImperativeAggregate, TypedImperativeAggregate}
import org.apache.spark.sql.catalyst.util.{ArrayBasedMapData, ArrayData, GenericArrayData, MapData}
import org.apache.spark.sql.catalyst.util.{Geometry => NativeGeometry, Geography => NativeGeography}
import org.apache.spark.sql.sedona_sql.UDT.{GeometryUDT, GeographyUDT}
import org.apache.spark.sql.sedona_sql.expressions.{PhysicalFunction, SerdeAware}
import org.apache.spark.sql.types._
import org.apache.spark.unsafe.types.BinaryView
import org.locationtech.jts.geom.Geometry
import org.locationtech.jts.io.ByteOrderValues

/**
 * Exposes native Spark spatial types while keeping Sedona's computational expressions independent
 * of Spark's physical representation. UDT values are confined to the implementation boundary and
 * the reader for existing UDT-backed data. Adjacent scalar Sedona calls retain Spark's validation
 * while passing computational objects without an intermediate legacy SQL-byte round trip.
 */
object SpatialTypeSupport {
  val usesNativeTypes: Boolean = true

  // Default only an omitted constructor CRS. An explicit 0 is invalid for native geography.
  def geogFromEWKT(value: String): Geography =
    org.apache.sedona.common.geography.Constructors
      .geogFromEWKT(if (value == null || value.contains("SRID=")) value else "SRID=4326;" + value)

  def geogFromEWKB(value: Array[Byte]): Geography = {
    if (value == null) return null
    // The EWKB SRID flag is the 0x20 bit in the most significant byte of its type word.
    val hasSrid = value.length >= 5 && (value(if (value(0) == 1) 4 else 1) & 0x20) != 0
    if (hasSrid) org.apache.sedona.common.geography.Constructors.geogFromWKB(value)
    else org.apache.sedona.common.geography.Constructors.geogFromWKB(value, 4326)
  }

  /** The representation adapter does not change the geometry used for spatial pushdown. */
  def unwrapGeometryInput(expression: Expression): Expression = expression match {
    case LegacySpatialInput(child) if isNativeGeometry(child.dataType) => child
    case other => other
  }
  def unwrapGeographyInput(expression: Expression): Expression = expression match {
    case LegacySpatialInput(child) if isNativeGeography(child.dataType) => child
    case other => other
  }

  /** The function of Sedona whose result `expression` gives as a value of a native type. */
  def unwrapResult(expression: Expression): Expression = expression match {
    case NativeSpatialResult(child, _) => child
    case other => other
  }
  def geometryType: DataType = GeometryType("ANY")
  def geometryType(srid: Int): DataType = GeometryType(srid)
  def geographyType: DataType = GeographyType("ANY")
  def geographyType(srid: Int): DataType = GeographyType(srid)
  def isNativeGeometry(dataType: DataType): Boolean = dataType.isInstanceOf[GeometryType]
  def isNativeGeography(dataType: DataType): Boolean = dataType.isInstanceOf[GeographyType]
  def geometrySrid(dataType: DataType): Option[Int] = dataType match {
    case native: GeometryType if !native.isMixedSrid => Some(native.srid)
    case _ => None
  }
  def geographySrid(dataType: DataType): Option[Int] = dataType match {
    case native: GeographyType if !native.isMixedSrid => Some(native.srid)
    case _ => None
  }

  /** Spark's native geography type takes the SRID of a geographic CRS only. */
  def supportsGeographySrid(srid: Int): Boolean = GeographyType.isSridSupported(srid)

  /** The value of a geography column for the geography that `wkb` is the WKB of. */
  def geographyFromWkb(wkb: Array[Byte], srid: Int, dataType: DataType): Any = dataType match {
    case _: GeographyUDT => GeographySerializer.serializeWkb(wkb, srid)
    case native: GeographyType =>
      native.assertSridAllowedForType(srid)
      nativeGeography(wkb, srid)
    case other => throw new IllegalArgumentException(s"Expected a geography type, got $other")
  }

  /**
   * The native geography value for `wkb`. Spark rejects a ring of fewer than four points, and
   * Sedona, SedonaDB and s2geography write the full sphere as POLYGON ((0 -90, 0 -90)). So a
   * polygon whose one ring has one to three points, all exactly (0, -90), goes to Spark as that
   * ring of four points, which Sedona also reads as the full sphere.
   */
  private def nativeGeography(wkb: Array[Byte], srid: Int): Any = {
    val iso = PublicWkbHeaderAdapter.toIsoWkb(wkb)
    NativeGeography.fromWkb(if (isShortFullSphere(iso)) fullSphereWkb else iso, srid).getValue
  }

  private val fullSphereWkb: Array[Byte] = {
    val buffer = ByteBuffer.allocate(13 + 4 * 16).order(ByteOrder.LITTLE_ENDIAN)
    buffer.put(1.toByte).putInt(3).putInt(1).putInt(4)
    (0 until 4).foreach(_ => buffer.putDouble(0.0).putDouble(-90.0))
    buffer.array()
  }

  /** Whether the ISO WKB `wkb` is a 2-D polygon of one ring of one to three (0, -90) points. */
  private def isShortFullSphere(wkb: Array[Byte]): Boolean = {
    val points = (wkb.length - 13) / 16
    if (points < 1 || points > 3 || wkb.length != 13 + 16 * points) return false
    val order = if (wkb(0) == 1) ByteOrder.LITTLE_ENDIAN else ByteOrder.BIG_ENDIAN
    val buffer = ByteBuffer.wrap(wkb).order(order)
    buffer.getInt(1) == 3 && buffer.getInt(5) == 1 && buffer.getInt(9) == points &&
    (0 until points).forall(i =>
      buffer.getDouble(13 + 16 * i) == 0.0 && buffer.getDouble(21 + 16 * i) == -90.0)
  }

  /**
   * The WKB and the SRID of the native geography at `ordinal` of `row`, which is not null. The
   * WKB is an array that the caller owns.
   */
  def nativeGeographyWkb(
      row: SpecializedGetters,
      ordinal: Int,
      dataType: DataType): (Array[Byte], Int) = dataType match {
    case _: GeographyType =>
      val native = NativeGeography.fromValue(row.get(ordinal, dataType).asInstanceOf[BinaryView])
      (native.toWkb(ByteOrder.nativeOrder()), native.srid())
    case other =>
      throw new IllegalArgumentException(s"Expected a native geography type, got $other")
  }

  /**
   * The SRID that Spark's registry of coordinate reference systems gives to `crs`, an identifier
   * such as `ESRI:102100` in the spelling Spark uses. None when the registry does not know it.
   */
  def registeredSrid(crs: String): Option[Int] =
    scala.util.Try(GeometryType(crs)).toOption.filterNot(_.isMixedSrid).map(_.srid)
  def isNativeSpatial(dataType: DataType): Boolean =
    dataType.isInstanceOf[GeometryType] || dataType.isInstanceOf[GeographyType]
  def isGeometry(dataType: DataType): Boolean =
    dataType.isInstanceOf[GeometryType] || dataType.isInstanceOf[GeometryUDT]
  def isGeography(dataType: DataType): Boolean =
    dataType.isInstanceOf[GeographyType] || dataType.isInstanceOf[GeographyUDT]

  def serializeGeometry(value: Geometry, dataType: DataType): Any = dataType match {
    case _: GeometryUDT => if (value == null) null else GeometryUDT.serialize(value)
    case native: GeometryType =>
      if (value == null) null
      else {
        native.assertSridAllowedForType(value.getSRID)
        NativeGeometry.fromWkb(isoWkb(value), value.getSRID).getValue
      }
    case other => throw new IllegalArgumentException(s"Expected a geometry type, got $other")
  }
  def deserializeGeometry(value: Any, dataType: DataType): Geometry = {
    if (value == null) null
    else
      dataType match {
        case _: GeometryUDT => GeometryUDT.deserialize(value)
        case native: GeometryType =>
          val result = geometry(value)
          native.assertSridAllowedForType(result.getSRID)
          result
        case other => throw new IllegalArgumentException(s"Expected a geometry type, got $other")
      }
  }
  def serializeGeography(value: Geography, dataType: DataType): Any = dataType match {
    case _: GeographyUDT => if (value == null) null else GeographySerializer.serialize(value)
    case native: GeographyType =>
      if (value == null) null
      else {
        native.assertSridAllowedForType(value.getSRID)
        // Keep lazy WKB geography lazy; a boundary conversion must not materialize JTS or S2.
        val wkb = value match {
          case lazyValue: WKBGeography => lazyValue.getWKBBytes
          case _ => new GeographyWKBWriter(2, ByteOrderValues.LITTLE_ENDIAN, false).write(value)
        }
        nativeGeography(wkb, value.getSRID)
      }
    case other => throw new IllegalArgumentException(s"Expected a geography type, got $other")
  }
  def deserializeGeography(value: Any, dataType: DataType): Geography = {
    if (value == null) null
    else
      dataType match {
        case _: GeographyUDT =>
          GeographySerializer.deserialize(value.asInstanceOf[Array[Byte]])
        case native: GeographyType =>
          val result = geography(value)
          native.assertSridAllowedForType(result.getSRID)
          result
        case other => throw new IllegalArgumentException(s"Expected a geography type, got $other")
      }
  }
  def readGeometry(row: SpecializedGetters, ordinal: Int, dataType: DataType): Geometry =
    if (row.isNullAt(ordinal)) null else deserializeGeometry(row.get(ordinal, dataType), dataType)

  /**
   * The geometry that [[readGeometry]] returns and, for a native geometry value, the ISO WKB that
   * the value holds, None for a value of Sedona's own geometry type. The geometry is read from
   * that WKB, so a native value is converted to WKB once. A native value keeps the Z and M
   * dimensions that an empty multi-geometry or collection declares. A JTS geometry has no
   * coordinates to keep them in, so they are lost when such a value is written from the geometry.
   */
  def readGeometryWithWkb(
      row: SpecializedGetters,
      ordinal: Int,
      dataType: DataType,
      order: ByteOrder): (Geometry, Option[Array[Byte]]) = dataType match {
    case nativeType: GeometryType if !row.isNullAt(ordinal) =>
      val native = NativeGeometry.fromValue(row.get(ordinal, dataType).asInstanceOf[BinaryView])
      val wkb = native.toWkb(order)
      val result = WKBReader.forDeclaredDimensions(native.srid()).read(wkb)
      nativeType.assertSridAllowedForType(result.getSRID)
      (result, Some(wkb))
    case _ => (readGeometry(row, ordinal, dataType), None)
  }

  /**
   * A native geometry value that holds `wkb` as it is. None when `dataType` is Sedona's own
   * geometry type, and when Spark does not take the WKB as it is: a line of one point or a ring
   * that is not closed, for example, which the WKB reader completes. The caller then builds the
   * value from a JTS geometry. The value keeps what a JTS geometry would lose, as
   * [[readGeometryWithWkb]] describes.
   */
  def nativeGeometryFromWkb(wkb: Array[Byte], srid: Int, dataType: DataType): Option[Any] =
    dataType match {
      case native: GeometryType =>
        native.assertSridAllowedForType(srid)
        try Some(NativeGeometry.fromWkb(PublicWkbHeaderAdapter.toIsoWkb(wkb), srid).getValue)
        catch { case _: IllegalArgumentException => None }
      case _ => None
    }
  def externalGeometry(value: Geometry): Any = externalGeometry(value, geometryType)
  def externalGeometry(value: Geometry, dataType: DataType): Any = dataType match {
    case _: GeometryUDT => value
    case native: GeometryType =>
      if (value == null) null
      else {
        native.assertSridAllowedForType(value.getSRID)
        org.apache.spark.sql.types.Geometry.fromWKB(isoWkb(value), value.getSRID)
      }
    case other => throw new IllegalArgumentException(s"Expected a geometry type, got $other")
  }
  def fromExternalGeometry(value: Any): Geometry = value match {
    case null => null
    case geom: Geometry => geom
    case geom: org.apache.spark.sql.types.Geometry =>
      WKBReader.forDeclaredDimensions(geom.getSrid).read(geom.getBytes)
    case other => throw new IllegalArgumentException(s"Expected an external geometry, got $other")
  }

  def legacyType(dataType: DataType): DataType = dataType match {
    case _: GeometryType => GeometryUDT()
    case _: GeographyType => GeographyUDT()
    case ArrayType(element, nullable) => ArrayType(legacyType(element), nullable)
    case MapType(key, value, nullable) => MapType(legacyType(key), legacyType(value), nullable)
    case StructType(fields) =>
      StructType(fields.map(f => f.copy(dataType = legacyType(f.dataType))))
    case other => other
  }

  def nativeType(dataType: DataType): DataType = dataType match {
    case _: GeometryUDT => GeometryType("ANY")
    case _: GeographyUDT => GeographyType("ANY")
    case ArrayType(element, nullable) => ArrayType(nativeType(element), nullable)
    case MapType(key, value, nullable) => MapType(nativeType(key), nativeType(value), nullable)
    case StructType(fields) =>
      StructType(fields.map(f => f.copy(dataType = nativeType(f.dataType))))
    case other => other
  }

  /**
   * Sedona's dimension-preserving writer uses EWKB Z/M flag bits even without an SRID. Spark
   * accepts ISO WKB type offsets instead. Rewrite only those headers, preserving coordinate
   * bytes, empty dimensions, and each collection member's dimensionality. Spark performs the
   * actual native serialization and spatial validation after the header conversion.
   */
  private def isoWkb(geometry: Geometry): Array[Byte] = {
    validateLayout(geometry)
    PublicWkbHeaderAdapter.toIsoWkb(Functions.asWKB(geometry))
  }

  // Preserve OSS's declaration checks before the public writer promotes multipart layouts.
  // General collection members have independent layouts; Spark validates their native contract.
  private def validateLayout(geometry: Geometry): Unit = {
    if (geometry.getGeometryType == "GeometryCollection") {
      (0 until geometry.getNumGeometries).foreach(i => validateLayout(geometry.getGeometryN(i)))
    } else {
      LayoutPolicy.getCoordinateType(geometry)
    }
  }

  def geometry(value: Any): Geometry = {
    if (value == null) return null
    val native = NativeGeometry.fromValue(value.asInstanceOf[BinaryView])
    WKBReader.forDeclaredDimensions(native.srid()).read(native.toWkb(ByteOrder.LITTLE_ENDIAN))
  }

  def geography(value: Any): Geography = {
    if (value == null) return null
    val native = NativeGeography.fromValue(value.asInstanceOf[BinaryView])
    WKBGeography.fromWKB(native.toWkb(ByteOrder.LITTLE_ENDIAN), native.srid())
  }

  def serializeGeometry(value: Geometry): Any = serializeGeometry(value, geometryType)
  def serializeGeography(value: Geography): Any = serializeGeography(value, geographyType)

  private def convertContainers(
      value: Any,
      dataType: DataType,
      convert: (Any, DataType) => Any): Any = dataType match {
    case ArrayType(element, _) =>
      val array = value.asInstanceOf[ArrayData]
      new GenericArrayData((0 until array.numElements()).map { i =>
        if (array.isNullAt(i)) null else convert(array.get(i, element), element)
      }.toArray)
    case MapType(key, item, _) =>
      val map = value.asInstanceOf[MapData]
      new ArrayBasedMapData(
        convertContainers(map.keyArray(), ArrayType(key, false), convert).asInstanceOf[ArrayData],
        convertContainers(map.valueArray(), ArrayType(item), convert).asInstanceOf[ArrayData])
    case StructType(fields) =>
      val row = value.asInstanceOf[InternalRow]
      new GenericInternalRow(fields.indices.map { i =>
        if (row.isNullAt(i)) null else convert(row.get(i, fields(i).dataType), fields(i).dataType)
      }.toArray)
    case _ => value
  }

  def toLegacyValue(value: Any, dataType: DataType): Any = {
    if (value == null) return null
    dataType match {
      case _: GeometryType => GeometrySerializer.serialize(geometry(value))
      case _: GeographyType => GeographySerializer.serialize(geography(value))
      case _ => convertContainers(value, dataType, toLegacyValue)
    }
  }

  def toNativeValue(value: Any, dataType: DataType): Any =
    toNativeValue(value, dataType, nativeType(dataType))

  def toNativeValue(value: Any, dataType: DataType, targetType: DataType): Any = {
    if (value == null) return null
    dataType match {
      case _: GeometryUDT =>
        serializeGeometry(
          GeometrySerializer.deserialize(value.asInstanceOf[Array[Byte]]),
          targetType)
      case _: GeographyUDT =>
        serializeGeography(
          GeographySerializer.deserialize(value.asInstanceOf[Array[Byte]]),
          targetType)
      case _ => convertContainers(value, dataType, toNativeValue)
    }
  }

  private def legacyInput(expression: Expression): Expression = expression match {
    case _ if legacyType(expression.dataType) == expression.dataType => expression
    case _
        if expression.dataType.isInstanceOf[GeometryType] ||
          expression.dataType.isInstanceOf[GeographyType] =>
      LegacySpatialInput(expression)
    case _ => LegacySpatialContainer(expression)
  }

  private def resultType(expression: Expression, original: Seq[Expression]): DataType = {
    val default = nativeType(expression.dataType)
    val name = expression.getClass.getSimpleName
    // Function builders run before implicit casts. Only infer from an integer literal;
    // dynamic or not-yet-coerced SRID expressions conservatively retain the ANY type.
    def literalSrid(index: Int, makeType: Int => DataType): DataType =
      expression.children.lift(index) match {
        case Some(Literal(value: Int, IntegerType)) => makeType(value)
        case _ => default
      }
    if (expression.dataType.isInstanceOf[GeometryUDT]) {
      name match {
        case "ST_Point" | "ST_MakePoint" | "ST_MakePointM" | "ST_PolygonFromEnvelope" |
            "ST_GeomFromBox2D" =>
          GeometryType(0)
        case "ST_PointZ" | "ST_PointM" => literalSrid(3, GeometryType.apply)
        case "ST_PointZM" => literalSrid(4, GeometryType.apply)
        case "ST_MakeEnvelope" =>
          if (expression.children.size == 4) GeometryType(0)
          else literalSrid(4, GeometryType.apply)
        case "ST_GeomFromWKT" | "ST_GeomFromText" | "ST_GeometryFromText" =>
          literalSrid(1, GeometryType.apply)
        case "ST_Buffer" =>
          original.headOption.map(_.dataType) match {
            case Some(inputType: GeometryType) =>
              // Spheroidal buffering assigns WGS84 to SRID 0, while planar buffering
              // and spheroidal buffering of a known nonzero CRS preserve the input SRID.
              expression.children.lift(2) match {
                case None | Some(Literal(false, BooleanType)) => inputType
                case Some(Literal(true, BooleanType)) =>
                  geometrySrid(inputType)
                    .map(srid => GeometryType(if (srid == 0) 4326 else srid))
                    .getOrElse(default)
                case Some(flag)
                    if flag.dataType == BooleanType && geometrySrid(inputType).exists(_ != 0) =>
                  inputType
                case _ => default
              }
            case _ => default
          }
        case "ST_Reverse" | "ST_Normalize" | "ST_Force2D" =>
          original.headOption
            .map(_.dataType)
            .filter(_.isInstanceOf[GeometryType])
            .getOrElse(default)
        case _ => default
      }
    } else if (expression.dataType.isInstanceOf[GeographyUDT] &&
      Set("ST_GeogFromWKT", "ST_GeogFromText", "ST_GeogCollFromText").contains(name)) {
      literalSrid(1, GeographyType.apply)
    } else default
  }

  def adaptFunction(builder: FunctionBuilder): FunctionBuilder = { children =>
    val inputs = children.map(legacyInput)
    val initial = builder(inputs)
    // Sedona's legacy geography defaults to SRID 0, which is not a native geography CRS.
    val expression =
      if (children.size == 1 &&
        Set("ST_GeogFromWKT", "ST_GeogFromText", "ST_GeogCollFromText").contains(
          initial.getClass.getSimpleName)) {
        builder(inputs :+ Literal(4326))
      } else initial
    val bound = expression match {
      // Physical functions operate on the original DataFrame. Container arguments describe
      // those rows; retain their real spatial types in the function's result schema.
      case physical: PhysicalFunction =>
        physical.withNewChildren(physical.children.map {
          case LegacySpatialContainer(child) => child
          case other => other
        })
      case aggregate: ScalaAggregator[_, _, _] =>
        aggregate.copy(
          inputEncoder = aggregate.inputEncoder.resolveAndBind(),
          bufferEncoder = aggregate.bufferEncoder.resolveAndBind())
      case other => other
    }
    val output = resultType(bound, children)
    if (output == bound.dataType) bound
    else
      bound match {
        case generator: Generator => NativeSpatialGenerator(generator)
        case aggregate: TypedImperativeAggregate[_] =>
          NativeSpatialAggregate(aggregate.asInstanceOf[TypedImperativeAggregate[Any]], output)
        case _ => NativeSpatialResult(bound, output)
      }
  }
}

private[sql] case class LegacySpatialInput(child: Expression)
    extends UnaryExpression
    with CodegenFallback
    with SerdeAware {
  override def prettyName: String = child.prettyName
  override def sql: String = child.sql
  override def dataType: DataType = SpatialTypeSupport.legacyType(child.dataType)
  override def nullable: Boolean = child.nullable
  override def foldable: Boolean = child.foldable
  override def evalWithoutSerialization(input: InternalRow): Any = child match {
    case result: NativeSpatialResult => result.evalWithoutSerialization(input)
    case _ =>
      child.dataType match {
        case _: GeometryType => SpatialTypeSupport.geometry(child.eval(input))
        case _: GeographyType => SpatialTypeSupport.geography(child.eval(input))
      }
  }
  override protected def nullSafeEval(value: Any): Any =
    SpatialTypeSupport.toLegacyValue(value, child.dataType)
  override protected def withNewChildInternal(newChild: Expression): Expression =
    copy(child = newChild)
}

private[sql] case class LegacySpatialContainer(child: Expression)
    extends UnaryExpression
    with CodegenFallback {
  override def prettyName: String = child.prettyName
  override def sql: String = child.sql
  override def dataType: DataType = SpatialTypeSupport.legacyType(child.dataType)
  override def nullable: Boolean = child.nullable
  override def foldable: Boolean = child.foldable
  override protected def nullSafeEval(value: Any): Any =
    SpatialTypeSupport.toLegacyValue(value, child.dataType)
  override protected def withNewChildInternal(newChild: Expression): Expression =
    copy(child = newChild)
}

private[sql] case class NativeSpatialResult(child: Expression, override val dataType: DataType)
    extends UnaryExpression
    with CodegenFallback
    with SerdeAware {
  override def prettyName: String = child.prettyName
  override def sql: String = child.sql
  override def nullable: Boolean = child.nullable
  override def foldable: Boolean = child.foldable

  /**
   * Scalar callers can retain the computational object, but cannot discard Spark validation.
   * Containers go through LegacySpatialContainer and the normal eval conversion below.
   */
  override def evalWithoutSerialization(input: InternalRow): Any = dataType match {
    case _: GeometryType =>
      val value = child match {
        case aware: SerdeAware => aware.evalWithoutSerialization(input).asInstanceOf[Geometry]
        case _ => SpatialTypeSupport.deserializeGeometry(child.eval(input), child.dataType)
      }
      SpatialTypeSupport.serializeGeometry(value, dataType)
      value
    case _: GeographyType =>
      val value = child match {
        case aware: SerdeAware => aware.evalWithoutSerialization(input).asInstanceOf[Geography]
        case _ => SpatialTypeSupport.deserializeGeography(child.eval(input), child.dataType)
      }
      SpatialTypeSupport.serializeGeography(value, dataType)
      value
    case _ =>
      throw new UnsupportedOperationException(
        "Computational native results require a scalar spatial type")
  }

  override def eval(input: InternalRow): Any = child match {
    case aware: SerdeAware if child.dataType.isInstanceOf[GeometryUDT] =>
      SpatialTypeSupport.serializeGeometry(
        aware.evalWithoutSerialization(input).asInstanceOf[Geometry],
        dataType)
    case aware: SerdeAware if child.dataType.isInstanceOf[GeographyUDT] =>
      SpatialTypeSupport.serializeGeography(
        aware.evalWithoutSerialization(input).asInstanceOf[Geography],
        dataType)
    case _ => SpatialTypeSupport.toNativeValue(child.eval(input), child.dataType, dataType)
  }
  override protected def withNewChildInternal(newChild: Expression): Expression =
    copy(child = newChild)
}

/** Keeps aggregate identity visible to Catalyst, including DISTINCT, FILTER and window calls. */
private[sql] case class NativeSpatialAggregate(
    delegate: TypedImperativeAggregate[Any],
    override val dataType: DataType,
    override val mutableAggBufferOffset: Int = 0,
    override val inputAggBufferOffset: Int = 0)
    extends TypedImperativeAggregate[Any] {
  override def prettyName: String = delegate.prettyName
  override def sql: String = delegate.sql
  override def children: Seq[Expression] = delegate.children
  override def nullable: Boolean = delegate.nullable
  override def checkInputDataTypes() = delegate.checkInputDataTypes()
  override def createAggregationBuffer(): Any = delegate.createAggregationBuffer()
  override def update(buffer: Any, input: InternalRow): Any = delegate.update(buffer, input)
  override def merge(buffer: Any, input: Any): Any = delegate.merge(buffer, input)
  override def eval(buffer: Any): Any =
    SpatialTypeSupport.toNativeValue(delegate.eval(buffer), delegate.dataType)
  override def serialize(buffer: Any): Array[Byte] = delegate.serialize(buffer)
  override def deserialize(bytes: Array[Byte]): Any = delegate.deserialize(bytes)
  override def withNewMutableAggBufferOffset(offset: Int): ImperativeAggregate =
    copy(mutableAggBufferOffset = offset)
  override def withNewInputAggBufferOffset(offset: Int): ImperativeAggregate =
    copy(inputAggBufferOffset = offset)
  override protected def withNewChildrenInternal(children: IndexedSeq[Expression]): Expression =
    copy(delegate =
      delegate.withNewChildren(children).asInstanceOf[TypedImperativeAggregate[Any]])
}

/** Preserves Catalyst's row-generating contract while converting every emitted spatial value. */
private[sql] case class NativeSpatialGenerator(delegate: Generator)
    extends Generator
    with CodegenFallback {
  override def prettyName: String = delegate.prettyName
  override def sql: String = delegate.sql
  override def children: Seq[Expression] = delegate.children
  override def elementSchema: StructType =
    SpatialTypeSupport.nativeType(delegate.elementSchema).asInstanceOf[StructType]
  override def checkInputDataTypes() = delegate.checkInputDataTypes()
  private def convert(rows: IterableOnce[InternalRow]): IterableOnce[InternalRow] =
    rows.iterator.map(row =>
      SpatialTypeSupport.toNativeValue(row, delegate.elementSchema).asInstanceOf[InternalRow])
  override def eval(input: InternalRow): IterableOnce[InternalRow] = convert(delegate.eval(input))
  override def terminate(): IterableOnce[InternalRow] = convert(delegate.terminate())
  override protected def withNewChildrenInternal(children: IndexedSeq[Expression]): Expression =
    copy(delegate = delegate.withNewChildren(children).asInstanceOf[Generator])
}
