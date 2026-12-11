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
package org.apache.spark.sql.execution.datasources.geoparquet

import scala.collection.JavaConverters._
import scala.collection.mutable
import scala.util.Try

import org.apache.hadoop.conf.Configuration
import org.apache.parquet.hadoop.metadata.{BlockMetaData, ColumnChunkMetaData, ColumnPath, FileMetaData}
import org.apache.parquet.schema.{MessageType, OriginalType, PrimitiveType, Type}
import org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName
import org.apache.spark.sql.execution.datasources.geoparquet.internal.{ParquetReadSupport, PortableSQLConf}
import org.apache.spark.sql.sedona_sql.types.SpatialTypeSupport
import org.apache.spark.sql.types.{ArrayType, DataType, MapType, StructField, StructType}
import org.locationtech.jts.geom.Envelope

/**
 * Picks the row groups of a Parquet file that a [[GeoParquetSpatialFilter]] has to read, from the
 * geospatial statistics of the row groups. The Parquet library has no filter on these statistics.
 */
object GeoParquetRowGroupFilter {
  // Sedona also compiles against Parquet libraries without geospatial statistics
  private val statistics =
    Try(classOf[ColumnChunkMetaData].getMethod("getGeospatialStatistics")).toOption

  /** Whether the Parquet library on the classpath reads the geospatial statistics of a file. */
  val supported: Boolean = statistics.isDefined

  /**
   * The row groups of `rowGroups` that may have a row that `filter` keeps, in their order. A row
   * group that the filter can tell nothing about is one of them.
   *
   * @param columnOf
   *   the column of the file for a column of the filter, as [[fileColumn]] finds it. None keeps
   *   every row group for that column.
   */
  def select(
      rowGroups: Seq[BlockMetaData],
      filter: GeoParquetSpatialFilter,
      columnOf: String => Option[String] = column => Some(column)): Seq[BlockMetaData] =
    if (!supported || !filter.usesRowGroupStatistics) rowGroups
    else {
      val columns = mutable.Map.empty[String, Option[String]]
      rowGroups.filter { rowGroup =>
        val geographies = mutable.Map.empty[String, Option[Array[Double]]]
        val geometries = mutable.Map.empty[String, Option[Envelope]]
        def column(name: String) = columns.getOrElseUpdate(name, columnOf(name))
        filter.evaluateRowGroup(new GeoParquetSpatialFilter.RowGroupBoxes {
          override def geography(name: String): Option[Array[Double]] =
            geographies.getOrElseUpdate(name, column(name).flatMap(geographyBox(rowGroup, _)))
          override def geometry(name: String): Option[Envelope] =
            geometries.getOrElseUpdate(name, column(name).flatMap(geometryBox(rowGroup, _)))
        })
      }
    }

  /**
   * The column of a file that a read takes the values of `field` from, for a filter on `field`
   * that skips row groups by the statistics of that column. It is the column that the reader of
   * the file finds for the field: by the field id or by the name of the field, in whichever case,
   * as `conf` says. None for a field that the reader finds no column for, or more than one, and
   * for a column that the read does not give the values of to the field, see [[named]].
   *
   * @param field
   *   a column of the schema of the read
   * @param read
   *   the columns of the schema of the read
   */
  def fileColumn(
      field: StructField,
      fileMetaData: FileMetaData,
      conf: Configuration,
      read: Seq[StructField] = Nil): Option[String] =
    Try {
      val fileSchema = fileMetaData.getSchema
      columns(Seq(field), fileSchema, conf) match {
        case Seq(column) if named(column, field, read, fileSchema, conf) => Some(column.getName)
        case _ => None
      }
    }.toOption.flatten

  /**
   * Whether a read of the columns `read` gives the values of `column`, the column of a file that
   * the reader finds for `field`, to that field and those of no other column. The reader finds a
   * column by its field id when the session reads by field ids, and [[GeoParquetRowConverter]]
   * gives the values of a column to the field of its name, in whichever case if the session says
   * so. A column of another name than its field is therefore one whose values the field does not
   * get, and so is a column next to another one of that name that the read takes for another
   * field. The statistics of such a column say nothing of the values of the field.
   */
  private def named(
      column: Type,
      field: StructField,
      read: Seq[StructField],
      fileSchema: MessageType,
      conf: Configuration): Boolean = {
    val sensitive = caseSensitive(conf)
    def ofField(name: String) =
      if (sensitive) name == field.name else name.equalsIgnoreCase(field.name)
    // The columns of the read are found in one pass over the columns of the file, which may be
    // many
    ofField(column.getName) && columns(read, fileSchema, conf)
      .map(_.getName)
      .filter(ofField)
      .forall(_ == column.getName)
  }

  /**
   * Whether a scan may reject a value that `rowGroups` have for `field`. A scan compares the SRID
   * of some columns with the SRID that the type of the field names at their first value only,
   * because a file without a value in a column fits any SRID. A file or a row group that a filter
   * leaves out must not keep a scan from that value, so nothing of `rowGroups` is left out for a
   * read with such a field.
   *
   * It is so for a field of a native Spark type, which names an SRID, with a value in
   *   - a GEOGRAPHY column of another SRID
   *   - a GEOMETRY column that the file states no CRS for
   *   - a binary column that is read as geographies, each of which states its SRID. A column of
   *     text is one of them: it is stored as binary, and no geography is in it
   *
   * Within a struct, an array or a map, each column of the file is compared with the type that
   * the read takes its values as, see [[readAs]].
   *
   * @param field
   *   a column of the schema of the read
   * @param rowGroups
   *   the row groups of the read, which are looked at for a column that a scan may reject only
   * @param parameters
   *   the options of the read
   * @param read
   *   the columns of the schema of the read
   */
  def rejectsValue(
      field: StructField,
      fileMetaData: FileMetaData,
      rowGroups: => Seq[BlockMetaData],
      conf: Configuration,
      parameters: Map[String, String],
      read: Seq[StructField] = Nil): Boolean =
    // Whatever cannot be told of the column is left to a scan
    Try(rejected(field, fileMetaData, conf, parameters, read)).toOption.flatten.forall {
      columns =>
        columns.nonEmpty && rowGroups.exists(rowGroup => columns.exists(hasValue(rowGroup, _)))
    }

  /**
   * The columns of a file whose values a scan may reject for `field`, by their paths. None for a
   * field that the reader finds more than one column for, or a column of another name, which is
   * not the column that the field gets its values from.
   */
  private def rejected(
      field: StructField,
      fileMetaData: FileMetaData,
      conf: Configuration,
      parameters: Map[String, String],
      read: Seq[StructField]): Option[Seq[ColumnPath]] = {
    def native(dataType: DataType): Boolean = dataType match {
      case array: ArrayType => native(array.elementType)
      case map: MapType => native(map.keyType) || native(map.valueType)
      case struct: StructType => struct.exists(inner => native(inner.dataType))
      case other => SpatialTypeSupport.isNativeSpatial(other)
    }
    val fileSchema = fileMetaData.getSchema
    if (!native(field.dataType)) Some(Nil)
    else
      columns(Seq(field), fileSchema, conf) match {
        // No value is read for a field that the file has no column for
        case Seq() => Some(Nil)
        case Seq(column) if named(column, field, read, fileSchema, conf) =>
          val converter =
            new GeoParquetToSparkSchemaConverter(
              fileMetaData.getKeyValueMetaData,
              conf,
              parameters)
          // The GeoParquet metadata names the columns of a file and no field within them
          val top = column.isPrimitive
          Some(
            readAs(column, field.dataType, Seq(column.getName), converter, caseSensitive(conf))
              .collect {
                case (path, leaf, dataType)
                    if fileSchema.containsPath(path.toArray) &&
                      mayReject(leaf, dataType, converter, top) =>
                  ColumnPath.get(path: _*)
              })
        case _ => None
      }
  }

  /**
   * Whether a scan may reject a value of `leaf`, a column of a file that a read takes the values
   * of as `dataType`.
   *
   * @param top
   *   whether the column is at the root of the file
   */
  private def mayReject(
      leaf: PrimitiveType,
      dataType: DataType,
      converter: GeoParquetToSparkSchemaConverter,
      top: Boolean): Boolean =
    SpatialTypeSupport.isNativeSpatial(dataType) && {
      val geography = SpatialTypeSupport.isGeography(dataType)
      def withoutCrs = SpatialTypeSupport.isGeometry(dataType) &&
        SpatialTypeSupport.geometrySrid(dataType).exists(_ != 0) &&
        converter.geometrySrid(leaf, native = true, column = top) == 0
      ParquetGeospatialTypes.describe(leaf) match {
        case Some(described) if described.isGeography =>
          val stored = converter.geographySrid(leaf, native = true, column = top)
          geography && SpatialTypeSupport.geographySrid(dataType).exists(_ != stored)
        case Some(_) => withoutCrs
        case None =>
          // A column is read as the spatial values that its field is of, whatever the file
          // says is in its bytes: text as well
          leaf.getPrimitiveTypeName == PrimitiveTypeName.BINARY && (geography || withoutCrs)
      }
    }

  /**
   * The columns of a file within `parquet`, a column that the reader has found for a field of the
   * type `dataType`, each by its path and with the type that the read takes its values as. They
   * are found as [[GeoParquetRowConverter]] finds the column of a field: that of a field of a
   * struct by its name, that of the elements of an array by the layout of the list, and those of
   * the keys and the values of a map by their order. It fails where that converter does.
   */
  private def readAs(
      parquet: Type,
      dataType: DataType,
      path: Seq[String],
      converter: GeoParquetToSparkSchemaConverter,
      caseSensitive: Boolean): Seq[(Seq[String], PrimitiveType, DataType)] = {
    def within(inner: Type, innerType: DataType, innerPath: Seq[String]) =
      readAs(inner, innerType, innerPath, converter, caseSensitive)
    dataType match {
      // A repeated column that is not in a list is a list of its own values
      case array: ArrayType if parquet.getOriginalType != OriginalType.LIST =>
        within(parquet, array.elementType, path)
      case array: ArrayType =>
        val repeated = parquet.asGroupType.getType(0)
        // The repeated column of a list is its element in a list of two levels, and the group
        // around its element in a list of three
        if (DataType.equalsIgnoreCompatibleNullability(
            converter.convertFieldWithGeo(repeated, asStored = true),
            GeoParquetSchemaConverter.physicalType(array.elementType))) {
          within(repeated, array.elementType, path :+ repeated.getName)
        } else {
          val element = repeated.asGroupType.getType(0)
          within(element, array.elementType, path :+ repeated.getName :+ element.getName)
        }
      case map: MapType =>
        val repeated = parquet.asGroupType.getType(0).asGroupType
        Seq(map.keyType, map.valueType).zipWithIndex.flatMap { case (innerType, index) =>
          val inner = repeated.getType(index)
          within(inner, innerType, path :+ repeated.getName :+ inner.getName)
        }
      case struct: StructType =>
        parquet.asGroupType.getFields.asScala.toSeq.flatMap { inner =>
          val field = struct
            .find(field =>
              if (caseSensitive) field.name == inner.getName
              else field.name.equalsIgnoreCase(inner.getName))
            .get
          within(inner, field.dataType, path :+ inner.getName)
        }
      case other =>
        leaves(parquet, path).map { case (leaf, primitive) => (leaf, primitive, other) }
    }
  }

  private def leaves(field: Type, path: Seq[String]): Seq[(Seq[String], PrimitiveType)] =
    if (field.isPrimitive) Seq(path -> field.asPrimitiveType)
    else
      field.asGroupType.getFields.asScala.toSeq.flatMap(inner =>
        leaves(inner, path :+ inner.getName))

  private def caseSensitive(conf: Configuration): Boolean = conf.getBoolean(
    PortableSQLConf.CASE_SENSITIVE.key,
    PortableSQLConf.CASE_SENSITIVE.defaultValue.get)

  /** Whether `rowGroup` has a value in `column`, as far as its statistics tell. */
  private def hasValue(rowGroup: BlockMetaData, column: ColumnPath): Boolean =
    rowGroup.getColumns.asScala.find(_.getPath == column).forall { chunk =>
      val statistics = chunk.getStatistics
      statistics == null || !statistics.isNumNullsSet ||
      statistics.getNumNulls < chunk.getValueCount
    }

  /**
   * The columns of a file that the reader of the file finds for `fields`, with the fields that
   * the read takes of them.
   */
  private def columns(fields: Seq[StructField], fileSchema: MessageType, conf: Configuration) =
    ParquetReadSupport
      .getRequestedSchema(
        fileSchema,
        GeoParquetSchemaConverter.physicalSchema(StructType(fields)),
        conf,
        enableVectorizedReader = false)
      .getFields
      .asScala
      .toSeq
      // A field that the file does not have is one of them when the read takes whole columns
      .filter(found => fileSchema.containsField(found.getName))

  /**
   * The bounding box that `rowGroup` has for the geographies of `column`: the western, eastern,
   * southern and northern bound in degrees. None for a column that is not a GEOGRAPHY column with
   * spherical edges at the root of the file, whose box is of another kind, and without a box of
   * longitudes and latitudes.
   */
  private def geographyBox(rowGroup: BlockMetaData, column: String): Option[Array[Double]] =
    for {
      bounds <- bounds(
        rowGroup,
        column,
        described =>
          described.isGeography &&
            described.edges.forall(_ == ParquetGeospatialTypes.DEFAULT_EDGES))
      // The western bound is above the eastern bound across the antimeridian. Other bounds that
      // are not in order, or not a longitude or a latitude, are not a box of the sphere.
      if bounds(0) >= -180 && bounds(0) <= 180 && bounds(1) >= -180 && bounds(1) <= 180
      if bounds(2) >= -90 && bounds(3) <= 90 && bounds(2) <= bounds(3)
    } yield bounds

  /**
   * The bounding box that `rowGroup` has for the geometries of `column`, in X and Y. None for a
   * column that is not a GEOMETRY column at the root of the file, and without a box whose bounds
   * are in order, as that of a row group without a geometry is.
   */
  private def geometryBox(rowGroup: BlockMetaData, column: String): Option[Envelope] =
    for {
      bounds <- bounds(rowGroup, column, described => !described.isGeography)
      if bounds(0) <= bounds(1) && bounds(2) <= bounds(3)
    } yield new Envelope(bounds(0), bounds(1), bounds(2), bounds(3))

  /**
   * The bounds of X and of Y that the geospatial statistics of `rowGroup` have for `column`, a
   * column at the root of the file of a type that `ofType` takes: the lower and the upper bound
   * of X, and those of Y. None when one of them is no number.
   */
  private def bounds(
      rowGroup: BlockMetaData,
      column: String,
      ofType: ParquetGeospatialColumn => Boolean): Option[Array[Double]] =
    for {
      // A column at the root, whose name may have a dot
      chunk <- rowGroup.getColumns.asScala.find(_.getPath == ColumnPath.get(column))
      described <- ParquetGeospatialTypes.describe(chunk.getPrimitiveType)
      if ofType(described)
      found <- Try(Option(statistics.get.invoke(chunk))).toOption.flatten
      box <- Try(
        Option(found.getClass.getMethod("getBoundingBox").invoke(found))).toOption.flatten
      bounds <- Try(Array("getXMin", "getXMax", "getYMin", "getYMax").map(name =>
        box.getClass.getMethod(name).invoke(box).asInstanceOf[Double])).toOption
      if bounds.forall(bound => !bound.isNaN && !bound.isInfinity)
    } yield bounds
}
