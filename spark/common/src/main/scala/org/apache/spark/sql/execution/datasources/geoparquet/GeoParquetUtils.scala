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

import org.apache.hadoop.fs.{FileStatus, Path}
import org.apache.parquet.hadoop.ParquetFileWriter
import org.apache.parquet.schema.{GroupType, MessageType}
import org.apache.spark.sql.{AnalysisException, SparkSession}
import org.apache.spark.sql.execution.datasources.geoparquet.internal.PortableSQLConf
import org.apache.spark.sql.types.{ArrayType, DataType, MapType, StructType}
import org.apache.spark.sql.sedona_sql.types.SpatialTypeSupport

import scala.collection.JavaConverters._
import scala.language.existentials

object GeoParquetUtils {
  def inferSchema(
      sparkSession: SparkSession,
      parameters: Map[String, String],
      files: Seq[FileStatus]): Option[StructType] = {
    if (files.isEmpty) {
      // Spark removes the path from `parameters` before calling us, so a missing path (PySpark's
      // load(None) calls load() with no paths) and a path without any files look the same here.
      throw new GeoParquetNoInputFilesException(
        "Unable to infer schema for GeoParquet: no input files found. Either no path was given " +
          "(for example, load(None)) or the path contains no GeoParquet files. Pass a path to " +
          "GeoParquet files, or specify the schema manually.")
    }
    val conf = new PortableSQLConf(sparkSession.sessionState.conf)
    val parquetOptions = new internal.ParquetOptions(parameters, conf)
    val shouldMergeSchemas = parquetOptions.mergeSchema
    val mergeRespectSummaries = conf.isParquetSchemaRespectSummaries
    def filesToMerge(filesByType: FileTypes): Seq[FileStatus] =
      if (shouldMergeSchemas) {
        val needMerged: Seq[FileStatus] =
          if (mergeRespectSummaries) {
            Seq.empty
          } else {
            filesByType.data
          }
        needMerged ++ filesByType.metadata ++ filesByType.commonMetadata
      } else {
        // Tries any "_common_metadata" first. Parquet files written by old versions or Parquet
        // don't have this.
        filesByType.commonMetadata.headOption
          // Falls back to "_metadata"
          .orElse(filesByType.metadata.headOption)
          // Summary file(s) not found, the Parquet file is either corrupted, or different part-
          // files contain conflicting user defined metadata (two or more values are associated
          // with a same key in different files).  In either case, we fall back to any of the
          // first part-file, and just assume all schemas are consistent.
          .orElse(filesByType.data.headOption)
          .toSeq
      }
    val filesByType = splitFiles(files)
    val (geometrySchema, corruptFiles) =
      if (SpatialTypeSupport.usesNativeTypes && !isLegacyMode(parameters)) {
        val geometryFiles =
          if (filesByType.data.nonEmpty) filesByType.data else filesToMerge(filesByType)
        GeoParquetFileFormat.mergeGeometrySchemasInParallel(
          parameters,
          geometryFiles,
          sparkSession)
      } else (None, Set.empty[String])
    // The read skips the files that turned out to be corrupt, so they have no say in the schema
    val filesToTouch = filesToMerge(
      if (corruptFiles.isEmpty) filesByType
      else splitFiles(files.filterNot(file => corruptFiles(file.getPath.toString))))
    val inferred = GeoParquetFileFormat.mergeSchemasInParallel(
      parameters,
      filesToTouch,
      sparkSession,
      geometryColumns = geometrySchema)
    val resolved = geometrySchema match {
      case None => inferred
      case Some(geometryFields) =>
        val resolver = sparkSession.sessionState.conf.resolver
        inferred.map(schema =>
          StructType(schema.fields.map { field =>
            geometryFields.fields.find(geometry => resolver(geometry.name, field.name)) match {
              case Some(geometry) if SpatialTypeSupport.isGeography(geometry.dataType) =>
                // A geography column of the files. Only a GEOGRAPHY column is one, so a binary
                // column of the same name is not taken for one, as it is for a geometry column.
                if (!SpatialTypeSupport.isGeography(field.dataType)) {
                  throw new IllegalArgumentException(
                    s"Incompatible GeoParquet geography column '${field.name}'")
                }
                field.copy(dataType = geometry.dataType)
              case Some(geometry)
                  if field.dataType == org.apache.spark.sql.types.BinaryType ||
                    SpatialTypeSupport.isGeometry(field.dataType) =>
                field.copy(dataType = geometry.dataType)
              case Some(_) =>
                throw new IllegalArgumentException(
                  s"Incompatible GeoParquet geometry column '${field.name}'")
              case None => field
            }
          }))
    }
    // Keep fixed types until every file's CRS has been checked. Widening them earlier would
    // hide incompatible SRIDs from schema merging.
    resolved.map(schema =>
      StructType(
        schema.fields.map(field => field.copy(dataType = geographyTypeForRead(field.dataType)))))
  }

  /**
   * PySpark 4.2 cannot parse the JSON schema of a fixed geography type other than 4326. Infer ANY
   * for those columns while the reader keeps each value's original SRID. This conversion runs
   * only after schema inference; explicit fixed read schemas retain their validation.
   */
  private def geographyTypeForRead(dataType: DataType): DataType = dataType match {
    case StructType(fields) =>
      StructType(fields.map(field => field.copy(dataType = geographyTypeForRead(field.dataType))))
    case array: ArrayType => array.copy(elementType = geographyTypeForRead(array.elementType))
    case map: MapType =>
      map.copy(
        keyType = geographyTypeForRead(map.keyType),
        valueType = geographyTypeForRead(map.valueType))
    case fixed if SpatialTypeSupport.geographySrid(fixed).exists(_ != 4326) =>
      SpatialTypeSupport.geographyType
    case other => other
  }

  case class FileTypes(
      data: Seq[FileStatus],
      metadata: Seq[FileStatus],
      commonMetadata: Seq[FileStatus])

  private def splitFiles(allFiles: Seq[FileStatus]): FileTypes = {
    val leaves = allFiles.toArray.sortBy(_.getPath.toString)

    FileTypes(
      data = leaves.filterNot(f => isSummaryFile(f.getPath)),
      metadata = leaves.filter(_.getPath.getName == ParquetFileWriter.PARQUET_METADATA_FILE),
      commonMetadata =
        leaves.filter(_.getPath.getName == ParquetFileWriter.PARQUET_COMMON_METADATA_FILE))
  }

  private def isSummaryFile(file: Path): Boolean = {
    file.getName == ParquetFileWriter.PARQUET_COMMON_METADATA_FILE ||
    file.getName == ParquetFileWriter.PARQUET_METADATA_FILE
  }

  /**
   * Legacy mode option is for reading Parquet files written by old versions of Apache Sedona (<=
   * 1.3.1-incubating). Such files are actually not GeoParquet files and do not have GeoParquet
   * file metadata. Geometry fields were encoded as list of bytes and stored as group type in
   * Parquet files. The Definition of GeometryUDT before 1.4.0 was:
   * {{{
   *  case class GeometryUDT extends UserDefinedType[Geometry] {
   *  override def sqlType: DataType = ArrayType(ByteType, containsNull = false)
   *  // ...
   * }}}
   * Since 1.4.0, the sqlType of GeometryUDT is changed to BinaryType. This is a breaking change
   * for reading old Parquet files. To read old Parquet files, users need to use "geoparquet"
   * format and set legacyMode to true.
   * @param parameters
   *   user provided parameters for reading GeoParquet files using `.option()` method, e.g.
   *   `spark.read.format("geoparquet").option("legacyMode", "true").load("path")`
   * @return
   *   true if legacyMode is set to true, false otherwise
   */
  def isLegacyMode(parameters: Map[String, String]): Boolean =
    parameters.getOrElse("legacyMode", "false").toBoolean

  /**
   * Parse GeoParquet file metadata from Parquet file metadata. The `geo` entry is optional for a
   * file that stores its geometries in the GEOMETRY and GEOGRAPHY logical types of the Parquet
   * format, and legacy parquet files never have one, so an absent entry yields an empty
   * GeoParquetMetaData object. Use [[requireGeoParquet]] to reject files that are not GeoParquet.
   * @param keyValueMetaData
   *   Parquet file metadata
   * @return
   *   GeoParquetMetaData object
   */
  def parseGeoParquetMetaData(
      keyValueMetaData: java.util.Map[String, String]): GeoParquetMetaData =
    GeoParquetMetaData
      .parseKeyValueMetaData(keyValueMetaData)
      .getOrElse(GeoParquetMetaData(None, "", Map.empty))

  /**
   * Fails unless the file is GeoParquet: it has GeoParquet metadata, or a column of the GEOMETRY
   * or GEOGRAPHY logical type, which GeoParquet 2.0 readers accept without metadata. Legacy mode
   * reads plain Parquet files and skips the check.
   * @param keyValueMetaData
   *   Parquet file metadata
   * @param parquetSchema
   *   schema of the Parquet file
   * @param parameters
   *   user provided parameters for reading GeoParquet files
   */
  def requireGeoParquet(
      keyValueMetaData: java.util.Map[String, String],
      parquetSchema: MessageType,
      parameters: Map[String, String]): Unit = {
    if (!isLegacyMode(parameters) && !keyValueMetaData.containsKey("geo") &&
      !hasGeospatialColumn(parquetSchema)) {
      throw new IllegalArgumentException("GeoParquet file does not contain valid geo metadata")
    }
  }

  private def hasGeospatialColumn(group: GroupType): Boolean =
    group.getFields.asScala.exists {
      case nested: GroupType => hasGeospatialColumn(nested)
      case field => ParquetGeospatialTypes.describe(field).isDefined
    }
}

/**
 * Raised when there are no files to infer a GeoParquet schema from. It is an
 * [[AnalysisException]] like the UNABLE_TO_INFER_SCHEMA error Spark raises in the same situation,
 * so existing handlers keep working. Spark 4 only lets subclasses set the message directly.
 */
private[geoparquet] class GeoParquetNoInputFilesException(message: String)
    extends AnalysisException(message)

/**
 * Raised for a file that stores a column in a way that the schema of the read does not take: a
 * GEOGRAPHY column for a geometry column, for example, or another SRID than the type of the
 * column names. Such a file is a sound one, and a read that left it out would return a part of
 * the data as if it were all of it. A scan that ignores corrupt files leaves out a file for a
 * RuntimeException or an IOException, so this is neither of the two.
 */
class GeoParquetColumnMismatchException(message: String) extends Exception(message)
