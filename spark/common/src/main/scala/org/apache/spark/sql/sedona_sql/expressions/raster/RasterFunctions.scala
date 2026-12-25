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
package org.apache.spark.sql.sedona_sql.expressions.raster

import org.apache.sedona.common.raster.{RasterAccessors, RasterBandAccessors}
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{ExpectsInputTypes, Expression}
import org.apache.spark.sql.catalyst.expressions.codegen.CodegenFallback
import org.apache.spark.sql.sedona_sql.UDT.{GeometryUDT, RasterUDT}
import org.apache.spark.sql.sedona_sql.expressions.StrictExpression
import org.apache.spark.sql.sedona_sql.expressions.implicits.InputExpressionEnhancer
import org.apache.spark.sql.sedona_sql.expressions.raster.implicits.RasterInputExpressionEnhancer
import org.apache.spark.sql.types.{AbstractDataType, BooleanType, DataType, DoubleType, IntegerType, StructField, StructType}

import org.geotools.coverage.grid.GridCoverage2D
import org.locationtech.jts.geom.Geometry

private[raster] trait StrictRasterExpression extends StrictExpression with ExpectsInputTypes {
  override protected def evalArgument(index: Int, input: InternalRow): Any =
    if (index == 0) children.head.toRaster(input) else super.evalArgument(index, input)
}

private[apache] case class RS_Metadata(inputExpressions: Seq[Expression])
    extends Expression
    with CodegenFallback
    with ExpectsInputTypes {

  override def nullable: Boolean = true

  override def dataType: DataType = StructType(
    Seq(
      StructField("upperLeftX", DoubleType, nullable = false),
      StructField("upperLeftY", DoubleType, nullable = false),
      StructField("gridWidth", IntegerType, nullable = false),
      StructField("gridHeight", IntegerType, nullable = false),
      StructField("scaleX", DoubleType, nullable = false),
      StructField("scaleY", DoubleType, nullable = false),
      StructField("skewX", DoubleType, nullable = false),
      StructField("skewY", DoubleType, nullable = false),
      StructField("srid", IntegerType, nullable = false),
      StructField("numSampleDimensions", IntegerType, nullable = false),
      StructField("tileWidth", IntegerType, nullable = false),
      StructField("tileHeight", IntegerType, nullable = false)))

  override def eval(input: InternalRow): Any = {
    // Evaluate the input expressions
    val rasterGeom = inputExpressions(0).toRaster(input)

    // Check if the raster geometry is null
    if (rasterGeom == null) {
      null
    } else {
      // Get the metadata using the Java method
      val metaData = RasterAccessors.rasterMetadata(rasterGeom)

      // Create an InternalRow with the metadata
      InternalRow(
        metaData.upperLeftX,
        metaData.upperLeftY,
        metaData.gridWidth,
        metaData.gridHeight,
        metaData.scaleX,
        metaData.scaleY,
        metaData.skewX,
        metaData.skewY,
        metaData.srid,
        metaData.numBands,
        metaData.tileWidth,
        metaData.tileHeight)
    }
  }

  override def children: Seq[Expression] = inputExpressions

  protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]): RS_Metadata = {
    copy(inputExpressions = newChildren)
  }

  override def inputTypes: Seq[AbstractDataType] = Seq(RasterUDT())
}

private[apache] case class RS_SummaryStatsAll(inputExpressions: Seq[Expression])
    extends StrictRasterExpression {

  override def dataType: DataType = StructType(
    Seq(
      StructField("count", DoubleType, nullable = false),
      StructField("sum", DoubleType, nullable = false),
      StructField("mean", DoubleType, nullable = false),
      StructField("stddev", DoubleType, nullable = false),
      StructField("min", DoubleType, nullable = false),
      StructField("max", DoubleType, nullable = false)))

  override protected def nullSafeEval(values: Array[Any]): Any = {
    val rasterGeom = values(0).asInstanceOf[GridCoverage2D]
    val band = if (values.length >= 2) values(1).asInstanceOf[Int] else 1
    val noData = if (values.length >= 3) values(2).asInstanceOf[Boolean] else true
    val stats = RasterBandAccessors.getSummaryStatsAll(rasterGeom, band, noData)
    if (stats == null) null else InternalRow.fromSeq(stats.map(_.asInstanceOf[Any]))
  }

  override def children: Seq[Expression] = inputExpressions

  protected def withNewChildrenInternal(
      newChildren: IndexedSeq[Expression]): RS_SummaryStatsAll = {
    copy(inputExpressions = newChildren)
  }

  override def inputTypes: Seq[AbstractDataType] = {
    if (inputExpressions.length == 1) {
      Seq(RasterUDT())
    } else if (inputExpressions.length == 2) {
      Seq(RasterUDT(), IntegerType)
    } else if (inputExpressions.length == 3) {
      Seq(RasterUDT(), IntegerType, BooleanType)
    } else {
      Seq(RasterUDT())
    }
  }
}

private[apache] case class RS_ZonalStatsAll(inputExpressions: Seq[Expression])
    extends StrictRasterExpression {

  override def dataType: DataType = StructType(
    Seq(
      StructField("count", DoubleType, nullable = false),
      StructField("sum", DoubleType, nullable = false),
      StructField("mean", DoubleType, nullable = false),
      StructField("median", DoubleType, nullable = false),
      StructField("mode", DoubleType, nullable = false),
      StructField("stddev", DoubleType, nullable = false),
      StructField("variance", DoubleType, nullable = false),
      StructField("min", DoubleType, nullable = false),
      StructField("max", DoubleType, nullable = false)))

  override protected def evalArgument(index: Int, input: InternalRow): Any =
    if (index == 1) children(1).toGeometry(input) else super.evalArgument(index, input)

  override protected def nullSafeEval(values: Array[Any]): Any = {
    val rasterGeom = values(0).asInstanceOf[GridCoverage2D]
    val roi = values(1).asInstanceOf[Geometry]
    val band = if (values.length >= 3) values(2).asInstanceOf[Int] else 1
    val allTouched = if (values.length >= 4) values(3).asInstanceOf[Boolean] else false
    val noData = if (values.length >= 5) values(4).asInstanceOf[Boolean] else true
    val lenient = if (values.length >= 6) values(5).asInstanceOf[Boolean] else true
    val stats =
      RasterBandAccessors.getZonalStatsAll(rasterGeom, roi, band, allTouched, noData, lenient)
    if (stats == null) null else InternalRow.fromSeq(stats.map(_.asInstanceOf[Any]))
  }

  override def children: Seq[Expression] = inputExpressions

  protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]): RS_ZonalStatsAll = {
    copy(inputExpressions = newChildren)
  }

  override def inputTypes: Seq[AbstractDataType] = {
    if (inputExpressions.length == 2) {
      Seq(RasterUDT(), GeometryUDT())
    } else if (inputExpressions.length == 3) {
      Seq(RasterUDT(), GeometryUDT(), IntegerType)
    } else if (inputExpressions.length == 4) {
      Seq(RasterUDT(), GeometryUDT(), IntegerType, BooleanType)
    } else if (inputExpressions.length == 5) {
      Seq(RasterUDT(), GeometryUDT(), IntegerType, BooleanType, BooleanType)
    } else if (inputExpressions.length >= 6) {
      Seq(RasterUDT(), GeometryUDT(), IntegerType, BooleanType, BooleanType, BooleanType)
    } else {
      Seq(RasterUDT(), GeometryUDT())
    }
  }
}

private[apache] case class RS_GeoTransform(inputExpressions: Seq[Expression])
    extends Expression
    with CodegenFallback
    with ExpectsInputTypes {

  override def nullable: Boolean = true

  override def dataType: DataType = StructType(
    Seq(
      StructField("magnitudeI", DoubleType, nullable = false),
      StructField("magnitudeJ", DoubleType, nullable = false),
      StructField("thetaI", DoubleType, nullable = false),
      StructField("thetaIJ", DoubleType, nullable = false),
      StructField("offsetX", DoubleType, nullable = false),
      StructField("offsetY", DoubleType, nullable = false)))

  override def eval(input: InternalRow): Any = {
    // Evaluate the input expressions
    val rasterGeom = inputExpressions(0).toRaster(input)

    // Check if the raster geometry is null
    if (rasterGeom == null) {
      null
    } else {
      // Get the metadata using the Java method
      val geoTransform = RasterAccessors.getGeoTransform(rasterGeom)

      if (geoTransform == null) {
        return null
      }
      // Create an InternalRow with the metadata
      InternalRow.fromSeq(geoTransform.map(_.asInstanceOf[Any]))
    }
  }

  override def children: Seq[Expression] = inputExpressions

  protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]): RS_GeoTransform = {
    copy(inputExpressions = newChildren)
  }

  override def inputTypes: Seq[AbstractDataType] = Seq(RasterUDT())
}
