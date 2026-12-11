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
package org.apache.spark.sql.sedona_sql.expressions

import org.apache.sedona.core.utils.SedonaConf
import org.apache.sedona.stats.Weighting.addDistanceBandColumn
import org.apache.sedona.stats.clustering.DBSCAN.dbscan
import org.apache.sedona.stats.hotspotDetection.GetisOrd.gLocalWithNeighborField
import org.apache.sedona.stats.outlierDetection.LocalOutlierFactor.localOutlierFactor
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.catalyst.expressions.{Attribute, AttributeReference, Expression, GetStructField, Literal}
import org.apache.spark.sql.functions.{col, monotonically_increasing_id, struct}
import org.apache.spark.sql.sedona_sql.UDT.{GeographyUDT, GeometryUDT}
import org.apache.spark.sql.types._
import org.apache.spark.unsafe.types.UTF8String

private[apache] case class ST_DBSCAN(children: Seq[Expression])
    extends RowIdentityPhysicalFunction {

  override def projectableInputIndices: Set[Int] = Set(0)

  private def getTemporaryColumnName(suffix: String, existingNames: Seq[String]): String = {
    var candidate =
      "__sedona_dbscan_" + java.util.UUID.randomUUID().toString.replace("-", "") + suffix
    while (existingNames.exists(name => name.equalsIgnoreCase(candidate))) {
      candidate =
        "__sedona_dbscan_" + java.util.UUID.randomUUID().toString.replace("-", "") + suffix
    }
    candidate
  }

  private def isCoreColumnName: String =
    if (children.length > 5) getScalarValue[UTF8String](5, "isCoreColumnName").toString
    else "isCore"

  private def clusterColumnName: String =
    if (children.length > 6) getScalarValue[UTF8String](6, "clusterColumnName").toString
    else "cluster"

  override def dataType: DataType =
    StructType(
      Seq(StructField(isCoreColumnName, BooleanType), StructField(clusterColumnName, LongType)))

  override def inputTypes: Seq[AbstractDataType] =
    Seq(GeometryUDT(), DoubleType, IntegerType, BooleanType, BooleanType, StringType, StringType)
      .take(children.length)

  protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]): Expression =
    copy(children = newChildren)

  override protected def transformDataframe(
      dataframe: DataFrame,
      resultAttrs: Seq[Attribute],
      requiredOutput: Option[Seq[String]]): DataFrame = {
    val existingColumnNames = dataframe.columns.toSeq :+ getResultName(resultAttrs)
    val tempIsCoreColumnName = getTemporaryColumnName("_isCore", existingColumnNames)
    val tempClusterColumnName = getTemporaryColumnName("_cluster", existingColumnNames)

    val includeOutliers: Boolean = children.lift(4) match {
      case None | Some(Literal(null, _)) =>
        SedonaConf.fromActiveSession().getDBSCANIncludeOutliers
      case _ => getScalarValue[Boolean](4, "includeOutliers")
    }

    dbscan(
      dataframe,
      getScalarValue[Double](1, "epsilon"),
      getScalarValue[Int](2, "minPts"),
      geometryColumnName,
      includeOutliers,
      getScalarValue[Boolean](3, "useSpheroid"),
      tempIsCoreColumnName,
      tempClusterColumnName,
      requiredOutput)
      .withColumn(
        getResultName(resultAttrs),
        struct(
          col(tempIsCoreColumnName).as(isCoreColumnName),
          col(tempClusterColumnName).as(clusterColumnName)))
      .drop(tempIsCoreColumnName, tempClusterColumnName)
  }
}

private[apache] case class ST_LocalOutlierFactor(children: Seq[Expression])
    extends DataframePhysicalFunction {

  override def supportsColumnPruning: Boolean = true

  override def projectableInputIndices: Set[Int] = Set(0)

  override def dataType: DataType = DoubleType

  override def inputTypes: Seq[AbstractDataType] =
    Seq(TypeCollection(GeometryUDT(), GeographyUDT()), IntegerType)

  protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]): Expression =
    copy(children = newChildren)

  override def transformDataframe(
      dataframe: DataFrame,
      resultAttrs: Seq[Attribute]): DataFrame = {
    // localOutlierFactor tells rows apart by their contents, and Spark hands this function only
    // the columns the query uses, so rows that differ in the other columns can arrive alike.
    // Number the rows to keep them apart. The checkpoint keeps the numbers: localOutlierFactor
    // reads its input more than once, and the order of the rows can change between reads.
    val rowNumber = Iterator
      .from(0)
      .map(i => s"__row$i")
      .find(name => !dataframe.columns.exists(_.equalsIgnoreCase(name)))
      .get
    val numbered = dataframe.withColumn(rowNumber, monotonically_increasing_id()).checkpoint()
    localOutlierFactor(
      numbered,
      getScalarValue[Int](1, "k"),
      geometryColumnName,
      SedonaConf.fromActiveSession().isIncludeTieBreakersInKNNJoins,
      getResultName(resultAttrs))
      .drop(rowNumber)
  }
}

/** These functions look up their first argument in each neighbor as well as in the input row. */
private[apache] trait NeighborFieldFunction extends DataframePhysicalFunction {
  def neighborField: Option[String]

  private def fieldName(input: Expression): Option[String] = {
    if (!input.resolved) None
    else
      PhysicalFunction.columnInput(input) match {
        case a: AttributeReference => Some(a.name)
        case field: GetStructField =>
          Some(field.child.dataType.asInstanceOf[StructType](field.ordinal).name)
        case _ => None
      }
  }

  // Keep the name from analysis when Catalyst substitutes the expression that defined the
  // column. The name in the neighbor struct survives that substitution.
  protected final def retainNeighborField(newInput: Expression): Option[String] =
    neighborField.orElse(
      fieldName(children.head).filterNot(name => fieldName(newInput).contains(name)))

  override def projectableInputIndices: Set[Int] =
    if (neighborField.isDefined || fieldName(children.head).isDefined) Set(0) else Set.empty
}

private[apache] object ST_GLocal {
  def apply(children: Seq[Expression]): ST_GLocal =
    new ST_GLocal(children)
}

private[apache] case class ST_GLocal(children: Seq[Expression], neighborField: Option[String])
    extends NeighborFieldFunction {
  override def supportsColumnPruning: Boolean = true

  def this(children: Seq[Expression]) = this(children, None)

  override def projectableInputIndices: Set[Int] = super.projectableInputIndices + 1

  override def dataType: DataType = StructType(
    Seq(
      StructField("G", DoubleType),
      StructField("EG", DoubleType),
      StructField("VG", DoubleType),
      StructField("Z", DoubleType),
      StructField("P", DoubleType)))

  override def inputTypes: Seq[AbstractDataType] = {
    val xDataType = children(0).dataType
    require(xDataType == DoubleType || xDataType == IntegerType, "x must be a numeric value")
    Seq(
      xDataType,
      children(1).dataType, // Array of the weights
      BooleanType)
  }

  protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]): Expression =
    copy(children = newChildren, neighborField = retainNeighborField(newChildren.head))

  override def transformDataframe(
      dataframe: DataFrame,
      resultAttrs: Seq[Attribute]): DataFrame = {
    val x = getInputName(0, "x")
    gLocalWithNeighborField(
      dataframe,
      x,
      getInputName(1, "weights"),
      getScalarValue[Boolean](2, "star"),
      neighborField.getOrElse(x))
      .withColumn(
        getResultName(resultAttrs),
        struct(col("G"), col("EG"), col("VG"), col("Z"), col("P")))
      .drop("G", "EG", "VG", "Z", "P")
  }
}

private[apache] trait DistanceBandFunction
    extends NeighborFieldFunction
    with RowIdentityPhysicalFunction {
  protected final def withGeometryField(
      dataframe: DataFrame,
      index: Int,
      requiredOutput: Option[Seq[String]])(
      evaluate: (DataFrame, String, Seq[String], Option[Seq[String]]) => DataFrame): DataFrame = {
    val attributes = getInputNames(index, "attributes")
    val source = geometryColumnName
    val field = neighborField.getOrElse(source)
    require(attributes.nonEmpty, "attributes must have at least one column")
    require(attributes.contains(field), "attributes must contain the geometry column")
    if (source == field) evaluate(dataframe, source, attributes, requiredOutput)
    else {
      // Weighting uses the same name to read the input and construct the neighbor. Expose the
      // computed geometry under that name for this call, preserving any existing column there.
      val names = dataframe.columns
      val resolver = dataframe.sparkSession.sessionState.conf.resolver
      def rename(name: String): String =
        if (name == source) field else if (resolver(name, field)) source else name
      val result = evaluate(
        dataframe.toDF(names.map(rename): _*),
        field,
        attributes,
        requiredOutput.map(_.map(rename)))
      val output = requiredOutput.getOrElse(names.toSeq)
      result.toDF((output :+ result.columns.last): _*)
    }
  }
}

private[apache] object ST_BinaryDistanceBandColumn {
  def apply(children: Seq[Expression]): ST_BinaryDistanceBandColumn =
    new ST_BinaryDistanceBandColumn(children)
}

private[apache] case class ST_BinaryDistanceBandColumn(
    children: Seq[Expression],
    neighborField: Option[String])
    extends DistanceBandFunction {
  def this(children: Seq[Expression]) = this(children, None)

  override def dataType: DataType = ArrayType(
    StructType(
      Seq(StructField("neighbor", children(5).dataType), StructField("value", DoubleType))))

  override def inputTypes: Seq[AbstractDataType] =
    Seq(GeometryUDT(), DoubleType, BooleanType, BooleanType, BooleanType, children(5).dataType)

  protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]): Expression =
    copy(children = newChildren, neighborField = retainNeighborField(newChildren.head))

  override protected def transformDataframe(
      dataframe: DataFrame,
      attrs: Seq[Attribute],
      requiredOutput: Option[Seq[String]]): DataFrame =
    withGeometryField(dataframe, 5, requiredOutput) { (input, geometry, attributeNames, output) =>
      addDistanceBandColumn(
        input,
        getScalarValue[Double](1, "threshold"),
        binary = true,
        alpha = -1.0,
        getScalarValue[Boolean](2, "includeZeroDistanceNeighbors"),
        getScalarValue[Boolean](3, "includeSelf"),
        selfWeight = 1.0,
        geometry,
        getScalarValue[Boolean](4, "useSpheroid"),
        attributeNames,
        getResultName(attrs),
        output)
    }
}

private[apache] object ST_WeightedDistanceBandColumn {
  def apply(children: Seq[Expression]): ST_WeightedDistanceBandColumn =
    new ST_WeightedDistanceBandColumn(children)
}

private[apache] case class ST_WeightedDistanceBandColumn(
    children: Seq[Expression],
    neighborField: Option[String])
    extends DistanceBandFunction {
  def this(children: Seq[Expression]) = this(children, None)

  override def dataType: DataType = ArrayType(
    StructType(
      Seq(StructField("neighbor", children(7).dataType), StructField("value", DoubleType))))

  override def inputTypes: Seq[AbstractDataType] =
    Seq(
      GeometryUDT(),
      DoubleType,
      DoubleType,
      BooleanType,
      BooleanType,
      DoubleType,
      BooleanType,
      children(7).dataType)

  protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]): Expression =
    copy(children = newChildren, neighborField = retainNeighborField(newChildren.head))

  override protected def transformDataframe(
      dataframe: DataFrame,
      attrs: Seq[Attribute],
      requiredOutput: Option[Seq[String]]): DataFrame =
    withGeometryField(dataframe, 7, requiredOutput) { (input, geometry, attributeNames, output) =>
      addDistanceBandColumn(
        input,
        getScalarValue[Double](1, "threshold"),
        binary = false,
        getScalarValue[Double](2, "alpha"),
        getScalarValue[Boolean](3, "includeZeroDistanceNeighbors"),
        getScalarValue[Boolean](4, "includeSelf"),
        getScalarValue[Double](5, "selfWeight"),
        geometry,
        getScalarValue[Boolean](6, "useSpheroid"),
        attributeNames,
        getResultName(attrs),
        output)
    }
}
