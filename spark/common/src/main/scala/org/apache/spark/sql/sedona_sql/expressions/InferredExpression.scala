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

import org.apache.commons.lang3.StringUtils
import org.apache.sedona.common.S2Geography.Geography
import org.apache.sedona.common.geometryObjects.{Box2D, Box3D}
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.codegen.CodegenFallback
import org.apache.spark.sql.catalyst.expressions.{Expression, ImplicitCastInputTypes}
import org.apache.spark.sql.catalyst.util.ArrayData
import org.apache.spark.sql.sedona_sql.UDT.{Box2DUDT, Box3DUDT, GeographyUDT, GeometryUDT}
import org.apache.spark.sql.sedona_sql.expressions.implicits._
import org.apache.spark.sql.types._
import org.apache.spark.unsafe.types.UTF8String
import org.locationtech.jts.geom.Geometry

import scala.collection.convert.ImplicitConversions.`collection AsScalaIterable`
import scala.collection.mutable.ArrayBuffer
import scala.reflect.runtime.universe.{Type, TypeTag, typeOf}

/**
 * Custom exception to include the input row and the original exception message.
 */
class InferredExpressionException(message: String, cause: Throwable)
    extends Exception(s"$message, cause: " + cause.getMessage, cause)

/**
 * This is the base class for wrapping Java/Scala functions as a catalyst expression in Spark SQL.
 * @param fSeq
 *   The functions to be wrapped. Subclasses can simply pass a function to this constructor, and
 *   the function will be converted to [[InferrableFunction]] by [[InferrableFunctionConverter]]
 *   automatically.
 */
abstract class InferredExpression(private[expressions] val fSeq: InferrableFunction*)
    extends Expression
    with ImplicitCastInputTypes
    with SerdeAware
    with CodegenFallback
    with FoldableExpression
    with Serializable {

  def inputExpressions: Seq[Expression]

  lazy val f: InferrableFunction = fSeq match {
    // If there is only one function, simply use it and let org.apache.sedona.sql.UDF.Catalog handle default arguments.
    case Seq(f) => f
    // If there are multiple overloaded functions, resolve the called function by comparing the types of input
    // arguments with the types of function parameters.
    case _ =>
      try {
        FunctionResolver.resolveFunction(inputExpressions, fSeq)
      } catch {
        case e: IllegalArgumentException =>
          throw new IllegalArgumentException(
            s"Cannot resolve function ${getClass.getName} with input arguments: " +
              inputExpressions.map(_.dataType).mkString(", ") + s": ${e.getMessage}")
      }
  }

  override def children: Seq[Expression] = inputExpressions
  override def toString: String = s" **${getClass.getName}**  "
  override def nullable: Boolean = true
  override def inputTypes: Seq[AbstractDataType] = f.sparkInputTypes
  override def dataType: DataType = f.sparkReturnType

  private lazy val argExtractors: Array[InternalRow => Any] = buildExtractors(inputExpressions)
  private lazy val evaluator: InternalRow => Any = f.evaluatorBuilder(argExtractors)

  // Remember input args to generate error messages when exceptions occur. The input arguments are
  // helpful for troubleshooting the cause of errors.
  private val inputArgs: ArrayBuffer[AnyRef] = ArrayBuffer.empty[AnyRef]

  private def buildExtractors(expressions: Seq[Expression]): Array[InternalRow => Any] = {
    f.argExtractorBuilders
      .zipAll(expressions, null, null)
      .flatMap {
        case (null, _) => None
        case (builder, expr) =>
          val extractor = builder(expr)
          Some((input: InternalRow) => {
            val arg = extractor(input)
            inputArgs += arg.asInstanceOf[AnyRef]
            arg
          })
      }
      .toArray
  }

  override def eval(input: InternalRow): Any = {
    try {
      f.serializer(evaluator(input))
    } catch {
      case e: Exception =>
        InferredExpression.throwExpressionInferenceException(
          getClass.getSimpleName,
          inputArgs.toSeq,
          e)
    } finally {
      inputArgs.clear()
    }
  }

  override def evalWithoutSerialization(input: InternalRow): Any = {
    try {
      evaluator(input)
    } catch {
      case e: Exception =>
        InferredExpression.throwExpressionInferenceException(
          getClass.getSimpleName,
          inputArgs.toSeq,
          e)
    } finally {
      inputArgs.clear()
    }
  }
}

object InferredExpression {
  def throwExpressionInferenceException(
      name: String,
      inputArgs: Seq[Any],
      e: Exception): Nothing = {
    if (e.isInstanceOf[InferredExpressionException]) {
      throw e
    } else {
      val inputsAsStrings = inputArgs.map { arg =>
        val argStr = if (arg != null) arg.toString else "null"
        StringUtils.abbreviate(argStr, 5000)
      }
      val inputsString = inputsAsStrings.mkString(", ")
      throw new InferredExpressionException(
        s"Exception occurred while evaluating expression $name - inputs: [$inputsString]",
        e)
    }
  }
}

// This is a compile time type shield for the types we are able to infer. Anything
// other than these types will cause a compilation error. This is the Scala
// 2 way of making a union type.
class InferrableType[T: TypeTag]
object InferrableType {
  implicit val geometryInstance: InferrableType[Geometry] =
    new InferrableType[Geometry] {}
  implicit val geometryArrayInstance: InferrableType[Array[Geometry]] =
    new InferrableType[Array[Geometry]] {}
  implicit val geographyInstance: InferrableType[Geography] =
    new InferrableType[Geography] {}
  implicit val geographyArrayInstance: InferrableType[Array[Geography]] =
    new InferrableType[Array[Geography]] {}
  implicit val box2DInstance: InferrableType[Box2D] =
    new InferrableType[Box2D] {}
  implicit val box3DInstance: InferrableType[Box3D] =
    new InferrableType[Box3D] {}
  implicit val javaDoubleInstance: InferrableType[java.lang.Double] =
    new InferrableType[java.lang.Double] {}
  implicit val javaIntegerInstance: InferrableType[java.lang.Integer] =
    new InferrableType[java.lang.Integer] {}
  implicit val javaLongInstance: InferrableType[java.lang.Long] =
    new InferrableType[java.lang.Long] {}
  implicit val doubleInstance: InferrableType[Double] =
    new InferrableType[Double] {}
  implicit val booleanInstance: InferrableType[Boolean] =
    new InferrableType[Boolean] {}
  implicit val booleanOptInstance: InferrableType[Option[Boolean]] =
    new InferrableType[Option[Boolean]] {}
  implicit val intInstance: InferrableType[Int] =
    new InferrableType[Int] {}
  implicit val longInstance: InferrableType[Long] =
    new InferrableType[Long] {}
  implicit val stringInstance: InferrableType[String] =
    new InferrableType[String] {}
  implicit val binaryInstance: InferrableType[Array[Byte]] =
    new InferrableType[Array[Byte]] {}
  implicit val intArrayInstance: InferrableType[Array[Int]] =
    new InferrableType[Array[Int]] {}
  implicit val javaIntArrayInstance: InferrableType[Array[java.lang.Integer]] =
    new InferrableType[Array[java.lang.Integer]]
  implicit val longArrayInstance: InferrableType[Array[Long]] =
    new InferrableType[Array[Long]] {}
  implicit val javaLongArrayInstance: InferrableType[Array[java.lang.Long]] =
    new InferrableType[Array[java.lang.Long]] {}
  implicit val doubleArrayInstance: InferrableType[Array[Double]] =
    new InferrableType[Array[Double]] {}
  implicit val stringArrayInstance: InferrableType[Array[String]] =
    new InferrableType[Array[String]] {}
  implicit val javaDoubleListInstance: InferrableType[java.util.List[java.lang.Double]] =
    new InferrableType[java.util.List[java.lang.Double]] {}
  implicit val javaGeomListInstance: InferrableType[java.util.List[Geometry]] =
    new InferrableType[java.util.List[Geometry]] {}
  implicit val javaGeogListInstance: InferrableType[java.util.List[Geography]] =
    new InferrableType[java.util.List[Geography]] {}
}

object InferredTypes {
  def buildArgumentExtractor(t: Type): Expression => InternalRow => Any = {
    if (t =:= typeOf[Geometry]) { expr => input =>
      expr.toGeometry(input)
    } else if (t =:= typeOf[Array[Geometry]]) { expr => input =>
      expr.toGeometryArray(input)
    } else if (t =:= typeOf[Geography]) { expr => input =>
      expr.toGeography(input)
    } else if (t =:= typeOf[Array[Geography]]) { expr => input =>
      expr.toGeographyArray(input)
    } else if (t =:= typeOf[Box2D]) { expr => input =>
      expr.toBox2D(input)
    } else if (t =:= typeOf[Box3D]) { expr => input =>
      expr.toBox3D(input)
    } else if (InferredRasterExpression.isRasterType(t)) {
      InferredRasterExpression.rasterExtractor
    } else if (t =:= typeOf[Array[Double]]) { expr => input =>
      expr.eval(input).asInstanceOf[ArrayData] match {
        case null => null
        case arrayData: ArrayData => arrayData.toDoubleArray()
      }
    } else if (t =:= typeOf[String]) { expr => input =>
      expr.asString(input)
    } else if (t =:= typeOf[Array[Long]]) { expr => input =>
      expr.eval(input).asInstanceOf[ArrayData] match {
        case null => null
        case arrayData: ArrayData => arrayData.toLongArray()
      }
    } else if (t =:= typeOf[Array[String]]) { expr => input =>
      expr.eval(input).asInstanceOf[ArrayData] match {
        case null => null
        case arrayData: ArrayData =>
          val n = arrayData.numElements()
          val result = new Array[String](n)
          var i = 0
          while (i < n) {
            if (!arrayData.isNullAt(i)) {
              val utf8 = arrayData.getUTF8String(i)
              if (utf8 != null) result(i) = utf8.toString
            }
            i += 1
          }
          result
      }
    } else if (t =:= typeOf[Array[Int]]) { expr => input =>
      expr.eval(input).asInstanceOf[ArrayData] match {
        case null => null
        case arrayData: ArrayData => arrayData.toIntArray()
      }
    } else if (t =:= typeOf[java.util.List[Geometry]]) { expr => input =>
      expr.toGeometryList(input)
    } else if (t =:= typeOf[java.util.List[Geography]]) { expr => input =>
      expr.toGeographyList(input)
    } else if (t =:= typeOf[java.util.List[java.lang.Double]]) { expr => input =>
      expr.toDoubleList(input)
    } else { expr => input =>
      expr.eval(input)
    }
  }
  def buildSerializer(t: Type): Any => Any = {
    if (t =:= typeOf[Geometry]) { output =>
      if (output != null) {
        output.asInstanceOf[Geometry].toGenericArrayData
      } else {
        null
      }
    } else if (t =:= typeOf[Geography]) { output =>
      if (output != null) {
        output.asInstanceOf[Geography].toGenericArrayData
      } else {
        null
      }
    } else if (t =:= typeOf[Box2D]) {
      val udt = Box2DUDT
      output =>
        if (output != null) {
          udt.serialize(output.asInstanceOf[Box2D])
        } else {
          null
        }
    } else if (t =:= typeOf[Box3D]) {
      val udt = Box3DUDT
      output =>
        if (output != null) {
          udt.serialize(output.asInstanceOf[Box3D])
        } else {
          null
        }
    } else if (InferredRasterExpression.isRasterType(t)) {
      InferredRasterExpression.rasterSerializer
    } else if (t =:= typeOf[String]) { output =>
      if (output != null) {
        UTF8String.fromString(output.asInstanceOf[String])
      } else {
        null
      }
    } else if (t =:= typeOf[Array[java.lang.Long]] || t =:= typeOf[Array[Long]] ||
      t =:= typeOf[Array[Double]]) { output =>
      if (output != null) {
        ArrayData.toArrayData(output)
      } else {
        null
      }
    } else if (t =:= typeOf[Array[String]]) { output =>
      if (output != null) {
        ArrayData.toArrayData(output.asInstanceOf[Array[String]].map { s =>
          if (s != null) UTF8String.fromString(s) else null
        })
      } else {
        null
      }
    } else if (t =:= typeOf[java.util.List[java.lang.Double]]) { output =>
      if (output != null) {
        ArrayData.toArrayData(
          output.asInstanceOf[java.util.List[java.lang.Double]].map(elem => elem))
      } else {
        null
      }
    } else if (t =:= typeOf[Array[Geometry]] || t =:= typeOf[java.util.List[Geometry]]) {
      output =>
        if (output != null) {
          ArrayData.toArrayData(output.asInstanceOf[Array[Geometry]].map(_.toGenericArrayData))
        } else {
          null
        }
    } else if (t =:= typeOf[Array[Geography]] || t =:= typeOf[java.util.List[Geography]]) {
      output =>
        if (output != null) {
          ArrayData.toArrayData(output.asInstanceOf[Array[Geography]].map(_.toGenericArrayData))
        } else {
          null
        }
    } else if (InferredRasterExpression.isRasterArrayType(t)) {
      InferredRasterExpression.rasterArraySerializer
    } else if (t =:= typeOf[Option[Boolean]]) { output =>
      if (output != null) {
        output.asInstanceOf[Option[Boolean]].orNull
      } else {
        null
      }
    } else { output =>
      output
    }
  }

  def inferSparkType(t: Type): DataType = {
    if (t =:= typeOf[Geometry]) {
      GeometryUDT()
    } else if (t =:= typeOf[Array[Geometry]] || t =:= typeOf[java.util.List[Geometry]]) {
      DataTypes.createArrayType(GeometryUDT())
    } else if (t =:= typeOf[Geography]) {
      GeographyUDT()
    } else if (t =:= typeOf[Array[Geography]] || t =:= typeOf[java.util.List[Geography]]) {
      DataTypes.createArrayType(GeographyUDT())
    } else if (t =:= typeOf[Box2D]) {
      Box2DUDT()
    } else if (t =:= typeOf[Box3D]) {
      Box3DUDT()
    } else if (InferredRasterExpression.isRasterType(t)) {
      InferredRasterExpression.rasterUDT
    } else if (InferredRasterExpression.isRasterArrayType(t)) {
      InferredRasterExpression.rasterUDTArray
    } else if (t =:= typeOf[java.lang.Double]) {
      DoubleType
    } else if (t =:= typeOf[java.lang.Integer]) {
      IntegerType
    } else if (t =:= typeOf[Double]) {
      DoubleType
    } else if (t =:= typeOf[Int]) {
      IntegerType
    } else if (t =:= typeOf[Long] || t =:= typeOf[java.lang.Long]) {
      LongType
    } else if (t =:= typeOf[String]) {
      StringType
    } else if (t =:= typeOf[Array[Byte]]) {
      BinaryType
    } else if (t =:= typeOf[Array[Int]] || t =:= typeOf[Array[java.lang.Integer]]) {
      DataTypes.createArrayType(IntegerType)
    } else if (t =:= typeOf[Array[Long]] || t =:= typeOf[Array[java.lang.Long]]) {
      DataTypes.createArrayType(LongType)
    } else if (t =:= typeOf[Array[Double]] || t =:= typeOf[java.util.List[java.lang.Double]]) {
      DataTypes.createArrayType(DoubleType)
    } else if (t =:= typeOf[Array[String]]) {
      DataTypes.createArrayType(StringType)
    } else if (t =:= typeOf[Option[Boolean]]) {
      BooleanType
    } else if (t =:= typeOf[Boolean]) {
      BooleanType
    } else {
      throw new IllegalArgumentException(s"Cannot infer spark type for $t")
    }
  }
}

case class InferrableFunction(
    sparkInputTypes: Seq[AbstractDataType],
    sparkReturnType: DataType,
    serializer: Any => Any,
    argExtractorBuilders: Seq[Expression => InternalRow => Any],
    evaluatorBuilder: Array[InternalRow => Any] => InternalRow => Any) {

  private[expressions] def requireNonNullExceptLast: InferrableFunction =
    requireNonNullAt(sparkInputTypes.indices.dropRight(1): _*)

  /**
   * Restrict a null-tolerant overload by checking required arguments (zero-based) before invoking
   * the Scala function, which can unbox null numeric values as zero.
   */
  private[expressions] def requireNonNullAt(indices: Int*): InferrableFunction =
    copy(evaluatorBuilder = extractors => {
      // Evaluate each child once. Reuse the argument slots across rows without retaining rasters.
      val required = Array.tabulate(extractors.length)(i => indices.contains(i))
      val args = new Array[AnyRef](extractors.length)
      val evaluate = evaluatorBuilder(Array.tabulate(args.length)(i => _ => args(i)))
      input => {
        try {
          var i = 0
          var missing = false
          while (i < args.length) {
            args(i) = extractors(i)(input).asInstanceOf[AnyRef]
            if (required(i) && args(i) == null) missing = true
            i += 1
          }
          if (missing) null else evaluate(input)
        } finally {
          java.util.Arrays.fill(args, null)
        }
      }
    })
}

object InferrableFunction {

  /**
   * Infer input types and return type from a type tag, and construct builder for argument
   * extractors.
   * @param typeTag
   *   Type tag of the function.
   * @param evaluatorBuilder
   *   Builder for the evaluator.
   * @return
   *   InferrableFunction.
   */
  def apply(
      typeTag: TypeTag[_],
      evaluatorBuilder: Array[InternalRow => Any] => InternalRow => Any): InferrableFunction = {
    val argTypes = typeTag.tpe.typeArgs.init
    val returnType = typeTag.tpe.typeArgs.last
    val sparkInputTypes: Seq[AbstractDataType] = argTypes.map(InferredTypes.inferSparkType)
    val sparkReturnType: DataType = InferredTypes.inferSparkType(returnType)
    val serializer = InferredTypes.buildSerializer(returnType)
    val argExtractorBuilders = argTypes.map(InferredTypes.buildArgumentExtractor)
    InferrableFunction(
      sparkInputTypes,
      sparkReturnType,
      serializer,
      argExtractorBuilders,
      evaluatorBuilder)
  }

  /**
   * A variant of binary inferred expression which allows the second argument to be null.
   * @param f
   *   Function to be wrapped as a catalyst expression.
   * @param typeTag
   *   Type tag of the function.
   * @tparam R
   *   Return type of the function.
   * @tparam A1
   *   Type of the first argument.
   * @tparam A2
   *   Type of the second argument.
   * @return
   *   InferrableFunction.
   */
  def allowRightNull[R, A1, A2](f: (A1, A2) => R)(implicit
      typeTag: TypeTag[(A1, A2) => R]): InferrableFunction = {
    apply(
      typeTag,
      extractors => {
        val func = f.asInstanceOf[(Any, Any) => Any]
        val extractor1 = extractors(0)
        val extractor2 = extractors(1)
        input => {
          val arg1 = extractor1(input)
          val arg2 = extractor2(input)
          if (arg1 != null) {
            func(arg1, arg2)
          } else {
            null
          }
        }
      })
  }

  /**
   * A variant of ternary inferred expression which allows the third argument to be null. This is
   * not an overload of [[allowRightNull]] since overloading it breaks eta-expansion of the
   * overloaded methods passed to it at existing call sites.
   * @param f
   *   Function to be wrapped as a catalyst expression.
   * @param typeTag
   *   Type tag of the function.
   * @tparam R
   *   Return type of the function.
   * @tparam A1
   *   Type of the first argument.
   * @tparam A2
   *   Type of the second argument.
   * @tparam A3
   *   Type of the third argument.
   * @return
   *   InferrableFunction.
   */
  def allowRightNull3[R, A1, A2, A3](f: (A1, A2, A3) => R)(implicit
      typeTag: TypeTag[(A1, A2, A3) => R]): InferrableFunction = {
    apply(
      typeTag,
      extractors => {
        val func = f.asInstanceOf[(Any, Any, Any) => Any]
        val extractor1 = extractors(0)
        val extractor2 = extractors(1)
        val extractor3 = extractors(2)
        input => {
          val arg1 = extractor1(input)
          val arg2 = extractor2(input)
          val arg3 = extractor3(input)
          if (arg1 != null && arg2 != null) {
            func(arg1, arg2, arg3)
          } else {
            null
          }
        }
      })
  }

}
