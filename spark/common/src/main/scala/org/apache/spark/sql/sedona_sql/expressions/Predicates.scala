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

import org.apache.sedona.common.Predicates
import org.apache.sedona.common.S2Geography.Geography
import org.apache.sedona.sql.utils.GeometrySerializer
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.codegen.CodegenFallback
import org.apache.spark.sql.catalyst.expressions.{ExpectsInputTypes, Expression}
import org.apache.spark.sql.sedona_sql.UDT.GeometryUDT
import org.apache.spark.sql.types.{AbstractDataType, BooleanType, DataType}
import org.locationtech.jts.geom.Geometry
import org.apache.spark.sql.sedona_sql.expressions.InferrableFunctionConverter._

abstract class ST_Predicate
    extends Expression
    with FoldableExpression
    with ExpectsInputTypes
    with NullIntolerantShim {

  def inputExpressions: Seq[Expression]

  override def toString: String = s" **${this.getClass.getName}**  "

  override def nullable: Boolean = children.exists(_.nullable)

  override def inputTypes: Seq[AbstractDataType] = Seq(GeometryUDT(), GeometryUDT())

  override def dataType: DataType = BooleanType

  override def children: Seq[Expression] = inputExpressions

  override final def eval(inputRow: InternalRow): Any = {
    val leftArray = inputExpressions(0).eval(inputRow).asInstanceOf[Array[Byte]]
    if (leftArray == null) {
      null
    } else {
      val rightArray = inputExpressions(1).eval(inputRow).asInstanceOf[Array[Byte]]
      if (rightArray == null) {
        null
      } else {
        val leftGeometry = GeometrySerializer.deserialize(leftArray)
        val rightGeometry = GeometrySerializer.deserialize(rightArray)
        try {
          evalGeom(leftGeometry, rightGeometry)
        } catch {
          case e: Exception =>
            InferredExpression.throwExpressionInferenceException(
              getClass.getSimpleName,
              Seq(leftGeometry, rightGeometry),
              e)
        }
      }
    }
  }

  def evalGeom(leftGeometry: Geometry, rightGeometry: Geometry): Boolean
}

/**
 * Test if leftGeometry full contains rightGeometry. Polymorphic over input type:
 *
 *   - `(Geometry, Geometry)` — topological containment via JTS.
 *   - `(Geography, Geography)` — topological containment via S2.
 *   - `(Box2D, Box2D)` — closed-interval bbox containment on both axes (matches PostGIS `~` on
 *     box2d). Throws on inverted bounds (`xmin > xmax` / `ymin > ymax`).
 *   - `(Box3D, Box3D)` — closed-interval bbox containment on all three axes. Throws on inverted
 *     bounds on any axis.
 *
 * @param inputExpressions
 */
private[apache] case class ST_Contains(inputExpressions: Seq[Expression])
    extends InferredExpression(
      inferrableFunction2(Predicates.contains),
      inferrableFunction2(org.apache.sedona.common.geography.Functions.contains),
      inferrableFunction2(Predicates.boxContains _),
      inferrableFunction2(Predicates.box3dContains _)) {

  protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]) = {
    copy(inputExpressions = newChildren)
  }
}

/**
 * Test if leftGeometry full intersects rightGeometry. Polymorphic over input type:
 *
 *   - `(Geometry, Geometry)` — topological intersection via JTS.
 *   - `(Geography, Geography)` — topological intersection via S2.
 *   - `(Box2D, Box2D)` — closed-interval bbox intersection on both axes (matches PostGIS `&&` on
 *     box2d). Edge- and corner-touching boxes count as intersecting. Throws on inverted bounds.
 *   - `(Box3D, Box3D)` — closed-interval bbox intersection on all three axes (matches PostGIS
 *     `&&&` on box3d). Edge-, face-, and corner-touching boxes count as intersecting. Throws on
 *     inverted bounds on any axis.
 *
 * @param inputExpressions
 */
private[apache] case class ST_Intersects(inputExpressions: Seq[Expression])
    extends InferredExpression(
      inferrableFunction2(Predicates.intersects),
      inferrableFunction2(org.apache.sedona.common.geography.Functions.intersects),
      inferrableFunction2(Predicates.boxIntersects _),
      inferrableFunction2(Predicates.box3dIntersects _)) {

  protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]) = {
    copy(inputExpressions = newChildren)
  }
}

/**
 * Test if leftGeometry is fully within rightGeometry. Supports both Geometry (JTS) and Geography
 * (S2) inputs via InferredExpression dual dispatch.
 *
 * @param inputExpressions
 */
private[apache] case class ST_Within(inputExpressions: Seq[Expression])
    extends InferredExpression(
      inferrableFunction2(Predicates.within),
      inferrableFunction2(org.apache.sedona.common.geography.Functions.within)) {

  protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]) = {
    copy(inputExpressions = newChildren)
  }
}

/**
 * Test if leftGeometry covers rightGeometry
 *
 * @param inputExpressions
 */
private[apache] case class ST_Covers(inputExpressions: Seq[Expression])
    extends ST_Predicate
    with CodegenFallback {

  override def evalGeom(leftGeometry: Geometry, rightGeometry: Geometry): Boolean = {
    Predicates.covers(leftGeometry, rightGeometry)
  }

  protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]) = {
    copy(inputExpressions = newChildren)
  }
}

/**
 * Test if leftGeometry is covered by rightGeometry
 *
 * @param inputExpressions
 */
private[apache] case class ST_CoveredBy(inputExpressions: Seq[Expression])
    extends ST_Predicate
    with CodegenFallback {

  override def evalGeom(leftGeometry: Geometry, rightGeometry: Geometry): Boolean = {
    Predicates.coveredBy(leftGeometry, rightGeometry)
  }

  protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]) = {
    copy(inputExpressions = newChildren)
  }
}

/**
 * Test if leftGeometry crosses rightGeometry
 *
 * @param inputExpressions
 */
private[apache] case class ST_Crosses(inputExpressions: Seq[Expression])
    extends ST_Predicate
    with CodegenFallback {

  override def evalGeom(leftGeometry: Geometry, rightGeometry: Geometry): Boolean = {
    Predicates.crosses(leftGeometry, rightGeometry)
  }

  protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]) = {
    copy(inputExpressions = newChildren)
  }
}

/**
 * Test if leftGeometry overlaps rightGeometry
 *
 * @param inputExpressions
 */
private[apache] case class ST_Overlaps(inputExpressions: Seq[Expression])
    extends ST_Predicate
    with CodegenFallback {

  override def evalGeom(leftGeometry: Geometry, rightGeometry: Geometry): Boolean = {
    Predicates.overlaps(leftGeometry, rightGeometry)
  }

  protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]) = {
    copy(inputExpressions = newChildren)
  }
}

/**
 * Test if leftGeometry touches rightGeometry
 *
 * @param inputExpressions
 */
private[apache] case class ST_Touches(inputExpressions: Seq[Expression])
    extends ST_Predicate
    with CodegenFallback {

  override def evalGeom(leftGeometry: Geometry, rightGeometry: Geometry): Boolean = {
    Predicates.touches(leftGeometry, rightGeometry)
  }

  protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]) = {
    copy(inputExpressions = newChildren)
  }
}

private[apache] case class ST_Relate(inputExpressions: Seq[Expression])
    extends InferredExpression(
      inferrableFunction3(Predicates.relate),
      inferrableFunction2(Predicates.relate)) {

  protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]) = {
    copy(inputExpressions = newChildren)
  }
}

private[apache] case class ST_RelateMatch(inputExpressions: Seq[Expression])
    extends InferredExpression(inferrableFunction2(Predicates.relateMatch)) {

  protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]) = {
    copy(inputExpressions = newChildren)
  }
}

/**
 * Test if leftGeometry is equal to rightGeometry. Supports both Geometry (JTS) and Geography (S2)
 * inputs via InferredExpression dual dispatch.
 *
 * @param inputExpressions
 */
private[apache] case class ST_Equals(inputExpressions: Seq[Expression])
    extends InferredExpression(
      inferrableFunction2(Predicates.equals),
      inferrableFunction2(org.apache.sedona.common.geography.Functions.equals)) {

  protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]) = {
    copy(inputExpressions = newChildren)
  }
}

/**
 * Test if two geometries have the same structure and coordinate ordering within a tolerance.
 *
 * @param inputExpressions
 */
private[apache] case class ST_EqualsExact(inputExpressions: Seq[Expression])
    extends InferredExpression(inferrableFunction3(Predicates.equalsExact)) {

  protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]) = {
    copy(inputExpressions = newChildren)
  }
}

/**
 * Test if two geometries have identical structure, coordinate ordering, dimensions, and ordinate
 * values.
 *
 * When both inputs are serialized geometry buffers (for example stored geometry columns), a
 * byte-identical pair is reported as identical without deserializing either side, because the
 * buffer fully determines the geometry type, structure, dimensions and ordinate values. Pairs
 * whose bytes differ still go through the structural comparison, since identical geometries can
 * be encoded differently (different SRIDs, NaN payloads, or signed zeros). Inputs produced by
 * nested SerdeAware expressions never materialize a buffer, so they always use the structural
 * comparison.
 *
 * @param inputExpressions
 */
private[apache] case class ST_EqualsIdentical(inputExpressions: Seq[Expression])
    extends InferredExpression(inferrableFunction2(Predicates.equalsIdentical)) {

  private lazy val inputsAreSerialized: Boolean =
    !inputExpressions.exists(_.isInstanceOf[SerdeAware])

  override def eval(input: InternalRow): Any = {
    if (inputsAreSerialized) evalSerialized(input) else super.eval(input)
  }

  override def evalWithoutSerialization(input: InternalRow): Any = {
    if (inputsAreSerialized) evalSerialized(input) else super.evalWithoutSerialization(input)
  }

  private def evalSerialized(input: InternalRow): Any = {
    var leftGeometry: Geometry = null
    var rightGeometry: Geometry = null
    try {
      val left = inputExpressions(0).eval(input).asInstanceOf[Array[Byte]]
      val right = inputExpressions(1).eval(input).asInstanceOf[Array[Byte]]
      if (left == null || right == null) {
        null
      } else if (java.util.Arrays.equals(left, right)) {
        true
      } else {
        leftGeometry = GeometrySerializer.deserialize(left)
        rightGeometry = GeometrySerializer.deserialize(right)
        Predicates.equalsIdentical(leftGeometry, rightGeometry)
      }
    } catch {
      case e: Exception =>
        InferredExpression.throwExpressionInferenceException(
          getClass.getSimpleName,
          Seq(leftGeometry, rightGeometry).filter(_ != null),
          e)
    }
  }

  protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]) = {
    copy(inputExpressions = newChildren)
  }
}

/**
 * Test if leftGeometry is disjoint from rightGeometry
 *
 * @param inputExpressions
 */
private[apache] case class ST_Disjoint(inputExpressions: Seq[Expression])
    extends ST_Predicate
    with CodegenFallback {

  override def evalGeom(leftGeometry: Geometry, rightGeometry: Geometry): Boolean = {
    Predicates.disjoint(leftGeometry, rightGeometry)
  }

  protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]) = {
    copy(inputExpressions = newChildren)
  }
}

/**
 * Test if leftGeometry is order equal to rightGeometry
 *
 * @param inputExpressions
 */
private[apache] case class ST_OrderingEquals(inputExpressions: Seq[Expression])
    extends ST_Predicate
    with CodegenFallback {

  override def evalGeom(leftGeometry: Geometry, rightGeometry: Geometry): Boolean = {
    Predicates.orderingEquals(leftGeometry, rightGeometry)
  }

  protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]) = {
    copy(inputExpressions = newChildren)
  }
}

private[apache] case class ST_DWithin(inputExpressions: Seq[Expression])
    extends InferredExpression(
      inferrableFunction3((l: Geometry, r: Geometry, d: Double) => Predicates.dWithin(l, r, d)),
      inferrableFunction4(Predicates.dWithin),
      inferrableFunction3(org.apache.sedona.common.geography.Functions.dWithin),
      inferrableFunction3(
        (
            a: org.apache.sedona.common.geometryObjects.Box2D,
            b: org.apache.sedona.common.geometryObjects.Box2D,
            distance: Double) => Predicates.dWithin(a, b, distance))) {

  protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]) = {
    copy(inputExpressions = newChildren)
  }
}

private[apache] case class ST_3DDWithin(inputExpressions: Seq[Expression])
    extends InferredExpression(
      inferrableFunction3((l: Geometry, r: Geometry, d: Double) => Predicates.dWithin3D(l, r, d)),
      inferrableFunction3(
        (
            a: org.apache.sedona.common.geometryObjects.Box3D,
            b: org.apache.sedona.common.geometryObjects.Box3D,
            distance: Double) => Predicates.dWithin3D(a, b, distance))) {

  protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]) = {
    copy(inputExpressions = newChildren)
  }
}

/**
 * Test if leftGeometry is one of the k nearest neighbors (KNN) of rightGeometry based on
 * approximate distance metric.
 *
 * The geography overloads take no use_spheroid flag: geographies are always ranked by their
 * distance on the sphere. So include_tie_breakers, which says whether the join also returns the
 * objects as near as the k-th nearest one, is the fifth argument for geometries and the fourth
 * for geographies.
 *
 * @param inputExpressions
 */
private[apache] case class ST_KNN(inputExpressions: Seq[Expression])
    extends InferredExpression(
      inferrableFunction3(Predicates.knn),
      inferrableFunction4(Predicates.knn),
      inferrableFunction5(Predicates.knn),
      inferrableFunction3(GeographyKnnPredicate.knn),
      inferrableFunction4(GeographyKnnPredicate.knn)) {

  protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]) = {
    copy(inputExpressions = newChildren)
  }
}

/**
 * ST_KNN over geographies is only meaningful as a join condition, where the join strategy
 * implements it. Like the geometry overloads, it cannot be evaluated one pair at a time.
 */
private object GeographyKnnPredicate {
  def knn(query: Geography, neighbor: Geography, k: Int): Boolean =
    throw new UnsupportedOperationException("KNN predicate is not supported")

  def knn(query: Geography, neighbor: Geography, k: Int, includeTieBreakers: Boolean): Boolean =
    throw new UnsupportedOperationException("KNN predicate is not supported")
}
