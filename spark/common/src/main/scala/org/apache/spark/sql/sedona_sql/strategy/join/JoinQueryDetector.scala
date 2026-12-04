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
package org.apache.spark.sql.sedona_sql.strategy.join

import org.apache.sedona.core.enums.{IndexType, SpatialJoinOptimizationMode}
import org.apache.sedona.core.spatialOperator.SpatialPredicate
import org.apache.sedona.core.utils.SedonaConf
import org.apache.spark.sql.catalyst.expressions.{And, EqualNullSafe, EqualTo, Expression, LessThan, LessThanOrEqual, Literal}
import org.apache.spark.sql.catalyst.plans._
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.execution.{SparkPlan, SparkStrategy}
import org.apache.spark.sql.execution.datasources.LogicalRelation
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2ScanRelation
import org.apache.spark.sql.sedona_sql.UDT.{Box2DUDT, Box3DUDT, GeographyUDT, RasterUDT}
import org.apache.spark.sql.sedona_sql.expressions.{ST_KNN, _}
import org.apache.spark.sql.sedona_sql.expressions.raster._
import org.apache.spark.sql.sedona_sql.optimization.ExpressionUtils.splitConjunctivePredicates
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.sedona_sql.optimization.ExpressionUtils.{matchDistanceExpressionToJoinSide, matchExpressionsToPlans, matches}

case class JoinQueryDetection(
    left: LogicalPlan,
    right: LogicalPlan,
    leftShape: Expression,
    rightShape: Expression,
    spatialPredicate: SpatialPredicate,
    isGeography: Boolean,
    extraCondition: Option[Expression] = None,
    distance: Option[Expression] = None,
    // True when the join key columns are GeographyUDT (independent of `isGeography`,
    // which means "use spheroid distance"). Currently only ST_Contains is supported.
    geographyShape: Boolean = false,
    // The include_tie_breakers argument of ST_KNN, or None when the call does not have it and
    // the session's spark.sedona.join.knn.includeTieBreakers setting decides.
    includeTieBreakers: Option[Boolean] = None)

/**
 * Plans `RangeJoinExec` for inner joins on spatial relationships ST_Contains(a, b) and
 * ST_Intersects(a, b).
 *
 * Plans `DistanceJoinExec` for inner joins on spatial relationship ST_Distance(a, b) < r.
 *
 * Plans `BroadcastIndexJoinExec` for inner joins on spatial relationships with a broadcast hint.
 */
class JoinQueryDetector(sparkSession: SparkSession) extends SparkStrategy {

  // Geography spatial predicates wired via InferredExpression dual dispatch:
  //   * ST_Contains — broadcast joins route GeographyUDT inputs through a dedicated index/refine
  //     path (see SpatialIndexExec.geographyShape / BroadcastIndexJoinExec.geographyShape). The
  //     partition/range path still falls back to row-by-row evaluation.
  //   * ST_Intersects / ST_Within / ST_Equals — no broadcast index path yet (the Geography
  //     refiner is ST_Contains-specific), so we gate Geography inputs at the matcher (via
  //     `inferredJoinDetection`) and let Spark evaluate the predicate row-by-row.
  // Other ST_Predicates reject Geography inputs at analysis time, so no guard is needed there.
  private def isGeographyInput(shape: Expression): Boolean =
    shape.dataType.isInstanceOf[GeographyUDT]

  // Spark orders NaN above finite distances; S2's dWithin does not. Keep unsupported
  // or row-dependent geography comparison bounds on Spark's exact scalar join path.
  private def canOptimizeDistanceComparison(
      leftShape: Expression,
      rightShape: Expression,
      distance: Expression): Boolean = {
    if (!isGeographyInput(leftShape) && !isGeographyInput(rightShape)) true
    else
      distance match {
        case Literal(radius: Double, _) => radius >= 0 && java.lang.Double.isFinite(radius)
        case _ => false
      }
  }

  /**
   * Both shape expressions resolve to Box2DUDT. The executors materialise each Box2D as a
   * rectangular Polygon so the existing partitioner / R-tree / refine machinery applies
   * unchanged.
   */
  private def isBox2DPair(left: Expression, right: Expression): Boolean =
    left.dataType.isInstanceOf[Box2DUDT] && right.dataType.isInstanceOf[Box2DUDT]

  /**
   * Both shape expressions resolve to Box3DUDT. The join executor materialises each Box3D as the
   * XY footprint rectangle so the 2D partitioner / R-tree pipeline can prune candidate pairs on
   * X/Y overlap. The Z axis is re-checked per candidate via the scalar Box3D predicate carried in
   * `extraCondition`.
   */
  private def isBox3DPair(left: Expression, right: Expression): Boolean =
    left.dataType.isInstanceOf[Box3DUDT] && right.dataType.isInstanceOf[Box3DUDT]

  /**
   * Construct a `JoinQueryDetection` for a Box3D-on-Box3D `ST_Intersects` / `ST_Contains`. The
   * R-tree pre-filter runs against the XY footprint with the supplied 2D `SpatialPredicate`; the
   * full 3D predicate is ANDed into `extraCondition` so `TraitJoinQueryExec`'s per-pair filter
   * enforces the Z axis after the index probe.
   */
  private def box3dJoinDetection(
      left: LogicalPlan,
      right: LogicalPlan,
      leftShape: Expression,
      rightShape: Expression,
      spatial: Expression,
      extraCondition: Option[Expression],
      spatialPredicate: SpatialPredicate): Option[JoinQueryDetection] =
    Some(
      JoinQueryDetection(
        left,
        right,
        leftShape,
        rightShape,
        spatialPredicate,
        isGeography = false,
        extraCondition = Some(extraCondition.map(And(_, spatial)).getOrElse(spatial))))

  /**
   * Build a JoinQueryDetection for an InferredExpression predicate (ST_Contains, ST_Within, ...)
   * unless either operand is GeographyUDT, in which case the join is skipped and the predicate
   * falls back to row-by-row evaluation.
   */
  private def inferredJoinDetection(
      left: LogicalPlan,
      right: LogicalPlan,
      leftShape: Expression,
      rightShape: Expression,
      spatialPredicate: SpatialPredicate,
      extraCondition: Option[Expression]): Option[JoinQueryDetection] =
    if (isGeographyInput(leftShape) || isGeographyInput(rightShape)) None
    else
      Some(
        JoinQueryDetection(
          left,
          right,
          leftShape,
          rightShape,
          spatialPredicate,
          isGeography = false,
          extraCondition))

  private def getJoinDetection(
      left: LogicalPlan,
      right: LogicalPlan,
      predicate: ST_Predicate,
      extraCondition: Option[Expression] = None): Option[JoinQueryDetection] = {
    predicate match {
      case ST_Covers(Seq(leftShape, rightShape)) =>
        Some(
          JoinQueryDetection(
            left,
            right,
            leftShape,
            rightShape,
            SpatialPredicate.COVERS,
            false,
            extraCondition))
      case ST_CoveredBy(Seq(leftShape, rightShape)) =>
        Some(
          JoinQueryDetection(
            left,
            right,
            leftShape,
            rightShape,
            SpatialPredicate.COVERED_BY,
            false,
            extraCondition))
      case ST_Overlaps(Seq(leftShape, rightShape)) =>
        Some(
          JoinQueryDetection(
            left,
            right,
            leftShape,
            rightShape,
            SpatialPredicate.OVERLAPS,
            false,
            extraCondition))
      case ST_Touches(Seq(leftShape, rightShape)) =>
        Some(
          JoinQueryDetection(
            left,
            right,
            leftShape,
            rightShape,
            SpatialPredicate.TOUCHES,
            false,
            extraCondition))
      case ST_Crosses(Seq(leftShape, rightShape)) =>
        Some(
          JoinQueryDetection(
            left,
            right,
            leftShape,
            rightShape,
            SpatialPredicate.CROSSES,
            false,
            extraCondition))
      case _ => None
    }
  }

  private def getRasterJoinDetection(
      left: LogicalPlan,
      right: LogicalPlan,
      predicate: RS_Predicate,
      extraCondition: Option[Expression] = None): Option[JoinQueryDetection] = {
    // The joined shapes are coarse-grained envelopes of raster or geometry. We can only test for intersections in
    // the spatial join no matter what the actual RS predicate is. The actual raster predicate is in `condition`
    // and will be used for refining the join result.
    val leftShape = predicate.children.head
    val rightShape = predicate.children(1)
    val condition = extraCondition.map(And(_, predicate)).getOrElse(predicate)
    Some(
      JoinQueryDetection(
        left,
        right,
        leftShape,
        rightShape,
        SpatialPredicate.INTERSECTS,
        false,
        Some(condition)))
  }

  /**
   * Build a [[JoinQueryDetection]] for [[RS_DWithin]]. The coarse spatial join uses an expanded
   * WGS84 envelope (driven by `distance`) and falls back to the per-row predicate for refinement,
   * matching the pattern used for [[org.apache.spark.sql.sedona_sql.expressions.ST_DWithin]].
   */
  private def getRasterDistanceJoinDetection(
      left: LogicalPlan,
      right: LogicalPlan,
      predicate: RS_DWithin,
      extraCondition: Option[Expression] = None): Option[JoinQueryDetection] = {
    val leftShape = predicate.inputExpressions.head
    val rightShape = predicate.inputExpressions(1)
    val distance = predicate.inputExpressions(2)
    val condition = extraCondition.map(And(_, predicate)).getOrElse(predicate)
    Some(
      JoinQueryDetection(
        left,
        right,
        leftShape,
        rightShape,
        SpatialPredicate.INTERSECTS,
        isGeography = false,
        extraCondition = Some(condition),
        distance = Some(distance)))
  }

  def apply(plan: LogicalPlan): Seq[SparkPlan] = plan match {
    case Join(left, right, joinType, condition, JoinHint(leftHint, rightHint))
        if optimizationEnabled(left, right, condition) =>
      var broadcastLeft = leftHint.exists(_.strategy.contains(BROADCAST))
      var broadcastRight = rightHint.exists(_.strategy.contains(BROADCAST))

      /*
       * If either side is small we can automatically broadcast just like Spark does.
       * This only applies to inner joins as there are no optimized fallback plan for other join types.
       * It's better that users are explicit about broadcasting for other join types than seeing wildly different behavior
       * depending on data size.
       */
      if (!broadcastLeft && !broadcastRight && joinType == Inner) {
        val canAutoBroadCastLeft = canAutoBroadcastBySize(left)
        val canAutoBroadCastRight = canAutoBroadcastBySize(right)
        if (canAutoBroadCastLeft && canAutoBroadCastRight) {
          // Both sides can be broadcast. Choose the smallest side.
          broadcastLeft = left.stats.sizeInBytes <= right.stats.sizeInBytes
          broadcastRight = !broadcastLeft
        } else {
          broadcastLeft = canAutoBroadCastLeft
          broadcastRight = canAutoBroadCastRight
        }
      }

      // Check if the filters in the plans are supported
      checkPlanFilters(left)
      checkPlanFilters(right)

      val joinConditionMatcher = OptimizableJoinCondition(left, right)
      val queryDetection: Option[JoinQueryDetection] = condition.flatMap {
        case joinConditionMatcher(predicate, extraCondition) =>
          // ST_KNN must be implemented by the join, never evaluated as a per-pair filter.
          if (extraCondition.exists(_.exists(_.isInstanceOf[ST_KNN]))) {
            val message = if (predicate.isInstanceOf[ST_KNN]) {
              "Only one ST_KNN predicate is supported per join condition"
            } else {
              "Place ST_KNN before other spatial predicates in the join condition"
            }
            throw new UnsupportedOperationException(message)
          }
          predicate match {
            // ST_Contains / ST_Intersects / ST_Within / ST_Equals are InferredExpression (not
            // ST_Predicate) so they can't sit inside getJoinDetection; they're also the only
            // predicates currently accepting Geography inputs.
            //
            // Box2D-on-Box2D variants of ST_Intersects / ST_Contains. Match these first so they
            // don't fall through to the Geometry / Geography paths. ST_Contains over Box2D maps
            // to SpatialPredicate.COVERS (closed-interval containment — JTS `contains` would
            // reject edge-touching cases).
            case ST_Intersects(Seq(leftShape, rightShape))
                if isBox2DPair(leftShape, rightShape) =>
              Some(
                JoinQueryDetection(
                  left,
                  right,
                  leftShape,
                  rightShape,
                  SpatialPredicate.INTERSECTS,
                  isGeography = false,
                  extraCondition))
            case ST_Contains(Seq(leftShape, rightShape)) if isBox2DPair(leftShape, rightShape) =>
              Some(
                JoinQueryDetection(
                  left,
                  right,
                  leftShape,
                  rightShape,
                  SpatialPredicate.COVERS,
                  isGeography = false,
                  extraCondition))
            // Box3D-on-Box3D variants of ST_Intersects / ST_Contains. The R-tree pass uses the
            // XY footprint of each Box3D (materialised in TraitJoinQueryBase.shapeToGeometry),
            // which is a coarse-grained 2D filter. The Z axis is checked per surviving candidate
            // by folding the original predicate back into `extraCondition` — TraitJoinQueryExec
            // applies it to every joined row after the index probe, so candidate pairs that
            // overlap in XY but not Z are filtered out.
            //
            // R-tree predicate choice mirrors the Box2D arms (line 263 / 274):
            //   - ST_Intersects → INTERSECTS (3D intersection ⟹ XY intersection).
            //   - ST_Contains   → COVERS     (3D containment ⟹ XY covering; tighter prune than
            //                                  INTERSECTS at no correctness cost since the Z
            //                                  refine runs unchanged).
            case spatial @ ST_Intersects(Seq(leftShape, rightShape))
                if isBox3DPair(leftShape, rightShape) =>
              box3dJoinDetection(
                left,
                right,
                leftShape,
                rightShape,
                spatial,
                extraCondition,
                SpatialPredicate.INTERSECTS)
            case spatial @ ST_Contains(Seq(leftShape, rightShape))
                if isBox3DPair(leftShape, rightShape) =>
              box3dJoinDetection(
                left,
                right,
                leftShape,
                rightShape,
                spatial,
                extraCondition,
                SpatialPredicate.COVERS)
            // ST_Contains: when either operand is GeographyUDT we still detect the join here and
            // set `geographyShape = true`; planBroadcastJoin will route the work to the
            // Geography-aware index/refine path. Non-broadcast plans bail out in `apply` below
            // and fall back to row-by-row evaluation.
            case ST_Contains(Seq(leftShape, rightShape)) =>
              val geographyShape =
                isGeographyInput(leftShape) || isGeographyInput(rightShape)
              Some(
                JoinQueryDetection(
                  left,
                  right,
                  leftShape,
                  rightShape,
                  SpatialPredicate.CONTAINS,
                  isGeography = false,
                  extraCondition,
                  geographyShape = geographyShape))
            // ST_Intersects / ST_Within / ST_Equals on Geography route through the
            // Geography-aware refiner (`GeographyRelationRefiner`); geometry inputs continue
            // through `inferredJoinDetection`.
            case ST_Intersects(Seq(leftShape, rightShape))
                if isGeographyInput(leftShape) || isGeographyInput(rightShape) =>
              Some(
                JoinQueryDetection(
                  left,
                  right,
                  leftShape,
                  rightShape,
                  SpatialPredicate.INTERSECTS,
                  isGeography = false,
                  extraCondition,
                  geographyShape = true))
            case ST_Intersects(Seq(leftShape, rightShape)) =>
              inferredJoinDetection(
                left,
                right,
                leftShape,
                rightShape,
                SpatialPredicate.INTERSECTS,
                extraCondition)
            case ST_Within(Seq(leftShape, rightShape))
                if isGeographyInput(leftShape) || isGeographyInput(rightShape) =>
              Some(
                JoinQueryDetection(
                  left,
                  right,
                  leftShape,
                  rightShape,
                  SpatialPredicate.WITHIN,
                  isGeography = false,
                  extraCondition,
                  geographyShape = true))
            case ST_Within(Seq(leftShape, rightShape)) =>
              inferredJoinDetection(
                left,
                right,
                leftShape,
                rightShape,
                SpatialPredicate.WITHIN,
                extraCondition)
            case ST_Equals(Seq(leftShape, rightShape))
                if isGeographyInput(leftShape) || isGeographyInput(rightShape) =>
              Some(
                JoinQueryDetection(
                  left,
                  right,
                  leftShape,
                  rightShape,
                  SpatialPredicate.EQUALS,
                  isGeography = false,
                  extraCondition,
                  geographyShape = true))
            case ST_Equals(Seq(leftShape, rightShape)) =>
              inferredJoinDetection(
                left,
                right,
                leftShape,
                rightShape,
                SpatialPredicate.EQUALS,
                extraCondition)
            case pred: ST_Predicate =>
              getJoinDetection(left, right, pred, extraCondition)
            case pred: RS_Predicate =>
              getRasterJoinDetection(left, right, pred, extraCondition)
            case pred: RS_DWithin =>
              getRasterDistanceJoinDetection(left, right, pred, extraCondition)
            case ST_DWithin(Seq(leftShape, rightShape, distance)) =>
              val geographyShape =
                isGeographyInput(leftShape) || isGeographyInput(rightShape)
              Some(
                JoinQueryDetection(
                  left,
                  right,
                  leftShape,
                  rightShape,
                  SpatialPredicate.INTERSECTS,
                  isGeography = geographyShape,
                  condition,
                  Some(distance),
                  geographyShape = geographyShape))
            // Note: the 4-arg ST_DWithin is geometry-only; on Geography input the Spark
            // analyzer rejects the call before reaching this matcher, so no Geography
            // guard is needed here.
            case ST_DWithin(Seq(leftShape, rightShape, distance, useSpheroid)) =>
              val useSpheroidUnwrapped = useSpheroid.eval().asInstanceOf[Boolean]
              Some(
                JoinQueryDetection(
                  left,
                  right,
                  leftShape,
                  rightShape,
                  SpatialPredicate.INTERSECTS,
                  isGeography = useSpheroidUnwrapped,
                  condition,
                  Some(distance)))
            // ST_3DDWithin distance join. The R-tree pass expands the 2D envelope of each shape
            // by `distance` and probes for XY-rectangle intersection, which is a valid superset
            // filter because the XY distance between two shapes is ≤ their 3D Euclidean distance.
            // The per-pair condition (the full original predicate) then enforces the 3D distance
            // via `Predicates.dWithin3D` — `Distance3DOp` for the Geometry overload and
            // the closed-form box-to-box formula for the Box3D branch. Box3D inputs land on the
            // XY footprint courtesy of `TraitJoinQueryBase.shapeToGeometry`. ST_3DDWithin has no
            // Geography overload, so no Geography branching here.
            case ST_3DDWithin(Seq(leftShape, rightShape, distance)) =>
              Some(
                JoinQueryDetection(
                  left,
                  right,
                  leftShape,
                  rightShape,
                  SpatialPredicate.INTERSECTS,
                  isGeography = false,
                  condition,
                  Some(distance)))

            // For distance joins we execute the actual predicate (condition) and not only extraConditions.
            // ST_Distance
            case LessThanOrEqual(ST_Distance(Seq(leftShape, rightShape)), distance)
                if canOptimizeDistanceComparison(leftShape, rightShape, distance) =>
              val geographyShape =
                isGeographyInput(leftShape) || isGeographyInput(rightShape)
              Some(
                JoinQueryDetection(
                  left,
                  right,
                  leftShape,
                  rightShape,
                  SpatialPredicate.INTERSECTS,
                  isGeography = geographyShape,
                  condition,
                  Some(distance),
                  geographyShape = geographyShape))
            case LessThan(ST_Distance(Seq(leftShape, rightShape)), distance)
                if canOptimizeDistanceComparison(leftShape, rightShape, distance) =>
              val geographyShape =
                isGeographyInput(leftShape) || isGeographyInput(rightShape)
              Some(
                JoinQueryDetection(
                  left,
                  right,
                  leftShape,
                  rightShape,
                  SpatialPredicate.INTERSECTS,
                  isGeography = geographyShape,
                  condition,
                  Some(distance),
                  geographyShape = geographyShape))

            // ST_DistanceSphere
            case LessThanOrEqual(ST_DistanceSphere(Seq(leftShape, rightShape)), distance) =>
              Some(
                JoinQueryDetection(
                  left,
                  right,
                  leftShape,
                  rightShape,
                  SpatialPredicate.INTERSECTS,
                  true,
                  condition,
                  Some(distance)))
            case LessThan(ST_DistanceSphere(Seq(leftShape, rightShape)), distance) =>
              Some(
                JoinQueryDetection(
                  left,
                  right,
                  leftShape,
                  rightShape,
                  SpatialPredicate.INTERSECTS,
                  true,
                  condition,
                  Some(distance)))

            // ST_DistanceSpheroid
            case LessThanOrEqual(ST_DistanceSpheroid(Seq(leftShape, rightShape)), distance) =>
              Some(
                JoinQueryDetection(
                  left,
                  right,
                  leftShape,
                  rightShape,
                  SpatialPredicate.INTERSECTS,
                  true,
                  condition,
                  Some(distance)))
            case LessThan(ST_DistanceSpheroid(Seq(leftShape, rightShape)), distance) =>
              Some(
                JoinQueryDetection(
                  left,
                  right,
                  leftShape,
                  rightShape,
                  SpatialPredicate.INTERSECTS,
                  true,
                  condition,
                  Some(distance)))

            // ST_HausdorffDistance
            case LessThanOrEqual(ST_HausdorffDistance(Seq(leftShape, rightShape)), distance) =>
              Some(
                JoinQueryDetection(
                  left,
                  right,
                  leftShape,
                  rightShape,
                  SpatialPredicate.INTERSECTS,
                  false,
                  condition,
                  Some(distance)))
            case LessThan(ST_HausdorffDistance(Seq(leftShape, rightShape)), distance) =>
              Some(
                JoinQueryDetection(
                  left,
                  right,
                  leftShape,
                  rightShape,
                  SpatialPredicate.INTERSECTS,
                  false,
                  condition,
                  Some(distance)))
            case LessThanOrEqual(
                  ST_HausdorffDistance(Seq(leftShape, rightShape, densityFrac)),
                  distance) =>
              Some(
                JoinQueryDetection(
                  left,
                  right,
                  leftShape,
                  rightShape,
                  SpatialPredicate.INTERSECTS,
                  false,
                  condition,
                  Some(distance)))
            case LessThan(
                  ST_HausdorffDistance(Seq(leftShape, rightShape, densityFrac)),
                  distance) =>
              Some(
                JoinQueryDetection(
                  left,
                  right,
                  leftShape,
                  rightShape,
                  SpatialPredicate.INTERSECTS,
                  false,
                  condition,
                  Some(distance)))

            // ST_FrechetDistance
            case LessThanOrEqual(ST_FrechetDistance(Seq(leftShape, rightShape)), distance) =>
              Some(
                JoinQueryDetection(
                  left,
                  right,
                  leftShape,
                  rightShape,
                  SpatialPredicate.INTERSECTS,
                  false,
                  condition,
                  Some(distance)))
            case LessThan(ST_FrechetDistance(Seq(leftShape, rightShape)), distance) =>
              Some(
                JoinQueryDetection(
                  left,
                  right,
                  leftShape,
                  rightShape,
                  SpatialPredicate.INTERSECTS,
                  false,
                  condition,
                  Some(distance)))

            // ST_KNN. Geographies are always ranked by their distance on the sphere, so they
            // take no use_spheroid argument and `planGeographyKNNJoin` plans them. The optional
            // include_tie_breakers argument therefore comes after use_spheroid for geometries
            // and right after k for geographies. The 5-argument form is geometry-only:
            // geography inputs are rejected at analysis time.
            case ST_KNN(Seq(leftShape, rightShape, k)) =>
              Some(
                JoinQueryDetection(
                  left,
                  right,
                  leftShape,
                  rightShape,
                  spatialPredicate = SpatialPredicate.KNN,
                  isGeography = false,
                  extraCondition,
                  Some(k),
                  geographyShape = isGeographyInput(leftShape) || isGeographyInput(rightShape)))

            case ST_KNN(Seq(leftShape, rightShape, k, includeTieBreakers))
                if isGeographyInput(leftShape) || isGeographyInput(rightShape) =>
              Some(
                JoinQueryDetection(
                  left,
                  right,
                  leftShape,
                  rightShape,
                  spatialPredicate = SpatialPredicate.KNN,
                  isGeography = false,
                  extraCondition,
                  Some(k),
                  geographyShape = true,
                  includeTieBreakers = Some(knnIncludeTieBreakers(includeTieBreakers))))

            case ST_KNN(Seq(leftShape, rightShape, k, useSpheroid)) =>
              val useSpheroidUnwrapped = useSpheroid.eval().asInstanceOf[Boolean]
              Some(
                JoinQueryDetection(
                  left,
                  right,
                  leftShape,
                  rightShape,
                  spatialPredicate = SpatialPredicate.KNN,
                  isGeography = useSpheroidUnwrapped,
                  extraCondition,
                  Some(k)))

            case ST_KNN(Seq(leftShape, rightShape, k, useSpheroid, includeTieBreakers)) =>
              val useSpheroidUnwrapped = useSpheroid.eval().asInstanceOf[Boolean]
              Some(
                JoinQueryDetection(
                  left,
                  right,
                  leftShape,
                  rightShape,
                  spatialPredicate = SpatialPredicate.KNN,
                  isGeography = useSpheroidUnwrapped,
                  extraCondition,
                  Some(k),
                  includeTieBreakers = Some(knnIncludeTieBreakers(includeTieBreakers))))

            case _ => None
          }
        case _ => None
      }

      val sedonaConf = new SedonaConf(sparkSession.conf)

      val geographyKNNDetection = queryDetection.filter(detection =>
        detection.geographyShape && detection.spatialPredicate == SpatialPredicate.KNN)

      if (geographyKNNDetection.isDefined) {
        planGeographyKNNJoin(geographyKNNDetection.get, joinType, broadcastLeft, broadcastRight)
      } else if ((broadcastLeft || broadcastRight) && sedonaConf.getUseIndex) {
        queryDetection match {
          case Some(detection) =>
            planBroadcastJoin(
              detection.left,
              detection.right,
              Seq(detection.leftShape, detection.rightShape),
              joinType,
              detection.spatialPredicate,
              sedonaConf.getIndexType,
              broadcastLeft,
              broadcastRight,
              detection.isGeography,
              detection.extraCondition,
              detection.distance,
              detection.geographyShape,
              detection.includeTieBreakers)
          case _ =>
            Nil
        }
      } else {
        queryDetection match {
          // Geography predicates (ST_Contains/Within/Intersects/Equals/DWithin) have no
          // partition/range path — fall back to row-by-row.
          case Some(detection) if detection.geographyShape =>
            Nil
          case Some(
                JoinQueryDetection(
                  left,
                  right,
                  leftShape,
                  rightShape,
                  spatialPredicate,
                  isGeography,
                  extraCondition,
                  None,
                  _,
                  _)) =>
            planSpatialJoin(
              left,
              right,
              Seq(leftShape, rightShape),
              joinType,
              spatialPredicate,
              extraCondition)
          case Some(
                JoinQueryDetection(
                  left,
                  right,
                  leftShape,
                  rightShape,
                  spatialPredicate,
                  isGeography,
                  extraCondition,
                  Some(distance),
                  _,
                  includeTieBreakers)) =>
            Option(spatialPredicate) match {
              case Some(SpatialPredicate.KNN) =>
                planKNNJoin(
                  left,
                  right,
                  Seq(leftShape, rightShape),
                  joinType,
                  distance,
                  isGeography,
                  condition.get,
                  extraCondition,
                  includeTieBreakers)
              case Some(predicate) =>
                planDistanceJoin(
                  left,
                  right,
                  Seq(leftShape, rightShape),
                  joinType,
                  distance,
                  spatialPredicate,
                  isGeography,
                  extraCondition)
              case None =>
                Nil
            }
          case None =>
            Nil
        }
      }
    case _ =>
      Nil
  }

  private def optimizationEnabled(
      left: LogicalPlan,
      right: LogicalPlan,
      condition: Option[Expression]): Boolean = {
    val sedonaConf = new SedonaConf(sparkSession.conf)
    sedonaConf.getSpatialJoinOptimizationMode match {
      case SpatialJoinOptimizationMode.NONE => false
      case SpatialJoinOptimizationMode.ALL => true
      case SpatialJoinOptimizationMode.NONEQUI => !isEquiJoin(left, right, condition)
      case mode =>
        throw new IllegalArgumentException(s"Unknown spatial join optimization mode: $mode")
    }
  }

  private def canAutoBroadcastBySize(plan: LogicalPlan) =
    plan.stats.sizeInBytes != 0 && plan.stats.sizeInBytes <= SedonaConf.fromActiveSession.getAutoBroadcastJoinThreshold

  private def planSpatialJoin(
      left: LogicalPlan,
      right: LogicalPlan,
      children: Seq[Expression],
      joinType: JoinType,
      spatialPredicate: SpatialPredicate,
      extraCondition: Option[Expression] = None): Seq[SparkPlan] = {

    if (joinType != Inner) {
      return Nil
    }

    val a = children.head
    val b = children.tail.head

    val isRaster = a.dataType.isInstanceOf[RasterUDT] || b.dataType.isInstanceOf[RasterUDT]
    val relationship = if (isRaster) s"RS_$spatialPredicate" else s"ST_$spatialPredicate"
    matchExpressionsToPlans(a, b, left, right) match {
      case Some((_, _, false)) =>
        logInfo(s"Planning spatial join for $relationship relationship")
        RangeJoinExec(
          planLater(left),
          planLater(right),
          a,
          b,
          spatialPredicate,
          extraCondition) :: Nil
      case Some((_, _, true)) =>
        logInfo(
          s"Planning spatial join for $relationship relationship with swapped left and right shapes")
        val invSpatialPredicate = SpatialPredicate.inverse(spatialPredicate)
        RangeJoinExec(
          planLater(left),
          planLater(right),
          b,
          a,
          invSpatialPredicate,
          extraCondition) :: Nil
      case None =>
        logInfo(
          s"Spatial join for $relationship with arguments not aligned " +
            "with join relations is not supported")
        Nil
    }
  }

  /**
   * Plans ST_KNN over geographies as a broadcast join. ST_KNN cannot be evaluated one pair at a
   * time, so unlike the other geography predicates it has no row-by-row fallback: a join that
   * cannot be planned here is rejected with an error that says how to make it plannable.
   */
  private def planGeographyKNNJoin(
      detection: JoinQueryDetection,
      joinType: JoinType,
      broadcastLeft: Boolean,
      broadcastRight: Boolean): Seq[SparkPlan] = {
    if (joinType != Inner) {
      throw new UnsupportedOperationException(
        s"ST_KNN on geography supports inner joins only, but the join type is $joinType")
    }
    if (!broadcastLeft && !broadcastRight) {
      throw new UnsupportedOperationException(
        "ST_KNN on geography requires a broadcast join. Add a broadcast hint to one side of " +
          "the join, or raise sedona.join.autoBroadcastJoinThreshold so that the smaller side " +
          "is broadcast automatically.")
    }

    val k = detection.distance.get
    val kValue: Int = k.eval().asInstanceOf[Int]
    require(kValue >= 1, "The number of neighbors (k) must be equal or greater than 1.")

    // The first argument of ST_KNN is the query shape and the second is the object shape.
    val queryShape = detection.leftShape
    val objectShape = detection.rightShape
    val querySide =
      matchExpressionsToPlans(queryShape, objectShape, detection.left, detection.right) match {
        case Some((_, _, false)) => LeftSide
        case Some((_, _, true)) => RightSide
        case None =>
          throw new UnsupportedOperationException(
            "The two geographies of ST_KNN must come from different sides of the join")
      }

    BroadcastGeographyKNNJoinExec(
      planLater(detection.left),
      planLater(detection.right),
      queryShape,
      objectShape,
      broadcastSide = if (broadcastLeft) LeftSide else RightSide,
      querySide,
      k,
      detection.extraCondition,
      detection.includeTieBreakers) :: Nil
  }

  /**
   * The value of the include_tie_breakers argument of ST_KNN. Like k, it is a property of the
   * join and not of a pair of rows, so it has to be a constant.
   */
  private def knnIncludeTieBreakers(argument: Expression): Boolean = {
    val value = if (argument.foldable) argument.eval() else null
    require(
      value != null,
      "The include_tie_breakers argument of ST_KNN must be a constant true or false")
    value.asInstanceOf[Boolean]
  }

  private def planKNNJoin(
      left: LogicalPlan,
      right: LogicalPlan,
      children: Seq[Expression],
      joinType: JoinType,
      distance: Expression,
      isGeography: Boolean,
      condition: Expression,
      extraCondition: Option[Expression] = None,
      includeTieBreakers: Option[Boolean] = None): Seq[SparkPlan] = {

    if (joinType != Inner) {
      return Nil
    }

    // validate the k value
    val kValue: Int = distance.eval().asInstanceOf[Int]
    require(kValue >= 1, "The number of neighbors (k) must be equal or greater than 1.")

    val leftShape = children.head
    val rightShape = children.tail.head

    val querySide = matchExpressionsToPlans(leftShape, rightShape, left, right) match {
      case Some((_, _, false)) =>
        LeftSide
      case Some((_, _, true)) =>
        RightSide
      case None =>
        Nil
    }

    logInfo(
      "Planning knn join, left side is for queries and right size is for the object to be searched")
    KNNJoinExec(
      planLater(left),
      planLater(right),
      leftShape,
      rightShape,
      joinType,
      distance,
      spatialPredicate = null,
      isGeography,
      condition,
      extraCondition,
      includeTieBreakers) :: Nil
  }

  private def planDistanceJoin(
      left: LogicalPlan,
      right: LogicalPlan,
      children: Seq[Expression],
      joinType: JoinType,
      distance: Expression,
      spatialPredicate: SpatialPredicate,
      isGeography: Boolean,
      extraCondition: Option[Expression] = None): Seq[SparkPlan] = {

    if (joinType != Inner) {
      return Nil
    }

    val a = children.head
    val b = children.tail.head

    matchExpressionsToPlans(a, b, left, right) match {
      case Some((_, _, swappedLeftAndRight)) =>
        val (leftShape, rightShape) = if (swappedLeftAndRight) (b, a) else (a, b)
        matchDistanceExpressionToJoinSide(distance, left, right) match {
          case Some(LeftSide) =>
            logInfo("Planning spatial distance join, distance bound to left relation")
            DistanceJoinExec(
              planLater(left),
              planLater(right),
              leftShape,
              rightShape,
              distance,
              distanceBoundToLeft = true,
              spatialPredicate,
              isGeography,
              extraCondition) :: Nil
          case Some(RightSide) =>
            logInfo("Planning spatial distance join, distance bound to right relation")
            DistanceJoinExec(
              planLater(left),
              planLater(right),
              leftShape,
              rightShape,
              distance,
              distanceBoundToLeft = false,
              spatialPredicate,
              isGeography,
              extraCondition) :: Nil
          case _ =>
            logInfo(
              "Spatial distance join for ST_Distance with non-scalar distance " +
                "that is not a computation over just one side of the join is not supported")
            Nil
        }
      case None =>
        logInfo(
          "Spatial distance join for ST_Distance with arguments not " +
            "aligned with join relations is not supported")
        Nil
    }
  }

  private def planBroadcastJoin(
      left: LogicalPlan,
      right: LogicalPlan,
      children: Seq[Expression],
      joinType: JoinType,
      spatialPredicate: SpatialPredicate,
      indexType: IndexType,
      broadcastLeft: Boolean,
      broadcastRight: Boolean,
      isGeography: Boolean,
      extraCondition: Option[Expression],
      distance: Option[Expression],
      geographyShape: Boolean = false,
      includeTieBreakers: Option[Boolean] = None): Seq[SparkPlan] = {

    val broadcastSide = joinType match {
      case Inner if broadcastLeft => Some(LeftSide)
      case Inner if broadcastRight => Some(RightSide)
      case LeftSemi if broadcastRight => Some(RightSide)
      case LeftAnti if broadcastRight => Some(RightSide)
      case LeftOuter if broadcastRight => Some(RightSide)
      case RightOuter if broadcastLeft => Some(LeftSide)
      case _ => None
    }

    if (broadcastSide.isEmpty) {
      return Nil
    }

    if (spatialPredicate == SpatialPredicate.KNN) {
      {
        // validate the k value for KNN join
        val kValue: Int = distance.get.eval().asInstanceOf[Int]
        require(kValue >= 1, "The number of neighbors (k) must be equal or greater than 1.")

        val leftShape = children.head
        val rightShape = children.tail.head

        val querySide = matchExpressionsToPlans(leftShape, rightShape, left, right) match {
          case Some((_, _, false)) =>
            LeftSide
          case Some((_, _, true)) =>
            RightSide
          case None =>
            Nil
        }
        if (querySide == broadcastSide.get) {
          // broadcast is on query side
          return BroadcastQuerySideKNNJoinExec(
            planLater(left),
            planLater(right),
            leftShape,
            rightShape,
            broadcastSide.get,
            joinType,
            k = distance.get,
            useApproximate = false,
            spatialPredicate,
            isGeography,
            condition = null,
            extraCondition = extraCondition,
            includeTieBreakers = includeTieBreakers) :: Nil
        } else {
          // broadcast is on object side
          return BroadcastObjectSideKNNJoinExec(
            planLater(left),
            planLater(right),
            leftShape,
            rightShape,
            broadcastSide.get,
            joinType,
            k = distance.get,
            useApproximate = false,
            spatialPredicate,
            isGeography,
            condition = null,
            extraCondition = extraCondition,
            includeTieBreakers = includeTieBreakers) :: Nil
        }
      }
    }

    val a = children.head
    val b = children.tail.head
    val isRasterPredicate =
      a.dataType.isInstanceOf[RasterUDT] || b.dataType.isInstanceOf[RasterUDT]

    val relationship =
      (distance, spatialPredicate, isGeography, extraCondition, isRasterPredicate) match {
        case (Some(_), SpatialPredicate.INTERSECTS, false, Some(ST_DWithin(Seq(_*))), false) =>
          "ST_DWithin"
        case (Some(_), SpatialPredicate.INTERSECTS, false, Some(ST_3DDWithin(Seq(_*))), false) =>
          "ST_3DDWithin"
        case (Some(_), SpatialPredicate.INTERSECTS, false, _, false) => "ST_Distance <="
        case (Some(_), _, false, _, false) => "ST_Distance <"
        case (Some(_), SpatialPredicate.INTERSECTS, true, Some(ST_DWithin(Seq(_*))), false) =>
          "ST_DWithin(useSpheroid = true)"
        case (Some(_), SpatialPredicate.INTERSECTS, true, _, false) =>
          "ST_Distance (Geography) <="
        case (Some(_), _, true, _, false) => "ST_Distance (Geography) <"
        case (None, _, false, _, false) => s"ST_$spatialPredicate"
        case (None, _, false, _, true) => s"RS_$spatialPredicate"
        case (None, _, true, _, false) =>
          throw new UnsupportedOperationException("Geography joins are not yet supported")
        case (None, _, true, _, true) =>
          throw new UnsupportedOperationException(
            "Geography joins are not yet supported for raster predicates")
        case (Some(_), _, true, _, true) =>
          throw new UnsupportedOperationException(
            "Geography distance joins are not yet supported for raster predicates")
        case (Some(_), _, false, _, true) => "RS_DWithin"
      }
    val (distanceOnIndexSide, distanceOnStreamSide) = distance
      .map { distanceExpr =>
        matchDistanceExpressionToJoinSide(distanceExpr, left, right) match {
          case Some(side) =>
            if (geographyShape) {
              // Geography distance joins read the per-row radius from the stream-side
              // GeographyJoinShape inside GeographyDistanceRefiner, so the radius MUST
              // be available on the streamed side. The stream-side expression is later
              // re-bound against `streamed.output` in BroadcastIndexJoinExec, so we
              // can only forward it to the stream side when it is either a literal
              // (no references) or already bound to the streamed side.
              if (distanceExpr.references.isEmpty) {
                // Literal: keep build-side expansion AND populate stream-side radius.
                (Some(distanceExpr), Some(distanceExpr))
              } else if (broadcastSide.get == side) {
                // Non-literal expression bound to the broadcast/index side cannot be
                // re-bound against streamed.output. Reject up front rather than
                // planning a broadcast geography join that will fail at execution.
                throw new UnsupportedOperationException(
                  "Geography distance broadcast joins do not support non-literal " +
                    "distance expressions bound to the broadcast/index side; bind " +
                    "the distance expression to the streamed side or use a literal.")
              } else {
                // Bound to the streamed side: stream-only (no build-side expansion).
                (None, Some(distanceExpr))
              }
            } else {
              if (broadcastSide.get == side) (Some(distanceExpr), None)
              else if (distanceExpr.references.isEmpty) (Some(distanceExpr), None)
              else (None, Some(distanceExpr))
            }
          case _ =>
            throw new IllegalArgumentException(
              "Distance expression must be bound to one side of the join")
        }
      }
      .getOrElse((None, None))

    matchExpressionsToPlans(a, b, left, right) match {
      case Some((_, _, swapped)) =>
        logInfo(s"Planning spatial join for $relationship relationship")
        val (leftPlan, rightPlan, streamShape, windowSide) = (broadcastSide.get, swapped) match {
          case (LeftSide, false) => // Broadcast the left side, windows on the left
            (
              SpatialIndexExec(
                planLater(left),
                a,
                indexType,
                isRasterPredicate,
                isGeography,
                distanceOnIndexSide,
                geographyShape),
              planLater(right),
              b,
              LeftSide)
          case (LeftSide, true) => // Broadcast the left side, objects on the left
            (
              SpatialIndexExec(
                planLater(left),
                b,
                indexType,
                isRasterPredicate,
                isGeography,
                distanceOnIndexSide,
                geographyShape),
              planLater(right),
              a,
              RightSide)
          case (RightSide, false) => // Broadcast the right side, windows on the left
            (
              planLater(left),
              SpatialIndexExec(
                planLater(right),
                b,
                indexType,
                isRasterPredicate,
                isGeography,
                distanceOnIndexSide,
                geographyShape),
              a,
              LeftSide)
          case (RightSide, true) => // Broadcast the right side, objects on the left
            (
              planLater(left),
              SpatialIndexExec(
                planLater(right),
                a,
                indexType,
                isRasterPredicate,
                isGeography,
                distanceOnIndexSide,
                geographyShape),
              b,
              RightSide)
        }
        BroadcastIndexJoinExec(
          leftPlan,
          rightPlan,
          streamShape,
          broadcastSide.get,
          windowSide,
          joinType,
          spatialPredicate,
          extraCondition,
          distanceOnStreamSide,
          geographyShape) :: Nil
      case None =>
        logInfo(
          s"Spatial join for $relationship with arguments not aligned " +
            "with join relations is not supported")
        Nil
    }
  }

  /**
   * Check if the given condition is an equi-join between the given plans. This method basically
   * replicates the logic of
   * [[org.apache.spark.sql.catalyst.planning.ExtractEquiJoinKeys.unapply]] but it does not
   * populate the join keys.
   *
   * @param left
   *   left side of the join
   * @param right
   *   right side of the join
   * @param condition
   *   join condition
   * @return
   *   true if the condition is an equi-join between the given plans
   */
  private def isEquiJoin(
      left: LogicalPlan,
      right: LogicalPlan,
      condition: Option[Expression]): Boolean = {
    val predicates = condition.map(splitConjunctivePredicates).getOrElse(Nil)
    predicates.exists {
      case EqualTo(l, r) if l.references.isEmpty || r.references.isEmpty => false
      case EqualTo(l, r) if matches(l, left) && matches(r, right) => true
      case EqualTo(l, r) if matches(l, right) && matches(r, left) => true
      case EqualNullSafe(l, r) if matches(l, left) && matches(r, right) => true
      case EqualNullSafe(l, r) if matches(l, right) && matches(r, left) => true
      case _ => false
    }
  }

  /**
   * Find the first filter expression in the given plan.
   * @param plan
   *   logical plan
   * @return
   *   filter expression if found, None otherwise
   */
  private def findFilterExpression(plan: LogicalPlan): Option[String] = {
    plan match {
      case Filter(condition, _) => Some(condition.getClass.getSimpleName)
      case _ => plan.children.flatMap(findFilterExpression).headOption
    }
  }

  /**
   * Check if the filters in the given plan are supported.
   * @param plan
   *   logical plan
   */
  private def checkPlanFilters(plan: LogicalPlan): Unit = {
    val unsupportedFilters = Map(
      "ST_KNN" -> "ST_KNN filter is not yet supported in the join query")

    val filterInExpression: Option[String] = findFilterExpression(plan)

    filterInExpression match {
      case Some(filter) if unsupportedFilters.contains(filter) =>
        throw new UnsupportedOperationException(unsupportedFilters(filter))
      case _ => // Do nothing
    }
  }

  /**
   * Check if the given logic plan has a filter that can be pushed down to the data source.
   * @param plan
   * @return
   */
  private def containPlanFilterPushdown(plan: LogicalPlan): Boolean = {
    plan match {
      case Filter(condition, child) =>
        // If a Filter node is found, check if it is applied to a scan relation (indicating potential pushdown)
        child match {
          case _: LogicalRelation | _: DataSourceV2ScanRelation =>
            true
          case _ => containPlanFilterPushdown(child)
        }

      // Continue recursively checking for other potential cases
      case Project(_, child) => containPlanFilterPushdown(child)
      case Join(left, right, _, _, _) =>
        containPlanFilterPushdown(left) || containPlanFilterPushdown(right)
      case a: Aggregate => containPlanFilterPushdown(a.child)
      case _: LogicalRelation | _: DataSourceV2ScanRelation => false

      // Default case to check other children
      case other => other.children.exists(containPlanFilterPushdown)
    }
  }
}
