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

import org.apache.sedona.common.Constructors
import org.apache.sedona.common.geography.{Constructors => GeographyConstructors}
import org.apache.sedona.common.S2Geography.{Geography, WKBGeography, WKBWriter => GeographyWKBWriter}
import org.apache.sedona.common.utils.RasterUtils
import org.apache.sedona.core.spatialRDD.SpatialRDD
import org.apache.sedona.core.utils.SedonaConf
import org.apache.sedona.sql.utils.{GeometrySerializer, RasterSerializer}
import org.apache.spark.{NarrowDependency, Partition, TaskContext}
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{Expression, UnsafeRow}
import org.apache.spark.sql.execution.SparkPlan
import org.apache.spark.sql.sedona_sql.UDT.{Box2DUDT, Box3DUDT, RasterUDT}
import org.apache.spark.sql.sedona_sql.expressions.SerdeAware
import org.apache.spark.sql.sedona_sql.types.SpatialTypeSupport
import org.apache.spark.util.AccumulatorV2
import org.geotools.api.referencing.crs.CoordinateReferenceSystem
import org.locationtech.jts.geom.{Envelope, Geometry, GeometryFactory}
import org.locationtech.jts.io.ByteOrderValues

trait TraitJoinQueryBase {
  self: SparkPlan =>

  def toSpatialRddPair(
      leftRdd: RDD[UnsafeRow],
      leftShapeExpr: Expression,
      rightRdd: RDD[UnsafeRow],
      rightShapeExpr: Expression): (SpatialRDD[Geometry], SpatialRDD[Geometry]) = {
    if (leftShapeExpr.dataType.isInstanceOf[RasterUDT] || rightShapeExpr.dataType
        .isInstanceOf[RasterUDT]) {
      val (seenOnTheLeft, seenOnTheRight) = countTheCRSOfTheInputs(everyValueNeedsACRS = false)
      (
        toWGS84EnvelopeRDD(leftRdd, leftShapeExpr, seenOnTheLeft),
        toWGS84EnvelopeRDD(rightRdd, rightShapeExpr, seenOnTheRight))
    } else {
      (toSpatialRDD(leftRdd, leftShapeExpr), toSpatialRDD(rightRdd, rightShapeExpr))
    }
  }

  // What the values of the two inputs of a join on a raster predicate say of their CRS, the left
  // input first, and whether the join needs a CRS on every value. It is there once
  // countTheCRSOfTheInputs was asked for it.
  @transient private var crsOfTheInputs: Option[
    (TraitJoinQueryBase.CRSOfAColumnSoFar, TraitJoinQueryBase.CRSOfAColumnSoFar, Boolean)] = None

  /**
   * Has the values of the two inputs of a join on a raster predicate counted by their CRS where
   * the join goes through them, for [[checkCRSOfTheColumns]].
   *
   * @param everyValueNeedsACRS
   *   whether the join is on RS_DWithin
   * @return
   *   what the left input and the right input are to tell of each of their values
   */
  protected def countTheCRSOfTheInputs(everyValueNeedsACRS: Boolean)
      : (TraitJoinQueryBase.CRSOfAValue => Unit, TraitJoinQueryBase.CRSOfAValue => Unit) = {
    val left = new TraitJoinQueryBase.CRSOfAColumnSoFar
    val right = new TraitJoinQueryBase.CRSOfAColumnSoFar
    sparkContext.register(left)
    sparkContext.register(right)
    crsOfTheInputs = Some((left, right, everyValueNeedsACRS))
    (value => left.add(value), value => right.add(value))
  }

  /**
   * Fails a join on a raster predicate whose two columns cannot be compared, see
   * [[TraitJoinQueryBase.checkCRSOfTheColumns]]. The join calls it when its two inputs are ready
   * to be shuffled into the partitions they are joined in.
   *
   * No input is read once more for it. The shuffle goes through every value of both inputs, and
   * the join needs it done anyway: it is done here, the values are counted in it, and the two
   * columns are checked before a pair is compared. The join then reads what was shuffled.
   *
   * Nothing is shuffled and nothing is checked where the input that sets the partitions is empty:
   * such a join has no pair.
   */
  protected def checkCRSOfTheColumns(
      leftShapes: SpatialRDD[Geometry],
      rightShapes: SpatialRDD[Geometry]): Unit = {
    for ((left, right, everyValueNeedsACRS) <- crsOfTheInputs
      if leftShapes.spatialPartitionedRDD != null && rightShapes.spatialPartitionedRDD != null) {
      new TraitJoinQueryBase.After(
        Seq(leftShapes.spatialPartitionedRDD.rdd, rightShapes.spatialPartitionedRDD.rdd))
        .foreach(_ => ())
      TraitJoinQueryBase.checkCRSOfTheColumns(left.value, right.value, everyValueNeedsACRS)
    }
  }

  def toSpatialRDD(rdd: RDD[UnsafeRow], shapeExpression: Expression): SpatialRDD[Geometry] = {
    val spatialRdd = new SpatialRDD[Geometry]
    spatialRdd.setRawSpatialRDD(
      rdd
        .map { x =>
          // Null shape rows materialise as an empty geometry collection so they carry the row
          // payload through the partitioner / index without participating in any spatial match
          // — mirrors the pre-existing `GeometrySerializer.deserialize(null)` fallback.
          val shape = TraitJoinQueryBase.shapeToGeometryOrEmpty(shapeExpression, x)
          shape.setUserData(x.copy)
          shape
        }
        .toJavaRDD())
    spatialRdd
  }

  /**
   * Builds a SpatialRDD from a geography column. Each row becomes a JTS geometry whose envelope
   * is the Geography's lat/lng bounding rectangle (full-longitude when the rectangle wraps the
   * antimeridian). The Geography object is carried alongside the original row in `userData` via
   * [[GeographyJoinShape]] so the join executor can perform S2-based predicate refinement and
   * emit the row. A row whose Geography is NULL or empty is left out: it matches nothing.
   */
  def toGeographySpatialRDD(
      rdd: RDD[UnsafeRow],
      shapeExpression: Expression): SpatialRDD[Geometry] = {
    val spatialRdd = new SpatialRDD[Geometry]
    spatialRdd.setRawSpatialRDD(
      rdd
        .flatMap { x =>
          val geog = TraitJoinQueryBase.shapeToGeography(shapeExpression, x)
          if (geog == null) {
            None
          } else {
            Option(JoinedGeometry.geographyJoinShape(geog, x.copy, 0.0, expand = false))
          }
        }
        .toJavaRDD())
    spatialRdd
  }

  def toWGS84EnvelopeRDD(
      rdd: RDD[UnsafeRow],
      shapeExpression: Expression,
      seen: TraitJoinQueryBase.CRSOfAValue => Unit = TraitJoinQueryBase.unseen)
      : SpatialRDD[Geometry] = {
    // This RDD is for performing raster-geometry or raster-raster join, where we need to perform implicit CRS
    // transformation for both sides. We use expanded WGS84 envelope as the joined geometries and perform a
    // coarse-grained spatial join. `seen` is told of each value what its CRS is.
    val spatialRdd = new SpatialRDD[Geometry]
    val wgs84EnvelopeRdd = if (shapeExpression.dataType.isInstanceOf[RasterUDT]) {
      rdd.map { row =>
        val raster =
          RasterSerializer.deserialize(shapeExpression.eval(row).asInstanceOf[Array[Byte]])
        seen(JoinedGeometryRaster.crsOfARaster(raster))
        val shape = JoinedGeometryRaster.rasterToWGS84Envelope(raster)
        shape.setUserData(row.copy)
        shape
      }
    } else {
      rdd.map { row =>
        val value = TraitJoinQueryBase.shapeToGeometry(shapeExpression, row)
        if (value != null) {
          seen(TraitJoinQueryBase.crsOfAGeometry(value))
        }
        val geometry =
          if (value == null) new GeometryFactory().createGeometryCollection() else value
        val shape = JoinedGeometryRaster.geometryToWGS84Envelope(geometry)
        shape.setUserData(row.copy)
        shape
      }
    }
    spatialRdd.setRawSpatialRDD(wgs84EnvelopeRdd)
    spatialRdd
  }

  def toExpandedEnvelopeRDD(
      rdd: RDD[UnsafeRow],
      shapeExpression: Expression,
      boundRadius: Expression,
      isGeography: Boolean): SpatialRDD[Geometry] = {
    val spatialRdd = new SpatialRDD[Geometry]
    spatialRdd.setRawSpatialRDD(
      rdd
        .map { x =>
          val shape = TraitJoinQueryBase.shapeToGeometryOrEmpty(shapeExpression, x)
          val distance = boundRadius.eval(x).asInstanceOf[Double]
          val expandedEnvelope =
            JoinedGeometry.geometryToExpandedEnvelope(shape, distance, isGeography)
          expandedEnvelope.setUserData(x.copy)
          expandedEnvelope
        }
        .toJavaRDD())
    spatialRdd
  }

  /**
   * Raster variant of [[toExpandedEnvelopeRDD]] for distance joins with raster predicates. Each
   * row's shape (raster or geometry) is first projected to a WGS84 envelope (matching the
   * non-distance raster path in [[toWGS84EnvelopeRDD]]) and then expanded by `boundRadius` meters
   * using the Haversine polar-radius approximation — the same envelope expansion the
   * `ST_DistanceSphere` distance-join uses. Treating `boundRadius` as meters everywhere (rather
   * than the input CRS's native unit) keeps the coarse R-tree filter and the per-row `RS_DWithin`
   * predicate aligned on a single unit.
   *
   * Polar and antimeridian-crossing rasters already span half or more of the globe in their
   * planar WGS84 envelope; for those rows the helper substitutes a global envelope so the R-tree
   * filter pairs them with every counterpart and the per-row S2 predicate produces the final
   * answer. Mid-latitude rasters retain the tight Haversine bound.
   */
  def toExpandedWGS84EnvelopeRDD(
      rdd: RDD[UnsafeRow],
      shapeExpression: Expression,
      boundRadius: Expression,
      seen: TraitJoinQueryBase.CRSOfAValue => Unit = TraitJoinQueryBase.unseen)
      : SpatialRDD[Geometry] = {
    val spatialRdd = new SpatialRDD[Geometry]
    val expandedRdd = rdd.map { row =>
      val envelope = TraitJoinQueryBase.shapeToWGS84Envelope(shapeExpression, row, seen)
      val baseShape =
        if (envelope == null) new GeometryFactory().createGeometryCollection() else envelope
      val distance = boundRadius.eval(row).asInstanceOf[Double]
      val expanded = expandRasterFilterEnvelope(baseShape, distance)
      expanded.setUserData(row.copy)
      expanded
    }
    spatialRdd.setRawSpatialRDD(expandedRdd)
    spatialRdd
  }

  /**
   * Compute the R-tree filter envelope for a single side of a raster distance join. Mid-latitude
   * / single-hemisphere rasters get a Haversine-expanded envelope (tight, optimization-friendly).
   * Footprints whose planar WGS84 envelope already spans more than half the globe in longitude or
   * grazes a pole fall back to a world envelope so the coarse filter never excludes a true match
   * — the per-row S2 predicate decides correctness for those rows.
   */
  private[join] def expandRasterFilterEnvelope(
      baseShape: Geometry,
      distance: Double): Geometry = {
    // An empty shape (e.g. the empty GeometryCollection substituted for a NULL raster/geometry)
    // must stay empty: expanding its degenerate envelope by `distance` would yield a non-empty
    // filter geometry that spuriously matches rows the predicate should never join.
    if (baseShape.isEmpty) {
      return baseShape
    }
    val envelope = baseShape.getEnvelopeInternal
    val touchesPole = envelope.getMaxY >= 90.0 || envelope.getMinY <= -90.0
    val tooWide = envelope.getWidth > 180.0
    if (touchesPole || tooWide) {
      baseShape.getFactory.toGeometry(new Envelope(-180, 180, -90, 90))
    } else {
      JoinedGeometry.geometryToExpandedEnvelope(
        baseShape.getFactory.toGeometry(withGreatCircles(envelope)),
        distance,
        isGeography = true)
    }
  }

  private def withGreatCircles(envelope: Envelope): Envelope = {
    val cosHalfWidth = math.cos(math.toRadians(envelope.getWidth / 2))
    def furthest(latitude: Double): Double = {
      val radians = math.toRadians(latitude)
      math.toDegrees(math.atan2(math.sin(radians), math.cos(radians) * cosHalfWidth))
    }
    val south = envelope.getMinY
    val north = envelope.getMaxY
    new Envelope(
      envelope.getMinX,
      envelope.getMaxX,
      if (south < 0) math.min(south, furthest(south)) else south,
      if (north > 0) math.max(north, furthest(north)) else north)
  }

  /**
   * Geography variant of [[toExpandedEnvelopeRDD]]. Each row becomes a JTS geometry whose
   * envelope is the Geography's lat/lng bounding rectangle expanded by `boundRadius` meters using
   * the Haversine-based polar-radius approximation in
   * [[JoinedGeometry.geometryToExpandedEnvelope]] (with `isGeography=true`). The Geography object
   * and per-row radius are carried alongside the original row in `userData` via
   * [[GeographyJoinShape]] so the join executor can perform S2-based ST_DWithin refinement. A row
   * whose Geography is NULL or empty is left out: it matches nothing.
   */
  def toExpandedGeographyEnvelopeRDD(
      rdd: RDD[UnsafeRow],
      shapeExpression: Expression,
      boundRadius: Expression): SpatialRDD[Geometry] = {
    val spatialRdd = new SpatialRDD[Geometry]
    spatialRdd.setRawSpatialRDD(
      rdd
        .flatMap { x =>
          val geog = TraitJoinQueryBase.shapeToGeography(shapeExpression, x)
          if (geog == null) {
            None
          } else {
            val distance = boundRadius.eval(x).asInstanceOf[Double]
            Option(JoinedGeometry.geographyJoinShape(geog, x.copy, distance, expand = true))
          }
        }
        .toJavaRDD())
    spatialRdd
  }

  def doSpatialPartitioning(
      dominantShapes: SpatialRDD[Geometry],
      followerShapes: SpatialRDD[Geometry],
      numPartitions: Integer,
      sedonaConf: SedonaConf): Unit = {
    if (dominantShapes.approximateTotalCount > 0 && numPartitions > 0) {
      dominantShapes.spatialPartitioning(sedonaConf.getJoinGridType, numPartitions)
      followerShapes.spatialPartitioning(dominantShapes.getPartitioner)
    }
  }
}

object TraitJoinQueryBase {

  /**
   * Materialise a shape column value as a JTS [[Geometry]]. Box2D-typed columns are turned into
   * the closed rectangular polygon implied by their `(xmin, ymin, xmax, ymax)` bounds; Box3D
   * columns are projected to their XY footprint (`xmin, ymin, xmax, ymax`) and the Z axis is
   * re-checked per candidate pair by the scalar Box3D predicate that `JoinQueryDetector` folds
   * into the join's `extraCondition`. Geometry and geography inputs use their typed computational
   * boundaries.
   *
   * Producing a JTS rectangle here lets the rest of the join machinery — partitioner, R-tree
   * `IndexBuilder`, refine evaluator — stay shape-agnostic. JTS already short-circuits
   * rectangle-rectangle predicates (`Polygon.isRectangle` triggers `RectangleIntersects` /
   * `RectangleContains`), so a Box2D-on-Box2D `ST_Intersects` join naturally pays only the
   * four-double envelope comparison at refine time.
   *
   * Inverted Box2D bounds (`xmin > xmax` / `ymin > ymax`) are rejected with the same
   * `IllegalArgumentException` raised by `Predicates.boxIntersects` / `boxContains`. Inverted
   * bounds have no defined planar meaning today (they are reserved for future
   * antimeridian-wraparound semantics on Geography bboxes) and would silently mis-prune the
   * R-tree if accepted here. Box3D applies the same check on all three axes — Z has no wraparound
   * convention.
   *
   * Returns `null` when the shape column evaluates to NULL; the caller is expected to either skip
   * the row or substitute an empty geometry.
   */
  def shapeToGeometry(shapeExpression: Expression, row: InternalRow): Geometry = {
    // Only unwrap native geometry adapters. A native Geography is not a JTS Geometry.
    val direct = SpatialTypeSupport.unwrapGeometryInput(shapeExpression)
    if (SpatialTypeSupport.isGeometry(direct.dataType)) {
      return direct match {
        case aware: SerdeAware =>
          val geometry = aware.evalWithoutSerialization(row).asInstanceOf[Geometry]
          // Join payloads mutate userData. Own the result even if an expression reuses it.
          if (geometry == null) null else geometry.copy()
        case _ => SpatialTypeSupport.deserializeGeometry(direct.eval(row), direct.dataType)
      }
    }
    if (SpatialTypeSupport.isGeography(direct.dataType)) {
      val geography = shapeToGeography(direct, row)
      return if (geography == null) null
      else GeographyConstructors.geogToGeometry(geography).copy()
    }
    val evaluated = direct.eval(row)
    if (evaluated == null) {
      null
    } else
      direct.dataType match {
        case _: Box2DUDT =>
          val box = evaluated.asInstanceOf[InternalRow]
          val xmin = box.getDouble(0)
          val ymin = box.getDouble(1)
          val xmax = box.getDouble(2)
          val ymax = box.getDouble(3)
          if (xmin > xmax || ymin > ymax) {
            throw new IllegalArgumentException(
              "Box2D join input has inverted bounds (xmin > xmax or ymin > ymax). " +
                "Planar Box2D predicates require ordered intervals; inverted bounds are " +
                "reserved for future antimeridian wraparound semantics.")
          }
          Constructors.polygonFromEnvelope(xmin, ymin, xmax, ymax)
        case _: Box3DUDT =>
          val box = evaluated.asInstanceOf[InternalRow]
          val xmin = box.getDouble(0)
          val ymin = box.getDouble(1)
          val zmin = box.getDouble(2)
          val xmax = box.getDouble(3)
          val ymax = box.getDouble(4)
          val zmax = box.getDouble(5)
          // Eager validation: every row in the dataset is inspected during index build, so any
          // inverted-bound row throws here even if it would not have matched anything. This is
          // a slightly broader failure surface than the prior row-by-row fallback (which only
          // threw on rows the join actually evaluated), but it matches the Box2D contract on
          // line above and the scalar Box3D predicate contract — those reject inverted bounds
          // outright on the grounds that Z has no wraparound convention.
          if (xmin > xmax || ymin > ymax || zmin > zmax) {
            throw new IllegalArgumentException(
              "Box3D join input has inverted bounds (xmin > xmax, ymin > ymax, or " +
                "zmin > zmax). Box3D predicates require ordered intervals on all three axes.")
          }
          // XY footprint only — the Z axis is rechecked per candidate by the scalar Box3D
          // predicate folded into `extraCondition`.
          Constructors.polygonFromEnvelope(xmin, ymin, xmax, ymax)
        case _ =>
          GeometrySerializer.deserialize(evaluated.asInstanceOf[Array[Byte]])
      }
  }

  /** Evaluate an S2 join input without an unnecessary SQL-byte round trip. */
  def shapeToGeography(shapeExpression: Expression, row: InternalRow): Geography = {
    require(
      SpatialTypeSupport.isGeography(shapeExpression.dataType),
      "Expected a geography join input")
    val direct = SpatialTypeSupport.unwrapGeographyInput(shapeExpression)
    direct match {
      case aware: SerdeAware =>
        aware.evalWithoutSerialization(row) match {
          case null => null
          case wkb: WKBGeography =>
            // Join indexes outlive the input row; a computed binary input may reuse its buffer.
            WKBGeography.fromWKB(wkb.getWKBBytes.clone(), wkb.getSRID)
          case geography: Geography =>
            // S2 function results may also be reused. Snapshot public WKB without a SQL wrapper.
            WKBGeography.fromWKB(
              new GeographyWKBWriter(2, ByteOrderValues.BIG_ENDIAN, false).write(geography),
              geography.getSRID)
        }
      case _ => SpatialTypeSupport.deserializeGeography(direct.eval(row), direct.dataType)
    }
  }

  /**
   * The raster payload format is unchanged; geometry inputs use their typed boundary. `seen` is
   * told of a value that is not null what its CRS is.
   */
  def shapeToWGS84Envelope(
      shapeExpression: Expression,
      row: InternalRow,
      seen: CRSOfAValue => Unit = unseen): Geometry = {
    if (shapeExpression.dataType.isInstanceOf[RasterUDT]) {
      val bytes = shapeExpression.eval(row).asInstanceOf[Array[Byte]]
      if (bytes == null) null
      else {
        val raster = RasterSerializer.deserialize(bytes)
        seen(JoinedGeometryRaster.crsOfARaster(raster))
        JoinedGeometryRaster.rasterToWGS84Envelope(raster)
      }
    } else {
      val geometry = shapeToGeometry(shapeExpression, row)
      if (geometry == null) null
      else {
        seen(crsOfAGeometry(geometry))
        JoinedGeometryRaster.geometryToWGS84Envelope(geometry)
      }
    }
  }

  /**
   * What one value of an input of a join on a raster predicate says of its CRS. A value says one
   * of three things, and the values of one join all say the same thing, see
   * [[checkCRSOfTheColumns]].
   */
  sealed trait CRSOfAValue

  /** A raster for which [[RasterUtils.hasCRS]] is false, or a geometry whose SRID is 0. */
  case object NoCRS extends CRSOfAValue

  /** A raster in a CRS that can be transformed to WGS84, or a geometry with an SRID. */
  case object CRSOnTheGlobe extends CRSOfAValue

  /** A raster in this local CRS, see [[RasterUtils.isLocalCRS]]. */
  case class LocalCRS(crs: CoordinateReferenceSystem) extends CRSOfAValue

  def crsOfAGeometry(geometry: Geometry): CRSOfAValue =
    if (geometry.getSRID > 0) CRSOnTheGlobe else NoCRS

  /** For a caller that does not ask what the CRS of the values is. */
  val unseen: CRSOfAValue => Unit = _ => ()

  /**
   * What the values of one input of a join on a raster predicate say of their CRS. Nulls say
   * nothing.
   *
   * @param withACRS
   *   some value is [[CRSOnTheGlobe]]
   * @param withoutACRS
   *   some value is [[NoCRS]]
   * @param localCRSs
   *   the definitions of the local CRSs that some raster is in, see
   *   [[RasterUtils.definitionOfLocalCRS]]. No more than two are kept: two are too many for a
   *   join.
   */
  case class CRSOfAColumn(withACRS: Boolean, withoutACRS: Boolean, localCRSs: Set[String]) {

    def and(other: CRSOfAColumn): CRSOfAColumn = CRSOfAColumn(
      withACRS || other.withACRS,
      withoutACRS || other.withoutACRS,
      (localCRSs ++ other.localCRSs).take(2))

    /** This column with one more value. It is this object where the value says nothing new. */
    def and(value: CRSOfAValue): CRSOfAColumn = value match {
      case NoCRS => if (withoutACRS) this else copy(withoutACRS = true)
      case CRSOnTheGlobe => if (withACRS) this else copy(withACRS = true)
      case LocalCRS(crs) =>
        val definition = RasterUtils.definitionOfLocalCRS(crs)
        if (localCRSs(definition)) this else copy(localCRSs = (localCRSs + definition).take(2))
    }

    override def toString: String = {
      val kinds =
        (if (withACRS) Seq("values with a CRS") else Nil) ++
          (if (withoutACRS) Seq("values without a CRS") else Nil) ++
          (localCRSs.size match {
            case 0 => Nil
            case 1 => Seq("rasters in a local CRS")
            case _ => Seq("rasters in more than one local CRS")
          })
      kinds match {
        case Seq() => "no values"
        case Seq(one) => one
        case _ => kinds.init.mkString(", ") + " and " + kinds.last
      }
    }
  }

  val noValues: CRSOfAColumn = CRSOfAColumn(withACRS = false, withoutACRS = false, Set.empty)

  /**
   * The rule of a join on a raster predicate for its two columns. Its values are all of one kind:
   * every value has a CRS, or none has, or every value is a raster in one and the same local CRS.
   *
   * A value is compared with a value of its kind only, as the predicate says for a pair. So the
   * index of the join holds the values by coordinates of one kind, and across two kinds it would
   * keep some pairs and drop others by coordinates that do not belong together. The join fails
   * for the two columns therefore, whichever of their pairs would have matched.
   *
   * RS_DWithin measures in meters on the globe and needs a CRS with a place on it on every value.
   *
   * @throws IllegalArgumentException
   *   if the two inputs cannot be joined
   */
  def checkCRSOfTheColumns(
      one: CRSOfAColumn,
      other: CRSOfAColumn,
      everyValueNeedsACRS: Boolean): Unit = {
    val both = one.and(other)
    if (everyValueNeedsACRS && (both.withoutACRS || both.localCRSs.nonEmpty)) {
      throw new IllegalArgumentException(
        "A join on RS_DWithin needs a CRS on every value, and not a local one, because " +
          s"RS_DWithin measures in meters on the globe. One input has $one and the other has " +
          s"$other. Set the missing CRS with RS_SetSRID, RS_SetCRS or ST_SetSRID. For a " +
          "distance in the units of the coordinates, join on " +
          "ST_DWithin(RS_ConvexHull(raster), geom, distance).")
    }
    val kinds = Seq(both.withACRS, both.withoutACRS, both.localCRSs.nonEmpty).count(identity)
    if (kinds > 1 || both.localCRSs.size > 1) {
      throw new IllegalArgumentException(
        "A join on a raster predicate compares values that all have a CRS, values that all " +
          "have none, or rasters that are all in the same local CRS. One input has " +
          s"$one and the other has $other. Set the missing CRS with RS_SetSRID, RS_SetCRS or " +
          "ST_SetSRID. To compare the coordinates as they are, remove every CRS with " +
          "RS_SetCRS(raster, '0') and ST_SetSRID(geom, 0).")
    }
  }

  /**
   * [[CRSOfAColumn]] of an input that a join goes through anyway. `add` is told of each value
   * where the input is gone through, and `value` is read on the driver once it has been.
   */
  class CRSOfAColumnSoFar extends AccumulatorV2[CRSOfAValue, CRSOfAColumn] {
    private var soFar = noValues

    // The local CRS that was added last. The rasters of a column that are in one CRS mostly
    // share its object, and its definition is then asked for once.
    @transient private var lastLocalCRS: CoordinateReferenceSystem = _

    override def isZero: Boolean = soFar == noValues

    override def copy(): CRSOfAColumnSoFar = {
      val copied = new CRSOfAColumnSoFar
      copied.soFar = soFar
      copied
    }

    override def reset(): Unit = {
      soFar = noValues
      lastLocalCRS = null
    }

    override def add(value: CRSOfAValue): Unit = value match {
      case LocalCRS(crs) if crs eq lastLocalCRS =>
      case LocalCRS(crs) =>
        soFar = soFar.and(value)
        lastLocalCRS = crs
      case _ => soFar = soFar.and(value)
    }

    override def merge(other: AccumulatorV2[CRSOfAValue, CRSOfAColumn]): Unit =
      soFar = soFar.and(other.value)

    override def value: CRSOfAColumn = soFar
  }

  /**
   * Checks each value of an input against an input that has been gone through, see
   * [[checkCRSOfTheColumns]]. A broadcast join has it told of each row it streams.
   */
  class CheckedAgainst(known: CRSOfAColumn, everyValueNeedsACRS: Boolean)
      extends (CRSOfAValue => Unit)
      with Serializable {

    // What the check says of a value does not change from one value to the next of its kind.
    private val takesNoCRS = takes(NoCRS)
    private val takesACRSOnTheGlobe = takes(CRSOnTheGlobe)
    @transient private var localCRSItTakes: CoordinateReferenceSystem = _

    private def check(value: CRSOfAValue): Unit =
      checkCRSOfTheColumns(known, noValues.and(value), everyValueNeedsACRS)

    private def takes(value: CRSOfAValue): Boolean =
      try {
        check(value)
        true
      } catch {
        case _: IllegalArgumentException => false
      }

    override def apply(value: CRSOfAValue): Unit = value match {
      case NoCRS if takesNoCRS =>
      case CRSOnTheGlobe if takesACRSOnTheGlobe =>
      case LocalCRS(crs) if crs eq localCRSItTakes =>
      case LocalCRS(crs) =>
        check(value)
        localCRSItTakes = crs
      case _ => check(value)
    }
  }

  /**
   * An RDD of nothing that comes after `rdds`. A job on it has the shuffles done that they need,
   * and reads none of their rows.
   */
  class After(rdds: Seq[RDD[_]])
      extends RDD[Unit](rdds.head.sparkContext, rdds.map(rdd => new ComesAfter(rdd))) {

    override protected def getPartitions: Array[Partition] = Array(TheOnePartition)

    override def compute(split: Partition, context: TaskContext): Iterator[Unit] = Iterator.empty
  }

  /** Comes after `rdd` and reads no partition of it. */
  private class ComesAfter(rdd: RDD[_])
      extends NarrowDependency[Any](rdd.asInstanceOf[RDD[Any]]) {
    override def getParents(partitionId: Int): Seq[Int] = Nil
  }

  private object TheOnePartition extends Partition {
    override def index: Int = 0
  }

  /**
   * Convenience wrapper that substitutes an empty geometry collection for NULL shapes. Used by
   * the partitioned-RDD path where each row must carry a non-null geometry so the original
   * `UnsafeRow` survives to outer-join output; spatial predicates against the empty geometry
   * produce no matches, matching the legacy `GeometrySerializer.deserialize(null)` behaviour.
   */
  def shapeToGeometryOrEmpty(shapeExpression: Expression, row: InternalRow): Geometry = {
    val shape = shapeToGeometry(shapeExpression, row)
    if (shape == null) new GeometryFactory().createGeometryCollection() else shape
  }
}
