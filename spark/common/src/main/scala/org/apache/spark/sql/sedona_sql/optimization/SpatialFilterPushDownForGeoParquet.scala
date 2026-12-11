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
package org.apache.spark.sql.sedona_sql.optimization

import org.apache.sedona.common.S2Geography.Geography
import org.apache.sedona.common.geometryObjects.Box2D
import org.apache.sedona.core.spatialOperator.SpatialPredicate
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.expressions.And
import org.apache.spark.sql.catalyst.expressions.Expression
import org.apache.spark.sql.catalyst.expressions.LessThan
import org.apache.spark.sql.catalyst.expressions.LessThanOrEqual
import org.apache.spark.sql.catalyst.expressions.Literal
import org.apache.spark.sql.catalyst.expressions.Not
import org.apache.spark.sql.catalyst.expressions.Or
import org.apache.spark.sql.catalyst.expressions.SubqueryExpression
import org.apache.spark.sql.catalyst.expressions.objects.StaticInvoke
import org.apache.spark.sql.catalyst.plans.logical.Filter
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.execution.datasources.DataSourceStrategy
import org.apache.spark.sql.execution.datasources.HadoopFsRelation
import org.apache.spark.sql.execution.datasources.LogicalRelation
import org.apache.spark.sql.execution.datasources.PushableColumn
import org.apache.spark.sql.execution.datasources.PushableColumnBase
import org.apache.spark.sql.execution.datasources.geoparquet.GeoParquetFileFormatBase
import org.apache.spark.sql.execution.datasources.geoparquet.GeoParquetSpatialFilter
import org.apache.spark.sql.execution.datasources.geoparquet.GeoParquetSpatialFilter.AndFilter
import org.apache.spark.sql.execution.datasources.geoparquet.GeoParquetSpatialFilter.Box2DLeafFilter
import org.apache.spark.sql.execution.datasources.geoparquet.GeoParquetSpatialFilter.Box2DPredicateKind
import org.apache.spark.sql.execution.datasources.geoparquet.GeoParquetSpatialFilter.DistanceLeafFilter
import org.apache.spark.sql.execution.datasources.geoparquet.GeoParquetSpatialFilter.GeographyLeafFilter
import org.apache.spark.sql.execution.datasources.geoparquet.GeoParquetSpatialFilter.GeometryAsGeographyLeafFilter
import org.apache.spark.sql.execution.datasources.geoparquet.GeoParquetSpatialFilter.LeafFilter
import org.apache.spark.sql.execution.datasources.geoparquet.GeoParquetSpatialFilter.OrFilter
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.sedona_sql.UDT.{Box2DUDT, Box3DUDT, GeometryUDT}
import org.apache.spark.sql.sedona_sql.expressions.{ST_AsEWKT, ST_Contains, ST_CoveredBy, ST_Covers, ST_Crosses, ST_DWithin, ST_Distance, ST_Equals, ST_Intersects, ST_OrderingEquals, ST_Overlaps, ST_SetSRID, ST_Touches, ST_Within}
import org.apache.spark.sql.sedona_sql.expressions.geography.ST_GeomToGeography
import org.apache.spark.sql.sedona_sql.optimization.ExpressionUtils.splitConjunctivePredicates
import org.apache.spark.sql.types.{BooleanType, DoubleType}
import org.apache.spark.sql.sedona_sql.types.SpatialTypeSupport
import org.locationtech.jts.geom.Geometry
import org.locationtech.jts.geom.Point

import scala.util.Try

class SpatialFilterPushDownForGeoParquet(sparkSession: SparkSession) extends Rule[LogicalPlan] {

  override def apply(plan: LogicalPlan): LogicalPlan = {
    val enableSpatialFilterPushDown =
      sparkSession.conf.get("spark.sedona.geoparquet.spatialFilterPushDown", "true").toBoolean
    if (!enableSpatialFilterPushDown) plan
    else {
      plan transform {
        case filter @ Filter(condition, lr: LogicalRelation) if isGeoParquetRelation(lr) =>
          val filters = splitConjunctivePredicates(condition)
          val normalizedFilters = DataSourceStrategy.normalizeExprs(filters, lr.output)
          val (_, normalizedFiltersWithoutSubquery) =
            normalizedFilters.partition(SubqueryExpression.hasSubquery)
          val geoParquetSpatialFilters =
            translateToGeoParquetSpatialFilters(normalizedFiltersWithoutSubquery)
          val hadoopFsRelation = lr.relation.asInstanceOf[HadoopFsRelation]
          val fileFormat = hadoopFsRelation.fileFormat.asInstanceOf[GeoParquetFileFormatBase]
          if (geoParquetSpatialFilters.isEmpty) filter
          else {
            val combinedSpatialFilter = geoParquetSpatialFilters.reduce(AndFilter)
            val newFileFormat = fileFormat.withSpatialPredicates(combinedSpatialFilter)
            val newRelation = hadoopFsRelation.copy(fileFormat = newFileFormat)(sparkSession)
            filter.copy(child = lr.copy(relation = newRelation))
          }
      }
    }
  }

  private def isGeoParquetRelation(lr: LogicalRelation): Boolean =
    lr.relation.isInstanceOf[HadoopFsRelation] &&
      lr.relation.asInstanceOf[HadoopFsRelation].fileFormat.isInstanceOf[GeoParquetFileFormatBase]

  /**
   * Whether a filter is pushed down for the geography that a query makes of a geometry column. It
   * is a filter for the bounding boxes that GeoParquet has of a file and of a row group.
   */
  protected def pushesGeographyOfGeometry: Boolean = true

  def translateToGeoParquetSpatialFilters(
      predicates: Seq[Expression]): Seq[GeoParquetSpatialFilter] = {
    val pushableColumn = new SpatialPushableColumn(
      PushableColumn(nestedPredicatePushdownEnabled = false))
    predicates.flatMap { predicate =>
      translateToGeoParquetSpatialFilter(predicate, pushableColumn)
    }
  }

  /**
   * The name of a column that a filter can be pushed down for. It is the name of the column as it
   * is, and not one to parse: a column with a dot in its name is not a pushable one, so the name
   * has no quotes but its own.
   */
  private class SpatialPushableColumn(underlying: PushableColumnBase) {
    // A spatial filter compares the planar bounding box of the geometry of a query with the
    // bounding box of a file. The edges of a geography are arcs on the sphere, which leave the
    // planar bounding box of their end points, so a predicate on a geography column is not
    // pushed down as one on a geometry column. GeographyPredicate has its own filter for it.
    def unapply(expression: Expression): Option[String] =
      if (SpatialTypeSupport.isGeography(expression.dataType)) None
      else underlying.unapply(SpatialTypeSupport.unwrapGeometryInput(expression))

    /** The name of a geography column that a filter can be pushed down for. */
    def geography(expression: Expression): Option[String] =
      if (!SpatialTypeSupport.isGeography(expression.dataType)) None
      else underlying.unapply(SpatialTypeSupport.unwrapGeographyInput(expression))

    /**
     * The name of a geometry column that `expression` makes geographies of, and that a filter can
     * be pushed down for.
     */
    def geographyOfGeometry(expression: Expression): Option[String] =
      function(SpatialTypeSupport.unwrapGeographyInput(expression)) match {
        case ST_GeomToGeography(Seq(geometry)) if hasGeographyOfEveryRow(geometry) =>
          // A geometry with another SRID has the same coordinates. A query sets one where a
          // geography needs it, with the function of Sedona or with that of Spark.
          function(SpatialTypeSupport.unwrapGeometryInput(geometry)) match {
            case ST_SetSRID(Seq(column, _)) => unapply(column)
            case invoke: StaticInvoke if invoke.functionName == "stGeomSetSrid" =>
              invoke.arguments.headOption.flatMap(unapply)
            case _ => unapply(geometry)
          }
        case _ => None
      }

    /**
     * Whether ST_GeomToGeography gives a geography for every row of `geometry`. Where the type of
     * Spark is the type of a geography, it fails at a geometry whose SRID is none of a geographic
     * CRS, as 0 and 3857. A file or a row group that a filter leaves out has no row to fail at,
     * so a filter is pushed down only for a type that has one SRID, which a geography takes.
     */
    private def hasGeographyOfEveryRow(geometry: Expression): Boolean =
      !SpatialTypeSupport.usesNativeTypes ||
        SpatialTypeSupport
          .geometrySrid(SpatialTypeSupport.unwrapGeometryInput(geometry).dataType)
          .exists(SpatialTypeSupport.supportsGeographySrid)

    private def function(expression: Expression): Expression =
      SpatialTypeSupport.unwrapResult(expression)
  }

  /** A geography of the query. */
  private object GeographyLiteral {
    def unapply(expression: Expression): Option[Geography] = expression match {
      case Literal(value, dataType)
          if value != null && SpatialTypeSupport.isGeography(dataType) =>
        Try(SpatialTypeSupport.deserializeGeography(value, dataType)).toOption.flatMap(Option(_))
      case _ => None
    }
  }

  /**
   * The filter for a predicate between a geography column and a geography of the query, in either
   * order. Each of these predicates holds only for two geographies that are within a distance of
   * each other: no distance for the topological ones.
   */
  private def translateGeographyPredicate(
      predicate: Expression,
      pushableColumn: SpatialPushableColumn): Option[GeoParquetSpatialFilter] = {
    val (operands, meters) = predicate match {
      case ST_Intersects(Seq(left, right)) => (Seq(left, right), 0.0)
      case ST_Contains(Seq(left, right)) => (Seq(left, right), 0.0)
      case ST_Within(Seq(left, right)) => (Seq(left, right), 0.0)
      case ST_Equals(Seq(left, right)) => (Seq(left, right), 0.0)
      case ST_DWithin(Seq(left, right, Literal(distance: Double, DoubleType))) =>
        (Seq(left, right), distance)
      case _ => (Nil, 0.0)
    }
    val found = operands match {
      case Seq(column, GeographyLiteral(query)) => Some(column -> query)
      case Seq(GeographyLiteral(query), column) => Some(column -> query)
      case _ => None
    }
    found.flatMap { case (column, query) =>
      pushableColumn
        .geography(column)
        .flatMap(GeographyLeafFilter.within(_, query, meters))
        // A geometry column that the query reads as geographies has a planar bounding box
        .orElse(
          Some(column)
            .filter(_ => pushesGeographyOfGeometry)
            .flatMap(pushableColumn.geographyOfGeometry)
            .flatMap(GeometryAsGeographyLeafFilter.within(_, query, meters)))
    }
  }

  private def translateToGeoParquetSpatialFilter(
      predicate: Expression,
      pushableColumn: SpatialPushableColumn): Option[GeoParquetSpatialFilter] = {
    object GeographyPredicate {
      def unapply(expression: Expression): Option[GeoParquetSpatialFilter] =
        translateGeographyPredicate(expression, pushableColumn)
    }
    predicate match {
      case And(left, right) =>
        val spatialFilterLeft = translateToGeoParquetSpatialFilter(left, pushableColumn)
        val spatialFilterRight = translateToGeoParquetSpatialFilter(right, pushableColumn)
        (spatialFilterLeft, spatialFilterRight) match {
          case (Some(l), Some(r)) => Some(AndFilter(l, r))
          case (Some(l), None) => Some(l)
          case (None, Some(r)) => Some(r)
          case _ => None
        }

      case Or(left, right) =>
        for {
          spatialFilterLeft <- translateToGeoParquetSpatialFilter(left, pushableColumn)
          spatialFilterRight <- translateToGeoParquetSpatialFilter(right, pushableColumn)
        } yield OrFilter(spatialFilterLeft, spatialFilterRight)

      case Not(_) => None

      case GeographyPredicate(filter) => Some(filter)

      // Box2D-on-Box2D variants of ST_Intersects / ST_Contains push down as Parquet row-group
      // filters on the column's underlying (xmin, ymin, xmax, ymax) double leaves. Pruning is done
      // by Parquet's stats-based skipping against the column's recorded min/max, which is sound
      // regardless of how the writer chose the per-row Box2D values. Matched here before the
      // Geometry-typed cases so the Box2D arms don't fall through to `GeometryUDT.deserialize`.
      case ST_Intersects(Seq(pushableColumn(name), Literal(v, _: Box2DUDT))) =>
        extractBox2DLiteral(v).map(qb => Box2DLeafFilter(name, Box2DPredicateKind.Intersects, qb))
      case ST_Intersects(Seq(Literal(v, _: Box2DUDT), pushableColumn(name))) =>
        extractBox2DLiteral(v).map(qb => Box2DLeafFilter(name, Box2DPredicateKind.Intersects, qb))

      case ST_Contains(Seq(pushableColumn(name), Literal(v, _: Box2DUDT))) =>
        extractBox2DLiteral(v).map(qb =>
          Box2DLeafFilter(name, Box2DPredicateKind.ColumnContainsLiteral, qb))
      case ST_Contains(Seq(Literal(v, _: Box2DUDT), pushableColumn(name))) =>
        extractBox2DLiteral(v).map(qb =>
          Box2DLeafFilter(name, Box2DPredicateKind.LiteralContainsColumn, qb))

      // Box3D-on-Box3D variants are not yet pushable (Box3D row-group filters are tracked as a
      // separate follow-up). Skip pushdown explicitly so the predicate falls through to per-row
      // evaluation instead of misrouting into the Geometry-typed path below, where
      // `GeometryUDT.deserialize` would be called on a Box3D struct and fail at planning.
      case ST_Contains(Seq(_, Literal(_, _: Box3DUDT))) | ST_Contains(
            Seq(Literal(_, _: Box3DUDT), _)) =>
        None
      case ST_Intersects(Seq(_, Literal(_, _: Box3DUDT))) | ST_Intersects(
            Seq(Literal(_, _: Box3DUDT), _)) =>
        None

      case ST_Contains(Seq(pushableColumn(name), Literal(v, _))) =>
        Some(LeafFilter(name, SpatialPredicate.COVERS, GeometryUDT.deserialize(v)))
      case ST_Contains(Seq(Literal(v, _), pushableColumn(name))) =>
        Some(LeafFilter(name, SpatialPredicate.INTERSECTS, GeometryUDT.deserialize(v)))

      case ST_Covers(Seq(pushableColumn(name), Literal(v, _))) =>
        Some(LeafFilter(name, SpatialPredicate.COVERS, GeometryUDT.deserialize(v)))
      case ST_Covers(Seq(Literal(v, _), pushableColumn(name))) =>
        Some(LeafFilter(name, SpatialPredicate.INTERSECTS, GeometryUDT.deserialize(v)))

      case ST_Within(Seq(pushableColumn(name), Literal(v, _))) =>
        Some(LeafFilter(name, SpatialPredicate.INTERSECTS, GeometryUDT.deserialize(v)))
      case ST_Within(Seq(Literal(v, _), pushableColumn(name))) =>
        Some(LeafFilter(name, SpatialPredicate.COVERS, GeometryUDT.deserialize(v)))

      case ST_CoveredBy(Seq(pushableColumn(name), Literal(v, _))) =>
        Some(LeafFilter(name, SpatialPredicate.INTERSECTS, GeometryUDT.deserialize(v)))
      case ST_CoveredBy(Seq(Literal(v, _), pushableColumn(name))) =>
        Some(LeafFilter(name, SpatialPredicate.COVERS, GeometryUDT.deserialize(v)))

      case ST_Equals(_) | ST_OrderingEquals(_) =>
        for ((name, value) <- resolveNameAndLiteral(predicate.children, pushableColumn))
          yield LeafFilter(name, SpatialPredicate.COVERS, GeometryUDT.deserialize(value))

      case ST_Intersects(_) | ST_Crosses(_) | ST_Overlaps(_) | ST_Touches(_) =>
        for ((name, value) <- resolveNameAndLiteral(predicate.children, pushableColumn))
          yield LeafFilter(name, SpatialPredicate.INTERSECTS, GeometryUDT.deserialize(value))

      case LessThan(ST_Distance(operands), Literal(distance: Double, DoubleType)) =>
        distanceFilter(operands, distance, pushableColumn)
      case LessThanOrEqual(ST_Distance(operands), Literal(distance: Double, DoubleType)) =>
        distanceFilter(operands, distance, pushableColumn)

      // A distance on the plane, which is what ST_DWithin measures unless it is told to measure
      // on the spheroid. No filter is pushed down for a distance in meters: not for ST_DWithin on
      // the spheroid, and not for ST_DistanceSphere and ST_DistanceSpheroid. They measure between
      // the centroids of two geometries, on a sphere or a spheroid, and across the antimeridian,
      // and a bounding box of X and Y bounds none of that. A geography column is what a filter
      // on a distance in meters is pushed down for, see translateGeographyPredicate.
      case ST_DWithin(Seq(left, right, Literal(distance: Double, DoubleType))) =>
        distanceFilter(Seq(left, right), distance, pushableColumn)
      case ST_DWithin(
            Seq(
              left,
              right,
              Literal(distance: Double, DoubleType),
              Literal(false, BooleanType))) =>
        distanceFilter(Seq(left, right), distance, pushableColumn)

      case _ => None
    }
  }

  /**
   * The filter for a predicate that keeps the rows whose geometry is within `distance` of a
   * geometry of the query, on the plane. None for a distance that is no number, below zero or
   * without an end, and for a geometry of the query without a bounding box of numbers, as an
   * empty one: ST_Distance gives a distance of 0 to an empty geometry.
   */
  private def distanceFilter(
      operands: Seq[Expression],
      distance: Double,
      pushableColumn: SpatialPushableColumn): Option[GeoParquetSpatialFilter] =
    for {
      (name, value) <- resolveNameAndLiteral(operands, pushableColumn)
      if distance >= 0 && !distance.isInfinity
      query <- Try(GeometryUDT.deserialize(value)).toOption.flatMap(Option(_))
      envelope = query.getEnvelopeInternal
      if !envelope.isNull
      if Seq(envelope.getMinX, envelope.getMaxX, envelope.getMinY, envelope.getMaxY).forall(
        bound => !bound.isNaN && !bound.isInfinity)
    } yield DistanceLeafFilter(name, envelope, distance)

  /**
   * Extract a [[Box2D]] from a Catalyst literal value. Box2DUDT serializes to an InternalRow of
   * four doubles; if the value is something else, the predicate is not pushable. Inverted bounds
   * (xmin>xmax or ymin>ymax) are rejected here so the predicate falls back to runtime evaluation
   * and surfaces the expected IllegalArgumentException — pushing them through Parquet would
   * silently prune all matching rows before the throw fires.
   */
  private def extractBox2DLiteral(value: Any): Option[Box2D] = value match {
    case row: InternalRow if row.numFields == 4 =>
      val xmin = row.getDouble(0)
      val ymin = row.getDouble(1)
      val xmax = row.getDouble(2)
      val ymax = row.getDouble(3)
      if (xmin > xmax || ymin > ymax) None
      else Some(new Box2D(xmin, ymin, xmax, ymax))
    case _ => None
  }

  private def resolveNameAndLiteral(
      expressions: Seq[Expression],
      pushableColumn: SpatialPushableColumn): Option[(String, Any)] = {
    expressions match {
      case Seq(pushableColumn(name), Literal(v, _)) => Some(name, v)
      case Seq(Literal(v, _), pushableColumn(name)) => Some(name, v)
      case _ => None
    }
  }
}
