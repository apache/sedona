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
package org.apache.spark.sql.sedona_sql.stats

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.expressions.{Alias, AttributeReference, Literal}
import org.apache.spark.sql.catalyst.plans.logical.{LocalRelation, LogicalPlan, Project, UnresolvedHint}
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.sedona_sql.DataFrameShims
import org.apache.spark.sql.types.StringType

/**
 * Resolves the `sedona_stats` hint, with which the Python stats API calls a Sedona statistics
 * function on Spark Connect, where it cannot call the JVM.
 *
 *   - `probe` becomes an empty relation with one column, so that a client can check that the
 *     server resolves the hint.
 *   - The plan of every other function has one more column, the marker column of the call (see
 *     [[SedonaStatsCall.MarkerColumn]]), which the client drops, so that its query fails if the
 *     hint is not resolved.
 *   - `distance_band` builds a plan without running a Spark job, so the hint becomes the plan of
 *     its Scala method, the same plan as on Spark Classic.
 *   - Every other function runs Spark jobs of its own and becomes a [[SedonaStats]] node, which
 *     runs the function when the query runs.
 */
class ResolveSedonaStatsHint(session: SparkSession) extends Rule[LogicalPlan] {

  override def apply(plan: LogicalPlan): LogicalPlan = plan.resolveOperatorsUp {
    case UnresolvedHint(name, parameters, child)
        if name.equalsIgnoreCase(SedonaStatsCall.HintName) && child.resolved =>
      val SedonaStatsHint(call, markerName) = SedonaStatsCall.decode(parameters)
      val marker = Alias(Literal(true), markerName)()
      call.function match {
        case "probe" =>
          LocalRelation(AttributeReference(SedonaStatsCall.ProbeColumn, StringType)())
        case "distance_band" =>
          val plan =
            SedonaStats.run(call, DataFrameShims.ofRows(session, child)).queryExecution.analyzed
          // A new node, so that the rule copies the tags of the hint, such as the plan id with
          // which a Spark Connect client refers to the columns of its DataFrame. The root of an
          // analyzed plan has tags of its own, and tags are only copied to a node without any.
          Project(plan.output :+ marker, plan)
        case _ =>
          val resolver = SQLConf.get.resolver
          val input = SedonaStats.input(call, child, resolver)
          val output = SedonaStats.output(call, input, resolver)
          // Alias the columns that the node adds: the analyzer gives an alias a new id when the
          // same analyzed plan is on both sides of a join, but it cannot do so for the node.
          Project(
            output.map(a => if (input.outputSet.contains(a)) a else Alias(a, a.name)()) :+ marker,
            SedonaStats(call, output, input, input.output.map(_.qualifier)))
      }
  }
}
