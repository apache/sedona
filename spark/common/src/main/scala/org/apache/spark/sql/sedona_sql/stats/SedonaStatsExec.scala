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

import org.apache.spark.rdd.RDD
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.catalyst.expressions.{Alias, Attribute, AttributeSet}
import org.apache.spark.sql.catalyst.plans.logical.{LogicalPlan, Project}
import org.apache.spark.sql.execution.{SparkPlan, SparkStrategy, UnaryExecNode}
import org.apache.spark.sql.sedona_sql.DataFrameShims

/**
 * Runs the Scala method of a [[SedonaStats]] node on the rows of its child, and returns the rows
 * of the method's result.
 */
case class SedonaStatsExec(
    call: SedonaStatsCall,
    output: Seq[Attribute],
    child: SparkPlan,
    inputQualifiers: Seq[Seq[String]])
    extends UnaryExecNode {

  override def producedAttributes: AttributeSet = AttributeSet(output) -- child.outputSet

  override protected def doExecute(): RDD[InternalRow] = {
    val rows = DataFrameShims.createDataFrame(session, child.execute(), child.schema)
    val result = SedonaStats.run(call, withInputQualifiers(rows))
    val actual = result.schema.fields.toSeq.map(f => (f.name, f.dataType.asNullable))
    val expected = output.map(a => (a.name, a.dataType.asNullable))
    if (actual != expected) {
      def show(columns: Seq[(String, _)]) = columns.map(_._1).mkString("[", ", ", "]")
      throw new IllegalStateException(
        s"Sedona statistics function ${call.function} returned columns ${show(actual)} of " +
          s"types ${actual.map(_._2.simpleString).mkString(", ")}, expected ${show(expected)} " +
          s"of types ${expected.map(_._2.simpleString).mkString(", ")}")
    }
    result.queryExecution.toRdd
  }

  /** `rows` with the qualifiers that the columns of the child had during analysis. */
  private def withInputQualifiers(rows: DataFrame): DataFrame = {
    val plan = rows.queryExecution.analyzed
    if (inputQualifiers.forall(_.isEmpty) || inputQualifiers.size != plan.output.size) {
      rows
    } else {
      val columns = plan.output.zip(inputQualifiers).map { case (column, qualifier) =>
        Alias(column, column.name)(qualifier = qualifier)
      }
      DataFrameShims.ofRows(session, Project(columns, plan))
    }
  }

  override protected def withNewChildInternal(newChild: SparkPlan): SparkPlan =
    copy(child = newChild)
}

object SedonaStatsStrategy extends SparkStrategy {
  override def apply(plan: LogicalPlan): Seq[SparkPlan] = plan match {
    case SedonaStats(call, output, child, inputQualifiers) =>
      SedonaStatsExec(call, output, planLater(child), inputQualifiers) :: Nil
    case _ => Nil
  }
}
