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

import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.sedona_sql.expressions.{PhysicalFunction, RowIdentityPhysicalFunction}
import org.apache.spark.sql.sedona_sql.plans.logical.EvalPhysicalFunction

import scala.collection.mutable

/**
 * Extracts Physical functions from operators, rewriting the query plan so that the functions can
 * be evaluated alone in its own physical executors.
 */
object ExtractPhysicalFunctions extends Rule[LogicalPlan] {
  private var physicalFunctionResultCount = 0

  private def collectPhysicalFunctionsFromExpressions(
      expressions: Seq[Expression]): Seq[PhysicalFunction] = {
    def collectPhysicalFunctions(expr: Expression): Seq[PhysicalFunction] = expr match {
      case expr: PhysicalFunction => Seq(expr)
      case e => e.children.flatMap(collectPhysicalFunctions)
    }
    expressions.flatMap(collectPhysicalFunctions)
  }

  def apply(plan: LogicalPlan): LogicalPlan = plan match {
    // SPARK-26293: A subquery will be rewritten into join later, and will go through this rule
    // eventually. Here we skip subquery, as physical functions only needs to be extracted once.
    case s: Subquery if s.correlated => plan
    case _ =>
      val extracted = plan.transformUp {
        case p: EvalPhysicalFunction => p
        case plan: LogicalPlan => extract(plan)
      }
      if (extracted eq plan) plan else pruneInputs(extracted, extracted.outputSet)
  }

  // Extraction runs after Spark's column-pruning batch. Track what the consumer needs through
  // projections, predicates and ordering expressions. For other operators (including Distinct and
  // positional set operations), preserve their complete input contract.
  private def pruneInputs(plan: LogicalPlan, required: AttributeSet): LogicalPlan = plan match {
    case e @ EvalPhysicalFunction(f: PhysicalFunction, _, child, _) =>
      if (f.supportsColumnPruning) {
        val needed = required ++ f.references
        val input = child match {
          case p: Project =>
            p.copy(projectList = p.projectList.filter(a => needed.contains(a.toAttribute)))
          case _ if !child.outputSet.subsetOf(needed) =>
            Project(child.output.filter(needed.contains), child)
          case _ => child
        }
        e.copy(child = pruneInputs(input, input.outputSet))
      } else {
        val rewritten = e.copy(child = pruneInputs(child, child.outputSet))
        val retained = child.output.filter(required.contains)
        val narrowOutput =
          f.isInstanceOf[RowIdentityPhysicalFunction] && retained.size < child.output.size
        if (narrowOutput && uniqueNames(child.output))
          rewritten.copy(requiredChildOutput = Some(retained))
        else rewritten
      }
    case p: Project =>
      val outputs = p.projectList.filter(a => required.contains(a.toAttribute))
      val child = pruneInputs(p.child, AttributeSet(outputs.flatMap(_.references)))
      if (child eq p.child) p else p.copy(projectList = outputs, child = child)
    case a: Aggregate =>
      a.withNewChildren(Seq(pruneInputs(a.child, a.references)))
    case _: Filter | _: Sort | _: Join | _: LocalLimit | _: GlobalLimit |
        _: RepartitionOperation =>
      plan.mapChildren(child => pruneInputs(child, required ++ plan.references))
    case _ => plan.mapChildren(child => pruneInputs(child, child.outputSet))
  }

  // The DataFrame algorithms select the retained fields by name. Leave ambiguous inputs in
  // their original order so a parent can still select a column by its Catalyst expression ID.
  private def uniqueNames(attributes: Seq[Attribute]): Boolean = {
    val seen =
      if (conf.caseSensitiveAnalysis) new java.util.TreeSet[String]()
      else new java.util.TreeSet[String](String.CASE_INSENSITIVE_ORDER)
    attributes.forall(attr => seen.add(attr.name))
  }

  private def canonicalizeDeterministic(u: PhysicalFunction) = {
    if (u.deterministic) {
      u.canonicalized.asInstanceOf[PhysicalFunction]
    } else {
      u
    }
  }

  /**
   * Physical functions read their column arguments by name. An argument computed from other
   * columns, for instance one that CollapseProject inlined, is evaluated into a column of its own
   * below the function.
   */
  private def projectComputedInputs(
      eval: EvalPhysicalFunction,
      function: PhysicalFunction): LogicalPlan = {
    val columnInputs = function.projectableInputIndices
    val resolver = conf.resolver
    val names = Iterator.from(0).map(i => s"physicalFunctionInput$i").filterNot { name =>
      eval.child.output.exists(attr => resolver(attr.name, name))
    }
    val aliases = mutable.ArrayBuffer[Alias]()
    val newInputs = function.children.zipWithIndex.map {
      case (input, i) if columnInputs.contains(i) && input.references.nonEmpty =>
        PhysicalFunction.columnInput(input) match {
          case _: AttributeReference => input
          case value =>
            val alias = Alias(value, names.next())()
            aliases += alias
            if (value eq input) alias.toAttribute
            else input.withNewChildren(Seq(alias.toAttribute))
        }
      case (input, _) => input
    }

    if (aliases.isEmpty) {
      eval
    } else {
      eval.copy(
        function = function.withNewChildren(newInputs),
        child = Project(eval.child.output ++ aliases, eval.child))
    }
  }

  /**
   * Extract all the physical functions from the current operator and evaluate them before the
   * operator.
   */
  private def extract(plan: LogicalPlan): LogicalPlan = {
    val physicalFunctions = plan match {
      case e: EvalPhysicalFunction =>
        collectPhysicalFunctionsFromExpressions(e.function.children)
      case _ =>
        ExpressionSet(collectPhysicalFunctionsFromExpressions(plan.expressions))
          // ignore the PhysicalFunction that come from second/third aggregate, which is not used
          .filter(func => func.references.subsetOf(plan.inputSet))
          .filter(func =>
            plan.children.exists(child => func.references.subsetOf(child.outputSet)))
          .toSeq
          .asInstanceOf[Seq[PhysicalFunction]]
    }

    if (physicalFunctions.isEmpty) {
      // If there aren't any, we are done.
      plan match {
        case e @ EvalPhysicalFunction(function: PhysicalFunction, _, _, _) =>
          projectComputedInputs(e, function)
        case _ => plan
      }
    } else {
      // Transform the first physical function we have found. We'll call extract recursively later
      // to transform the rest.
      val physicalFunction = physicalFunctions.head

      val attributeMap = mutable.HashMap[PhysicalFunction, Expression]()
      // Rewrite the child that has the input required for the UDF
      val newChildren = plan.children.map { child =>
        if (physicalFunction.references.subsetOf(child.outputSet)) {
          physicalFunctionResultCount += 1
          val resultAttr =
            AttributeReference(
              f"physicalFunctionResult$physicalFunctionResultCount",
              physicalFunction.dataType)()
          val evaluation = EvalPhysicalFunction(physicalFunction, Seq(resultAttr), child)
          attributeMap += (canonicalizeDeterministic(physicalFunction) -> resultAttr)
          extract(evaluation) // handle nested functions
        } else {
          child
        }
      }

      // Replace the physical function call with the newly created attribute
      val rewritten = plan.withNewChildren(newChildren).transformExpressions {
        case p: PhysicalFunction => attributeMap.getOrElse(canonicalizeDeterministic(p), p)
      }

      // extract remaining physical functions recursively
      val newPlan = extract(rewritten)
      if (newPlan.output != plan.output) {
        // Trim away the new UDF value if it was only used for filtering or something.
        Project(plan.output, newPlan)
      } else {
        newPlan
      }
    }
  }
}
