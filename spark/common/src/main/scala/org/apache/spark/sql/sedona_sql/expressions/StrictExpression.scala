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

import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.Expression
import org.apache.spark.sql.catalyst.expressions.codegen.CodegenFallback

/**
 * For scalar expressions with custom Catalyst input or output types. Evaluate each required
 * argument once and check for SQL null before unboxing. Omitted arguments are absent from the
 * array, so the function can still apply its defaults.
 */
private[sql] trait StrictArguments extends Expression with CodegenFallback {
  override def nullable: Boolean = true

  // Some overloads ignore arguments. Spark's NullIntolerant marker would cover all children.
  protected def requiredInputs: Seq[Expression] = children

  protected def evalArgument(index: Int, input: InternalRow): Any =
    requiredInputs(index).eval(input)

  protected final def evalIfNonNull(input: InternalRow): Any = {
    val values = new Array[Any](requiredInputs.length)
    var i = 0
    while (i < values.length) {
      val value = evalArgument(i, input)
      if (value == null) return null
      values(i) = value
      i += 1
    }
    nullSafeEval(values)
  }

  protected def nullSafeEval(values: Array[Any]): Any
}

private[sql] trait StrictExpression extends StrictArguments {
  final override def eval(input: InternalRow): Any = evalIfNonNull(input)
}
