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
package org.apache.spark.sql.sedona_viz.expressions

import org.apache.sedona.viz.`extension`.coloringRule.GenericColoringRule
import org.apache.spark.internal.Logging
import org.apache.spark.sql.catalyst.expressions.Expression
import org.apache.spark.sql.sedona_sql.expressions.StrictExpression
import org.apache.spark.sql.types.{DataType, IntegerType}
import org.apache.spark.unsafe.types.UTF8String
import org.beryx.awt.color.ColorFactory

case class ST_Colorize(inputExpressions: Seq[Expression]) extends StrictExpression with Logging {
  assert(inputExpressions.length <= 3)

  // A uniform color is independent of the weight and maximum.
  override protected lazy val requiredInputs: Seq[Expression] =
    if (inputExpressions.length == 3) inputExpressions.drop(2) else inputExpressions

  override protected def nullSafeEval(values: Array[Any]): Any = {
    if (inputExpressions.length == 3) {
      ColorFactory.valueOf(values(0).asInstanceOf[UTF8String].toString).getRGB
    } else {
      val weight = values(0).asInstanceOf[Number].doubleValue()
      val max = values(1).asInstanceOf[Number].doubleValue()
      GenericColoringRule.EncodeToRGB(weight * 255.0 / max)
    }
  }

  override def dataType: DataType = IntegerType

  override def children: Seq[Expression] = inputExpressions

  protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]) = {
    copy(inputExpressions = newChildren)
  }
}
