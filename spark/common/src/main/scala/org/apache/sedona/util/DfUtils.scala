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
package org.apache.sedona.util

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.sedona_sql.types.SpatialTypeSupport
import org.apache.spark.sql.types.StructType

object DfUtils {

  /** A name that no column of the schema has: the prefix followed by a number. */
  def unusedColumnName(schema: StructType, prefix: String): String =
    Iterator
      .from(0)
      .map(i => s"$prefix$i")
      .find(name => !schema.fieldNames.contains(name))
      .get

  /**
   * Whether the column that a name stands for is a geography rather than a geometry.
   *
   * withColumnRenamed decides which column the name stands for, as it does where a function
   * renames or selects the column later, so that the column that is checked is the column that is
   * used. It renames none where the name matches no column.
   *
   * @param function
   *   the function that takes the column, as the start of a sentence, for the error messages
   * @throws IllegalArgumentException
   *   when the name matches no column or more than one, or a column that is neither a geometry
   *   nor a geography
   */
  def isGeographyColumn(dataframe: DataFrame, name: String, function: String): Boolean = {
    val probeName = unusedColumnName(dataframe.schema, "__geometry")
    val named = dataframe
      .withColumnRenamed(name, probeName)
      .schema
      .fields
      .filter(_.name == probeName)
    if (named.isEmpty)
      throw new IllegalArgumentException(s"The dataframe has no column named $name.")
    if (named.length > 1)
      throw new IllegalArgumentException(
        s"The name $name matches more than one column of the dataframe.")
    val isGeography = SpatialTypeSupport.isGeography(named.head.dataType)
    if (!isGeography && !SpatialTypeSupport.isGeometry(named.head.dataType))
      throw new IllegalArgumentException(
        s"Column $name is of type ${named.head.dataType.simpleString}. $function takes a " +
          "geometry or a geography column.")
    isGeography
  }

  /**
   * The name of the spatial column of a schema: its only one, or the one named geometry.
   *
   * @param includeGeography
   *   whether a geography column counts as well as a geometry column
   */
  def getGeometryColumnName(schema: StructType, includeGeography: Boolean = false): String = {
    val geomFields = schema.fields.filter(field =>
      SpatialTypeSupport.isGeometry(field.dataType) ||
        (includeGeography && SpatialTypeSupport.isGeography(field.dataType)))
    val (kind, column) =
      if (includeGeography) ("geometry or geography", "geometry or geography column")
      else ("GeometryType", "geometry column")

    if (geomFields.isEmpty)
      throw new IllegalArgumentException(
        s"No $kind column found. Provide a dataframe containing a $column.")

    if (geomFields.length == 1)
      return geomFields.head.name

    if (geomFields.length > 1 && !geomFields.exists(_.name == "geometry"))
      throw new IllegalArgumentException(
        s"Multiple $kind columns found. Provide the column name as an argument.")

    "geometry"
  }
}
