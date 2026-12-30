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
package org.apache.sedona.flink;

import static org.junit.Assert.*;

import java.lang.reflect.Array;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Parameter;
import java.util.Arrays;
import java.util.stream.Stream;
import org.apache.commons.lang3.ClassUtils;
import org.apache.flink.table.api.Table;
import org.apache.flink.table.functions.ScalarFunction;
import org.apache.flink.table.functions.UserDefinedFunction;
import org.apache.flink.types.Row;
import org.apache.flink.util.CloseableIterator;
import org.apache.sedona.common.S2Geography.Geography;
import org.apache.sedona.common.annotations.PassNull;
import org.apache.sedona.common.geography.Constructors;
import org.apache.sedona.common.geometryObjects.Box2D;
import org.apache.sedona.common.geometryObjects.Box3D;
import org.junit.BeforeClass;
import org.junit.Test;
import org.locationtech.jts.geom.Geometry;

public class ScalarNullHandlingTest extends TestBase {
  @BeforeClass
  public static void setUp() {
    initialize();
  }

  @Test
  public void eachRequiredArgumentOfEveryScalarOverloadPropagatesNull() throws Exception {
    UserDefinedFunction[] functions =
        Stream.concat(Arrays.stream(Catalog.getFuncs()), Arrays.stream(Catalog.getPredicates()))
            .filter(ScalarFunction.class::isInstance)
            .toArray(UserDefinedFunction[]::new);
    assertTrue(functions.length > 0);
    for (UserDefinedFunction function : functions) {
      Class<?> adapter = function.getClass();
      String prefix = "org.apache.sedona.flink.expressions.";
      assertTrue(
          adapter + " bypasses null handling", adapter.getName().startsWith(prefix + "sql."));

      // Start from the original signatures so a dropped overload cannot silently escape this test.
      Class<?> original = Class.forName(adapter.getName().replace(prefix + "sql.", prefix));
      boolean foundEval = false;
      for (Method method : original.getMethods()) {
        if (!method.getName().equals("eval")) continue;
        foundEval = true;
        Method eval =
            adapter.getMethod("eval", ClassUtils.primitivesToWrappers(method.getParameterTypes()));
        assertEquals(
            method.toString(),
            ClassUtils.primitiveToWrapper(method.getReturnType()),
            eval.getReturnType());
        assertNullPropagation(function, method.getParameters(), eval);
      }
      assertTrue("No eval overloads on " + original, foundEval);
    }
  }

  private static void assertNullPropagation(
      UserDefinedFunction function, Parameter[] original, Method eval) throws Exception {
    Object[] arguments = new Object[original.length];
    for (int i = 0; i < original.length; i++) {
      arguments[i] = sample(eval.getParameterTypes()[i]);
    }
    for (int i = 0; i < original.length; i++) {
      if (original[i].isAnnotationPresent(PassNull.class)) continue;
      Object[] values = arguments.clone();
      values[i] = null;
      String message = eval + " with NULL at argument " + (i + 1);
      try {
        assertNull(message, eval.invoke(function, values));
      } catch (InvocationTargetException e) {
        throw new AssertionError(message, e.getCause());
      }
    }
  }

  // Only the argument under test is null. In particular, Object arguments must be checked
  // before any of the adapter's casts or conversions run.
  private static Object sample(Class<?> type) throws Exception {
    if (type == Object.class) return new Object();
    if (type == Double.class) return 1.0;
    if (type == Integer.class) return 1;
    if (type == Long.class) return 1L;
    if (type == Boolean.class) return false;
    if (type == String.class) return "example";
    if (type == Geography.class) return Constructors.geogFromWKT("POINT (1 2)", 4326);
    if (type == Box2D.class) return new Box2D(0, 0, 1, 1);
    if (type == Box3D.class) return new Box3D(0, 0, 0, 1, 1, 1);
    if (type.isArray()) return Array.newInstance(type.getComponentType(), 0);
    throw new AssertionError("Missing test value for " + type);
  }

  @Test
  public void sqlDistinguishesEmptyGeometriesFromNullsInColumns() throws Exception {
    Table result =
        tableEnv.sqlQuery(
            "SELECT id, ST_Azimuth(p, q), ST_Azimuth(q, p), ST_IsEmpty(p), ST_Area(p),"
                + " ST_Disjoint(p, q), ST_SRID(ST_SetSRID(q, srid))"
                + " FROM (SELECT id, ST_GeomFromWKT(wkt) AS p, ST_GeomFromWKT('POINT (1 1)') AS q, srid"
                + " FROM (VALUES (1, 'POINT (0 0)', 4326), (2, 'POINT EMPTY', CAST(NULL AS INT)),"
                + " (3, CAST(NULL AS STRING), CAST(NULL AS INT))) AS t(id, wkt, srid)) AS inputs");
    int rows = 0;
    try (CloseableIterator<Row> it = iterate(result)) {
      while (it.hasNext()) {
        Row row = it.next();
        int id = (Integer) row.getField(0);
        if (id == 1) {
          assertEquals(Math.PI / 4, (Double) row.getField(1), 1e-12);
          assertEquals(5 * Math.PI / 4, (Double) row.getField(2), 1e-12);
          assertEquals(false, row.getField(3));
          assertEquals(4326, row.getField(6));
        } else {
          assertNull(row.getField(1));
          assertNull(row.getField(2));
          assertNull(row.getField(6));
        }
        if (id == 2) assertEquals(true, row.getField(3));
        if (id == 3) {
          assertNull(row.getField(3));
          assertNull(row.getField(4));
          assertNull(row.getField(5));
        } else {
          assertEquals(0.0, (Double) row.getField(4), 0.0);
          assertEquals(true, row.getField(5));
        }
        rows++;
      }
    }
    assertEquals(3, rows);
  }

  @Test
  public void emptyMembersDoNotDiscardTheRemainingPoints() {
    Row row =
        first(
            tableEnv.sqlQuery(
                "SELECT ST_GeoHash(ep, 5), ST_GeoHash(mixed, 5), ST_GeoHash(p, 5),"
                    + " ST_HausdorffDistance(ep, p), ST_HausdorffDistance(mixed, ST_Point(0, 0))"
                    + " FROM (SELECT ST_GeomFromWKT('POINT EMPTY') ep,"
                    + " ST_GeomFromWKT('MULTIPOINT (EMPTY, (3 4))') mixed,"
                    + " ST_GeomFromWKT('POINT (3 4)') p) AS inputs"));
    assertNull(row.getField(0));
    assertNotNull(row.getField(1));
    assertEquals(row.getField(2), row.getField(1));
    assertNull(row.getField(3));
    assertEquals(5.0, (Double) row.getField(4), 0.0);
  }

  @Test
  public void absentOrdinatesAreNullAndExplicitNaNIsPreserved() {
    Row row =
        first(
            tableEnv.sqlQuery(
                "SELECT ST_Z(xym), ST_M(xyz), ST_Z(xyz), ST_M(xym)"
                    + " FROM (SELECT ST_GeomFromWKT('POINT Z (1 2 NaN)') xyz,"
                    + " ST_GeomFromWKT('POINT M (1 2 NaN)') xym) AS inputs"));
    assertNull(row.getField(0));
    assertNull(row.getField(1));
    assertEquals(Double.NaN, row.getField(2));
    assertEquals(Double.NaN, row.getField(3));
  }

  @Test
  public void coordinateFunctionsReturnNullForEmptyPointsAndLines() {
    Row row =
        first(
            tableEnv.sqlQuery(
                "SELECT ST_Project(p, 1.0, 0.0), ST_InterpolatePoint(m, p),"
                    + " ST_AddPoint(l, p), ST_AddPoint(l, p, 1), ST_SetPoint(l, 0, p),"
                    + " ST_Project(ep, 1.0, 0.0), ST_Project(ep, 1.0, 0.0, TRUE),"
                    + " ST_InterpolatePoint(m, ep), ST_InterpolatePoint(em, p),"
                    + " ST_AddPoint(l, ep), ST_AddPoint(el, p),"
                    + " ST_AddPoint(l, ep, 1), ST_AddPoint(el, p, 0),"
                    + " ST_SetPoint(l, 0, ep), ST_SetPoint(el, 0, p)"
                    + " FROM (SELECT ST_GeomFromWKT('POINT (1 1)') p, ST_GeomFromWKT('POINT EMPTY') ep,"
                    + " ST_GeomFromWKT('LINESTRING (0 0, 2 0)') l, ST_GeomFromWKT('LINESTRING EMPTY') el,"
                    + " ST_GeomFromWKT('LINESTRING M (0 0 1, 2 0 5)') m,"
                    + " ST_GeomFromWKT('LINESTRING M EMPTY') em) AS inputs"));
    assertEquals("POINT (1 2)", row.getField(0).toString());
    assertEquals(3.0, (Double) row.getField(1), 1e-12);
    assertEquals("LINESTRING (0 0, 2 0, 1 1)", row.getField(2).toString());
    assertEquals("LINESTRING (0 0, 1 1, 2 0)", row.getField(3).toString());
    assertEquals("LINESTRING (1 1, 2 0)", row.getField(4).toString());
    for (int i = 5; i < row.getArity(); i++) {
      assertNull("Expected NULL in column " + i, row.getField(i));
    }
  }

  @Test
  public void projectStillValidatesNonPointInputsBeforeCheckingForEmptiness() {
    Row row =
        first(
            tableEnv.sqlQuery(
                "SELECT ST_Project(ST_GeomFromWKT('LINESTRING EMPTY'), 1.0, 0.0, TRUE),"
                    + " ST_Project(ST_GeomFromWKT('LINESTRING (0 0, 1 1)'), 1.0, 0.0, TRUE)"));
    assertEquals("POINT EMPTY", row.getField(0).toString());
    assertEquals("POINT EMPTY", row.getField(1).toString());

    Throwable failure =
        assertThrows(
            Exception.class,
            () ->
                first(
                    tableEnv.sqlQuery(
                        "SELECT ST_Project(ST_GeomFromWKT('LINESTRING EMPTY'), 1.0, 0.0)")));
    while (failure.getCause() != null) failure = failure.getCause();
    assertTrue(failure.toString(), failure instanceof IllegalArgumentException);
    assertTrue(failure.getMessage().contains("Point"));
  }

  @Test
  public void makeLineSkipsEmptyInputsAndRepeatsASingleCoordinate() {
    Row row =
        first(
            tableEnv.sqlQuery(
                "SELECT ST_MakeLine(ep, p), ST_MakeLine(ARRAY[p, ep]), ST_MakeLine(ep, ep)"
                    + " FROM (SELECT ST_GeomFromWKT('POINT (1 2)') p, ST_GeomFromWKT('POINT EMPTY') ep) AS inputs"));
    assertEquals("LINESTRING (1 2, 1 2)", row.getField(0).toString());
    assertEquals("LINESTRING (1 2, 1 2)", row.getField(1).toString());
    assertEquals("LINESTRING EMPTY", row.getField(2).toString());
  }

  @Test
  public void voronoiDistinguishesZeroAreaExtentFromDefaultExtent() {
    Row row =
        first(
            tableEnv.sqlQuery(
                "SELECT ST_VoronoiPolygons(sites, 0.0, ST_GeomFromWKT('POLYGON EMPTY')),"
                    + " ST_VoronoiPolygons(sites, 0.0, ST_GeomFromWKT('POINT (1 1)')),"
                    + " ST_VoronoiPolygons(sites, 0.0, ST_GeomFromWKT('LINESTRING (0 0, 0 1)')),"
                    + " ST_NumGeometries(ST_VoronoiPolygons(sites, 0.0, ST_GeomFromWKT(CAST(NULL AS STRING))))"
                    + " FROM (SELECT ST_GeomFromWKT('MULTIPOINT ((0 0), (2 2))') sites) AS inputs"));
    for (int i = 0; i < 3; i++) {
      assertEquals("GEOMETRYCOLLECTION EMPTY", row.getField(i).toString());
    }
    assertEquals(2, row.getField(3));
  }

  @Test
  public void sqlPassesNullToArgumentsWithDefinedDefaults() {
    Row row =
        first(
            tableEnv.sqlQuery(
                "SELECT ST_AsText(ST_PointFromText('1,2', CAST(NULL AS STRING))),"
                    + " ST_AsText(ST_MakePoint(1.0, 2.0, CAST(NULL AS DOUBLE))),"
                    + " ST_M(ST_MakePoint(1.0, 2.0, CAST(NULL AS DOUBLE), 4.0)),"
                    + " ST_PointFromGeoHash('s00t', CAST(NULL AS INT)), ST_PointFromGeoHash('s00t'),"
                    + " ST_Collect(ST_GeogFromWKT(CAST(NULL AS STRING)),"
                    + " ST_GeogFromWKT('POINT (1 2)', 4326))"));
    assertEquals("POINT (1 2)", row.getField(0));
    assertEquals("POINT (1 2)", row.getField(1));
    assertEquals(4.0, (Double) row.getField(2), 0.0);
    assertNotNull(row.getField(3));
    assertEquals((Geometry) row.getField(4), row.getField(3));
    Geography collected = (Geography) row.getField(5);
    assertEquals(4326, collected.getSRID());
    assertEquals(1, org.apache.sedona.common.geography.Functions.numGeometries(collected));
  }
}
