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
package org.apache.sedona.common;

import static org.junit.Assert.*;

import org.apache.sedona.common.utils.GeomUtils;
import org.junit.Test;
import org.locationtech.jts.geom.Geometry;

public class HausdorffInputTest {
  @Test
  public void ignoresEmptyPartsInEitherArgument() throws Exception {
    Geometry origin = Constructors.geomFromEWKT("POINT (0 0)");
    for (String wkt :
        new String[] {
          "MULTIPOINT (EMPTY, (3 4))",
          "GEOMETRYCOLLECTION (POINT (3 4), POINT EMPTY)",
          "GEOMETRYCOLLECTION (GEOMETRYCOLLECTION (POINT EMPTY), POINT (3 4))",
          "GEOMETRYCOLLECTION (LINESTRING (1 1, 1 2), MULTIPOINT ((3 4), EMPTY))"
        }) {
      Geometry input = Constructors.geomFromEWKT(wkt);
      assertEquals(wkt, 5.0, Functions.hausdorffDistance(input, origin), 0.0);
      assertEquals(wkt, 5.0, Functions.hausdorffDistance(origin, input), 0.0);
      assertEquals(wkt, 5.0, Functions.hausdorffDistance(input, origin, 0.5), 0.0);
      assertEquals(wkt, 5.0, Functions.hausdorffDistance(origin, input, 0.5), 0.0);
    }
  }

  @Test
  public void returnsNullWhenNoPartsRemain() throws Exception {
    Geometry empty = Constructors.geomFromEWKT("GEOMETRYCOLLECTION (MULTIPOINT (EMPTY, EMPTY))");
    Geometry point = Constructors.geomFromEWKT("POINT (1 1)");
    assertNull(Functions.hausdorffDistance(point, empty));
    assertNull(Functions.hausdorffDistance(empty, point, 0.5));
  }

  @Test
  public void filtersOnlyAffectedCollectionsWithoutModifyingTheInput() throws Exception {
    Geometry input =
        Constructors.geomFromEWKT(
            "SRID=4326;GEOMETRYCOLLECTION (POINT (1 1), MULTIPOINT (EMPTY, (3 4)), MULTILINESTRING"
                + " (EMPTY, (1 1, 3 4)), MULTIPOLYGON (EMPTY, ((0 0, 0 1, 1 1, 0 0))))");
    Geometry filtered = GeomUtils.withoutEmptyComponents(input);
    assertEquals(
        "GEOMETRYCOLLECTION (POINT (1 1), MULTIPOINT ((3 4)), MULTILINESTRING ((1 1, 3 4)),"
            + " MULTIPOLYGON (((0 0, 0 1, 1 1, 0 0))))",
        filtered.toText());
    assertSame(input.getFactory(), filtered.getFactory());
    assertSame(input.getGeometryN(0), filtered.getGeometryN(0));
    assertEquals(2, input.getGeometryN(1).getNumGeometries());
    assertSame(filtered, GeomUtils.withoutEmptyComponents(filtered));
  }
}
