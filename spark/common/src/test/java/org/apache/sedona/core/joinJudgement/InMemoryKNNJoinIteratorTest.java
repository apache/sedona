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
package org.apache.sedona.core.joinJudgement;

import static org.junit.Assert.assertEquals;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import org.apache.spark.util.LongAccumulator;
import org.junit.Test;
import org.locationtech.jts.geom.Coordinate;
import org.locationtech.jts.geom.Geometry;
import org.locationtech.jts.geom.GeometryFactory;
import org.locationtech.jts.index.strtree.STRtree;

public class InMemoryKNNJoinIteratorTest {

  private final GeometryFactory factory = new GeometryFactory();

  /** A point that carries its id as user data. */
  private Geometry point(int id, double x, double y) {
    Geometry point = factory.createPoint(new Coordinate(x, y));
    point.setUserData(id);
    return point;
  }

  /** The sorted ids of the neighbors of a query at the origin. */
  private List<Integer> neighbors(List<Geometry> objects, int k, boolean includeTies) {
    STRtree index = new STRtree();
    for (Geometry object : objects) {
      index.insert(object.getEnvelopeInternal(), object);
    }
    index.build();
    InMemoryKNNJoinIterator<Geometry, Geometry> iterator =
        new InMemoryKNNJoinIterator<>(
            Collections.singletonList(point(0, 0, 0)).iterator(),
            index,
            k,
            includeTies,
            new LongAccumulator(),
            new LongAccumulator());
    List<Integer> ids = new ArrayList<>();
    while (iterator.hasNext()) {
      ids.add((Integer) iterator.next().getValue().getUserData());
    }
    Collections.sort(ids);
    return ids;
  }

  /**
   * Twelve objects are one unit from the query, three at each of four points, and four objects are
   * farther. The first neighbor has eleven ties, many more than k.
   */
  @Test
  public void testReturnsEveryTieOfTheLastNeighbor() {
    List<Geometry> objects = new ArrayList<>();
    double[][] nearest = {{1, 0}, {0, 1}, {-1, 0}, {0, -1}};
    for (int copy = 0; copy < 3; copy++) {
      for (double[] place : nearest) {
        objects.add(point(objects.size() + 1, place[0], place[1]));
      }
    }
    for (int farther = 2; farther <= 5; farther++) {
      objects.add(point(objects.size() + 1, farther, 0));
    }

    assertEquals(1, neighbors(objects, 1, false).size());
    assertEquals(Arrays.asList(1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12), neighbors(objects, 1, true));
    assertEquals(
        Arrays.asList(1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12), neighbors(objects, 12, true));
    assertEquals(
        Arrays.asList(1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13), neighbors(objects, 13, true));
  }

  /** With k above the number of objects, each object is a neighbor once. */
  @Test
  public void testReturnsEachObjectOnceWhenKIsAboveTheNumberOfObjects() {
    List<Geometry> objects = Arrays.asList(point(1, 1, 0), point(2, 1, 0), point(3, 4, 0));

    assertEquals(Arrays.asList(1, 2, 3), neighbors(objects, 4, true));
    assertEquals(Arrays.asList(1, 2, 3), neighbors(objects, Integer.MAX_VALUE, true));
  }
}
