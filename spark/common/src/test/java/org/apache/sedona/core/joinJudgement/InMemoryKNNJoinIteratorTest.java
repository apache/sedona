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
    return neighbors(point(0, 0, 0), objects, k, includeTies);
  }

  /** The sorted ids of the neighbors of the query. */
  private List<Integer> neighbors(
      Geometry query, List<Geometry> objects, int k, boolean includeTies) {
    STRtree index = new STRtree(4);
    for (Geometry object : objects) {
      index.insert(object.getEnvelopeInternal(), object);
    }
    index.build();
    InMemoryKNNJoinIterator<Geometry, Geometry> iterator =
        new InMemoryKNNJoinIterator<>(
            Collections.singletonList(query).iterator(),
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
   * The sorted ids of the k nearest objects and the objects as far as the k-th, from the distance
   * to every object.
   */
  private List<Integer> nearestWithTies(Geometry query, List<Geometry> objects, int k) {
    double[] distances = new double[objects.size()];
    for (int i = 0; i < distances.length; i++) {
      distances[i] = objects.get(i).distance(query);
    }
    double[] ascending = distances.clone();
    Arrays.sort(ascending);
    double kthDistance = ascending[Math.min(k, ascending.length) - 1];
    List<Integer> ids = new ArrayList<>();
    for (int i = 0; i < distances.length; i++) {
      if (distances[i] <= kthDistance) {
        ids.add((Integer) objects.get(i).getUserData());
      }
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

  /**
   * The query is 2.0 from object 1, in line with it, and nearer to object 2. The query's x less the
   * distance is 0.7000000000000002, not the 0.7 of object 1, so a search of the box within the
   * distance of the second neighbor does not reach it.
   */
  @Test
  public void testReturnsTheKthNeighborWhenTheBoxOfItsDistanceRoundsShortOfIt() {
    List<Geometry> objects = Arrays.asList(point(1, 0.7, 1.1), point(2, 3.3, 2.9));
    assertEquals(Arrays.asList(1, 2), neighbors(point(0, 2.7, 1.1), objects, 2, true));
  }

  /**
   * Objects 1 and 2 are both 2.3 from the query, one to the west and one to the south. The box
   * within that distance does not reach object 2: 1 - 2.3 is -1.2999999999999998.
   */
  @Test
  public void testReturnsATieWhenTheBoxOfItsDistanceRoundsShortOfIt() {
    List<Geometry> objects = Arrays.asList(point(1, -1.3, 1), point(2, 1, -1.3), point(3, 4, 4));
    assertEquals(Arrays.asList(1, 2), neighbors(point(0, 1, 1), objects, 1, true));
  }

  /**
   * Queries on a grid of tenths, against objects at decimal coordinates around them: two objects,
   * and a ring of objects in line with the queries. The neighbors with ties are the ones that the
   * distances to every object give.
   */
  @Test
  public void testFindsTheNeighborsThatTheDistanceToEveryObjectGives() {
    List<Geometry> two = Arrays.asList(point(1, 0.7, 1.1), point(2, 3.3, 2.9));
    List<Geometry> ring = new ArrayList<>();
    for (int i = 0; i <= 40; i++) {
      ring.add(point(ring.size() + 1, i / 10.0, -1.3));
      ring.add(point(ring.size() + 1, i / 10.0, 5.2));
    }
    for (int j = 0; j < 40; j++) {
      ring.add(point(ring.size() + 1, -1.3, j / 10.0));
      ring.add(point(ring.size() + 1, 5.2, j / 10.0));
    }
    List<String> wrong = new ArrayList<>();
    for (List<Geometry> objects : Arrays.asList(two, ring)) {
      for (int k = 1; k <= 3; k++) {
        for (int i = 0; i <= 40; i++) {
          for (int j = 0; j < 40; j++) {
            Geometry query = point(0, i / 10.0, j / 10.0);
            List<Integer> expected = nearestWithTies(query, objects, k);
            List<Integer> actual = neighbors(query, objects, k, true);
            if (!expected.equals(actual)) {
              wrong.add(query.toText() + " k=" + k + ": " + actual + " instead of " + expected);
            }
          }
        }
      }
    }
    assertEquals(Collections.emptyList(), wrong);
  }
}
