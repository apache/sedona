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

import static org.apache.sedona.core.enums.DistanceMetric.HAVERSINE;
import static org.apache.sedona.core.enums.DistanceMetric.SPHEROID;
import static org.junit.Assert.assertEquals;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import org.apache.sedona.core.enums.DistanceMetric;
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

  /** The sorted ids of the neighbors of a query at the origin, by the distance in the plane. */
  private List<Integer> neighbors(List<Geometry> objects, int k, boolean includeTies) {
    return neighbors(point(0, 0, 0), objects, 10, DistanceMetric.EUCLIDEAN, k, includeTies);
  }

  /** The sorted ids of the neighbors of the query, from an index with nodes of the given size. */
  private List<Integer> neighbors(
      Geometry query,
      List<Geometry> objects,
      int nodeCapacity,
      DistanceMetric metric,
      int k,
      boolean includeTies) {
    STRtree index = new STRtree(nodeCapacity);
    for (Geometry object : objects) {
      index.insert(object.getEnvelopeInternal(), object);
    }
    index.build();
    InMemoryKNNJoinIterator<Geometry, Geometry> iterator =
        new InMemoryKNNJoinIterator<>(
            Collections.singletonList(query).iterator(),
            index,
            k,
            metric,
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
   * Twenty objects on two meridians that are one meridian on the sphere and 360 degrees apart in
   * the index. On each meridian the objects are 11 m, 111 m, 222 m and so on to the north of the
   * given latitude, so each object has a tie on the other meridian. Objects 1 and 2 are the nearest
   * pair and objects 3 and 12 the next one.
   */
  private List<Geometry> objectsOnTwoMeridians(double longitude, double sameMeridian, double lat) {
    List<Geometry> objects = new ArrayList<>();
    objects.add(point(1, longitude, lat + 0.0001));
    objects.add(point(2, sameMeridian, lat + 0.0001));
    for (int i = 1; i <= 9; i++) {
      objects.add(point(2 + i, longitude, lat + 0.001 * i));
    }
    for (int i = 1; i <= 9; i++) {
      objects.add(point(11 + i, sameMeridian, lat + 0.001 * i));
    }
    return objects;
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
   * The nearest object has a tie at the same place on the sphere, with a longitude that is 360
   * degrees away: on the other side of the antimeridian, or in the other longitude convention. The
   * index has three levels, and the tie is in another branch than the nearest object.
   */
  @Test
  public void testFindsTiesAtLongitudesAFullTurnAway() {
    double[][] places = {{180, -180, 0}, {-180, 180, 0}, {270, -90, 45}, {-90, 270, 45}};
    for (double[] place : places) {
      Geometry query = point(0, place[0], place[2]);
      List<Geometry> objects = objectsOnTwoMeridians(place[0], place[1], place[2]);
      for (DistanceMetric metric : new DistanceMetric[] {HAVERSINE, SPHEROID}) {
        assertEquals(Arrays.asList(1, 2), neighbors(query, objects, 4, metric, 1, true));
        assertEquals(Arrays.asList(1, 2, 3, 12), neighbors(query, objects, 4, metric, 3, true));
      }
    }
  }

  /**
   * The nearest object is in the other longitude convention, 360 degrees away in the index and in a
   * branch of its own, and the objects around the query are nearer to it in degrees. With tie
   * breakers the join returns the nearest object, not one of those.
   */
  @Test
  public void testFindsANearerObjectAtALongitudeAFullTurnAway() {
    Geometry query = point(0, 270, 45);
    List<Geometry> objects = new ArrayList<>();
    objects.add(point(1, -90, 45.0001));
    for (int i = 2; i <= 4; i++) {
      objects.add(point(i, -90, 45 - i));
    }
    for (int i = 5; i <= 20; i++) {
      objects.add(point(i, 270, 45 + 0.001 * (i - 4)));
    }

    assertEquals(Arrays.asList(1), neighbors(query, objects, 4, HAVERSINE, 1, true));
    assertEquals(Arrays.asList(1, 5), neighbors(query, objects, 4, HAVERSINE, 2, true));
  }

  /**
   * The query is next to the north pole. Its two nearest objects are on the far side of the pole,
   * 340 degrees of longitude from each other.
   */
  @Test
  public void testFindsTiesOnTheFarSideOfAPole() {
    Geometry query = point(0, 0, 89.9);
    List<Geometry> objects = new ArrayList<>();
    objects.add(point(1, 170, 89.95));
    objects.add(point(2, -170, 89.95));
    for (int i = 0; i < 18; i++) {
      objects.add(point(3 + i, -170 + 20 * i, 89));
    }

    assertEquals(Arrays.asList(1, 2), neighbors(query, objects, 4, HAVERSINE, 1, true));
  }
}
