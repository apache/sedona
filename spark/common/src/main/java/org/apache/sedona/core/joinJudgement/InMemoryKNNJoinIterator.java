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

import java.util.ArrayList;
import java.util.Arrays;
import java.util.IdentityHashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.sedona.core.knnJudgement.EuclideanItemDistance;
import org.apache.sedona.core.wrapper.UniqueGeometry;
import org.apache.spark.util.LongAccumulator;
import org.locationtech.jts.geom.Envelope;
import org.locationtech.jts.geom.Geometry;
import org.locationtech.jts.index.strtree.ItemBoundable;
import org.locationtech.jts.index.strtree.ItemDistance;
import org.locationtech.jts.index.strtree.STRtree;

public class InMemoryKNNJoinIterator<T extends Geometry, U extends Geometry>
    implements Iterator<Pair<T, U>> {
  private final Iterator<T> querySideIterator;
  private final STRtree strTree;

  private final int k;
  private final boolean includeTies;
  // Neighbors are ranked by their distance in the plane
  private final ItemDistance itemDistance = new EuclideanItemDistance();

  private final LongAccumulator streamCount;
  private final LongAccumulator resultCount;

  // How much the box of the search for ties is widened, relative to its largest coordinate. The
  // rounding of a distance and of the box is a few units in the last place, about 1e-16 of it.
  private static final double ROUNDING_MARGIN = 1e-9;

  private final List<Pair<T, U>> currentResults = new ArrayList<>();
  private int currentResultIndex = 0;

  public InMemoryKNNJoinIterator(
      Iterator<T> querySideIterator,
      STRtree strTree,
      int k,
      boolean includeTies,
      LongAccumulator streamCount,
      LongAccumulator resultCount) {
    this.querySideIterator = querySideIterator;
    this.strTree = strTree;

    this.k = k;
    this.includeTies = includeTies;

    this.streamCount = streamCount;
    this.resultCount = resultCount;
  }

  @Override
  public boolean hasNext() {
    if (currentResultIndex < currentResults.size()) {
      return true;
    }

    currentResultIndex = 0;
    currentResults.clear();
    while (querySideIterator.hasNext()) {
      populateNextBatch();
      if (!currentResults.isEmpty()) {
        return true;
      }
    }

    return false;
  }

  @Override
  public Pair<T, U> next() {
    if (!hasNext()) {
      throw new NoSuchElementException();
    }

    return currentResults.get(currentResultIndex++);
  }

  private void populateNextBatch() {
    T queryItem = querySideIterator.next();
    Geometry queryGeom;
    if (queryItem instanceof UniqueGeometry) {
      queryGeom = (Geometry) ((UniqueGeometry<?>) queryItem).getOriginalGeometry();
    } else {
      queryGeom = queryItem;
    }
    streamCount.add(1);

    // An empty query geometry has no neighbors. Skip the search: every item distance to it is
    // infinite, so the search would find no finite bound to prune with and visit every object.
    if (queryGeom.isEmpty()) {
      return;
    }

    Object[] localK =
        includeTies
            ? nearestNeighborsWithTies(queryGeom)
            : strTree.nearestNeighbour(queryGeom.getEnvelopeInternal(), queryGeom, itemDistance, k);

    for (Object obj : localK) {
      U candidate = (U) obj;
      Pair<T, U> pair = Pair.of(queryItem, candidate);
      currentResults.add(pair);
      resultCount.add(1);
    }
  }

  /**
   * Returns the k nearest neighbors of the query and the objects that are as far from it as the
   * k-th of them.
   *
   * <p>The search of the index gives the k nearest objects, and with them the distance of the k-th.
   * The objects within this distance are then read from the index. Objects of equal geometries are
   * different rows, and so are the entries of an object that the index holds more than once, as it
   * holds a record that a sample with replacement repeats. Each of them is returned.
   */
  private Object[] nearestNeighborsWithTies(Geometry queryGeom) {
    Object[] nearest =
        strTree.nearestNeighbour(queryGeom.getEnvelopeInternal(), queryGeom, itemDistance, k);
    if (nearest.length == 0) {
      return nearest;
    }

    ItemBoundable query = new ItemBoundable(queryGeom.getEnvelopeInternal(), queryGeom);
    double kthDistance = 0.0;
    // How many entries of each object are among the k nearest
    Map<Object, Integer> nearestEntries = new IdentityHashMap<>();
    for (Object neighbor : nearest) {
      kthDistance = Math.max(kthDistance, distanceToQuery(neighbor, query));
      nearestEntries.merge(neighbor, 1, Integer::sum);
    }

    // The box within the distance is rounded, and can stop short of an object at that distance:
    // 2.7 - 2.0 is 0.7000000000000002, not 0.7. The k nearest are kept as the search found them,
    // and the box is widened by far more than the rounding, so that it reaches every tie.
    // Objects in the wider box that are farther are left out below.
    Envelope range = queryGeom.getEnvelopeInternal();
    range.expandBy(kthDistance);
    double magnitude =
        Math.max(
            Math.max(Math.abs(range.getMinX()), Math.abs(range.getMaxX())),
            Math.max(Math.abs(range.getMinY()), Math.abs(range.getMaxY())));
    range.expandBy(magnitude * ROUNDING_MARGIN);

    // The box gives each entry of the index once, including the entries that are among the k
    // nearest. Those are counted off, and the other entries within the distance are the ties.
    List<Object> withTies = new ArrayList<>(Arrays.asList(nearest));
    for (Object candidate : strTree.query(range)) {
      Integer entries = nearestEntries.remove(candidate);
      if (entries != null) {
        if (entries > 1) {
          nearestEntries.put(candidate, entries - 1);
        }
      } else if (distanceToQuery(candidate, query) <= kthDistance) {
        withTies.add(candidate);
      }
    }
    return withTies.toArray();
  }

  /**
   * The distance that the nearest neighbor search of the index ranks the object by. The distance
   * reads the two geometries alone, so the object is given without its envelope, which would be
   * copied for each object in the box of the search for ties.
   */
  private double distanceToQuery(Object object, ItemBoundable query) {
    return itemDistance.distance(new ItemBoundable(null, object), query);
  }
}
