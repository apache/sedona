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
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.Iterator;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.Set;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.sedona.common.sphere.Haversine;
import org.apache.sedona.core.enums.DistanceMetric;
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
  private final DistanceMetric distanceMetric;
  private final boolean includeTies;
  private final ItemDistance itemDistance;

  private final LongAccumulator streamCount;
  private final LongAccumulator resultCount;

  private final List<Pair<T, U>> currentResults = new ArrayList<>();
  private int currentResultIndex = 0;

  public InMemoryKNNJoinIterator(
      Iterator<T> querySideIterator,
      STRtree strTree,
      int k,
      DistanceMetric distanceMetric,
      boolean includeTies,
      LongAccumulator streamCount,
      LongAccumulator resultCount) {
    this.querySideIterator = querySideIterator;
    this.strTree = strTree;

    this.k = k;
    this.distanceMetric = distanceMetric;
    this.includeTies = includeTies;
    this.itemDistance = KnnJoinIndexJudgement.getItemDistance(distanceMetric);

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
        strTree.nearestNeighbour(queryGeom.getEnvelopeInternal(), queryGeom, itemDistance, k);
    if (includeTies) {
      localK = getUpdatedLocalKWithTies(queryGeom, localK);
    }

    for (Object obj : localK) {
      U candidate = (U) obj;
      Pair<T, U> pair = Pair.of(queryItem, candidate);
      currentResults.add(pair);
      resultCount.add(1);
    }
  }

  /**
   * Adds the objects that are as far from the query as the farthest of its k nearest neighbors. The
   * distance is the one that ranked the neighbors, so an object is added only if it is a tie in the
   * metric of the join.
   */
  private Object[] getUpdatedLocalKWithTies(Geometry queryGeom, Object[] localK) {
    if (localK.length == 0) {
      return localK;
    }

    ItemBoundable query = new ItemBoundable(queryGeom.getEnvelopeInternal(), queryGeom);
    // Tell the neighbors apart by the indexed object and not by its value. Two rows can have
    // equal geometries, and each of them is a neighbor of its own.
    Set<Object> neighbors = Collections.newSetFromMap(new IdentityHashMap<>());
    double maxDistance = 0.0;
    for (Object neighbor : localK) {
      neighbors.add(neighbor);
      maxDistance = Math.max(maxDistance, distanceTo(query, neighbor));
    }

    List<Object> withTies = new ArrayList<>(Arrays.asList(localK));
    for (Object candidate : strTree.query(tieSearchEnvelope(queryGeom, maxDistance))) {
      if (!neighbors.contains(candidate) && distanceTo(query, candidate) == maxDistance) {
        withTies.add(candidate);
      }
    }
    return withTies.toArray();
  }

  private double distanceTo(ItemBoundable query, Object object) {
    Geometry geometry = (Geometry) object;
    return itemDistance.distance(
        query, new ItemBoundable(geometry.getEnvelopeInternal(), geometry));
  }

  /**
   * Returns the envelope that meets every object within the given distance of the query. The index
   * keeps the objects by their coordinates, so a distance on the sphere or the spheroid, which is
   * in meters, is turned into a range of longitudes and latitudes.
   */
  private Envelope tieSearchEnvelope(Geometry queryGeom, double distance) {
    Envelope envelope = queryGeom.getEnvelopeInternal();
    if (distanceMetric == DistanceMetric.HAVERSINE || distanceMetric == DistanceMetric.SPHEROID) {
      // The polar radius gives the widest range, so it holds for the sphere and the spheroid.
      return Haversine.expandEnvelope(envelope, distance, Haversine.EARTH_POLAR_RADIUS);
    }
    envelope.expandBy(distance);
    return envelope;
  }
}
