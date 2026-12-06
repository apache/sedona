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
import java.util.Collection;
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

  // The search for ties looks at this many full turns of longitude one by one. Longitudes in
  // degrees span two of them at most.
  private static final int MAX_TURNS = 4;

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
   * <p>The search of the index for k neighbors gives a distance that the k-th nearest object is
   * within. The objects within this distance are then read from the index and ranked again. The
   * result does not depend on what the search left out: it prunes a branch by its distance in the
   * units of the coordinates, which says little about a distance in meters, so with a metric on the
   * sphere it can miss an object that is as near as the ones it returns, or nearer.
   */
  private Object[] nearestNeighborsWithTies(Geometry queryGeom) {
    Object[] nearest =
        strTree.nearestNeighbour(queryGeom.getEnvelopeInternal(), queryGeom, itemDistance, k);
    if (nearest.length == 0) {
      return nearest;
    }

    ItemBoundable query = new ItemBoundable(queryGeom.getEnvelopeInternal(), queryGeom);
    double cutoff = 0.0;
    for (Object neighbor : nearest) {
      cutoff = Math.max(cutoff, distanceToQuery(neighbor, query));
    }

    List<Object> candidates = new ArrayList<>(candidatesWithin(queryGeom, cutoff));
    if (candidates.isEmpty()) {
      // Nothing is within a distance that is not a number
      return nearest;
    }
    double[] distances = new double[candidates.size()];
    for (int i = 0; i < distances.length; i++) {
      distances[i] = distanceToQuery(candidates.get(i), query);
    }
    double[] ascending = distances.clone();
    Arrays.sort(ascending);
    double kthDistance = ascending[Math.min(k, ascending.length) - 1];

    List<Object> withTies = new ArrayList<>();
    for (int i = 0; i < distances.length; i++) {
      if (distances[i] <= kthDistance) {
        withTies.add(candidates.get(i));
      }
    }
    return withTies.toArray();
  }

  /** The distance that the nearest neighbor search of the index ranks the object by. */
  private double distanceToQuery(Object object, ItemBoundable query) {
    Geometry geometry = (Geometry) object;
    return itemDistance.distance(
        new ItemBoundable(geometry.getEnvelopeInternal(), geometry), query);
  }

  /**
   * Returns the objects of the index that can be within the given distance of the query: every
   * object within the distance, and others around them.
   */
  private Collection<Object> candidatesWithin(Geometry queryGeom, double distance) {
    Envelope queryEnvelope = queryGeom.getEnvelopeInternal();
    if (distanceMetric != DistanceMetric.HAVERSINE && distanceMetric != DistanceMetric.SPHEROID) {
      queryEnvelope.expandBy(distance);
      return strTree.query(queryEnvelope);
    }

    // The distance is in meters on the sphere or the spheroid. Haversine.expandEnvelope gives the
    // latitudes and the longitudes within it. It folds a range that passes 180 degrees into all
    // longitudes, so the query is moved to the meridian of 0 degrees for it, and the range that
    // it returns is moved back.
    double longitude = (queryEnvelope.getMinX() + queryEnvelope.getMaxX()) / 2;
    Envelope range =
        Haversine.expandEnvelope(
            new Envelope(
                queryEnvelope.getMinX() - longitude,
                queryEnvelope.getMaxX() - longitude,
                queryEnvelope.getMinY(),
                queryEnvelope.getMaxY()),
            distance,
            Haversine.EARTH_POLAR_RADIUS);
    double west = range.getMinX() + longitude;
    double east = range.getMaxX() + longitude;

    // The index keeps the longitudes as they are, in any convention. A place within the distance
    // can be in it one or more full turns away from the range: on the other side of the
    // antimeridian, or at 270 degrees when the query is at -90 degrees.
    Envelope indexed = (Envelope) strTree.getRoot().getBounds();
    double firstTurn = Math.ceil((indexed.getMinX() - east) / 360);
    double lastTurn = Math.floor((indexed.getMaxX() - west) / 360);
    if (range.getWidth() >= 360 || lastTurn - firstTurn >= MAX_TURNS) {
      // Every longitude is within the distance, as around a pole, or the longitudes of the index
      // span so many turns that one search of all of them is the cheaper one.
      return strTree.query(
          new Envelope(indexed.getMinX(), indexed.getMaxX(), range.getMinY(), range.getMaxY()));
    }

    // An object that is wider than the gap between two turns is in both of them. Keep it once.
    Set<Object> candidates = Collections.newSetFromMap(new IdentityHashMap<>());
    for (double turn = firstTurn; turn <= lastTurn; turn++) {
      candidates.addAll(
          strTree.query(
              new Envelope(
                  west + 360 * turn, east + 360 * turn, range.getMinY(), range.getMaxY())));
    }
    return candidates;
  }
}
