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

import java.io.Serializable;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.sedona.core.knnJudgement.EuclideanItemDistance;
import org.apache.spark.api.java.function.FlatMapFunction2;
import org.apache.spark.broadcast.Broadcast;
import org.apache.spark.util.LongAccumulator;
import org.locationtech.jts.geom.Geometry;
import org.locationtech.jts.index.strtree.STRtree;

/**
 * This class is responsible for performing a K-nearest neighbors (KNN) join operation using a
 * spatial index. It extends the JudgementBase class and implements the FlatMapFunction2 interface.
 *
 * @param <T> extends Geometry - the type of geometries in the left set
 * @param <U> extends Geometry - the type of geometries in the right set
 */
public class KnnJoinIndexJudgement<T extends Geometry, U extends Geometry>
    extends JudgementBase<T, U>
    implements FlatMapFunction2<Iterator<T>, Iterator<U>, Pair<T, U>>, Serializable {
  private final int k;
  private final boolean includeTies;
  private final Broadcast<List<T>> broadcastQueryObjects;
  private final Broadcast<STRtree> broadcastObjectsTreeIndex;

  /**
   * Constructor for the KnnJoinIndexJudgement class.
   *
   * @param k the number of nearest neighbors to find
   * @param broadcastQueryObjects the broadcast geometries on queries
   * @param broadcastObjectsTreeIndex the broadcast spatial index on objects
   * @param buildCount accumulator for the number of geometries processed from the build side
   * @param streamCount accumulator for the number of geometries processed from the stream side
   * @param resultCount accumulator for the number of join results
   * @param candidateCount accumulator for the number of candidate matches
   */
  public KnnJoinIndexJudgement(
      int k,
      boolean includeTies,
      Broadcast<List<T>> broadcastQueryObjects,
      Broadcast<STRtree> broadcastObjectsTreeIndex,
      LongAccumulator buildCount,
      LongAccumulator streamCount,
      LongAccumulator resultCount,
      LongAccumulator candidateCount) {
    super(null, buildCount, streamCount, resultCount, candidateCount);
    this.k = k;
    this.includeTies = includeTies;
    this.broadcastQueryObjects = broadcastQueryObjects;
    this.broadcastObjectsTreeIndex = broadcastObjectsTreeIndex;
  }

  /**
   * This method performs the KNN join operation. It iterates over the geometries in the stream side
   * and uses the spatial index to find the k nearest neighbors for each geometry. The method
   * returns an iterator over the join results.
   *
   * @param queryShapes iterator over the geometries in the query side
   * @param objectShapes iterator over the geometries in the object side
   * @return an iterator over the join results
   * @throws Exception if the spatial index is not of type STRtree
   */
  @Override
  public Iterator<Pair<T, U>> call(Iterator<T> queryShapes, Iterator<U> objectShapes)
      throws Exception {
    if (!objectShapes.hasNext() || (queryShapes != null && !queryShapes.hasNext())) {
      buildCount.add(0);
      streamCount.add(0);
      resultCount.add(0);
      candidateCount.add(0);
      return Collections.emptyIterator();
    }

    STRtree strTree = buildSTRtree(objectShapes);
    return new InMemoryKNNJoinIterator<>(
        queryShapes, strTree, k, includeTies, streamCount, resultCount);
  }

  /**
   * This method performs the KNN join operation using the broadcast spatial index built using all
   * geometries in the object side.
   *
   * @param queryShapes iterator over the geometries in the query side
   * @return an iterator over the join results
   */
  public Iterator<Pair<T, U>> callUsingBroadcastObjectIndex(Iterator<T> queryShapes) {
    if (!queryShapes.hasNext()) {
      buildCount.add(0);
      streamCount.add(0);
      resultCount.add(0);
      candidateCount.add(0);
      return Collections.emptyIterator();
    }

    // There's no need to use external spatial index, since the object side is small enough to be
    // broadcasted, the STRtree built from the broadcasted object should be able to fit into memory.
    STRtree strTree = broadcastObjectsTreeIndex.getValue();
    return new InMemoryKNNJoinIterator<>(
        queryShapes, strTree, k, includeTies, streamCount, resultCount);
  }

  /**
   * This method performs the KNN join operation using the broadcast query geometries.
   *
   * @param objectShapes iterator over the geometries in the object side
   * @return an iterator over the join results
   */
  public Iterator<Pair<T, U>> callUsingBroadcastQueryList(Iterator<U> objectShapes) {
    if (!objectShapes.hasNext()) {
      buildCount.add(0);
      streamCount.add(0);
      resultCount.add(0);
      candidateCount.add(0);
      return Collections.emptyIterator();
    }

    List<T> queryItems = broadcastQueryObjects.getValue();
    STRtree strTree = buildSTRtree(objectShapes);
    return new InMemoryKNNJoinIterator<>(
        queryItems.iterator(), strTree, k, includeTies, streamCount, resultCount);
  }

  private STRtree buildSTRtree(Iterator<U> objectShapes) {
    STRtree strTree = new STRtree();
    while (objectShapes.hasNext()) {
      U spatialObject = objectShapes.next();
      strTree.insert(spatialObject.getEnvelopeInternal(), spatialObject);
      buildCount.add(1);
    }
    strTree.build();
    return strTree;
  }

  /**
   * The distance that ranks the neighbors of a KNN join: the distance between the two geometries in
   * the plane, in the units of their coordinates.
   *
   * @param key the query geometry
   * @param value the object geometry
   * @return the distance between the two geometries
   */
  public static <U extends Geometry, T extends Geometry> double distance(U key, T value) {
    return new EuclideanItemDistance().distance(key, value);
  }
}
