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
package org.apache.sedona.core.spatialPartitioning.quadtree;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import org.junit.Test;
import org.locationtech.jts.geom.Envelope;
import org.locationtech.jts.geom.Geometry;
import org.locationtech.jts.geom.GeometryFactory;

public class ExtendedQuadTreeTest {

  private final GeometryFactory factory = new GeometryFactory();

  /**
   * The expanded boundary of a partition is a list of cells. An object that reaches across several
   * of these cells still belongs to the partition once: a second copy would be returned as a second
   * neighbor by a KNN join.
   */
  @Test
  public void testPlacesAnObjectOnceInAPartition() throws Exception {
    ExtendedQuadTree<Integer> tree = new ExtendedQuadTree<>(new Envelope(0, 20, 0, 20), 4);
    for (int x = 0; x <= 20; x++) {
      for (int y = 0; y <= 20; y++) {
        tree.insert(new Envelope(x, x, y, y));
      }
    }
    tree.build(3);

    // The square lies across the middle of the boundary, where the cells meet
    Geometry square = factory.toGeometry(new Envelope(9.5, 10.5, 9.5, 10.5));
    List<Integer> partitions = new ArrayList<>();
    tree.placeObject(square).forEachRemaining(placed -> partitions.add(placed._1));

    assertTrue(partitions.size() > 1);
    assertEquals(new HashSet<>(partitions).size(), partitions.size());
  }
}
