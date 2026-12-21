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
package org.apache.sedona.common.geography;

import com.google.common.geometry.S2Point;
import java.util.List;

/**
 * Finds an open hemisphere that holds a set of unit vectors.
 *
 * <p>The vectors fit in an open hemisphere exactly when their 3-D convex hull does not contain the
 * origin. Wolfe's minimum-norm-point algorithm finds the point x of that hull nearest the origin.
 * When x is not the origin, x·v ≥ |x|² > 0 for every vector v, so x is the center of a hemisphere
 * that holds them all, and the one whose boundary is farthest from them.
 *
 * <p>Reference: P. Wolfe, "Finding the nearest point in a polytope", Mathematical Programming 11
 * (1976), 128-149.
 */
final class OpenHemisphere {
  // Stop when no vector improves x by more than this; the vectors have unit length.
  private static final double OPTIMALITY_TOLERANCE = 1e-15;
  // Weights at or below this leave the working set.
  private static final double WEIGHT_TOLERANCE = 1e-12;
  // The algorithm is finite; this bound only guards against rounding cycles.
  private static final int MAX_ITERATIONS = 1000;

  private OpenHemisphere() {}

  /**
   * Returns a unit vector c with c·v > 0 for every vector v, or null when no open hemisphere holds
   * all of them.
   */
  static S2Point center(List<S2Point> vectors) {
    if (vectors.isEmpty()) return null;
    // A working set of at most four affinely independent vectors and their convex weights.
    S2Point[] set = new S2Point[4];
    double[] weights = new double[4];
    int size = 1;
    set[0] = vectors.get(0);
    weights[0] = 1.0;
    S2Point x = set[0];

    for (int iteration = 0; iteration < MAX_ITERATIONS && size < 4; iteration++) {
      S2Point next = vectors.get(0);
      for (S2Point vector : vectors) {
        if (vector.dotProd(x) < next.dotProd(x)) next = vector;
      }
      double norm2 = x.norm2();
      if (next.dotProd(x) > norm2 - OPTIMALITY_TOLERANCE) break;
      set[size] = next;
      weights[size] = 0.0;
      size++;

      while (true) {
        double[] affine = affineNearestWeights(set, size);
        if (affine == null) return checkedCenter(x, vectors);
        boolean interior = true;
        for (int i = 0; i < size; i++) interior &= affine[i] > WEIGHT_TOLERANCE;
        if (interior) {
          System.arraycopy(affine, 0, weights, 0, size);
          x = combine(set, weights, size);
          break;
        }
        // Move from the current weights toward the affine solution until a weight reaches zero,
        // then drop the vectors whose weight did.
        double step = 1.0;
        for (int i = 0; i < size; i++) {
          if (affine[i] <= WEIGHT_TOLERANCE) {
            step = Math.min(step, weights[i] / (weights[i] - affine[i]));
          }
        }
        int kept = 0;
        for (int i = 0; i < size; i++) {
          double weight = step * affine[i] + (1.0 - step) * weights[i];
          if (weight > WEIGHT_TOLERANCE) {
            set[kept] = set[i];
            weights[kept] = weight;
            kept++;
          }
        }
        size = kept;
        x = combine(set, weights, size);
      }
      // Each step brings x strictly closer to the origin; stop if rounding prevents that.
      if (!(x.norm2() < norm2)) break;
    }
    return checkedCenter(x, vectors);
  }

  /** Normalizes x when every vector lies strictly on its side, and returns null otherwise. */
  private static S2Point checkedCenter(S2Point x, List<S2Point> vectors) {
    if (x.norm2() == 0.0) return null;
    S2Point center = x.normalize();
    for (S2Point vector : vectors) {
      if (center.dotProd(vector) <= 0.0) return null;
    }
    return center;
  }

  private static S2Point combine(S2Point[] set, double[] weights, int size) {
    double x = 0.0;
    double y = 0.0;
    double z = 0.0;
    double total = 0.0;
    for (int i = 0; i < size; i++) {
      x += weights[i] * set[i].getX();
      y += weights[i] * set[i].getY();
      z += weights[i] * set[i].getZ();
      total += weights[i];
    }
    return new S2Point(x / total, y / total, z / total);
  }

  /**
   * Returns the weights, summing to one, of the point of the affine hull of {@code set} nearest the
   * origin, or null when the set is affinely dependent. Solves the Lagrange system [G 1; 1ᵀ 0][a;
   * μ] = [0; 1], where G is the Gram matrix of the set, by Gauss-Jordan elimination.
   */
  private static double[] affineNearestWeights(S2Point[] set, int size) {
    int n = size + 1;
    double[][] m = new double[n][n + 1];
    for (int i = 0; i < size; i++) {
      for (int j = 0; j < size; j++) {
        m[i][j] = set[i].dotProd(set[j]);
      }
      m[i][size] = 1.0;
      m[size][i] = 1.0;
    }
    m[size][n] = 1.0;

    for (int column = 0; column < n; column++) {
      int pivot = column;
      for (int row = column + 1; row < n; row++) {
        if (Math.abs(m[row][column]) > Math.abs(m[pivot][column])) pivot = row;
      }
      if (Math.abs(m[pivot][column]) < 1e-14) return null;
      double[] swap = m[pivot];
      m[pivot] = m[column];
      m[column] = swap;
      for (int row = 0; row < n; row++) {
        if (row == column) continue;
        double factor = m[row][column] / m[column][column];
        for (int k = column; k <= n; k++) {
          m[row][k] -= factor * m[column][k];
        }
      }
    }
    double[] weights = new double[size];
    for (int i = 0; i < size; i++) {
      weights[i] = m[i][n] / m[i][i];
    }
    return weights;
  }
}
