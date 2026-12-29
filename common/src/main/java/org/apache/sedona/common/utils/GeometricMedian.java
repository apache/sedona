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
package org.apache.sedona.common.utils;

import org.locationtech.jts.geom.Coordinate;

/**
 * Approximates the geometric median of a set of points: the location that minimises the sum of the
 * Euclidean distances to the points. It is also known as the spatial median, the L1-median and the
 * Fermat-Weber point.
 *
 * <p>The estimate starts at the centroid of the points and is refined by Weiszfeld's iteration,
 * which replaces the estimate with the average of the points weighted by the reciprocal of their
 * distance to it. That average is undefined when the estimate sits on an input point, so such
 * iterations use the modified step of Vardi and Zhang, which either recognises that point as the
 * median or moves the estimate off it.
 *
 * <p>The computation is three-dimensional. A point without a Z ordinate is placed at {@code z = 0}.
 *
 * <p>References:
 *
 * <ul>
 *   <li>E. Weiszfeld, "Sur le point pour lequel la somme des distances de n points donn&eacute;s
 *       est minimum", Tohoku Mathematical Journal 43 (1937).
 *   <li>Y. Vardi and C.-H. Zhang, "The multivariate L1-median and associated data depth",
 *       Proceedings of the National Academy of Sciences 97(4), 2000.
 *   <li>Y. Vardi and C.-H. Zhang, "A modified Weiszfeld algorithm for the Fermat-Weber location
 *       problem", Mathematical Programming 90 (2001).
 * </ul>
 */
public final class GeometricMedian {

  /**
   * How close, in units in the last place (ulp) of the largest input ordinate, an input point has
   * to be to the estimate to count as coinciding with it.
   *
   * <p>The estimate is a quotient of rounded sums, so at best its ordinates are accurate to a few
   * ulp at the magnitude of the input. A point that close to the estimate cannot be told apart from
   * one exactly on it, and its reciprocal-distance weight would be dominated by rounding error.
   * Eight ulp sits just above that noise floor and is at most about 1.8e-15 of the largest
   * ordinate, far below any separation that carries meaning in the data. The threshold is relative
   * to the coordinates and does not depend on the convergence tolerance.
   */
  private static final double COINCIDENCE_ULPS = 8.0;

  private final double[] xs;
  private final double[] ys;
  private final double[] zs;
  private final double coincidenceDistance;

  private GeometricMedian(Coordinate[] points) {
    int count = points.length;
    xs = new double[count];
    ys = new double[count];
    zs = new double[count];
    double largestOrdinate = 0.0;
    for (int i = 0; i < count; i++) {
      double z = points[i].getZ();
      xs[i] = points[i].getX();
      ys[i] = points[i].getY();
      zs[i] = Double.isNaN(z) ? 0.0 : z;
      largestOrdinate = Math.max(largestOrdinate, Math.abs(xs[i]));
      largestOrdinate = Math.max(largestOrdinate, Math.abs(ys[i]));
      largestOrdinate = Math.max(largestOrdinate, Math.abs(zs[i]));
    }
    coincidenceDistance = COINCIDENCE_ULPS * Math.ulp(largestOrdinate);
  }

  /**
   * Approximates the geometric median of the given points.
   *
   * <p>Starting from the centroid, at most {@code maxIter} iterations are run. The run has
   * converged once an iteration moves the estimate by no more than {@code tolerance}, and stops
   * there. With {@code maxIter <= 0} no iteration runs: the estimate is the centroid and the run
   * has not converged.
   *
   * @param points the points, at least one; they are not modified
   * @param tolerance the largest move of the estimate in one iteration that counts as convergence
   * @param maxIter the maximum number of iterations
   * @return the last estimate, and whether the run converged
   * @throws IllegalArgumentException if there are no points
   */
  public static Result compute(Coordinate[] points, double tolerance, int maxIter) {
    if (points.length == 0) {
      throw new IllegalArgumentException("The geometric median of no points is undefined");
    }
    GeometricMedian problem = new GeometricMedian(points);
    double[] estimate = problem.centroid();
    boolean converged = false;
    int iterations = 0;
    while (iterations < maxIter && !converged) {
      double[] next = problem.refine(estimate);
      double step = distance(estimate, next);
      estimate = next;
      iterations++;
      // The run goes on only while the step is greater than the tolerance.
      converged = !(step > tolerance);
    }
    return new Result(estimate[0], estimate[1], estimate[2], iterations, converged);
  }

  private double[] centroid() {
    int count = xs.length;
    double sumX = 0.0;
    double sumY = 0.0;
    double sumZ = 0.0;
    for (int i = 0; i < count; i++) {
      sumX += xs[i];
      sumY += ys[i];
      sumZ += zs[i];
    }
    return new double[] {sumX / count, sumY / count, sumZ / count};
  }

  /**
   * Runs one iteration and returns the new estimate.
   *
   * <p>Write {@code y} for the estimate, {@code x_i} for the points and {@code d_i} for the
   * distance from {@code y} to {@code x_i}. Over the points that do not coincide with {@code y},
   * let {@code T} be their average weighted by {@code 1 / d_i}, and {@code R} the sum of the unit
   * vectors pointing from {@code y} to them.
   *
   * <ul>
   *   <li>No point coincides with {@code y}: the new estimate is {@code T} (Weiszfeld).
   *   <li>{@code eta > 0} points coincide with {@code y}: they resist a move away from {@code y}
   *       with a combined pull of {@code eta}, while the others pull with {@code |R|}. If {@code
   *       |R| <= eta}, or every point coincides, {@code y} is the median and is returned unchanged.
   *       Otherwise the new estimate is {@code (1 - g) T + g y} with {@code g = eta / |R|} (Vardi
   *       and Zhang).
   * </ul>
   */
  private double[] refine(double[] estimate) {
    double x = estimate[0];
    double y = estimate[1];
    double z = estimate[2];

    int coincident = 0;
    double weightSum = 0.0;
    double weightedX = 0.0;
    double weightedY = 0.0;
    double weightedZ = 0.0;
    double pullX = 0.0;
    double pullY = 0.0;
    double pullZ = 0.0;
    for (int i = 0; i < xs.length; i++) {
      double dx = xs[i] - x;
      double dy = ys[i] - y;
      double dz = zs[i] - z;
      double d = Math.sqrt(dx * dx + dy * dy + dz * dz);
      if (d <= coincidenceDistance) {
        coincident++;
        continue;
      }
      double weight = 1.0 / d;
      weightSum += weight;
      weightedX += xs[i] * weight;
      weightedY += ys[i] * weight;
      weightedZ += zs[i] * weight;
      pullX += dx * weight;
      pullY += dy * weight;
      pullZ += dz * weight;
    }

    if (coincident == xs.length) {
      return new double[] {x, y, z};
    }
    double tx = weightedX / weightSum;
    double ty = weightedY / weightSum;
    double tz = weightedZ / weightSum;
    if (coincident == 0) {
      return new double[] {tx, ty, tz};
    }
    double pull = Math.sqrt(pullX * pullX + pullY * pullY + pullZ * pullZ);
    if (pull <= coincident) {
      return new double[] {x, y, z};
    }
    double stay = coincident / pull;
    double move = 1.0 - stay;
    return new double[] {move * tx + stay * x, move * ty + stay * y, move * tz + stay * z};
  }

  private static double distance(double[] a, double[] b) {
    double dx = a[0] - b[0];
    double dy = a[1] - b[1];
    double dz = a[2] - b[2];
    return Math.sqrt(dx * dx + dy * dy + dz * dz);
  }

  /** The outcome of a run: the last estimate of the median and whether the run converged. */
  public static final class Result {
    private final double x;
    private final double y;
    private final double z;
    private final int iterations;
    private final boolean converged;

    private Result(double x, double y, double z, int iterations, boolean converged) {
      this.x = x;
      this.y = y;
      this.z = z;
      this.iterations = iterations;
      this.converged = converged;
    }

    public double getX() {
      return x;
    }

    public double getY() {
      return y;
    }

    public double getZ() {
      return z;
    }

    /** The number of iterations that were run. */
    public int getIterations() {
      return iterations;
    }

    /** Whether the last iteration moved the estimate by no more than the tolerance. */
    public boolean isConverged() {
      return converged;
    }
  }
}
