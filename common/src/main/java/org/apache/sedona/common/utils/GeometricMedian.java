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
 * <p>The estimate normally starts at the centroid. When a strict majority of the points coincide,
 * their location is the median and can be used as the initial estimate. Weiszfeld's iteration
 * replaces the estimate with the average of the points weighted by the reciprocal of their distance
 * to it. That average is undefined when the estimate sits on an input point, so such iterations use
 * the modified step of Vardi and Zhang, which either recognises that point as the median or moves
 * the estimate off it.
 *
 * <p>The computation is three-dimensional. A point without a Z ordinate is placed at {@code z = 0}.
 *
 * <p>Four rules deal with the limits of floating-point arithmetic:
 *
 * <ul>
 *   <li>On an axis where all points have the same ordinate, the estimate has exactly that ordinate.
 *       Such an axis takes no part in the distances and adds no rounding error to them, however
 *       large its ordinate is.
 *   <li>An input point counts as sitting on the estimate when it is within rounding error of it.
 *       The rounding error is judged from the axes along which the points differ, so a large
 *       ordinate that all points share does not hide separations along the other axes.
 *   <li>A distance is used whenever the distance itself is a double. Above about 1.3e154 its square
 *       is not, so the distance is then computed from offsets that have been scaled down. Points
 *       that far from the estimate take part like any others.
 *   <li>The centroid of finite points is finite, and a run never converges on an estimate that is
 *       not finite. An iteration that does not produce a finite estimate ends the run with the
 *       estimate it started from. Finite points cause this only when an offset or a distance from
 *       the estimate to a point is beyond the largest double.
 * </ul>
 *
 * <p>References:
 *
 * <ul>
 *   <li>E. Weiszfeld, Tohoku Mathematical Journal 43 (1937), pp. 355-386.
 *   <li>Y. Vardi and C.-H. Zhang, "The multivariate L1-median and associated data depth",
 *       Proceedings of the National Academy of Sciences 97(4), 2000.
 *   <li>Y. Vardi and C.-H. Zhang, "A modified Weiszfeld algorithm for the Fermat-Weber location
 *       problem", Mathematical Programming 90 (2001).
 * </ul>
 */
public final class GeometricMedian {

  /**
   * How close an input point has to be to the estimate to count as coinciding with it, in units in
   * the last place (ulp) of the largest input ordinate on the axes along which the points differ.
   *
   * <p>The estimate is a quotient of rounded sums, so at best its ordinates are accurate to a few
   * ulp at the magnitude of the input. A point that close to the estimate cannot be told apart from
   * one exactly on it, and its reciprocal-distance weight would be dominated by rounding error.
   * Eight ulp sits just above that noise floor and is at most about 1.8e-15 of the largest
   * ordinate, far below any separation that carries meaning in the data. The threshold is relative
   * to the coordinates and does not depend on the convergence tolerance.
   *
   * <p>Which ordinates set the magnitude follows from where rounding error enters:
   *
   * <ul>
   *   <li>An axis on which all points have the same ordinate is left out. The estimate has exactly
   *       that ordinate (see {@link #pin}), so every offset along the axis is exactly zero and the
   *       axis contributes nothing to a distance, neither length nor error. Counting it would let a
   *       large shared ordinate, such as {@code y = 1e16} where adjacent doubles are 2 apart, pass
   *       points off as coinciding that are well separated along another axis.
   *   <li>The axes along which the points differ share one threshold, set by the largest ordinate
   *       among them. Their errors cannot be kept apart: the error of each axis enters the
   *       distance, the distance sets the weight of the point, and the weights place the estimate
   *       on every axis. Next to an input point the estimate is therefore known no better on any
   *       axis than the least precise of these axes allows. Testing each axis against its own,
   *       smaller, rounding error would stop runs from settling on an input point that is the
   *       median.
   * </ul>
   */
  private static final double COINCIDENCE_ULPS = 8.0;

  private final double[] xs;
  private final double[] ys;
  private final double[] zs;

  // The smallest and the largest ordinate of the points on each axis.
  private final double minX;
  private final double maxX;
  private final double minY;
  private final double maxY;
  private final double minZ;
  private final double maxZ;

  private final double coincidenceDistance;

  private GeometricMedian(Coordinate[] points) {
    int count = points.length;
    xs = new double[count];
    ys = new double[count];
    zs = new double[count];
    for (int i = 0; i < count; i++) {
      double z = points[i].getZ();
      xs[i] = points[i].getX();
      ys[i] = points[i].getY();
      zs[i] = Double.isNaN(z) ? 0.0 : z;
    }
    minX = smallest(xs);
    maxX = largest(xs);
    minY = smallest(ys);
    maxY = largest(ys);
    minZ = smallest(zs);
    maxZ = largest(zs);
    double largestOrdinate =
        Math.max(
            largestWhereDifferent(minX, maxX),
            Math.max(largestWhereDifferent(minY, maxY), largestWhereDifferent(minZ, maxZ)));
    coincidenceDistance = COINCIDENCE_ULPS * Math.ulp(largestOrdinate);
  }

  /**
   * Approximates the geometric median of the given points.
   *
   * <p>At most {@code maxIter} iterations are run. The run converges once an iteration moves the
   * estimate by no more than {@code tolerance}, and stops there. With {@code maxIter <= 0} no
   * iteration runs: the estimate is the centroid and the run has not converged.
   *
   * <p>A run whose estimate is not finite has never converged. If an iteration does not produce a
   * finite estimate, the run stops and returns the estimate it had before that iteration. This
   * happens when an ordinate is not finite, and when the estimate is so far from a point that their
   * offset along an axis, or their distance, is beyond the largest double, about 1.8e308. Any
   * smaller distance is used as it is, also above about 1.3e154, where its square overflows. The
   * centroid of finite points is finite however far apart they are.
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
    // These two buffers are the only arrays the iterations use. An iteration reads the estimate
    // from one and writes the next estimate into the other, and then the two change places.
    double[] estimate = new double[3];
    double[] next = new double[3];
    problem.initialEstimate(estimate, maxIter);
    boolean converged = false;
    int iterations = 0;
    while (iterations < maxIter && !converged) {
      problem.refine(estimate, next);
      iterations++;
      if (!isFinite(next)) {
        // The run cannot go on from here. The last estimate stays, and it has not converged.
        break;
      }
      double step = distance(estimate, next);
      double[] previous = estimate;
      estimate = next;
      next = previous;
      // The run goes on only while the step is greater than the tolerance.
      converged = !(step > tolerance);
    }
    return new Result(estimate[0], estimate[1], estimate[2], iterations, converged);
  }

  private void initialEstimate(double[] target, int maxIter) {
    int majority = maxIter > 0 ? majorityPoint() : -1;
    // Keep the original iteration when distances can overflow. A finite bounding box diagonal
    // bounds every distance from the majority point to the other points.
    if (majority >= 0
        && Double.isFinite(Math.hypot(Math.hypot(maxX - minX, maxY - minY), maxZ - minZ))) {
      store(target, xs[majority], ys[majority], zs[majority]);
    } else {
      store(target, mean(xs, minX, maxX), mean(ys, minY, maxY), mean(zs, minZ, maxZ));
    }
  }

  /**
   * If more than half the points coincide, moving away increases their total distance by more than
   * it can decrease the distance to all other points. Starting at that exact median avoids a
   * spurious small step when the rounded centroid is very close to a different input point.
   */
  private int majorityPoint() {
    // Boyer-Moore majority vote cancels pairs of distinct points. Verify the remaining candidate
    // because it can survive cancellation without being a majority.
    int candidate = 0;
    int balance = 0;
    for (int i = 0; i < xs.length; i++) {
      if (balance == 0) {
        candidate = i;
        balance = 1;
      } else {
        balance += samePoint(i, candidate) ? 1 : -1;
      }
    }
    if (balance == 0) {
      return -1;
    }
    int count = 0;
    for (int i = 0; i < xs.length; i++) {
      if (samePoint(i, candidate)) {
        count++;
      }
    }
    return count > xs.length / 2 ? candidate : -1;
  }

  private boolean samePoint(int i, int j) {
    return xs[i] == xs[j] && ys[i] == ys[j] && zs[i] == zs[j];
  }

  /**
   * Returns the mean of the values, which range from {@code min} to {@code max}: their sum divided
   * by their number.
   *
   * <p>The sum of finite values can overflow although their mean cannot. In that case each value is
   * divided by the number of values before it is added. The parts are small enough for their sum to
   * stay in range, except that rounding can take it just past the largest double when the mean is
   * that large, so the result is brought back into the range of the values.
   */
  private static double mean(double[] values, double min, double max) {
    int count = values.length;
    double sum = 0.0;
    for (int i = 0; i < count; i++) {
      sum += values[i];
    }
    if (!Double.isInfinite(sum)) {
      return sum / count;
    }
    double mean = 0.0;
    for (int i = 0; i < count; i++) {
      mean += values[i] / count;
    }
    return Math.min(Math.max(mean, min), max);
  }

  /**
   * Runs one iteration: reads the estimate from {@code estimate} and writes the new estimate into
   * {@code next}. Nothing is allocated.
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
   *
   * <p>If the distance to a point is beyond the largest double, the new estimate is not a number.
   */
  private void refine(double[] estimate, double[] next) {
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
      if (d == Double.POSITIVE_INFINITY) {
        // The sum of squares has overflowed, which says nothing about the distance itself. It is
        // computed again in a way that does not overflow.
        d = lengthWithoutOverflow(dx, dy, dz);
        if (d == Double.POSITIVE_INFINITY) {
          // The distance really is beyond the largest double. Its reciprocal would be zero, which
          // would remove the point from the average as if it were not there. The distance is made
          // NaN instead. It spreads to the new estimate, and the run stops on that.
          d = Double.NaN;
        }
      }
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
      store(next, x, y, z);
      return;
    }
    double tx = weightedX / weightSum;
    double ty = weightedY / weightSum;
    double tz = weightedZ / weightSum;
    if (coincident == 0) {
      store(next, tx, ty, tz);
      return;
    }
    double pull = Math.sqrt(pullX * pullX + pullY * pullY + pullZ * pullZ);
    if (pull <= coincident) {
      store(next, x, y, z);
      return;
    }
    double stay = coincident / pull;
    double move = 1.0 - stay;
    store(next, move * tx + stay * x, move * ty + stay * y, move * tz + stay * z);
  }

  /** Writes an estimate into {@code target}. See {@link #pin} for what happens to it on the way. */
  private void store(double[] target, double x, double y, double z) {
    target[0] = pin(x, minX, maxX);
    target[1] = pin(y, minY, maxY);
    target[2] = pin(z, minZ, maxZ);
  }

  /**
   * Returns the ordinate of an estimate on an axis where the ordinates of the points range from
   * {@code min} to {@code max}. It is the computed {@code value}, unless all points have the same
   * ordinate: then that ordinate is returned, because it is the ordinate of every average of the
   * points.
   *
   * <p>Computed as an average, an ordinate that all points share can come out an ulp or two off,
   * and the estimate would drift away from the points along that axis. For a large ordinate the
   * drift is a large distance. It would be part of the distance from the estimate to every point,
   * and could exceed the separations along the other axes that the iteration has to resolve.
   */
  private static double pin(double value, double min, double max) {
    // A value equal to the shared ordinate is kept as it is, which preserves the sign of a zero.
    return min == max && value != min ? min : value;
  }

  /**
   * Returns the largest absolute ordinate on an axis where the ordinates of the points range from
   * {@code min} to {@code max}, or zero if all points have the same ordinate. See {@link
   * #COINCIDENCE_ULPS}.
   */
  private static double largestWhereDifferent(double min, double max) {
    return min == max ? 0.0 : Math.max(Math.abs(min), Math.abs(max));
  }

  private static double smallest(double[] values) {
    double smallest = values[0];
    for (int i = 1; i < values.length; i++) {
      smallest = Math.min(smallest, values[i]);
    }
    return smallest;
  }

  private static double largest(double[] values) {
    double largest = values[0];
    for (int i = 1; i < values.length; i++) {
      largest = Math.max(largest, values[i]);
    }
    return largest;
  }

  private static boolean isFinite(double[] location) {
    return Double.isFinite(location[0])
        && Double.isFinite(location[1])
        && Double.isFinite(location[2]);
  }

  /**
   * Returns the distance between two estimates. It is positive infinity if the distance is beyond
   * the largest double.
   */
  private static double distance(double[] a, double[] b) {
    double dx = a[0] - b[0];
    double dy = a[1] - b[1];
    double dz = a[2] - b[2];
    double d = Math.sqrt(dx * dx + dy * dy + dz * dz);
    return d == Double.POSITIVE_INFINITY ? lengthWithoutOverflow(dx, dy, dz) : d;
  }

  /**
   * Returns the length of the vector {@code (dx, dy, dz)} without squaring numbers that are too
   * large to be squared. It is only called for a vector whose sum of squares has overflowed.
   *
   * <p>The components are divided by the power of two that brings the largest of them to between 1
   * and 2. The length of that vector is computed in the ordinary way and multiplied by the same
   * power of two. Scaling by a power of two is exact, except for a component so much smaller than
   * the largest that it cannot change the sum of squares. The result is therefore the one the
   * ordinary formula would give if doubles had no upper limit.
   *
   * <p>The result is positive infinity if the length is beyond the largest double, which includes
   * the case of an infinite component.
   */
  private static double lengthWithoutOverflow(double dx, double dy, double dz) {
    double largest = Math.max(Math.abs(dx), Math.max(Math.abs(dy), Math.abs(dz)));
    int exponent = Math.getExponent(largest);
    double sx = Math.scalb(dx, -exponent);
    double sy = Math.scalb(dy, -exponent);
    double sz = Math.scalb(dz, -exponent);
    return Math.scalb(Math.sqrt(sx * sx + sy * sy + sz * sz), exponent);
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

    /**
     * The number of iterations that were run. An iteration that ended the run because its estimate
     * was not finite is counted.
     */
    public int getIterations() {
      return iterations;
    }

    /**
     * Whether the last iteration moved the estimate by no more than the tolerance. A run that has
     * converged always has a finite estimate.
     */
    public boolean isConverged() {
      return converged;
    }
  }
}
