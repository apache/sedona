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
package org.apache.sedona.common;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import java.util.Random;
import org.apache.sedona.common.utils.GeometricMedian;
import org.junit.Test;
import org.locationtech.jts.geom.Coordinate;
import org.locationtech.jts.geom.CoordinateSequence;
import org.locationtech.jts.geom.Geometry;
import org.locationtech.jts.geom.GeometryFactory;
import org.locationtech.jts.geom.PrecisionModel;
import org.locationtech.jts.geom.impl.PackedCoordinateSequence;
import org.locationtech.jts.geom.impl.PackedCoordinateSequenceFactory;
import org.locationtech.jts.io.WKTReader;

public class GeometricMedianTest extends TestBase {
  private static final GeometryFactory GEOMETRY_FACTORY = new GeometryFactory();
  private static final double FP_TOLERANCE = 1e-12;

  private final WKTReader wktReader = new WKTReader();

  private Geometry multiPoint(double... xy) {
    return GEOMETRY_FACTORY.createMultiPointFromCoords(coordArray(xy));
  }

  private Geometry multiPoint3d(double... xyz) {
    return GEOMETRY_FACTORY.createMultiPointFromCoords(coordArray3d(xyz));
  }

  private static void assertPoint(double x, double y, Geometry actual, double delta) {
    assertEquals(Geometry.TYPENAME_POINT, actual.getGeometryType());
    assertEquals(x, actual.getCoordinate().getX(), delta);
    assertEquals(y, actual.getCoordinate().getY(), delta);
  }

  private static void assertPoint(double x, double y, double z, Geometry actual, double delta) {
    assertPoint(x, y, actual, delta);
    assertEquals(z, actual.getCoordinate().getZ(), delta);
  }

  /** The quantity the geometric median minimises. A missing Z counts as zero. */
  private static double sumOfDistances(Coordinate[] points, double x, double y, double z) {
    double sum = 0;
    for (Coordinate point : points) {
      double dx = point.getX() - x;
      double dy = point.getY() - y;
      double dz = (Double.isNaN(point.getZ()) ? 0 : point.getZ()) - z;
      sum += Math.sqrt(dx * dx + dy * dy + dz * dz);
    }
    return sum;
  }

  /** Asserts that no offset of the location by delta along one or more axes lowers the sum. */
  private static void assertLocalMinimum(Coordinate[] points, Coordinate location, double delta) {
    double x = location.getX();
    double y = location.getY();
    double z = Double.isNaN(location.getZ()) ? 0 : location.getZ();
    double atLocation = sumOfDistances(points, x, y, z);
    for (int dx = -1; dx <= 1; dx++) {
      for (int dy = -1; dy <= 1; dy++) {
        for (int dz = -1; dz <= 1; dz++) {
          double nearby = sumOfDistances(points, x + dx * delta, y + dy * delta, z + dz * delta);
          assertTrue(
              String.format("offset (%d %d %d): %s < %s", dx, dy, dz, nearby, atLocation),
              atLocation <= nearby);
        }
      }
    }
  }

  @Test
  public void twoPoints() throws Exception {
    Geometry actual = Functions.geometricMedian(multiPoint(1480, 0, 620, 0));
    assertPoint(1050, 0, actual, FP_TOLERANCE);
  }

  @Test
  public void convexQuadrilateral() throws Exception {
    // The median of the corners of a convex quadrilateral is where its diagonals cross.
    Geometry quadrilateral = multiPoint(10, 40, 40, 30, 20, 20, 30, 10);
    assertPoint(22.5, 21.25, Functions.geometricMedian(quadrilateral, 1e-15), FP_TOLERANCE);
    assertPoint(
        22.500002656424286,
        21.250001168173426,
        Functions.geometricMedian(quadrilateral),
        FP_TOLERANCE);
  }

  @Test
  public void collinearPointsWithOutlier() throws Exception {
    Geometry actual = Functions.geometricMedian(multiPoint(0, 0, 1, 1, 2, 2, 200, 200), 1e-6);
    assertPoint(1.9761550281255005, 1.9761550281255005, actual, FP_TOLERANCE);
  }

  @Test
  public void documentedExample() throws Exception {
    // The function documentation shows this call with this result, digit for digit.
    Geometry points = multiPoint(0, 0, 1, 1, 2, 2, 200, 200);
    Geometry actual = Functions.geometricMedian(points, 1e-6, 1000, false);
    assertPoint(1.9761550281255, 1.9761550281255, actual, 0);
    assertEquals("POINT (1.9761550281255 1.9761550281255)", actual.toText());
  }

  @Test
  public void singlePoint() throws Exception {
    Geometry point = GEOMETRY_FACTORY.createPoint(new Coordinate(7, 6));
    assertPoint(7, 6, Functions.geometricMedian(point, 1e-6), 0);
    assertPoint(7, 6, Functions.geometricMedian(point, 0, 1, true), 0);
  }

  @Test
  public void slowConvergenceStopsAtIterationLimit() throws Exception {
    // These points converge slowly: after the default 1000 iterations the estimate still moves by
    // about 7e-6 per iteration, so the expected value is the estimate at the limit, not the median.
    Geometry points = multiPoint(12, 5, 62, 7, 100, -1, 100, -5, 10, 20, 105, -5);
    assertPoint(
        84.21672412761632,
        0.1351485929395439,
        Functions.geometricMedian(points, 1e-15),
        FP_TOLERANCE);
    assertPoint(
        84.21672412761632, 0.1351485929395439, Functions.geometricMedian(points), FP_TOLERANCE);

    Coordinate[] coordinates = points.getCoordinates();
    GeometricMedian.Result limited = GeometricMedian.compute(coordinates, 1e-6, 1000);
    assertFalse(limited.isConverged());
    assertEquals(1000, limited.getIterations());
    Exception e =
        assertThrows(Exception.class, () -> Functions.geometricMedian(points, 1e-6, 1000, true));
    assertEquals("Median failed to converge within 1.0E-06 after 1000 iterations.", e.getMessage());

    // Given enough iterations the run converges, on a location with a smaller sum of distances.
    GeometricMedian.Result converged = GeometricMedian.compute(coordinates, 1e-12, 100000);
    assertTrue(converged.isConverged());
    assertTrue(converged.getIterations() > 1000);
    assertTrue(converged.getIterations() < 100000);
    Coordinate median = new Coordinate(converged.getX(), converged.getY());
    assertLocalMinimum(coordinates, median, 1e-4);
    assertTrue(
        sumOfDistances(coordinates, median.getX(), median.getY(), 0)
            < sumOfDistances(coordinates, limited.getX(), limited.getY(), 0));
  }

  @Test
  public void toleranceAndIterationLimit() throws Exception {
    Geometry points = multiPoint(0, 0, 1, 1, 0, 1, 2, 2);
    assertPoint(
        0.996230268436779,
        0.9999899629155288,
        Functions.geometricMedian(points, 1e-5),
        FP_TOLERANCE);
    assertPoint(
        0.8844442206215307,
        0.9912184073718183,
        Functions.geometricMedian(points, 1e-5, 10),
        FP_TOLERANCE);
    assertPoint(
        0.8844442206215307,
        0.9912184073718183,
        Functions.geometricMedian(points, 1e-5, 10, false),
        FP_TOLERANCE);
  }

  @Test
  public void convergesOntoInputPoint() throws Exception {
    // (5 1) is the median. The estimate approaches it from the centroid and has to settle on it:
    // with a zero tolerance the run only converges once the estimate stops moving altogether.
    Geometry points = multiPoint(0, 0, 10, 1, 5, 1, 20, 20);
    assertPoint(5, 1, Functions.geometricMedian(points, 1e-15), FP_TOLERANCE);
    assertPoint(5, 1, Functions.geometricMedian(points, 0, 1000, true), FP_TOLERANCE);
  }

  @Test
  public void staysOnInputPointThatIsTheMedian() throws Exception {
    // The centroid is the input point (2 0), and the pulls of the other four points cancel out.
    Geometry cross = multiPoint(0, 0, 4, 0, 2, 0, 2, 3, 2, -3);
    assertPoint(2, 0, Functions.geometricMedian(cross, 0, 1000, true), 0);

    GeometricMedian.Result result = GeometricMedian.compute(cross.getCoordinates(), 0, 1000);
    assertTrue(result.isConverged());
    assertEquals(1, result.getIterations());

    // The centroid is the input point (0 0), which appears twice.
    Geometry duplicatedCentre = multiPoint(0, -1, 0, 0, 0, 0, 0, 1);
    assertPoint(0, 0, Functions.geometricMedian(duplicatedCentre, 1e-6), 0);
    assertPoint(0, 0, Functions.geometricMedian(duplicatedCentre, 0, 1000, true), 0);

    // The centroid is the input point (0 0) again. This time the other points do not balance:
    // their unit vectors add up to (1 - 4 / sqrt(5), 0), a pull of about 0.79 towards negative x.
    // That is less than the weight of the one point at (0 0), so the estimate must not move.
    Geometry unbalanced = multiPoint(0, 0, 4, 0, -2, 1, -2, -1);
    assertPoint(0, 0, Functions.geometricMedian(unbalanced, 0, 1000, true), 0);
    result = GeometricMedian.compute(unbalanced.getCoordinates(), 0, 1000);
    assertTrue(result.isConverged());
    assertEquals(1, result.getIterations());
    assertLocalMinimum(unbalanced.getCoordinates(), new Coordinate(0, 0), 1e-3);
  }

  @Test
  public void leavesInputPointThatIsNotTheMedian() throws Exception {
    // The centroid is the input point (0 0), but the three points around x = 1 outweigh it. On
    // the x axis between 0 and 1 the sum of distances is 4 + x + 2 * sqrt((1 - x)^2 + 0.01), which
    // is smallest at x = 1 - 0.1 / sqrt(3).
    Geometry points = multiPoint(-3, 0, 0, 0, 1, 0, 1, 0.1, 1, -0.1);
    Coordinate[] coordinates = points.getCoordinates();
    Geometry centroid = Functions.geometricMedian(points, 1e-6, 0);
    assertPoint(0, 0, centroid, 0);

    Geometry actual = Functions.geometricMedian(points, 1e-12, 1000, true);
    Coordinate median = actual.getCoordinate();
    assertTrue(
        sumOfDistances(coordinates, median.getX(), median.getY(), 0)
            < sumOfDistances(coordinates, 0, 0, 0));
    assertLocalMinimum(coordinates, median, 1e-4);
    assertLocalMinimum(coordinates, median, 1e-2);
    assertPoint(1 - 0.1 / Math.sqrt(3), 0, actual, 1e-9);

    Coordinate approximate = Functions.geometricMedian(points).getCoordinate();
    assertLocalMinimum(coordinates, approximate, 1e-3);
  }

  @Test
  public void centroidWithinRoundingOfInputPoint() throws Exception {
    // The middle of three collinear points is their median and, in exact arithmetic, their
    // centroid. In floating point (0.1 + 0.2 + 0.3) / 3 is one unit in the last place above 0.2.
    Geometry collinear = multiPoint(0.1, 0, 0.2, 0, 0.3, 0);
    assertTrue(Functions.geometricMedian(collinear, 1e-6, 0).getCoordinate().getX() != 0.2);
    assertPoint(0.2, 0, Functions.geometricMedian(collinear, 0, 1000, true), FP_TOLERANCE);

    // A tenth of the points of leavesInputPointThatIsNotTheMedian. Their centroid is no longer
    // exactly the input point (0 0), only within rounding of it.
    Geometry points = multiPoint(-0.3, 0, 0, 0, 0.1, 0, 0.1, 0.01, 0.1, -0.01);
    Coordinate centroid = Functions.geometricMedian(points, 1e-6, 0).getCoordinate();
    assertTrue(centroid.getX() != 0);
    assertEquals(0, centroid.getX(), 1e-16);
    Geometry actual = Functions.geometricMedian(points, 1e-13, 1000, true);
    assertPoint(0.1 - 0.01 / Math.sqrt(3), 0, actual, 1e-10);
    assertLocalMinimum(points.getCoordinates(), actual.getCoordinate(), 1e-5);
  }

  @Test
  public void duplicatedPoints() throws Exception {
    // Three of the four points are (0 0), so it is the median.
    Geometry majority = multiPoint(0, 0, 0, 0, 0, 0, 10, 0);
    assertPoint(0, 0, Functions.geometricMedian(majority, 1e-15), FP_TOLERANCE);
    assertPoint(0, 0, Functions.geometricMedian(majority, 0, 1000, true), FP_TOLERANCE);
    assertPoint(0, 0, Functions.geometricMedian(majority), 1e-5);

    // Each point twice gives the same median as each point once.
    Geometry once = multiPoint(10, 40, 40, 30, 20, 20, 30, 10);
    Geometry twice = multiPoint(10, 40, 10, 40, 40, 30, 40, 30, 20, 20, 20, 20, 30, 10, 30, 10);
    Coordinate expected = Functions.geometricMedian(once, 1e-15).getCoordinate();
    assertPoint(
        expected.getX(), expected.getY(), Functions.geometricMedian(twice, 1e-15), FP_TOLERANCE);
  }

  @Test
  public void repeatingPointsPreservesTheMajorityMedian() throws Exception {
    // The centroid is the second point, but a strict majority is at the last point. A
    // rounding error in the centroid can give the second point an enormous weight.
    assertRepeatedMedian(14, 97.1, 0, 100.1, 0, 101.1, 0);
    assertRepeatedMedian(15, 501991, 4649758.11, 502000, 4649776.11, 502003, 4649782.11);
    assertRepeatedMedian(500, 0.01, 0, 0.31, 0, 0.41, 0);
    assertRepeatedMedian(50, 100, 0, 100.3, 0, 100.4, 0);
  }

  private void assertRepeatedMedian(
      int copies, double x1, double y1, double x2, double y2, double x3, double y3)
      throws Exception {
    double[] group = {x1, y1, x2, y2, x3, y3, x3, y3, x3, y3};
    double[] repeated = new double[copies * group.length];
    for (int i = 0; i < copies; i++) {
      System.arraycopy(group, 0, repeated, i * group.length, group.length);
    }
    assertPoint(x3, y3, Functions.geometricMedian(multiPoint(group)), 1e-5);
    assertPoint(x3, y3, Functions.geometricMedian(multiPoint(repeated)), 1e-5);
  }

  @Test
  public void largeVaryingOrdinateDoesNotHideOtherAxes() throws Exception {
    // Two points coincide. The third is ten units away in X, even though the separation
    // in Y is only two units in the last place at this magnitude.
    Geometry points = multiPoint(0, 1e16, 0, 1e16, 10, 1e16 + 4);
    assertPoint(0, 1e16, Functions.geometricMedian(points), 1e-5);
    Geometry negative = multiPoint3d(0, 0, -1e16, 0, 0, -1e16, 0, 10, -1e16 - 4);
    assertPoint(0, 0, -1e16, Functions.geometricMedian(negative), 1e-5);
  }

  @Test
  public void majorityUsesAllThreeOrdinatesAndRespectsTheIterationLimit() throws Exception {
    // No iterations still means the centroid, even when the median is known.
    Geometry majority = multiPoint(2, 0, 8, 0, 2, 0);
    assertPoint(4, 0, Functions.geometricMedian(majority, 0, 0), 0);
    assertPoint(2, 0, Functions.geometricMedian(majority, 0, 1, true), 0);

    // No strict majority. Equal counts keep the midpoint, and a surviving vote must be verified.
    assertPoint(3, 0, Functions.geometricMedian(multiPoint(1, 0, 1, 0, 5, 0, 5, 0)), 0);
    Geometry distinct = multiPoint3d(2, 3, 0, 2, 3, 2, 2, 3, 4);
    assertPoint(2, 3, 2, Functions.geometricMedian(distinct, 0, 1, true), 0);

    // Missing Z is zero for the distance calculation and the majority vote alike.
    Geometry mixed = multiPoint3d(2, 3, 0, 2, 3, 9, 2, 3, Double.NaN);
    assertPoint(2, 3, 0, Functions.geometricMedian(mixed, 0, 1, true), 0);
  }

  @Test
  public void identicalPoints() throws Exception {
    Geometry exact = multiPoint(3, 4, 3, 4, 3, 4);
    assertPoint(3, 4, Functions.geometricMedian(exact, 0, 1000, true), 0);

    // The mean of three copies of 0.1 is not exactly 0.1 in floating point.
    Geometry inexact = multiPoint(0.1, 0.2, 0.1, 0.2, 0.1, 0.2);
    assertPoint(0.1, 0.2, Functions.geometricMedian(inexact, 0, 1000, true), FP_TOLERANCE);
  }

  @Test
  public void largeSharedOrdinateDoesNotHideOtherAxes() throws Exception {
    // Two of the three points are in the same place, which makes it the median. All three share
    // the ordinate 1e16 on one axis, where adjacent doubles are 2 apart, and they are 10 apart on
    // another axis. However coarse the doubles are around the shared ordinate, the points are well
    // separated and must not be taken to coincide with the centroid between them.
    GeometricMedian.Result result =
        GeometricMedian.compute(coordArray(0, 1e16, 0, 1e16, 10, 1e16), 1e-6, 1000);
    assertTrue(result.isConverged());
    assertEquals(0, result.getX(), 1e-5);
    assertEquals(1e16, result.getY(), 0);
    assertEquals(0, result.getZ(), 0);

    // The shared ordinate on the X axis.
    result = GeometricMedian.compute(coordArray(1e16, 0, 1e16, 0, 1e16, 10), 1e-6, 1000);
    assertTrue(result.isConverged());
    assertEquals(1e16, result.getX(), 0);
    assertEquals(0, result.getY(), 1e-5);
    assertEquals(0, result.getZ(), 0);

    // The shared ordinate on the Z axis.
    result = GeometricMedian.compute(coordArray3d(0, 0, 1e16, 0, 0, 1e16, 10, 0, 1e16), 1e-6, 1000);
    assertTrue(result.isConverged());
    assertEquals(0, result.getX(), 1e-5);
    assertEquals(0, result.getY(), 0);
    assertEquals(1e16, result.getZ(), 0);

    // With a zero tolerance the estimate has to settle on the two points.
    Geometry points = multiPoint(0, 1e16, 0, 1e16, 10, 1e16);
    Coordinate median = Functions.geometricMedian(points, 0, 1000, true).getCoordinate();
    assertEquals(0, median.getX(), 1e-13);
    assertEquals(1e16, median.getY(), 0);
  }

  @Test
  public void sharedOrdinateIsExact() throws Exception {
    // An average of equal values does not always come out as that value in floating point. Were
    // the shared ordinate 1e12 to come out one ulp off, about 1.2e-4, the estimate would be at
    // least that far from every point and could not close in on the two points at x = 0.
    GeometricMedian.Result result =
        GeometricMedian.compute(coordArray(0, 1e12, 0, 1e12, 10, 1e12), 1e-6, 1000);
    assertTrue(result.isConverged());
    assertEquals(0, result.getX(), 1e-4);
    assertEquals(1e12, result.getY(), 0);
    assertEquals(0, result.getZ(), 0);

    // Four points on a line parallel to the X axis, far from it. Every location between the two
    // middle points is a median, so the estimate stops moving once it is between them. If the
    // shared ordinate changed by an ulp from one iteration to the next, a zero tolerance would
    // never be met.
    Coordinate[] line = coordArray(0, 4649776.1, 12, 4649776.1, 9, 4649776.1, 10, 4649776.1);
    result = GeometricMedian.compute(line, 0, 1000);
    assertTrue(result.isConverged());
    assertTrue(result.getIterations() < 10);
    assertTrue(result.getX() >= 9 && result.getX() <= 10);
    assertEquals(4649776.1, result.getY(), 0);

    // The convex quadrilateral standing upright in the plane y = 0.1.
    Geometry upright = multiPoint3d(10, 0.1, 40, 40, 0.1, 30, 20, 0.1, 20, 30, 0.1, 10);
    Geometry actual = Functions.geometricMedian(upright, 1e-15);
    assertPoint(22.5, 0.1, 21.25, actual, FP_TOLERANCE);
    assertEquals(0.1, actual.getCoordinate().getY(), 0);

    // Points that are all the same share every ordinate, also where their mean is inexact. Both
    // the centroid and the median are exactly that point.
    Geometry inexact = multiPoint(0.1, 0.2, 0.1, 0.2, 0.1, 0.2);
    assertPoint(0.1, 0.2, Functions.geometricMedian(inexact, 1e-6, 0), 0);
    assertPoint(0.1, 0.2, Functions.geometricMedian(inexact, 0, 1000, true), 0);
  }

  @Test
  public void centroidDoesNotOverflow() throws Exception {
    // The sum of these ordinates is beyond the largest double. Their mean is not.
    Geometry two = multiPoint(1e308, 0, 1e308, 0);
    Geometry three = multiPoint(1e308, 0, 1e308, 0, 1e308, 0);
    for (Geometry points : new Geometry[] {two, three}) {
      GeometricMedian.Result result = GeometricMedian.compute(points.getCoordinates(), 1e-6, 1000);
      assertTrue(result.isConverged());
      assertEquals(1e308, result.getX(), 0);
      assertEquals(0, result.getY(), 0);
      assertEquals(0, result.getZ(), 0);
      assertPoint(1e308, 0, Functions.geometricMedian(points, 1e-6, 1000, true), 0);
    }
    Geometry negative = multiPoint(-1e308, 0, -1e308, 0, -1e308, 0);
    assertPoint(-1e308, 0, Functions.geometricMedian(negative, 1e-6, 1000, true), 0);

    // Without an iteration the result is the centroid, here of points that are not all the same.
    Geometry different = multiPoint(1e308, 0, 1.5e308, 0);
    assertPoint(1.25e308, 0, Functions.geometricMedian(different, 1e-6, 0), 1e293);

    // The largest double as a shared ordinate. Multiplied by a weight above one it overflows in
    // the weighted sum, and the estimate still has exactly that ordinate.
    Coordinate[] extreme =
        coordArray(
            Double.MAX_VALUE, 0, Double.MAX_VALUE, 0, Double.MAX_VALUE, -1, Double.MAX_VALUE, 1.5);
    GeometricMedian.Result result = GeometricMedian.compute(extreme, 1e-6, 1000);
    assertTrue(result.isConverged());
    assertEquals(Double.MAX_VALUE, result.getX(), 0);
    assertEquals(0, result.getY(), 1e-5);
  }

  @Test
  public void distancesWhoseSquaresOverflow() throws Exception {
    // A distance above about 1.3e154 is a double, but its square is not. Points that far apart
    // take part in the iteration like any others. Here the centroid is the middle point, which is
    // the median, and the other two points are 1e200 from it.
    Geometry line = multiPoint(1e200, 0, 2e200, 0, 3e200, 0);
    GeometricMedian.Result result = GeometricMedian.compute(line.getCoordinates(), 1e-6, 1000);
    assertTrue(result.isConverged());
    assertEquals(2e200, result.getX(), 0);
    assertEquals(0, result.getY(), 0);
    assertEquals(0, result.getZ(), 0);
    assertPoint(2e200, 0, Functions.geometricMedian(line, 1e-6, 1000, true), 0);

    // Keep the median at the origin without a strict majority so refinement starts at the
    // centroid. The first iteration squares nothing that overflows. The second starts about
    // 1.53e154 from the far point, so its squared distance overflows.
    double far = 1.7e154;
    Coordinate[] lineWithOutlier = coordArray(-1, 0, 0, 0, 0, 0, far, 0);
    result = GeometricMedian.compute(lineWithOutlier, 1e-6, 1000);
    assertTrue(result.isConverged());
    assertTrue(result.getIterations() > 1);
    assertEquals(0, result.getX(), 1e-14 * far);
    assertEquals(0, result.getY(), 0);

    // The points of leavesInputPointThatIsNotTheMedian, times 2^700. The square of every distance
    // between two of them overflows. Multiplying by a power of two is exact, so the run takes the
    // same steps as the run on the points themselves. At this scale adjacent doubles are far more
    // than 1e-6 apart, so it is the run at tolerance 0 that it mirrors.
    double scale = Math.pow(2, 700);
    Coordinate[] unscaled = coordArray(-3, 0, 0, 0, 1, 0, 1, 0.1, 1, -0.1);
    Coordinate[] scaled =
        coordArray(-3 * scale, 0, 0, 0, scale, 0, scale, 0.1 * scale, scale, -0.1 * scale);
    GeometricMedian.Result mirrored = GeometricMedian.compute(unscaled, 0, 1000);
    result = GeometricMedian.compute(scaled, 1e-6, 1000);
    assertTrue(mirrored.isConverged());
    assertTrue(result.isConverged());
    assertEquals((1 - 0.1 / Math.sqrt(3)) * scale, result.getX(), 1e-9 * scale);
    assertEquals(0, result.getY(), 1e-9 * scale);
    assertEquals(mirrored.getX() * scale, result.getX(), 0);
    assertEquals(mirrored.getY() * scale, result.getY(), 0);
    assertEquals(mirrored.getIterations(), result.getIterations());
    Geometry scaledPoints = GEOMETRY_FACTORY.createMultiPointFromCoords(scaled);
    assertPoint(
        (1 - 0.1 / Math.sqrt(3)) * scale,
        0,
        Functions.geometricMedian(scaledPoints, 1e-6, 1000, true),
        1e-9 * scale);

    // Two points 2e308 apart. Their offset from each other is beyond the largest double, but the
    // iteration never forms it. It only uses offsets from the estimate. The estimate starts at
    // the centroid (0 0), which is 1e308 from either point and is a median of the two.
    Geometry apart = multiPoint(1e308, 0, -1e308, 0);
    result = GeometricMedian.compute(apart.getCoordinates(), 1e-6, 1000);
    assertTrue(result.isConverged());
    assertEquals(0, result.getX(), 0);
    assertEquals(0, result.getY(), 0);
    assertEquals(0, result.getZ(), 0);
    assertPoint(0, 0, Functions.geometricMedian(apart, 1e-6, 1000, true), 0);

    // A distance that had to be computed again is still compared with rounding error. The first
    // two points are four units in the last place apart, about 6e284, the square of which
    // overflows. Both count as sitting on an estimate that close to them, and the run settles
    // there: the middle one of three points on a line is their median.
    double large = 1e300;
    Coordinate[] near = coordArray(large, 0, large + 4 * Math.ulp(large), 0, 0, 0);
    result = GeometricMedian.compute(near, 1e-6, 1000);
    assertTrue(result.isConverged());
    assertEquals(large, result.getX(), 1e-14 * large);
    assertEquals(0, result.getY(), 0);
  }

  @Test
  public void neverConvergesOnNonFiniteEstimate() throws Exception {
    // The centroid of these three points is at x = -1.7e308 / 3. The first point is more than
    // 2.2e308 from it, which is beyond the largest double, so the first iteration cannot produce
    // an estimate. The run then has not converged, and it returns the centroid instead of a
    // location that is not a number.
    Geometry apart = multiPoint(1.7e308, 0, -1.7e308, 0, -1.7e308, 0);
    GeometricMedian.Result result = GeometricMedian.compute(apart.getCoordinates(), 1e-6, 1000);
    assertFalse(result.isConverged());
    assertEquals(1, result.getIterations());
    assertEquals(-1.7e308 / 3, result.getX(), 0);
    assertEquals(0, result.getY(), 0);
    assertEquals(0, result.getZ(), 0);
    assertPoint(-1.7e308 / 3, 0, Functions.geometricMedian(apart, 1e-6, 1000, false), 0);
    Exception e =
        assertThrows(Exception.class, () -> Functions.geometricMedian(apart, 1e-6, 1000, true));
    assertEquals("Median failed to converge within 1.0E-06 after 1000 iterations.", e.getMessage());

    // The offset from the centroid (3.4e307 3.4e307) to the first point is 1.36e308 along either
    // axis, which is a double. Their distance, 1.36e308 * sqrt(2), is not.
    Coordinate[] diagonal = coordArray(1.7e308, 1.7e308, 0, 0, 0, 0, 0, 0, 0, 0);
    result = GeometricMedian.compute(diagonal, 1e-6, 1000);
    assertFalse(result.isConverged());
    assertEquals(1, result.getIterations());
    assertEquals(1.7e308 / 5, result.getX(), 0);
    assertEquals(1.7e308 / 5, result.getY(), 0);

    // A run can also fail after some iterations. The median of these points is the double point
    // at x = -1e308. The estimate starts at the centroid, x = -1e308 / 3, and moves towards the
    // median until it is too far from the first point for their offset to be a double. The run
    // ends there with the last estimate it had.
    Coordinate[] drifting = coordArray(1e308, 0, -1e308, 0, -1e308, 0);
    result = GeometricMedian.compute(drifting, 1e-6, 1000);
    assertFalse(result.isConverged());
    assertTrue(result.getIterations() > 1);
    assertTrue(result.getX() < -1e308 / 3);
    assertTrue(result.getX() >= -1e308);
    assertEquals(0, result.getY(), 0);

    // An ordinate that is not finite leaves no finite estimate to return. The run has not
    // converged then either.
    Coordinate[] infinite = coordArray(Double.POSITIVE_INFINITY, 0, 0, 0, 1, 1);
    Coordinate[] notNumber = coordArray(Double.NaN, 0, 0, 0, 1, 1);
    assertFalse(GeometricMedian.compute(infinite, 1e-6, 1000).isConverged());
    assertFalse(GeometricMedian.compute(notNumber, 1e-6, 1000).isConverged());

    // Whatever the tolerance, a run that has converged has a finite estimate.
    Coordinate[][] inputs = {apart.getCoordinates(), diagonal, drifting, infinite, notNumber};
    double[] tolerances = {0, 1e-6, Double.POSITIVE_INFINITY, Double.NaN};
    for (Coordinate[] input : inputs) {
      for (double tolerance : tolerances) {
        result = GeometricMedian.compute(input, tolerance, 1000);
        boolean finite =
            Double.isFinite(result.getX())
                && Double.isFinite(result.getY())
                && Double.isFinite(result.getZ());
        assertTrue(finite || !result.isConverged());
      }
    }
  }

  @Test
  public void threeDimensionalInput() throws Exception {
    // The points differ only in Z. The median of collinear points is their middle point.
    Geometry vertical = multiPoint3d(0, 0, 0, 0, 0, 10, 0, 0, 4);
    assertPoint(0, 0, 4, Functions.geometricMedian(vertical, 1e-12, 1000, true), 1e-9);

    // The convex quadrilateral again, standing upright in the plane y = 5.
    Geometry upright = multiPoint3d(10, 5, 40, 40, 5, 30, 20, 5, 20, 30, 5, 10);
    assertPoint(22.5, 5, 21.25, Functions.geometricMedian(upright, 1e-15), FP_TOLERANCE);

    Geometry skew = multiPoint3d(1, 2, 3, -4, 0, 7, 5, 5, -2, 0, -6, 1, 3, 1, 9);
    Geometry actual = Functions.geometricMedian(skew, 1e-12, 1000, true);
    assertFalse(Double.isNaN(actual.getCoordinate().getZ()));
    assertLocalMinimum(skew.getCoordinates(), actual.getCoordinate(), 1e-4);
  }

  @Test
  public void twoDimensionalInputGivesTwoDimensionalResult() throws Exception {
    Geometry actual = Functions.geometricMedian(multiPoint(10, 40, 40, 30, 20, 20, 30, 10));
    assertTrue(Double.isNaN(actual.getCoordinate().getZ()));
    assertFalse(actual.toText().contains("Z"));

    Geometry single = Functions.geometricMedian(GEOMETRY_FACTORY.createPoint(new Coordinate(7, 6)));
    assertTrue(Double.isNaN(single.getCoordinate().getZ()));
  }

  @Test
  public void mixedDimensionsFollowTheFirstCoordinate() throws Exception {
    // A missing Z counts as zero, so the two points are (0 0 3) and (4 0 0).
    Coordinate withZ = new Coordinate(0, 0, 3);
    Coordinate withoutZ = new Coordinate(4, 0);
    Geometry zFirst =
        GEOMETRY_FACTORY.createMultiPointFromCoords(new Coordinate[] {withZ, withoutZ});
    assertPoint(2, 0, 1.5, Functions.geometricMedian(zFirst), FP_TOLERANCE);

    Geometry zLast =
        GEOMETRY_FACTORY.createMultiPointFromCoords(new Coordinate[] {withoutZ, withZ});
    Geometry actual = Functions.geometricMedian(zLast);
    assertPoint(2, 0, actual, FP_TOLERANCE);
    assertTrue(Double.isNaN(actual.getCoordinate().getZ()));

    // The result has no Z, yet Z still takes part in the computation: (0 0 0), (4 0 3) and
    // (4 0 -3) form a triangle whose median is where its sides subtend 120 degrees, at
    // x = 4 - sqrt(3). Ignoring Z would leave (0 0), (4 0), (4 0), whose median is (4 0).
    Geometry triangle =
        GEOMETRY_FACTORY.createMultiPointFromCoords(
            new Coordinate[] {
              new Coordinate(0, 0), new Coordinate(4, 0, 3), new Coordinate(4, 0, -3)
            });
    actual = Functions.geometricMedian(triangle, 1e-12, 1000, true);
    assertPoint(4 - Math.sqrt(3), 0, actual, 1e-9);
    assertTrue(Double.isNaN(actual.getCoordinate().getZ()));
  }

  @Test
  public void otherCoordinateRepresentations() throws Exception {
    // Packed sequences hand out XY coordinates, which have no Z at all.
    GeometryFactory packed =
        new GeometryFactory(
            new PrecisionModel(), 4326, PackedCoordinateSequenceFactory.DOUBLE_FACTORY);
    CoordinateSequence sequence =
        new PackedCoordinateSequence.Double(new double[] {10, 40, 40, 30, 20, 20, 30, 10}, 2, 0);
    Geometry actual = Functions.geometricMedian(packed.createMultiPoint(sequence), 1e-15);
    assertPoint(22.5, 21.25, actual, FP_TOLERANCE);
    assertTrue(Double.isNaN(actual.getCoordinate().getZ()));
    assertSame(packed, actual.getFactory());

    // A measure is not a Z. It takes no part in the computation and is not carried over.
    Geometry measured =
        wktReader.read("MULTIPOINT M((10 40 1), (40 30 200), (20 20 3), (30 10 -400))");
    actual = Functions.geometricMedian(measured, 1e-15);
    assertPoint(22.5, 21.25, actual, FP_TOLERANCE);
    assertTrue(Double.isNaN(actual.getCoordinate().getZ()));
    assertTrue(Double.isNaN(actual.getCoordinate().getM()));
  }

  @Test
  public void emptyInput() throws Exception {
    GeometryFactory factory = new GeometryFactory(new PrecisionModel(), 4326);
    Geometry[] empties = {
      factory.createPoint(),
      factory.createMultiPoint(),
      factory.createMultiPointFromCoords(new Coordinate[0]),
      wktReader.read("POINT EMPTY"),
      wktReader.read("MULTIPOINT EMPTY")
    };
    for (Geometry empty : empties) {
      Geometry actual = Functions.geometricMedian(empty, 1e-6, 1000, true);
      assertEquals(Geometry.TYPENAME_POINT, actual.getGeometryType());
      assertTrue(actual.isEmpty());
      assertSame(empty.getFactory(), actual.getFactory());
      assertEquals(empty.getSRID(), actual.getSRID());
    }
  }

  @Test
  public void keepsFactoryAndSrid() throws Exception {
    GeometryFactory factory = new GeometryFactory(new PrecisionModel(), 4326);
    Geometry points = factory.createMultiPointFromCoords(coordArray(10, 40, 40, 30, 20, 20));
    Geometry actual = Functions.geometricMedian(points);
    assertSame(factory, actual.getFactory());
    assertEquals(4326, actual.getSRID());

    Geometry point = Constructors.geomFromWKT("POINT (7 6)", 3857);
    assertEquals(3857, Functions.geometricMedian(point).getSRID());

    Geometry parsed = Constructors.geomFromWKT("MULTIPOINT ((0 0), (1 1), (0 1), (2 2))", 3857);
    assertEquals(3857, Functions.geometricMedian(parsed, 1e-5, 10, false).getSRID());
  }

  @Test
  public void doesNotModifyInput() throws Exception {
    Geometry points = multiPoint3d(1, 2, 3, -4, 0, 7, 5, 5, -2, 0, -6, 1);
    Geometry before = points.copy();
    Functions.geometricMedian(points, 1e-12);
    assertTrue(before.equalsExact(points));
    Coordinate[] expected = before.getCoordinates();
    Coordinate[] actual = points.getCoordinates();
    for (int i = 0; i < expected.length; i++) {
      assertTrue(expected[i].equals3D(actual[i]));
    }

    Geometry point = GEOMETRY_FACTORY.createPoint(new Coordinate(7, 6));
    Functions.geometricMedian(point);
    assertTrue(point.getCoordinate().equals3D(new Coordinate(7, 6)));
  }

  @Test
  public void noIterations() throws Exception {
    Geometry points = multiPoint(0, 0, 1, 1, 0, 1, 2, 2);
    for (int maxIter : new int[] {0, -1}) {
      // Without an iteration the result is the centroid, and the run has not converged.
      assertPoint(0.75, 1, Functions.geometricMedian(points, 1e-6, maxIter, false), 0);
      assertPoint(0.75, 1, Functions.geometricMedian(points, 1e-6, maxIter), 0);
      Exception e =
          assertThrows(
              Exception.class, () -> Functions.geometricMedian(points, 1e-6, maxIter, true));
      assertEquals(
          "Median failed to converge within 1.0E-06 after " + maxIter + " iterations.",
          e.getMessage());
    }

    // Not even an input that needs no refinement converges without an iteration.
    Geometry point = GEOMETRY_FACTORY.createPoint(new Coordinate(7, 6));
    assertPoint(7, 6, Functions.geometricMedian(point, 1e-6, 0, false), 0);
    assertThrows(Exception.class, () -> Functions.geometricMedian(point, 1e-6, 0, true));
  }

  @Test
  public void iterationLimit() throws Exception {
    Geometry points = multiPoint(12, 5, 62, 7, 100, -1, 100, -5, 10, 20, 105, -5);
    Exception e =
        assertThrows(Exception.class, () -> Functions.geometricMedian(points, 1e-6, 5, true));
    assertEquals("Median failed to converge within 1.0E-06 after 5 iterations.", e.getMessage());

    Coordinate[] coordinates = points.getCoordinates();
    GeometricMedian.Result limited = GeometricMedian.compute(coordinates, 1e-6, 5);
    assertFalse(limited.isConverged());
    assertEquals(5, limited.getIterations());

    // The same limit without the failure flag returns the estimate reached so far.
    Geometry partial = Functions.geometricMedian(points, 1e-6, 5, false);
    assertPoint(limited.getX(), limited.getY(), partial, 0);

    // A run that converges stops before the limit and does not fail.
    Geometry quadrilateral = multiPoint(10, 40, 40, 30, 20, 20, 30, 10);
    GeometricMedian.Result converged =
        GeometricMedian.compute(quadrilateral.getCoordinates(), 1e-6, 1000);
    assertTrue(converged.isConverged());
    assertTrue(converged.getIterations() < 1000);
    Geometry actual = Functions.geometricMedian(quadrilateral, 1e-6, 1000, true);
    assertPoint(converged.getX(), converged.getY(), actual, 0);
  }

  @Test
  public void unsupportedGeometryTypes() throws Exception {
    String[] unsupported = {
      "LINESTRING (0 0, 1 1)",
      "POLYGON ((0 0, 1 0, 1 1, 0 0))",
      "MULTILINESTRING ((0 0, 1 1))",
      "GEOMETRYCOLLECTION (POINT (0 0), POINT (1 1))",
      "GEOMETRYCOLLECTION EMPTY"
    };
    for (String wkt : unsupported) {
      Geometry geometry = wktReader.read(wkt);
      Exception e = assertThrows(Exception.class, () -> Functions.geometricMedian(geometry));
      assertEquals("Unsupported geometry type: " + geometry.getGeometryType(), e.getMessage());
    }
  }

  @Test
  public void noPoints() {
    assertThrows(
        IllegalArgumentException.class,
        () -> GeometricMedian.compute(new Coordinate[0], 1e-6, 1000));
  }

  @Test
  public void randomPointsMinimiseSumOfDistances() throws Exception {
    Random random = new Random(20241229L);
    for (int trial = 0; trial < 50; trial++) {
      boolean threeDimensional = trial % 2 == 1;
      Coordinate[] coordinates = new Coordinate[3 + random.nextInt(10)];
      for (int i = 0; i < coordinates.length; i++) {
        double x = -180 + 360 * random.nextDouble();
        double y = -90 + 180 * random.nextDouble();
        coordinates[i] =
            threeDimensional
                ? new Coordinate(x, y, 100 * random.nextDouble())
                : new Coordinate(x, y);
      }
      Geometry points = GEOMETRY_FACTORY.createMultiPointFromCoords(coordinates);
      Coordinate median = Functions.geometricMedian(points, 1e-10, 100000, true).getCoordinate();
      assertEquals(threeDimensional, !Double.isNaN(median.getZ()));
      assertLocalMinimum(coordinates, median, 1e-3);

      // No input point and no centroid may do better than the median.
      double z = threeDimensional ? median.getZ() : 0;
      double best = sumOfDistances(coordinates, median.getX(), median.getY(), z);
      Coordinate centroid = Functions.geometricMedian(points, 1e-10, 0).getCoordinate();
      double centroidZ = threeDimensional ? centroid.getZ() : 0;
      assertTrue(best <= sumOfDistances(coordinates, centroid.getX(), centroid.getY(), centroidZ));
      for (Coordinate coordinate : coordinates) {
        double pointZ = threeDimensional ? coordinate.getZ() : 0;
        assertTrue(
            best
                <= sumOfDistances(coordinates, coordinate.getX(), coordinate.getY(), pointZ)
                    + 1e-9);
      }
    }
  }
}
