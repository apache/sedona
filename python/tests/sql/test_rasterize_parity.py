# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

import random
from decimal import Decimal

import numpy as np
import rasterio.features
from affine import Affine
from shapely.affinity import affine_transform
from shapely.geometry import LineString, Polygon, box
from shapely.wkt import loads as wkt_loads

from tests.test_base import TestBase


def _rasterize_cases(count=100, seed=31113):
    """Seeded random polygons over anisotropic north-up and south-up grids.

    The fixed seed makes the corpus deterministic, so a failure is
    reproducible from the case id alone. Pixel width and height are drawn
    independently, so the grids exercise the non-square pixel aspect ratios
    where scanline arithmetic errors hide (square unit grids make pixel-space
    and world-space slopes coincide).
    """
    rng = random.Random(seed)
    cases = []
    while len(cases) < count:
        width, height = rng.randint(4, 12), rng.randint(4, 12)
        scale_x = round(rng.uniform(0.3, 5.0), 3)
        scale_y = round(rng.uniform(0.3, 5.0), 3) * rng.choice([-1, 1])
        upper_left_x = round(rng.uniform(-1000, 1000), 2)
        upper_left_y = round(rng.uniform(-1000, 1000), 2)
        xs = sorted([upper_left_x, upper_left_x + width * scale_x])
        ys = sorted([upper_left_y, upper_left_y + height * scale_y])
        margin_x = (xs[1] - xs[0]) * 0.05
        margin_y = (ys[1] - ys[0]) * 0.05

        def random_point():
            return (
                round(rng.uniform(xs[0] + margin_x, xs[1] - margin_x), 3),
                round(rng.uniform(ys[0] + margin_y, ys[1] - margin_y), 3),
            )

        num_points = rng.choice([3, 3, 4, 5])
        for _ in range(50):
            candidate = Polygon([random_point() for _ in range(num_points)]).buffer(0)
            grid_area = (xs[1] - xs[0]) * (ys[1] - ys[0])
            if candidate.geom_type == "Polygon" and candidate.area > grid_area * 0.02:
                cases.append(
                    (
                        len(cases),
                        width,
                        height,
                        upper_left_x,
                        upper_left_y,
                        scale_x,
                        scale_y,
                        candidate.wkt,
                    )
                )
                break
    return cases


def _line_cases(count=100, seed=3322):
    """Seeded random lines of two to four points over anisotropic north-up and
    south-up grids.

    The points are drawn from a box a third larger than the grid on every
    side, so segments that end outside the raster, or have both ends outside
    it, are common. A line that does not intersect the raster is left out:
    RS_AsRaster rejects it. So is a line with a point exactly on a grid line.
    Sedona decides in decimal which cell such a point is in, and GDAL in
    floating point, which puts some of them in the cell before the line.
    """

    def on_grid_line(value, origin, scale):
        offset = Decimal(repr(value)) - Decimal(repr(origin))
        return offset % Decimal(repr(scale)) == 0

    rng = random.Random(seed)
    cases = []
    while len(cases) < count:
        width, height = rng.randint(4, 12), rng.randint(4, 12)
        scale_x = round(rng.uniform(0.3, 5.0), 3)
        scale_y = round(rng.uniform(0.3, 5.0), 3) * rng.choice([-1, 1])
        upper_left_x = round(rng.uniform(-1000, 1000), 2)
        upper_left_y = round(rng.uniform(-1000, 1000), 2)
        xs = sorted([upper_left_x, upper_left_x + width * scale_x])
        ys = sorted([upper_left_y, upper_left_y + height * scale_y])
        margin_x = (xs[1] - xs[0]) / 3
        margin_y = (ys[1] - ys[0]) / 3
        line = LineString(
            [
                (
                    round(rng.uniform(xs[0] - margin_x, xs[1] + margin_x), 3),
                    round(rng.uniform(ys[0] - margin_y, ys[1] + margin_y), 3),
                )
                for _ in range(rng.choice([2, 2, 3, 4]))
            ]
        )
        if not line.intersects(box(xs[0], ys[0], xs[1], ys[1])):
            continue
        if any(
            on_grid_line(x, upper_left_x, scale_x)
            or on_grid_line(y, upper_left_y, scale_y)
            for x, y in line.coords
        ):
            continue
        cases.append(
            (
                len(cases),
                width,
                height,
                upper_left_x,
                upper_left_y,
                scale_x,
                scale_y,
                line.wkt,
            )
        )
    return cases


class TestRasterizeParity(TestBase):
    def _assert_matches_gdal(self, all_touched, cases=None):
        if cases is None:
            cases = _rasterize_cases()
        df = self.spark.createDataFrame(
            cases,
            "id INT, width INT, height INT, ulx DOUBLE, uly DOUBLE, "
            "sx DOUBLE, sy DOUBLE, wkt STRING",
        )
        rows = df.selectExpr(
            "id",
            "RS_BandAsArray(RS_AsRaster(ST_GeomFromWKT(wkt), "
            "RS_MakeEmptyRaster(1, 'd', width, height, ulx, uly, sx, sy, 0, 0, 0), "
            f"'d', {str(all_touched).lower()}, 1.0, 0.0, false), 1) as band",
        ).collect()
        bands = {row["id"]: row["band"] for row in rows}
        assert len(bands) == len(cases)

        for case_id, width, height, ulx, uly, sx, sy, wkt in cases:
            actual = np.array(bands[case_id], dtype=float).reshape(height, width)
            expected = rasterio.features.rasterize(
                [(wkt_loads(wkt), 1)],
                out_shape=(height, width),
                fill=0,
                transform=Affine(sx, 0, ulx, 0, sy, uly),
                all_touched=all_touched,
                dtype="uint8",
            )
            assert np.array_equal(actual, expected), (
                f"case {case_id}: grid {width}x{height}, "
                f"scale ({sx}, {sy}), origin ({ulx}, {uly}), {wkt}"
            )
        return bands

    def test_as_raster_centroid_rule_matches_gdal(self):
        """RS_AsRaster with allTouched=false must burn exactly the pixels whose
        centers fall inside the polygon, matching GDAL
        (rasterio.features.rasterize) on the same grid.
        """
        self._assert_matches_gdal(all_touched=False)

    def test_as_raster_all_touched_matches_gdal(self):
        """The same corpus under allTouched=true. Line/boundary segments are
        rasterized by exact cell traversal, so every pixel the boundary touches
        is burned, matching GDAL."""
        self._assert_matches_gdal(all_touched=True)

    def test_as_raster_linestring_matches_gdal(self):
        """A line crossing a 6x6 unit grid. With allTouched every pixel the
        line passes through must be burned, six of them, matching GDAL.
        Without it the line burns one pixel in each of the four columns from
        the pixel of one end to the pixel of the other, as GDAL does
        (GH-3322). Independent of #3111 (square unit pixels)."""
        wkt = "LINESTRING (3.97 1.57, 0.31 3.24)"
        for all_touched, count in ((True, 6), (False, 4)):
            band = self.spark.sql(
                "SELECT RS_BandAsArray(RS_AsRaster(ST_GeomFromWKT('" + wkt + "'), "
                "RS_MakeEmptyRaster(1, 'd', 6, 6, 0.0, 6.0, 1.0, -1.0, 0.0, 0.0, 0), "
                f"'d', {str(all_touched).lower()}, 1.0, 0.0, false), 1)"
            ).first()[0]
            actual = np.array(band, dtype=float).reshape(6, 6)
            expected = rasterio.features.rasterize(
                [(wkt_loads(wkt), 1)],
                out_shape=(6, 6),
                fill=0,
                transform=Affine(1, 0, 0, 0, -1, 6),
                all_touched=all_touched,
                dtype="uint8",
            )
            assert np.array_equal(actual, expected), f"all_touched={all_touched}"
            assert actual.sum() == count, f"all_touched={all_touched}"

    def test_as_raster_lines_without_all_touched_match_gdal(self):
        """Lines under allTouched=false (GH-3322). GDAL burns the integer line
        between the cells of a segment's two ends: one cell in each column, or
        in each row when the ends are more rows apart than columns. An end on
        a grid line is in the cell after it. Only the cells of the ends count,
        so the line of cells can hold a cell the segment does not pass
        through. GDAL takes a line from its last point to its first and keeps
        the line of cells beside the end it starts from where it could go
        either way, so a line and its reverse can burn different cells."""
        unit6 = (6, 6, 0.0, 6.0, 1.0, -1.0)
        bottom_up6 = (6, 6, 0.0, 0.0, 1.0, 1.0)
        unit20 = (20, 20, 0.0, 20.0, 1.0, -1.0)
        quarters = (8, 5, 100.25, 50.5, 0.25, -0.5)
        lines = [
            # the line of GH-3322 and its reverse: 10 cells of the 17 it passes through
            (unit20, "LINESTRING (1.3 2.7, 8.6 11.4)"),
            (unit20, "LINESTRING (8.6 11.4, 1.3 2.7)"),
            (unit20, "LINESTRING (1.5 2.75, 10.5 7.25)"),
            (unit20, "LINESTRING (0.75 1.25, 4.25 11.75)"),
            (unit20, "LINESTRING (2.5 2.5, 9.5 9.5)"),
            # the line of cells is exactly between two rows in the middle column
            (unit6, "LINESTRING (0.5 0.5, 2.5 1.5)"),
            (unit6, "LINESTRING (2.5 1.5, 0.5 0.5)"),
            # the ends are in the same two cells, and the segment misses the middle one
            (unit6, "LINESTRING (0.1 0.9, 2.1 1.9)"),
            (unit6, "LINESTRING (2.1 1.9, 0.1 0.9)"),
            # ends outside the raster, and a line that meets it only at its first corner
            (unit6, "LINESTRING (-3.5 0.5, 8.5 4.5)"),
            (unit6, "LINESTRING (-1 -1, 7 7)"),
            (unit6, "LINESTRING (-2 5.2, 3.1 -1)"),
            (unit6, "LINESTRING (-1 5, 1 7)"),
            # ends on grid lines and corners, and segments along grid lines
            (unit6, "LINESTRING (1.5 4.5, 3.8 3.0)"),
            (unit6, "LINESTRING (1 5, 3 3)"),
            (unit6, "LINESTRING (1.5 3, 4.5 3)"),
            (unit6, "LINESTRING (3 1.5, 3 4.5)"),
            (unit6, "LINESTRING (4.5 2.5, 6 2.5)"),
            # several segments, several lines, a line with no length
            (unit6, "LINESTRING (0.5 5.5, 5.5 3.5, 1.5 0.5)"),
            (unit6, "LINESTRING (1.5 0.5, 5.5 3.5, 0.5 5.5)"),
            (unit6, "MULTILINESTRING ((0.5 0.5, 2.5 1.5), (5.5 5.5, 3.5 0.5))"),
            (unit6, "LINESTRING (0.5 0.5, 0.5 0.5)"),
            # bottom-up
            (bottom_up6, "LINESTRING (0.5 0.5, 2.5 1.5)"),
            (bottom_up6, "LINESTRING (2.5 1.5, 0.5 0.5)"),
            (bottom_up6, "LINESTRING (-1 0.3, 7 4.9)"),
            # decimal, non-square pixels
            (quarters, "LINESTRING (99 49.3, 104 48.1)"),
            (quarters, "LINESTRING (104 48.1, 99 49.3)"),
        ]
        cases = [(i, *grid, wkt) for i, (grid, wkt) in enumerate(lines)]
        bands = self._assert_matches_gdal(all_touched=False, cases=cases)
        assert sum(bands[0]) == 10 and sum(bands[1]) == 10
        # A line and its reverse where the line of cells could go either way.
        assert bands[5] != bands[6]
        assert bands[22] != bands[23]
        # The line that meets the raster only at its first corner burns that corner's cell.
        assert sum(bands[12]) == 1 and bands[12][0] == 1

    def test_as_raster_random_lines_without_all_touched_match_gdal(self):
        """A seeded corpus of random lines under allTouched=false, on grids
        with non-square pixels, north-up and bottom-up (GH-3322)."""
        bands = self._assert_matches_gdal(all_touched=False, cases=_line_cases())
        assert sum(1 for band in bands.values() if sum(band) > 0) > 90

    def test_as_raster_grid_aligned_vertices_match_gdal(self):
        """Vertices that land exactly on grid lines (GH-3120): a cell the
        geometry touches only at such a vertex point is not burned, matching
        GDAL. Segments that pass exactly through a lattice corner mid-segment,
        where GDAL burns one extra cell, are covered by
        test_as_raster_all_touched_lines_match_gdal_at_grid_corners."""
        cases = [
            # id, width, height, ulx, uly, sx, sy, wkt
            # endpoint exactly on a horizontal grid line, arriving and leaving
            (0, 6, 6, 0.0, 6.0, 1.0, -1.0, "LINESTRING (1.5 4.5, 3.8 3.0)"),
            (1, 6, 6, 0.0, 6.0, 1.0, -1.0, "LINESTRING (3.8 3.0, 1.5 4.5)"),
            (2, 6, 6, 0.0, 6.0, 1.0, -1.0, "LINESTRING (3.8 3.0, 4.5 1.6)"),
            # endpoint exactly on a vertical grid line
            (3, 6, 6, 0.0, 6.0, 1.0, -1.0, "LINESTRING (1.5 1.5, 3.0 2.5)"),
            (4, 6, 6, 0.0, 6.0, 1.0, -1.0, "LINESTRING (3.0 2.5, 4.5 1.5)"),
            # V whose apex vertex lies exactly on a lattice corner
            (5, 6, 6, 0.0, 6.0, 1.0, -1.0, "LINESTRING (2.5 2.5, 3.0 3.0, 3.5 2.5)"),
            # segment inside one cell ending on the cell's corner
            (6, 6, 6, 0.0, 6.0, 1.0, -1.0, "LINESTRING (2.2 2.2, 3.0 3.0)"),
            # segments lying exactly along a grid line keep the half-open side
            (7, 6, 6, 0.0, 6.0, 1.0, -1.0, "LINESTRING (1.5 3.0, 4.5 3.0)"),
            (8, 6, 6, 0.0, 6.0, 1.0, -1.0, "LINESTRING (3.0 1.5, 3.0 4.5)"),
        ]
        df = self.spark.createDataFrame(
            cases,
            "id INT, width INT, height INT, ulx DOUBLE, uly DOUBLE, "
            "sx DOUBLE, sy DOUBLE, wkt STRING",
        )
        rows = df.selectExpr(
            "id",
            "RS_BandAsArray(RS_AsRaster(ST_GeomFromWKT(wkt), "
            "RS_MakeEmptyRaster(1, 'd', width, height, ulx, uly, sx, sy, 0, 0, 0), "
            "'d', true, 1.0, 0.0, false), 1) as band",
        ).collect()
        bands = {row["id"]: row["band"] for row in rows}

        for case_id, width, height, ulx, uly, sx, sy, wkt in cases:
            actual = np.array(bands[case_id], dtype=float).reshape(height, width)
            expected = rasterio.features.rasterize(
                [(wkt_loads(wkt), 1)],
                out_shape=(height, width),
                fill=0,
                transform=Affine(sx, 0, ulx, 0, sy, uly),
                all_touched=True,
                dtype="uint8",
            )
            assert np.array_equal(actual, expected), f"case {case_id}: {wkt}"

    def test_as_raster_lines_crossing_the_raster_match_gdal(self):
        """Lines with segments whose two vertices are both outside the raster
        (GH-3255). Such a segment used to be dropped, so a line spanning the
        raster burned nothing. Every pixel the line passes through inside the
        raster must be burned, matching GDAL."""
        cases = [
            # id, width, height, ulx, uly, sx, sy, wkt
            (0, 6, 6, 0.0, 6.0, 1.0, -1.0, "LINESTRING (-1 2.5, 7 2.5)"),
            (1, 6, 6, 0.0, 6.0, 1.0, -1.0, "LINESTRING (2.5 -3, 2.5 9)"),
            (2, 6, 6, 0.0, 6.0, 1.0, -1.0, "LINESTRING (-1 0.3, 7 4.9)"),
            (3, 6, 6, 0.0, 6.0, 1.0, -1.0, "LINESTRING (-2 5.2, 3.1 -1)"),
            # a middle segment outside at both ends, between two that end inside
            (
                4,
                6,
                6,
                0.0,
                6.0,
                1.0,
                -1.0,
                "LINESTRING (0.5 2.5, -1 3.5, 7 3.7, 5.5 4.5)",
            ),
            # bottom-up
            (5, 6, 6, 0.0, 0.0, 1.0, 1.0, "LINESTRING (-1 0.3, 7 4.9)"),
            (6, 6, 6, 0.0, 0.0, 1.0, 1.0, "LINESTRING (7 2.5, -1 2.5)"),
            # decimal, non-square pixels
            (7, 8, 5, 100.25, 50.5, 0.25, -0.5, "LINESTRING (99 49.3, 104 48.1)"),
        ]
        df = self.spark.createDataFrame(
            cases,
            "id INT, width INT, height INT, ulx DOUBLE, uly DOUBLE, "
            "sx DOUBLE, sy DOUBLE, wkt STRING",
        )
        rows = df.selectExpr(
            "id",
            "RS_BandAsArray(RS_AsRaster(ST_GeomFromWKT(wkt), "
            "RS_MakeEmptyRaster(1, 'd', width, height, ulx, uly, sx, sy, 0, 0, 0), "
            "'d', true, 1.0, 0.0, false), 1) as band",
        ).collect()
        bands = {row["id"]: row["band"] for row in rows}

        for case_id, width, height, ulx, uly, sx, sy, wkt in cases:
            actual = np.array(bands[case_id], dtype=float).reshape(height, width)
            expected = rasterio.features.rasterize(
                [(wkt_loads(wkt), 1)],
                out_shape=(height, width),
                fill=0,
                transform=Affine(sx, 0, ulx, 0, sy, uly),
                all_touched=True,
                dtype="uint8",
            )
            assert expected.any(), f"case {case_id}: {wkt}"
            assert np.array_equal(actual, expected), f"case {case_id}: {wkt}"

    def test_as_raster_all_touched_lines_match_gdal_at_grid_corners(self):
        """Lines under allTouched=true (GH-3322). Where a segment crosses a
        grid corner exactly, GDAL also burns the cell after that corner in
        pixel order, and it burns the cell containing a segment's first point
        in pixel order but not its last. The first three lines cross 5, 4 and
        7 corners and burn 15 cells each. All coordinates and slopes here are
        exact in binary floating point, so GDAL's own arithmetic is exact, and
        GDAL 3.9, 3.10 and 3.12 burn the same cells for these lines. An input
        on which GDAL versions disagree has its own test below."""
        cases = [
            # id, width, height, ulx, uly, sx, sy, wkt
            (0, 20, 20, 0.0, 20.0, 1.0, -1.0, "LINESTRING (1.5 2.75, 10.5 7.25)"),
            (1, 20, 20, 0.0, 20.0, 1.0, -1.0, "LINESTRING (0.75 1.25, 4.25 11.75)"),
            (2, 20, 20, 0.0, 20.0, 1.0, -1.0, "LINESTRING (2.5 2.5, 9.5 9.5)"),
            (3, 20, 20, 0.0, 20.0, 1.0, -1.0, "LINESTRING (9.5 9.5, 2.5 2.5)"),
            # the mirrored diagonal runs towards larger rows and adds no cell
            (4, 20, 20, 0.0, 20.0, 1.0, -1.0, "LINESTRING (2.5 9.5, 9.5 2.5)"),
            # bottom-up: pixel rows run the other way, and so does the rule
            (5, 20, 20, 0.0, 0.0, 1.0, 1.0, "LINESTRING (2.5 9.5, 9.5 2.5)"),
            (6, 20, 20, 0.0, 0.0, 1.0, 1.0, "LINESTRING (2.5 2.5, 9.5 9.5)"),
            # starting and ending on a grid corner
            (7, 6, 6, 0.0, 6.0, 1.0, -1.0, "LINESTRING (3 3, 4.5 4.5)"),
            (8, 6, 6, 0.0, 6.0, 1.0, -1.0, "LINESTRING (1.5 1.5, 3 3)"),
            # through the whole raster, and in through its edge on a row line
            (9, 6, 6, 0.0, 6.0, 1.0, -1.0, "LINESTRING (-1 -1, 7 7)"),
            (10, 6, 6, 0.0, 6.0, 1.0, -1.0, "LINESTRING (-1 2.5, 1.5 3.75)"),
            # starting on a row line and running towards smaller rows
            (11, 6, 6, 0.0, 6.0, 1.0, -1.0, "LINESTRING (3.5 3, 4.5 3.9)"),
            # the second segment starts on the raster's top edge and leaves it:
            # one point of it is inside the raster, and it burns nothing
            (12, 6, 6, 0.0, 6.0, 1.0, -1.0, "LINESTRING (0.5 5.5, 2.5 6, 4 7)"),
            # non-square pixels
            (13, 8, 8, 64.0, 16.0, 0.25, -0.5, "LINESTRING (64.25 15.5, 65.75 12.5)"),
        ]
        df = self.spark.createDataFrame(
            cases,
            "id INT, width INT, height INT, ulx DOUBLE, uly DOUBLE, "
            "sx DOUBLE, sy DOUBLE, wkt STRING",
        )
        rows = df.selectExpr(
            "id",
            "RS_BandAsArray(RS_AsRaster(ST_GeomFromWKT(wkt), "
            "RS_MakeEmptyRaster(1, 'd', width, height, ulx, uly, sx, sy, 0, 0, 0), "
            "'d', true, 1.0, 0.0, false), 1) as band",
        ).collect()
        bands = {row["id"]: row["band"] for row in rows}

        for case_id, width, height, ulx, uly, sx, sy, wkt in cases:
            actual = np.array(bands[case_id], dtype=float).reshape(height, width)
            expected = rasterio.features.rasterize(
                [(wkt_loads(wkt), 1)],
                out_shape=(height, width),
                fill=0,
                transform=Affine(sx, 0, ulx, 0, sy, uly),
                all_touched=True,
                dtype="uint8",
            )
            assert np.array_equal(actual, expected), f"case {case_id}: {wkt}"
        for case_id in (0, 1, 2, 3, 5):
            assert sum(bands[case_id]) == 15, f"case {case_id}"

    def test_as_raster_all_touched_line_starts_at_its_left_end(self):
        """Under allTouched=true the first point of a segment, which burns
        the cell containing it, is the end with the smaller pixel x (GH-3322).
        That also holds for a sloped segment that stays within one column of
        cells: the first line starts on the row line y = 3 and runs towards
        smaller rows, so it burns the cell after that line as well as the cell
        it passes through. GDAL does the same from 3.11 on. Up to 3.10 it
        ordered the ends of such a segment by row and burned one cell, so the
        expected cells are stated here and compared with GDAL only where the
        installed GDAL has the same rule."""
        cases = [
            # id, wkt, expected (row, col) cells of a 6x6 unit raster at (0, 6)
            (0, "LINESTRING (3.5 3, 3.9 3.9)", [(2, 3), (3, 3)]),
            # leaning the other way, the end on the row line is the last point
            (1, "LINESTRING (3.5 3, 3.1 3.9)", [(2, 3)]),
            # a segment along a column starts at its end with the smaller row
            (2, "LINESTRING (3.5 3, 3.5 3.9)", [(2, 3)]),
        ]
        df = self.spark.createDataFrame(
            [(case_id, wkt) for case_id, wkt, _ in cases], "id INT, wkt STRING"
        )
        rows = df.selectExpr(
            "id",
            "RS_BandAsArray(RS_AsRaster(ST_GeomFromWKT(wkt), "
            "RS_MakeEmptyRaster(1, 'd', 6, 6, 0.0, 6.0, 1.0, -1.0, 0, 0, 0), "
            "'d', true, 1.0, 0.0, false), 1) as band",
        ).collect()
        bands = {row["id"]: row["band"] for row in rows}

        gdal_version = tuple(
            int(part) for part in rasterio.__gdal_version__.split(".")[:2]
        )
        for case_id, wkt, cells in cases:
            actual = np.array(bands[case_id], dtype=float).reshape(6, 6)
            expected = np.zeros((6, 6))
            for row, col in cells:
                expected[row, col] = 1
            assert np.array_equal(actual, expected), f"case {case_id}: {wkt}"
            if gdal_version >= (3, 11):
                gdal = rasterio.features.rasterize(
                    [(wkt_loads(wkt), 1)],
                    out_shape=(6, 6),
                    fill=0,
                    transform=Affine(1, 0, 0, 0, -1, 6),
                    all_touched=True,
                    dtype="uint8",
                )
                assert np.array_equal(actual, gdal), f"case {case_id}: {wkt}"

    def test_as_raster_multipolygon_corner_apexes_match_gdal(self):
        """MultiPolygon whose diamond apex vertices land exactly on pixel
        corners (GH-3120): the cells beyond the apexes are touched only at
        those points and are not burned, matching GDAL. The pre-GH-3120
        traversal also ran off the raster past such corner endpoints, burning
        a diagonal streak of unrelated pixels."""
        wkt = (
            "MULTIPOLYGON (((2 -2, 4 -2, 4 -4, 2 -4, 2 -2)), "
            "((4 -4, 6 -4, 6 -6, 5 -7, 4 -6, 4 -4)), "
            "((6 -6, 8 -6, 8 -8, 6 -8, 6 -6)), "
            "((8 -6, 10 -6, 10 -4, 9 -3, 8 -4, 8 -6)))"
        )
        band = self.spark.sql(
            "SELECT RS_BandAsArray(RS_AsRaster(ST_GeomFromWKT('" + wkt + "'), "
            "RS_MakeEmptyRaster(1, 'd', 5, 4, 1.0, -1.0, 2.0, -2.0, 0.0, 0.0, 0), "
            "'d', true, 1.0, 0.0, false), 1)"
        ).first()[0]
        actual = np.array(band, dtype=float).reshape(4, 5)
        expected = rasterio.features.rasterize(
            [(wkt_loads(wkt), 1)],
            out_shape=(4, 5),
            fill=0,
            transform=Affine(2, 0, 1, 0, -2, -1),
            all_touched=True,
            dtype="uint8",
        )
        assert np.array_equal(actual, expected)

    def test_as_raster_half_open_cell_boundaries_match_gdal(self):
        """Geometries lying exactly on grid lines (GH-3425). GDAL treats every
        cell as half-open, with or without all_touched: a cell contains its
        first edge in pixel order but not its last. A point on a grid line or
        a grid corner burns exactly one cell, a point on the raster's far edge
        burns none, a grid-aligned polygon burns only its interior, and a
        polygon that only touches the raster burns nothing."""
        grids = [
            # width, height, ulx, uly, sx, sy
            (8, 8, 0.0, 8.0, 1.0, -1.0),  # north-up
            (8, 8, 0.0, 0.0, 1.0, 1.0),  # bottom-up
            (8, 8, 100.25, 50.5, 0.25, -0.25),  # decimal pixel size
        ]
        # Geometries in pixel coordinates (column, row), mapped onto each grid.
        pixel_wkts = [
            "POINT (3.5 3)",  # on a row line
            "POINT (3 3.5)",  # on a column line
            "POINT (3 3)",  # on a grid corner
            "POINT (0 3.5)",  # on the first column edge
            "POINT (8 3.5)",  # on the last column edge
            "POINT (3.5 0)",  # on the first row edge
            "POINT (3.5 8)",  # on the last row edge
            "POINT (8 8)",  # on the far corner
            "MULTIPOINT ((3 3.5), (5.5 5.5))",
            "POLYGON ((2 2, 4 2, 4 4, 2 4, 2 2))",
            "POLYGON ((2 2, 6 2, 6 4, 4 4, 4 6, 2 6, 2 2))",
            "POLYGON ((1 1, 7 1, 7 7, 1 7, 1 1), (3 3, 5 3, 5 5, 3 5, 3 3))",
            "POLYGON ((-3 2, 2 2, 2 4, -3 4, -3 2))",  # past the first column edge
            "POLYGON ((6 2, 11 2, 11 4, 6 4, 6 2))",  # past the last column edge
            "POLYGON ((2 -3, 4 -3, 4 2, 2 2, 2 -3))",  # past the first row edge
            "POLYGON ((2 6, 4 6, 4 11, 2 11, 2 6))",  # past the last row edge
            "POLYGON ((-2 2, 0 2, 0 4, -2 4, -2 2))",  # touching the first column edge
            "POLYGON ((8 2, 10 2, 10 4, 8 4, 8 2))",  # touching the last column edge
            "POLYGON ((2 -2, 4 -2, 4 0, 2 0, 2 -2))",  # touching the first row edge
            "POLYGON ((2 8, 4 8, 4 10, 2 10, 2 8))",  # touching the last row edge
            "POLYGON ((8 8, 10 8, 10 10, 8 10, 8 8))",  # touching the far corner
        ]
        cases = []
        for width, height, ulx, uly, sx, sy in grids:
            for pixel_wkt in pixel_wkts:
                geom = affine_transform(wkt_loads(pixel_wkt), [sx, 0, 0, sy, ulx, uly])
                cases.append((len(cases), width, height, ulx, uly, sx, sy, geom.wkt))
        df = self.spark.createDataFrame(
            cases,
            "id INT, width INT, height INT, ulx DOUBLE, uly DOUBLE, "
            "sx DOUBLE, sy DOUBLE, wkt STRING",
        )
        for all_touched in (False, True):
            rows = df.selectExpr(
                "id",
                "RS_BandAsArray(RS_AsRaster(ST_GeomFromWKT(wkt), "
                "RS_MakeEmptyRaster(1, 'd', width, height, ulx, uly, sx, sy, 0, 0, 0), "
                f"'d', {str(all_touched).lower()}, 1.0, 0.0, false), 1) as band",
            ).collect()
            bands = {row["id"]: row["band"] for row in rows}

            for case_id, width, height, ulx, uly, sx, sy, wkt in cases:
                actual = np.array(bands[case_id], dtype=float).reshape(height, width)
                expected = rasterio.features.rasterize(
                    [(wkt_loads(wkt), 1)],
                    out_shape=(height, width),
                    fill=0,
                    transform=Affine(sx, 0, ulx, 0, sy, uly),
                    all_touched=all_touched,
                    dtype="uint8",
                )
                assert np.array_equal(actual, expected), (
                    f"case {case_id} all_touched={all_touched}: grid {width}x{height}, "
                    f"scale ({sx}, {sy}), origin ({ulx}, {uly}), {wkt}"
                )
