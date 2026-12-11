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

import numpy as np
import pyspark.sql.functions as f
import pytest
from sklearn.metrics.pairwise import haversine_distances
from tests.test_base import TestBase

from sedona.spark.sql.st_constructors import ST_MakePoint
from sedona.spark.stats.weighting import (
    add_binary_distance_band_column,
    add_distance_band_column,
)


class TestWeighting(TestBase):
    def get_dataframe(self):
        data = [[0, 1, 1], [1, 1, 2]]

        return (
            self.spark.createDataFrame(data)
            .select(ST_MakePoint("_1", "_2").alias("geometry"))
            .withColumn("anotherColumn", f.rand())
        )

    def test_calling_weighting_works(self):
        df = self.get_dataframe()
        add_distance_band_column(df, 1.0)

    def test_calling_binary_weighting_matches_expected(self):
        df = self.get_dataframe()
        self.assert_dataframes_equal(
            add_distance_band_column(
                df, 1.0, binary=True, include_zero_distance_neighbors=True
            ),
            add_binary_distance_band_column(df, 1.0),
        )

    def test_weighting_on_geography(self):
        # Ids 1 to 4 lie on both sides of the antimeridian and ids 5 to 7 at 80 degrees north,
        # each in a row. Id 8 is far from both.
        points = {
            1: (179.995, 0.0),
            2: (179.998, 0.0),
            3: (-179.999, 0.0),
            4: (-179.996, 0.0),
            5: (10.0, 80.0),
            6: (10.02, 80.0),
            7: (10.04, 80.0),
            8: (10.0, 10.0),
        }
        df = self.spark.createDataFrame(
            [(i, x, y) for i, (x, y) in points.items()], "id int, x double, y double"
        ).select(
            "id",
            f.expr("ST_GeomToGeography(ST_SetSRID(ST_Point(x, y), 4326))").alias(
                "geog"
            ),
        )
        actual = {
            row.id: {w.neighbor.id: w.value for w in row.weights}
            for row in add_distance_band_column(
                df, 500.0, binary=False, saved_attributes=["id"]
            ).collect()
        }
        # Great-circle distances in meters, as Sedona measures geographies
        ids = list(points)
        lonlat = np.array([points[i] for i in ids])
        distances = haversine_distances(np.radians(lonlat[:, ::-1])) * 6371008.0
        assert actual.keys() == set(ids)
        for row, i in enumerate(ids):
            expected = {
                ids[j]: 1.0 / distances[row, j]
                for j in range(len(ids))
                if j != row and distances[row, j] <= 500.0
            }
            assert actual[i].keys() == expected.keys(), i
            for neighbor, value in expected.items():
                assert actual[i][neighbor] == pytest.approx(value, rel=1e-9)
        assert actual[8] == {}
