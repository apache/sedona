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

"""Inputs whose plans broke earlier attempts to run the stats API on Spark Connect.

The tests run on Spark Classic and on Spark Connect, and expect the same results on both.
"""

import os

import pyspark
import pytest
from pyspark.sql import functions as f
from shapely.geometry import Point

from sedona.spark.sql.types import geometry_type, to_spark_geometry
from sedona.spark.stats import add_binary_distance_band_column, dbscan, g_local
from sedona.spark.stats.autocorrelation.moran import Moran
from tests.test_base import TestBase

needs_checkpoint_directory = pytest.mark.skipif(
    os.getenv("SPARK_REMOTE") is not None and pyspark.__version__ < "4.0.0",
    reason="DBSCAN requires checkpoint directory which is not available in Spark Connect mode before Spark 4.0.0",
)


class TestStatsPlanCases(TestBase):

    def three_points(self):
        """Ids 1 and 2 are close to each other, id 3 is far away."""
        return self.spark.createDataFrame(
            [(1, 0.0), (2, 0.5), (3, 10.0)], ["id", "x"]
        ).selectExpr("id", "ST_Point(x, 0.0) AS geometry", "x")

    @staticmethod
    def clusters(df):
        """(id, isCore, cluster) per row, each cluster named by its smallest id."""
        rows = [(r["id"], r["isCore"], r["cluster"]) for r in df.collect()]
        names = {}
        for row_id, _, cluster in rows:
            if cluster != -1:
                names[cluster] = min(names.get(cluster, row_id), row_id)
        return sorted(
            (row_id, core, -1 if cluster == -1 else names[cluster])
            for row_id, core, cluster in rows
        )

    @needs_checkpoint_directory
    def test_dbscan_select_cluster_keeps_rows(self):
        df = (
            self.spark.createDataFrame(
                [(1, 0.0), (2, 0.0), (3, 10.0)], ["id", "x"]
            ).selectExpr("id", "ST_Point(x, 0.0) AS geometry")
        ).repartition(2)
        assert dbscan(df, 0.1, 2).select("cluster").count() == 3

    @needs_checkpoint_directory
    def test_dbscan_computed_geometry(self):
        df = self.three_points().select("id", "geometry")
        result = dbscan(df, 1.0, 2).select("id", "isCore", "cluster")
        assert self.clusters(result) == [(1, True, 1), (2, True, 1), (3, False, -1)]

    @needs_checkpoint_directory
    def test_dbscan_udf_source_column(self):
        @f.udf(geometry_type())
        def make_point(x):
            return to_spark_geometry(Point(x, 0))

        df = self.spark.createDataFrame(
            [(1, 0.0), (2, 0.5), (3, 10.0)], ["id", "neighbors"]
        ).select("id", make_point("neighbors").alias("geometry"))
        result = dbscan(df, 1.0, 2).select("id", "isCore", "cluster")
        assert self.clusters(result) == [(1, True, 1), (2, True, 1), (3, False, -1)]

    @needs_checkpoint_directory
    @pytest.mark.parametrize("name", ["__isCore", "__cluster"])
    def test_dbscan_keeps_reserved_named_input(self, name):
        df = self.three_points().selectExpr(
            "id",
            "geometry",
            f"CASE id WHEN 1 THEN 'a' WHEN 2 THEN 'b' ELSE 'c' END AS {name}",
        )
        result = dbscan(df, 1.0, 2)
        assert sorted(r[name] for r in result.select(name).collect()) == ["a", "b", "c"]
        assert self.clusters(result) == [(1, True, 1), (2, True, 1), (3, False, -1)]

    @needs_checkpoint_directory
    def test_dbscan_negative_epsilon_fails(self):
        with pytest.raises(Exception, match="epsilon must not be negative"):
            dbscan(self.three_points(), -1.0, 2).collect()

    def test_moran_on_dotted_columns(self):
        data = [
            (1, 1.0, 1.0, 8.5),
            (2, 1.5, 1.2, 8.2),
            (3, 1.3, 1.8, 8.7),
            (4, 1.7, 1.6, 7.9),
            (5, 4.0, 1.5, 6.2),
            (6, 4.2, 1.7, 6.5),
            (7, 4.5, 1.3, 5.9),
            (8, 4.7, 1.8, 6.0),
            (9, 1.8, 4.3, 3.1),
            (10, 1.5, 4.5, 3.4),
            (11, 1.2, 4.7, 3.0),
            (12, 1.6, 4.2, 3.3),
        ]
        weights = add_binary_distance_band_column(
            self.spark.createDataFrame(data, ["id", "x", "y", "value"]).selectExpr(
                "id", "ST_MakePoint(x, y) AS geometry", "value"
            ),
            1.0,
            saved_attributes=["id", "value"],
        )
        dotted = weights.select(
            f.col("id").alias("a.id"),
            f.col("value").alias("b.value"),
            f.transform(
                "weights",
                lambda w: f.struct(
                    f.struct(
                        w["neighbor"]["id"].alias("a.id"),
                        w["neighbor"]["value"].alias("b.value"),
                    ).alias("neighbor"),
                    w["value"].alias("value"),
                ),
            ).alias("weights"),
        )

        plain = Moran.get_global(weights)
        result = Moran.get_global(dotted, id_column="a.id", value_column="b.value")
        assert result.i == pytest.approx(plain.i, rel=1e-12)
        assert result.p_norm == pytest.approx(plain.p_norm, rel=1e-12)
        assert result.z_norm == pytest.approx(plain.z_norm, rel=1e-12)

    def grid(self):
        """The points of the Getis-Ord tests: every point has a neighbor and a point that is not one."""
        data = [
            (0, 2.0, 2.0, 0.9),
            (1, 2.0, 3.0, 1.2),
            (2, 3.0, 3.0, 1.2),
            (3, 3.0, 2.0, 1.2),
            (4, 3.0, 1.0, 1.2),
            (5, 2.0, 1.0, 2.2),
            (6, 1.0, 1.0, 1.2),
            (7, 1.0, 2.0, 0.2),
            (8, 1.0, 3.0, 1.2),
            (9, 0.0, 2.0, 1.0),
            (10, 4.0, 2.0, 1.2),
        ]
        return self.spark.createDataFrame(data, ["id", "x", "y", "value"]).selectExpr(
            "id", "ST_MakePoint(x, y) AS geometry", "value"
        )

    def hot_spots(self):
        weights = add_binary_distance_band_column(
            self.grid(), 1.0, saved_attributes=["id", "value"]
        )
        return g_local(weights, "value")

    def test_columns_read_before_the_call(self):
        df = self.grid()
        assert df.columns == ["id", "geometry", "value"]
        result = add_binary_distance_band_column(df, 1.0)
        assert result.columns == ["id", "geometry", "value", "weights"]
        assert result.select(result[-1]).columns == ["weights"]

    def test_result_fails_when_hints_are_disabled_after_the_call(self):
        result = add_binary_distance_band_column(self.grid(), 1.0)
        on_connect = type(result).__module__.startswith("pyspark.sql.connect")
        self.spark.conf.set("spark.sql.optimizer.disableHints", "true")
        try:
            if on_connect:
                with pytest.raises(Exception, match="sedona_stats_hint_resolved"):
                    result.take(1)
            else:
                assert "weights" in result.take(1)[0].asDict()
        finally:
            self.spark.conf.unset("spark.sql.optimizer.disableHints")

    def test_distance_band_column_by_dataframe_index(self):
        weights = add_binary_distance_band_column(self.grid(), 1.0)
        assert weights.select(weights["weights"]).count() == 11

    def test_distance_band_over_g_local_result(self):
        weights = add_binary_distance_band_column(
            self.hot_spots().drop("weights"), 1.0, saved_attributes=["id", "G"]
        )
        assert weights.count() == 11
        assert weights.columns[-1] == "weights"

    def test_temp_view_of_g_local_result_joins_with_itself(self):
        self.hot_spots().createOrReplaceTempView("sedona_stats_hot_spots")
        joined = self.spark.sql(
            "SELECT a.id, b.G FROM sedona_stats_hot_spots a "
            "JOIN sedona_stats_hot_spots b ON a.id = b.id"
        )
        assert joined.count() == 11
