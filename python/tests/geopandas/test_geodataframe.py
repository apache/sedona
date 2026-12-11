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
import shutil
import tempfile
import typing

from shapely.geometry import (
    Point,
    LineString,
    Polygon,
    GeometryCollection,
    MultiPoint,
    MultiLineString,
    MultiPolygon,
    LinearRing,
    box,
)
import shapely

from sedona.spark.geopandas import GeoDataFrame, GeoSeries
from sedona.spark.geopandas._crs import read_crs_metadata
from sedona.spark.sql import st_functions as stf
from tests.geopandas.test_geopandas_base import (
    pandas_frame_with_geometry,
    spark_frame_to_pandas_api,
    TestGeopandasBase,
)
import pyspark.pandas as ps
import pandas as pd
from sedona.spark.sql.types import geometry_type, USES_NATIVE_SPATIAL_TYPES
import geopandas as gpd
import sedona.spark.geopandas as sgpd
import pytest
from pandas.testing import assert_frame_equal
from packaging.version import parse as parse_version


class TestGeoDataFrameFromDict(TestGeopandasBase):
    @pytest.mark.parametrize("geometry_in_data", [False, True])
    def test_default_orientation(self, geometry_in_data):
        from geopandas.testing import assert_geodataframe_equal

        data = {
            "name": ["first", "second"],
            "value": [1, 2],
        }
        geometry = [Point(1.0, 2.0), Point(2.0, 1.0)]
        kwargs = {"crs": "EPSG:4326"}
        if geometry_in_data:
            data["geometry"] = geometry
        else:
            kwargs["geometry"] = geometry

        expected = gpd.GeoDataFrame.from_dict(data, **kwargs)
        result = GeoDataFrame.from_dict(data, **kwargs)
        materialized = result.to_geopandas()

        assert list(result.columns) == list(expected.columns)
        assert result.crs == expected.crs
        assert_geodataframe_equal(materialized, expected)

    def test_orient_index_preserves_leading_null_geometry_order(self):
        from geopandas.testing import assert_geodataframe_equal

        data = {
            "row-b": {
                "name": "first",
                "geometry": None,
                "__sedona_local_row_order__": "keep-b",
            },
            "row-a": {
                "name": "second",
                "geometry": None,
                "__sedona_local_row_order__": "keep-a",
            },
            "row-c": {
                "name": "third",
                "geometry": Point(1.0, 2.0),
                "__sedona_local_row_order__": "keep-c",
            },
        }
        kwargs = {
            "orient": "index",
            "geometry": "geometry",
            "crs": "EPSG:3857",
        }

        expected = gpd.GeoDataFrame.from_dict(data, **kwargs)
        result = GeoDataFrame.from_dict(data, **kwargs)
        materialized = result.to_geopandas()

        assert materialized.index.tolist() == expected.index.tolist()
        assert_geodataframe_equal(materialized, expected)

    def test_orient_tight_preserves_multiindex_geometry_and_crs(self):
        from geopandas.testing import assert_geodataframe_equal

        data = {
            "index": ["row-b", "row-a"],
            "columns": [["shape", "geometry"], ["attr", "name"]],
            "data": [[None, "first"], [Point(1.0, 2.0), "second"]],
            "index_names": ["row"],
            "column_names": ["kind", "field"],
        }
        kwargs = {
            "orient": "tight",
            "geometry": ("shape", "geometry"),
            "crs": "EPSG:4326",
        }

        expected = gpd.GeoDataFrame.from_dict(data, **kwargs)
        result = GeoDataFrame.from_dict(data, **kwargs)

        assert result._geometry_column_name == expected._geometry_column_name
        assert_geodataframe_equal(result.to_geopandas(), expected)

    def test_empty_with_geometry_schema(self):
        data = {"geometry": [], "name": []}
        kwargs = {"geometry": "geometry", "crs": "EPSG:4326"}

        expected = gpd.GeoDataFrame.from_dict(data, **kwargs)
        result = GeoDataFrame.from_dict(data, **kwargs)

        assert list(result.columns) == list(expected.columns)
        assert result.crs == expected.crs
        assert len(result) == 0

    def test_multiple_geometry_columns_use_independent_inference_values(self):
        from geopandas.testing import assert_geodataframe_equal

        data = {
            "geometry": gpd.GeoSeries([None, Point(1.0, 1.0)], crs="EPSG:4326"),
            "secondary": gpd.GeoSeries([Point(2.0, 2.0), None], crs="EPSG:3857"),
            "name": ["first", "second"],
        }
        kwargs = {"geometry": "geometry"}

        expected = gpd.GeoDataFrame.from_dict(data, **kwargs)
        result = GeoDataFrame.from_dict(data, **kwargs)

        assert result.crs == expected.crs
        assert result["secondary"].crs == expected["secondary"].crs
        assert_geodataframe_equal(result.to_geopandas(), expected)

    def test_inactive_object_geometry_column_with_leading_null(self):
        from geopandas.testing import assert_geoseries_equal

        data = {
            "geometry": [Point(0.0, 0.0), Point(1.0, 1.0)],
            "secondary": [None, Point(2.0, 2.0)],
        }

        result = GeoDataFrame.from_dict(data, geometry="geometry")

        assert isinstance(result["secondary"], GeoSeries)
        assert_geoseries_equal(
            result["secondary"].to_geopandas(),
            gpd.GeoSeries(data["secondary"], name="secondary"),
        )


class TestGeoDataFrameFromFeatures(TestGeopandasBase):
    def test_input_forms(self):
        feature_collection = {
            "type": "FeatureCollection",
            "features": [
                {
                    "type": "Feature",
                    "properties": {"name": "first"},
                    "geometry": {"type": "Point", "coordinates": (1.0, 2.0)},
                },
                {
                    "type": "Feature",
                    "properties": {"name": "second"},
                    "geometry": {"type": "Point", "coordinates": (2.0, 1.0)},
                },
            ],
        }

        class FeatureCollection:
            __geo_interface__ = feature_collection

        class Feature:
            def __init__(self, mapping):
                self.__geo_interface__ = mapping

        expected = gpd.GeoDataFrame.from_features(feature_collection)
        inputs = [
            feature_collection,
            (feature for feature in feature_collection["features"]),
            FeatureCollection(),
            [Feature(feature) for feature in feature_collection["features"]],
        ]

        for features in inputs:
            result = GeoDataFrame.from_features(features)
            self.check_sgpd_df_equals_gpd_df(result, expected)

    def test_columns_crs_and_nulls_match_geopandas(self):
        from geopandas.testing import assert_geodataframe_equal

        features = {
            "type": "FeatureCollection",
            "features": [
                {
                    "id": "first",
                    "type": "Feature",
                    "properties": {"other": 2},
                    "geometry": None,
                },
                {
                    "id": "second",
                    "type": "Feature",
                    "properties": {"value": 1},
                    "geometry": {"type": "Point", "coordinates": (1.0, 2.0)},
                },
                {
                    "id": "third",
                    "type": "Feature",
                    "properties": None,
                    "geometry": {
                        "type": "LineString",
                        "coordinates": ((0.0, 0.0), (1.0, 1.0)),
                    },
                },
            ],
        }
        kwargs = {
            "crs": "EPSG:4326",
            "columns": ["other", "geometry", "value"],
        }

        result = GeoDataFrame.from_features(features, **kwargs)
        expected = gpd.GeoDataFrame.from_features(features, **kwargs)
        materialized = result.to_geopandas()

        assert list(result.columns) == list(expected.columns)
        assert result.crs == expected.crs
        assert materialized.index.tolist() == expected.index.tolist()
        assert_geodataframe_equal(materialized, expected)

    def test_empty_with_schema(self):
        expected = gpd.GeoDataFrame.from_features(
            [],
            crs="EPSG:4326",
            columns=["geometry", "name"],
        )
        result = GeoDataFrame.from_features(
            [],
            crs="EPSG:4326",
            columns=["geometry", "name"],
        )

        assert list(result.columns) == list(expected.columns)
        assert result.crs == expected.crs
        assert len(result) == 0


class TestGeoDataFrameLocalConstructor(TestGeopandasBase):
    def test_geopandas_input_is_not_mutated(self):
        from geopandas.testing import assert_geodataframe_equal

        columns = pd.MultiIndex.from_tuples(
            [("shape", "geometry"), ("attr", "name")],
            names=["kind", "field"],
        )
        source = gpd.GeoDataFrame(
            [[Point(0.0, 0.0), "first"], [Point(1.0, 1.0), "second"]],
            index=pd.Index(["row-b", "row-a"], name="row"),
            columns=columns,
            geometry=("shape", "geometry"),
            crs="EPSG:4326",
        )
        expected = source.copy()

        result = GeoDataFrame(source, copy=False)

        assert_geodataframe_equal(source, expected)
        assert result._geometry_column_name == expected._geometry_column_name
        assert_geodataframe_equal(result.to_geopandas(), expected)


@pytest.mark.skipif(
    parse_version(shapely.__version__) < parse_version("2.0.0"),
    reason=f"Tests require shapely>=2.0.0, but found v{shapely.__version__}",
)
class TestGeoDataFrame(TestGeopandasBase):
    @pytest.mark.parametrize(
        "obj",
        [
            [Point(x, x) for x in range(3)],
            {"geometry": [Point(x, x) for x in range(3)]},
            pd.DataFrame([Point(x, x) for x in range(3)]),
            gpd.GeoDataFrame([Point(x, x) for x in range(3)]),
            pd.Series([Point(x, x) for x in range(3)]),
            gpd.GeoSeries([Point(x, x) for x in range(3)]),
        ],
    )
    def test_constructor(self, obj):
        sgpd_df = GeoDataFrame(obj)
        check_geodataframe(sgpd_df)

    def test_construct_from_geopandas(self):
        gpd_df = gpd.GeoDataFrame(
            {"geometry1": [Point(0, 0), Point(1, 1)]},
            index=[0, 0],
            geometry="geometry1",
            crs="EPSG:3857",
        )
        with ps.option_context("compute.ops_on_diff_frames", True):
            sgpd_df = GeoDataFrame(gpd_df)
        assert sgpd_df.crs == "EPSG:3857"
        assert sgpd_df.geometry.crs == "EPSG:3857"
        assert sgpd_df.geometry.name == "geometry1"
        assert len(sgpd_df) == len(gpd_df)

        all_null_gpd = gpd.GeoDataFrame(
            {"geometry": [None]},
            crs="EPSG:4326",
        )
        with ps.option_context("compute.ops_on_diff_frames", True):
            all_null_sgpd = GeoDataFrame(all_null_gpd)
        assert all_null_sgpd.crs == "EPSG:4326"
        assert all_null_sgpd.to_geopandas().crs == "EPSG:4326"

    @pytest.mark.parametrize(
        "active_crs, secondary_crs",
        [(4326, None), (None, 3857)],
    )
    def test_local_geopandas_preserves_each_geometry_crs(
        self, active_crs, secondary_crs
    ):
        source = gpd.GeoDataFrame(
            {
                "geometry": gpd.GeoSeries([Point(0, 0)], crs=active_crs),
                "secondary": gpd.GeoSeries([Point(1, 1)], crs=secondary_crs),
            },
            geometry="geometry",
        )

        result = GeoDataFrame(source)

        def assert_crs(actual, expected):
            if expected is None:
                assert actual is None
            else:
                assert actual.to_epsg() == expected

        for column, expected in (
            ("geometry", active_crs),
            ("secondary", secondary_crs),
        ):
            series = result[column]
            has_metadata, metadata_crs = read_crs_metadata(
                series._internal.data_fields[0]
            )
            assert has_metadata is True
            assert_crs(metadata_crs, expected)
            assert_crs(series.crs, expected)

            embedded_srid = result._internal.spark_frame.select(
                stf.ST_SRID(series.spark.column).alias("srid")
            ).first()["srid"]
            assert embedded_srid == (expected or 0)

        assert_crs(result.crs, active_crs)
        assert_crs(result.set_geometry("secondary").crs, secondary_crs)

    def test_local_all_null_geometry_arrays_preserve_each_crs(self):
        source = gpd.GeoDataFrame(
            {
                "geometry": gpd.GeoSeries([None], crs=None),
                "secondary": gpd.GeoSeries([None], crs=3857),
            },
            geometry="geometry",
        )

        result = GeoDataFrame(source)

        assert result.crs is None
        assert result["secondary"].crs.to_epsg() == 3857
        assert result.set_geometry("secondary").crs.to_epsg() == 3857
        assert read_crs_metadata(result.geometry._internal.data_fields[0]) == (
            True,
            None,
        )
        has_metadata, secondary_crs = read_crs_metadata(
            result["secondary"]._internal.data_fields[0]
        )
        assert has_metadata is True
        assert secondary_crs.to_epsg() == 3857

    def test_explicit_crs_overrides_only_active_geometry(self):
        primary = gpd.GeoSeries([Point(0, 0)], crs=4326)
        secondary = gpd.GeoSeries([Point(1, 1)], crs=3857)
        source = pd.DataFrame(
            {
                "geometry": primary.array,
                "secondary": secondary.array,
            }
        )

        result = GeoDataFrame(source, geometry="geometry", crs=26909)

        assert result.crs.to_epsg() == 26909
        assert result["secondary"].crs.to_epsg() == 3857
        assert result.set_geometry("secondary").crs.to_epsg() == 3857
        assert source["geometry"].array.crs.to_epsg() == 4326
        assert source["secondary"].array.crs.to_epsg() == 3857

        for column, expected_srid in (("geometry", 26909), ("secondary", 3857)):
            embedded_srid = result._internal.spark_frame.select(
                stf.ST_SRID(result[column].spark.column).alias("srid")
            ).first()["srid"]
            assert embedded_srid == expected_srid

    def test_local_all_null_crs_access_submits_no_spark_job(self):
        result = GeoDataFrame({"geometry": [None], "value": [1]})

        job_group = "test_local_all_null_crs_access_submits_no_spark_job"
        self.sc.setJobGroup(job_group, "all-null CRS metadata lookup")
        try:
            assert result.crs is None
            job_ids = self.sc.statusTracker().getJobIdsForGroup(job_group)
        finally:
            self.sc.setJobGroup(None, None)

        assert len(job_ids) == 0
        assert read_crs_metadata(result.geometry._internal.data_fields[0]) == (
            True,
            None,
        )

    def test_local_frame_preserves_unknown_distributed_geometry_crs(self):
        raw_geometry = GeoSeries(
            spark_frame_to_pandas_api(
                self.spark.range(1).selectExpr(
                    "ST_SetSRID(ST_Point(0D, 0D), 3857) AS geometry"
                )
            )["geometry"]
        )

        with ps.option_context("compute.ops_on_diff_frames", True):
            result = GeoDataFrame({"value": [1]}, geometry=raw_geometry)

        assert read_crs_metadata(result.geometry._internal.data_fields[0])[0] is False
        assert result.crs.to_epsg() == 3857

    @pytest.mark.parametrize("geometry_name", [0, ""])
    def test_constructor_preserves_falsy_active_geometry_name(self, geometry_name):
        result = GeoDataFrame(
            {geometry_name: [Point(0, 0)]},
            geometry=geometry_name,
        )

        assert result.active_geometry_name == geometry_name
        assert result.geometry.name == geometry_name
        assert result.crs is None
        assert read_crs_metadata(result.geometry._internal.data_fields[0]) == (
            True,
            None,
        )

    @pytest.mark.parametrize(
        "obj",
        [
            pd.DataFrame(
                {
                    "non-geom": [1, 2, 3],
                    "geometry": [
                        Polygon([(0, 0), (1, 0), (1, 1), (0, 1)]) for _ in range(3)
                    ],
                }
            ),
            gpd.GeoDataFrame(
                {
                    "geom2": [Point(x, x) for x in range(3)],
                    "non-geom": [4, 5, 6],
                    "geometry": [
                        Polygon([(0, 0), (1, 0), (1, 1), (0, 1)]) for _ in range(3)
                    ],
                }
            ),
        ],
    )
    def test_complex_df(self, obj):
        sgpd_df = GeoDataFrame(obj)
        name = "geometry"
        sgpd_df.set_geometry(name, inplace=True)
        check_geodataframe(sgpd_df)
        result = sgpd_df.area
        expected = pd.Series([1.0, 1.0, 1.0])
        self.check_pd_series_equal(result, expected)

    # These need to be defined inside the function to ensure Sedona's Geometry UDTs have been registered
    def test_constructor_pandas_on_spark(self):
        for obj in [
            pandas_frame_with_geometry(pd.DataFrame([Point(x, x) for x in range(3)])),
            pandas_frame_with_geometry(
                pd.DataFrame({"geometry": [Point(x, x) for x in range(3)]})
            )["geometry"],
            GeoSeries([Point(x, x) for x in range(3)]),
            GeoDataFrame([Point(x, x) for x in range(3)]),
        ]:
            sgpd_df = GeoDataFrame(obj)
            check_geodataframe(sgpd_df)

    @pytest.mark.parametrize(
        "obj",
        [
            [0, 1, 2],
            ["x", "y", "z"],
            {"a": [0, 1, 2], 1: [4, 5, 6]},
            {"a": ["x", "y", "z"], 1: ["a", "b", "c"]},
            pd.Series([0, 1, 2]),
            pd.Series(["x", "y", "z"]),
            pd.DataFrame({"x": ["x", "y", "z"]}),
            gpd.GeoDataFrame({"x": [0, 1, 2]}),
            ps.DataFrame({"x": ["x", "y", "z"]}),
        ],
    )
    def test_non_geometry(self, obj):
        pd_df = pd.DataFrame(obj)
        # pd.DataFrame(obj) doesn't work correctly for pandas on spark DataFrame type, so we use to_pandas() method instead.
        if isinstance(obj, ps.DataFrame):
            pd_df = obj.to_pandas()
        sgpd_df = sgpd.GeoDataFrame(obj)
        assert_frame_equal(pd_df, sgpd_df.to_pandas())

    def test_to_geopandas(self):
        from geopandas.testing import assert_geodataframe_equal

        data = {"geometry": [Point(x, x) for x in range(3)], "id": [1, 2, 3]}
        index = [1, 2, 3]
        crs = "EPSG:3857"
        # TODO: try to optimize this away
        with ps.option_context("compute.ops_on_diff_frames", True):
            result = GeoDataFrame(data, index=index, crs=crs).to_geopandas()
        gpd_df = gpd.GeoDataFrame(data, index=index, crs=crs)
        assert_geodataframe_equal(result, gpd_df)

    def test_to_spark_pandas(self):
        data = {"geometry": [Point(x, x) for x in range(3)], "id": [1, 2, 3]}
        index = [1, 2, 3]
        result = GeoDataFrame(data, index=index).to_spark_pandas()
        assert isinstance(result, ps.DataFrame)
        assert_frame_equal(result.to_pandas(), pd.DataFrame(data, index=index))

    def test_to_wkt_and_wkb_distributed(self):
        index = pd.MultiIndex.from_tuples(
            [("group-a", 1), ("group-a", 1), ("group-b", 2)],
            names=["group", "position"],
        )
        primary = ("geometry", "primary")
        secondary = ("geometry", "secondary")
        value = ("attribute", "value")
        gpd_df = gpd.GeoDataFrame(
            {
                "primary": gpd.GeoSeries(
                    [Point(0, 0), Polygon(), None],
                    index=index,
                    crs="EPSG:4326",
                ),
                "secondary": gpd.GeoSeries(
                    [LineString([(0, 0), (1, 1)]), None, Point(2, 2)],
                    index=index,
                    crs="EPSG:4326",
                ),
                "value": [10, 11, 12],
            },
            index=index,
            geometry="primary",
            crs="EPSG:4326",
        )
        gpd_df.columns = pd.MultiIndex.from_tuples(
            [primary, secondary, value], names=["kind", "name"]
        )
        gpd_df = gpd_df.set_geometry(primary)
        sgpd_df = GeoDataFrame(gpd_df)

        wkt_result = sgpd_df.to_wkt()
        assert isinstance(wkt_result, ps.DataFrame)
        assert not isinstance(wkt_result, GeoDataFrame)
        assert_frame_equal(
            wkt_result.to_pandas(),
            pd.DataFrame(
                {
                    primary: ["POINT (0 0)", "POLYGON EMPTY", None],
                    secondary: ["LINESTRING (0 0, 1 1)", None, "POINT (2 2)"],
                    value: [10, 11, 12],
                },
                index=index,
            ).rename_axis(columns=["kind", "name"]),
        )

        wkb_result = sgpd_df.to_wkb()
        hex_result = sgpd_df.to_wkb(hex=True)
        for result in (wkt_result, wkb_result, hex_result):
            assert isinstance(result, ps.DataFrame)
            assert not isinstance(result, GeoDataFrame)
            assert "geometry" not in result.dtypes.astype(str).tolist()
        for result in (wkb_result, hex_result):
            result_pdf = result.to_pandas()
            assert result_pdf.index.equals(index)
            assert result_pdf.columns.equals(gpd_df.columns)
            assert result_pdf[value].tolist() == [10, 11, 12]
        assert sgpd_df.crs == "EPSG:4326"

        binary_pdf = wkb_result.to_pandas()
        hex_pdf = hex_result.to_pandas()
        for column in (primary, secondary):
            for binary, hexadecimal in zip(binary_pdf[column], hex_pdf[column]):
                if binary is None:
                    assert hexadecimal is None
                else:
                    assert hexadecimal == binary.hex().upper()

        for result in (wkt_result, wkb_result, hex_result):
            spark_frame = result._internal.spark_frame
            if hasattr(spark_frame, "_jdf"):
                plan = spark_frame._jdf.queryExecution().executedPlan().toString()
                assert "BatchEvalPython" not in plan
                assert "ArrowEvalPython" not in plan

        computed_index = GeoDataFrame(
            {
                "geometry": [Point(0, 0), Point(1, 1)],
                "value": [10, 11],
            }
        )
        computed_index["computed_index"] = computed_index["value"] + 100
        computed_index = GeoDataFrame(computed_index.set_index("computed_index"))
        computed_wkt = computed_index.to_wkt().to_pandas()
        computed_wkb = computed_index.to_wkb().to_pandas()
        expected_index = pd.Index([110, 111], name="computed_index")
        assert computed_wkt.index.equals(expected_index)
        assert computed_wkb.index.equals(expected_index)
        assert computed_wkt["geometry"].tolist() == [
            "POINT (0 0)",
            "POINT (1 1)",
        ]
        assert [
            shapely.from_wkb(bytes(value))
            for value in computed_wkb["geometry"].tolist()
        ] == [Point(0, 0), Point(1, 1)]

    def test_geometry_serialization_kwargs_are_explicitly_unsupported(self):
        gdf = GeoDataFrame({"geometry": [Point(1.234567890123, 2.345678901234)]})

        assert gdf.to_wkt().to_pandas()["geometry"].tolist() == [
            "POINT (1.234567890123 2.345678901234)"
        ]

        with pytest.raises(NotImplementedError, match="rounding_precision"):
            gdf.to_wkt(rounding_precision=2)
        with pytest.raises(NotImplementedError, match="byte_order"):
            gdf.to_wkb(byte_order=0)

    def test_explode_uses_native_plan_and_preserves_geometry_metadata(self):
        source = GeoDataFrame(
            {
                "name": ["first", "second"],
                "geometry": [
                    MultiPoint([(0, 0), (1, 1)]),
                    GeometryCollection([Point(2, 2), MultiPoint([(3, 3), (4, 4)])]),
                ],
            },
            geometry="geometry",
            crs="EPSG:3857",
        )

        result = source.explode(index_parts=True)

        assert isinstance(result, GeoDataFrame)
        assert result.active_geometry_name == "geometry"
        assert result.crs.to_epsg() == 3857
        assert result.index.names == [None, None]
        assert result.to_geopandas()["name"].tolist() == [
            "first",
            "first",
            "second",
            "second",
        ]

        srids = result._internal.spark_frame.select(
            stf.ST_SRID(result.geometry.spark.column).alias("srid")
        ).collect()
        assert {row.srid for row in srids} == {3857}

        spark_frame = result._internal.spark_frame
        if hasattr(spark_frame, "_jdf"):
            plan = spark_frame._jdf.queryExecution().executedPlan().toString()
            assert "Generate" in plan
            assert "BatchEvalPython" not in plan
            assert "ArrowEvalPython" not in plan
            assert "Join" not in plan

    def test_explode_all_rows_dropped_preserves_geometry_metadata(self):
        source = GeoDataFrame(
            {
                "value": [1, 2, 3],
                "shape": [MultiPoint(), GeometryCollection(), None],
            },
            geometry="shape",
            crs="EPSG:4326",
        )

        result = source.explode(ignore_index=True)

        assert len(result) == 0
        assert result.active_geometry_name == "shape"
        assert isinstance(result["shape"], GeoSeries)
        assert result.crs.to_epsg() == 4326
        collected = result.to_geopandas()
        assert str(collected.dtypes["shape"]) == "geometry"
        assert collected.crs.to_epsg() == 4326

    def test_explode_non_geometry_column(self):
        source_gpd = gpd.GeoDataFrame(
            {
                "values": [[1, 2], [], [3]],
                "shape": [Point(0, 0), Point(1, 1), Point(2, 2)],
            },
            geometry="shape",
            crs="EPSG:4326",
        )
        result = GeoDataFrame(source_gpd).explode("values", ignore_index=True)

        assert isinstance(result, GeoDataFrame)
        assert result.active_geometry_name == "shape"
        assert result.crs.to_epsg() == 4326
        assert_frame_equal(
            result.to_geopandas(),
            source_gpd.explode("values", ignore_index=True),
            check_dtype=False,
        )

    @pytest.mark.parametrize("column", [None, "geometry", "other"])
    @pytest.mark.parametrize(
        "kwargs, index",
        [
            ({}, [0, 0]),
            ({"index_parts": True}, pd.MultiIndex.from_tuples([(0, 0), (0, 1)])),
            ({"ignore_index": True}, [0, 1]),
        ],
    )
    def test_explode_geometry_column_in_place(self, column, kwargs, index):
        from geopandas.testing import assert_geodataframe_equal

        whole = {
            "geometry": MultiPoint([(0, 0), (1, 1)]),
            "other": MultiPoint([(10, 10), (20, 20)]),
        }
        source = GeoDataFrame(
            {
                "before": [1],
                "geometry": [whole["geometry"]],
                "other": [whole["other"]],
                "after": [2],
            },
            geometry="geometry",
            crs="EPSG:4326",
        )
        # Seed the inactive column's CRS through the distributed API so this
        # test isolates explode's metadata propagation from local conversion.
        with ps.option_context("compute.ops_on_diff_frames", True):
            source = source.set_geometry("other", crs="EPSG:3857")
            source = source.set_geometry("geometry", crs="EPSG:4326")

        result = source.explode(column=column, **kwargs)

        # The column that is named is the one in parts, whether it is the
        # active geometry or not, and every column stays where it was.
        exploded = "geometry" if column is None else column
        geometries = {name: [geometry, geometry] for name, geometry in whole.items()}
        geometries[exploded] = list(whole[exploded].geoms)
        expected = gpd.GeoDataFrame(
            {
                "before": [1, 1],
                "geometry": gpd.GeoSeries(geometries["geometry"], crs="EPSG:4326"),
                "other": gpd.GeoSeries(geometries["other"], crs="EPSG:3857"),
                "after": [2, 2],
            },
            geometry="geometry",
        )
        expected.index = index

        assert result.active_geometry_name == "geometry"
        assert result["other"].crs.to_epsg() == 3857
        assert_geodataframe_equal(
            result.to_geopandas(),
            expected,
            check_index_type=False,
        )

        # GeoPandas explodes a geometry column other than the active one, and
        # leaves the columns in their order, since 1.2.1.
        if parse_version(gpd.__version__) >= parse_version("1.2.1"):
            local = gpd.GeoDataFrame(
                {
                    "before": [1],
                    "geometry": gpd.GeoSeries([whole["geometry"]], crs="EPSG:4326"),
                    "other": gpd.GeoSeries([whole["other"]], crs="EPSG:3857"),
                    "after": [2],
                },
                geometry="geometry",
            )
            assert_geodataframe_equal(
                local.explode(column=column, **kwargs),
                expected,
                check_index_type=False,
            )

    def test_explode_internal_name_collisions(self):
        source_gpd = gpd.GeoDataFrame(
            {
                "__frame_explode_index_0__": [1],
                "__frame_explode_data_0__": [2],
                "__frame_explode_parent_order__": [3],
                "__frame_explode_position__": [4],
                "__frame_explode_value__": [5],
                "__frame_explode_sequence__": [6],
                "geometry": [MultiPoint([(0, 0), (1, 1)])],
            },
            geometry="geometry",
        )

        result = GeoDataFrame(source_gpd).explode(index_parts=True).to_geopandas()
        expected = source_gpd.explode(index_parts=True)

        from geopandas.testing import assert_geodataframe_equal

        assert_geodataframe_equal(result, expected, check_index_type=False)

    def test_explode_docstring_examples_are_syntactically_valid(self):
        import doctest

        examples = doctest.DocTestParser().get_examples(GeoDataFrame.explode.__doc__)
        for example in examples:
            compile(example.source, "<GeoDataFrame.explode>", "single")

    def test_getitem(self):
        geoms = [Point(x, x) for x in range(3)]
        ids = [1, 2, 3]
        values = ["a", "b", "c"]
        crs = "EPSG:3857"

        with ps.option_context("compute.ops_on_diff_frames", True):
            df = GeoDataFrame({"geometry": geoms, "id": ids, "value": values}, crs=crs)

        # get a single non-geometry series
        result = df["id"]
        expected = pd.Series(ids, name="id")
        self.check_pd_series_equal(result, expected)

        # get a single geometry series
        result = df["geometry"]
        expected = gpd.GeoSeries(geoms, name="geometry", crs=crs)
        self.check_sgpd_equals_gpd(result, expected)

        # get multiple columns
        result = df[["id", "value"]]
        # no crs because no geometry column
        expected = gpd.GeoDataFrame({"id": ids, "value": values})
        self.check_sgpd_df_equals_gpd_df(result, expected)

        # get numerical slice
        result = df[:2]
        expected = gpd.GeoDataFrame(
            {"geometry": geoms[:2], "id": ids[:2], "value": values[:2]}, crs=crs
        )
        self.check_sgpd_df_equals_gpd_df(result, expected)

    def test_plot(self):
        # Just make sure it doesn't error
        df = GeoDataFrame(
            {
                "value1": ["a", "b", "c"],
                "geometry": [
                    Point(0, 0),
                    Polygon([(0, 0), (1, 0), (1, 1), (0, 1)]),
                    LineString([(0, 0), (1, 1)]),
                ],
                "value2": [1, 2, 3],
            }
        )
        df.plot()

    def test_psdf(self):
        # this is to make sure the spark session works with pandas on spark api
        psdf = ps.DataFrame(
            {
                "a": [1, 2, 3, 4, 5, 6],
                "b": [100, 200, 300, 400, 500, 600],
                "c": ["one", "two", "three", "four", "five", "six"],
            },
            index=[10, 20, 30, 40, 50, 60],
        )
        assert psdf.count().count() == 3

    def test_type_single_geometry_column(self):
        # Create a GeoDataFrame with a single geometry column and additional attributes
        points = [Point(x, x) for x in range(3)]
        data = {"geometry1": points, "id": [1, 2, 3], "value": ["a", "b", "c"]}

        df = GeoDataFrame(data)

        # Verify the GeoDataFrame type
        assert type(df) is GeoDataFrame

        # Check the underlying Spark DataFrame schema
        schema = df._internal.spark_frame.schema

        # Assert the geometry column has the correct type and is not nullable
        geometry_field = schema["geometry1"]
        assert geometry_field.dataType == geometry_type()
        assert not geometry_field.nullable

        # Assert non-geometry columns are present with correct types
        assert schema["id"].dataType.typeName().startswith("long")
        assert schema["value"].dataType.typeName().startswith("string")

        # Verify number of columns
        assert len(schema.fields) == 5

    def test_type_multiple_geometry_columns(self):
        # Create points for two geometry columns
        points1 = [Point(x, x) for x in range(3)]
        points2 = [Point(x + 5, x + 5) for x in range(3)]

        # Create a dictionary with two geometry columns
        data = {"geometry1": points1, "geometry2": points2, "attribute": [1, 2, 3]}

        df = GeoDataFrame(data)
        assert type(df) is GeoDataFrame

        schema = df._internal.spark_frame.schema
        # Assert both geometry columns have the correct type
        geometry_field1 = schema["geometry1"]
        assert geometry_field1.dataType == geometry_type()
        assert not geometry_field1.nullable

        geometry_field2 = schema["geometry2"]
        assert geometry_field2.dataType == geometry_type()
        assert not geometry_field2.nullable

        # Check non-geometry column
        attribute_field = schema["attribute"]
        assert attribute_field.dataType != geometry_type()
        assert attribute_field.dataType.typeName() != "binary"

    def test_copy(self):
        df = GeoDataFrame(
            {"test": [Point(x, x) for x in range(3)]}, index=[1, 2, 3], geometry="test"
        )
        result = df.copy()
        self.check_sgpd_df_equals_gpd_df(result, df.to_geopandas())
        self.check_sgpd_df_equals_gpd_df(df, result.to_geopandas())

    def test_set_crs(self):
        sgpd_df = sgpd.GeoDataFrame({"geometry": [Point(0, 0), Point(1, 1)]})
        with ps.option_context("compute.ops_on_diff_frames", True):
            sgpd_df.crs = 4326
        assert sgpd_df.crs.to_epsg() == 4326

        with ps.option_context("compute.ops_on_diff_frames", True):
            legacy = sgpd.GeoDataFrame({"geometry": [Point(0, 0)]}, crs="EPSG:4326")
        with pytest.warns(FutureWarning, match="former GeoDataFrame.set_crs"):
            with ps.option_context("compute.ops_on_diff_frames", True):
                legacy_result = legacy.set_crs(3857, True)
        assert legacy_result is legacy
        assert legacy.crs.to_epsg() == 3857

        with pytest.warns(FutureWarning, match="former GeoDataFrame.set_crs"):
            with pytest.raises(ValueError):
                legacy.set_crs(4326, False, False)

        with pytest.raises(TypeError, match="at most 3 legacy arguments"):
            legacy.set_crs(4326, False, False, False)
        for duplicate_keyword in ({"epsg": 3857}, {"inplace": True}):
            with pytest.raises(
                TypeError, match="duplicate positional and keyword arguments"
            ):
                legacy.set_crs(4326, False, **duplicate_keyword)
        with pytest.raises(TypeError, match="multiple values for 'allow_override'"):
            legacy.set_crs(4326, False, False, allow_override=True)

        with ps.option_context("compute.ops_on_diff_frames", True):
            inplace_result = sgpd_df.set_crs(
                epsg=3857, inplace=True, allow_override=True
            )
        assert inplace_result is sgpd_df
        assert sgpd_df.crs.to_epsg() == 3857

        with pytest.raises(ValueError):
            sgpd_df.set_crs(4326)

        with ps.option_context("compute.ops_on_diff_frames", True):
            equivalent = sgpd_df.set_crs(epsg=3857)
        assert equivalent.crs.to_epsg() == 3857

        with ps.option_context("compute.ops_on_diff_frames", True):
            sgpd_df.crs = 4326
        assert sgpd_df.crs.to_epsg() == 4326

        with ps.option_context("compute.ops_on_diff_frames", True):
            sgpd_df = sgpd_df.set_crs(None, allow_override=True)
        assert isinstance(sgpd_df, GeoDataFrame)
        assert sgpd_df.crs is None

        with ps.option_context("compute.ops_on_diff_frames", True):
            result = sgpd_df.set_crs(4326, allow_override=True)
        assert result.crs.to_epsg() == 4326
        assert isinstance(result, GeoDataFrame)

        # Ensure set_crs without inplace modifies a copy and not current df
        assert sgpd_df.crs is None

        all_null = sgpd.GeoDataFrame({"geometry": [None], "value": [1]})
        with ps.option_context("compute.ops_on_diff_frames", True):
            result = all_null.set_crs(4326)
        assert result.crs.to_epsg() == 4326
        assert result.geometry.crs.to_epsg() == 4326
        assert result.to_geopandas().crs.to_epsg() == 4326
        assert all_null.crs is None

        with ps.option_context("compute.ops_on_diff_frames", True):
            result.set_crs(3857, inplace=True, allow_override=True)
        assert result.crs.to_epsg() == 3857

        with ps.option_context("compute.ops_on_diff_frames", True):
            result.crs = None
        assert result.crs is None

        from pyproj import CRS

        custom_crs = CRS.from_proj4(
            "+proj=aeqd +lat_0=12.345 +lon_0=67.89 " "+datum=WGS84 +units=m +no_defs"
        )
        with ps.option_context("compute.ops_on_diff_frames", True):
            custom_result = all_null.set_crs(custom_crs)
        assert custom_result.crs == custom_crs
        assert custom_result.to_geopandas().crs == custom_crs

    def test_estimate_utm_crs(self):
        from pyproj import CRS

        assert typing.get_type_hints(GeoDataFrame.estimate_utm_crs)["return"] is CRS

        with ps.option_context("compute.ops_on_diff_frames", True):
            landmarks = sgpd.GeoDataFrame(
                {
                    "name": ["Empire State Building", "Statue of Liberty"],
                    "geometry": [Point(-73.9847, 40.7484), Point(-74.0446, 40.6893)],
                },
                crs="EPSG:4326",
            )

        assert landmarks.estimate_utm_crs() == CRS("EPSG:32618")
        assert landmarks.estimate_utm_crs("NAD83") == CRS("EPSG:26918")
        with ps.option_context("compute.ops_on_diff_frames", True):
            projected = landmarks.to_crs("EPSG:3857")
        assert projected.estimate_utm_crs() == CRS("EPSG:32618")

        with pytest.raises(RuntimeError, match="crs must be set"):
            sgpd.GeoDataFrame({"geometry": [Point(0, 0)]}).estimate_utm_crs()

    def test_local_construction_with_named_geometry_column_records_no_crs(self):
        """A locally built GeoDataFrame whose geometry column is selected by
        name (rather than freshly assigned) must still get an authoritative
        "no CRS" state when no crs is given, matching plain dict/array
        construction."""
        gdf = sgpd.GeoDataFrame(
            {"shape": [Point(0, 0), Point(1, 1)], "value": [1, 2]},
            geometry="shape",
        )
        has_metadata, value = read_crs_metadata(gdf.geometry._internal.data_fields[0])
        assert has_metadata is True
        assert value is None
        assert gdf.crs is None

    def test_crs_metadata_survives_frame_selection(self):
        source = GeoSeries([None], name="geometry", crs=4326)
        with ps.option_context("compute.ops_on_diff_frames", True):
            frame = GeoDataFrame({"value": [1]}).set_geometry(source)

        selected = frame["geometry"]
        projected = frame[["value", "geometry"]]
        filtered = frame[frame["value"] > 1]

        assert selected.crs.to_epsg() == 4326
        assert projected.crs.to_epsg() == 4326
        assert filtered.crs.to_epsg() == 4326
        assert len(filtered) == 0
        assert filtered.to_geopandas().crs.to_epsg() == 4326

    def test_to_crs(self):
        from pyproj import CRS

        with ps.option_context("compute.ops_on_diff_frames", True):
            gdf = sgpd.GeoDataFrame(
                {"geometry": [Point(1, 1), Point(2, 2), Point(3, 3)]}, crs=4326
            )
        assert isinstance(gdf.crs, CRS) and gdf.crs.to_epsg() == 4326

        with ps.option_context("compute.ops_on_diff_frames", True):
            result = gdf.to_crs(3857)
        assert isinstance(result.crs, CRS) and result.crs.to_epsg() == 3857
        # Ensure original df is not modified
        assert gdf.crs.to_epsg() == 4326

        expected = gpd.GeoSeries(
            [
                Point(111319.49079327356, 111325.14286638486),
                Point(222638.98158654712, 222684.20850554455),
                Point(333958.4723798207, 334111.1714019597),
            ],
            name="geometry",
            crs=3857,
        )
        self.check_sgpd_equals_gpd(result.geometry, expected)

    def test_set_geometry(self):
        from sedona.spark.geopandas.geodataframe import MissingGeometryColumnError

        points1 = [Point(x, x) for x in range(3)]
        points2 = [Point(x + 5, x + 5) for x in range(3)]

        data = {"geometry1": points1, "geometry2": points2, "attribute": [1, 2, 3]}
        sgpd_df = sgpd.GeoDataFrame(data)

        # No geometry column set yet
        with pytest.raises(MissingGeometryColumnError):
            _ = sgpd_df.geometry

        sgpd_df.set_geometry("geometry1", inplace=True)

        assert sgpd_df.geometry.name == "geometry1"

        result = sgpd_df.set_geometry("geometry2")
        assert result.geometry.name == "geometry2"

        # Ensure original df is not modified
        assert sgpd_df.geometry.name == "geometry1"

        # Test the actual values of the geometry column equal for an area calculation
        self.check_pd_series_equal(result.area, sgpd_df["geometry2"].area.to_pandas())

        # unknown column
        with pytest.raises(ValueError):
            sgpd_df.set_geometry("nonexistent-column")

        geom = GeoSeries(
            [Point(x, y) for x, y in zip(range(5), range(5))], name="geometry2"
        )

        # new crs - setting should default to GeoSeries' crs
        gs = GeoSeries(geom, crs="epsg:3857")

        with ps.option_context("compute.ops_on_diff_frames", True):
            new_df = sgpd_df.set_geometry(gs)

        assert new_df.crs == "epsg:3857"

        # explicit crs overrides self and dataframe
        with ps.option_context("compute.ops_on_diff_frames", True):
            new_df = sgpd_df.set_geometry(gs, crs="epsg:26909")

        assert new_df.crs == "epsg:26909"
        assert new_df.geometry.crs == "epsg:26909"

        # Series should use dataframe's crs
        with ps.option_context("compute.ops_on_diff_frames", True):
            new_df = sgpd_df.set_geometry(geom.values)

        assert new_df.crs == sgpd_df.crs
        assert new_df.geometry.crs == sgpd_df.crs

    def test_set_geometry_crs(self):
        df = GeoDataFrame({"geometry1": [Point(0, 0)]})
        with ps.option_context("compute.ops_on_diff_frames", True):
            df.set_geometry("geometry1", crs="EPSG:3857", inplace=True)
        assert df.crs == "EPSG:3857"
        assert df.geometry.crs == "EPSG:3857"

        with ps.option_context("compute.ops_on_diff_frames", True):
            df = GeoDataFrame(
                {"geometry1": [Point(0, 0)]}, geometry="geometry1", crs="EPSG:3857"
            )

        assert df.crs == "EPSG:3857"
        assert df.geometry.crs == "EPSG:3857"

        all_null = GeoSeries([None], name="shape", crs="EPSG:4326")
        with ps.option_context("compute.ops_on_diff_frames", True):
            df = GeoDataFrame({"value": [1]}).set_geometry(all_null)

        assert df.active_geometry_name == "shape"
        assert df.crs == "EPSG:4326"
        assert df.geometry.crs == "EPSG:4326"

        copied = df.copy()
        reconstructed = GeoDataFrame(df)
        assert copied.crs == "EPSG:4326"
        assert reconstructed.crs == "EPSG:4326"

        same_geometry = df.set_geometry("shape")
        assert same_geometry.crs == "EPSG:4326"

        with ps.option_context("compute.ops_on_diff_frames", True):
            switchable = GeoDataFrame({"other": [Point(0, 0)]}).set_geometry(all_null)

        switched = switchable.set_geometry("other")
        assert switched.crs is None
        assert switchable.crs == "EPSG:4326"
        assert switched.set_geometry("shape").crs == "EPSG:4326"

        switchable.set_geometry("other", inplace=True)
        assert switchable.crs is None
        switchable.set_geometry("shape", inplace=True)
        assert switchable.crs == "EPSG:4326"

        renamed = df.rename_geometry("renamed")
        assert renamed.crs == "EPSG:4326"
        assert renamed.active_geometry_name == "renamed"

        replacement = GeoSeries([None], name="shape", crs="EPSG:3857")
        with ps.option_context("compute.ops_on_diff_frames", True):
            df["shape"] = replacement
        assert df.crs == "EPSG:3857"

        property_replacement = GeoSeries([None], name="shape", crs="EPSG:26909")
        with ps.option_context("compute.ops_on_diff_frames", True):
            df.geometry = property_replacement
        assert df.crs == "EPSG:26909"

        first = GeoSeries([None], name="first", crs="EPSG:4326")
        second = GeoSeries([None], name="second", crs="EPSG:3857")
        with ps.option_context("compute.ops_on_diff_frames", True):
            multi_crs = GeoDataFrame({"value": [1]}).set_geometry(first)
            multi_crs["second"] = second
        assert multi_crs.set_geometry("second").crs == "EPSG:3857"
        assert multi_crs.set_geometry("second").set_geometry("first").crs == "EPSG:4326"

        with ps.option_context("compute.ops_on_diff_frames", True):
            independent = GeoDataFrame({"value": [1]}).set_geometry(all_null)
        all_null.set_crs(3857, inplace=True, allow_override=True)
        assert independent.crs == "EPSG:4326"

    def test_active_geometry_name(self):
        if parse_version(gpd.__version__) < parse_version("1.0.0"):
            return

        points1 = [Point(x, x) for x in range(3)]
        points2 = [Point(x + 5, x + 5) for x in range(3)]

        data = {"geometry1": points1, "geometry2": points2, "attribute": [1, 2, 3]}
        df = GeoDataFrame(data)

        df = df.set_geometry("geometry1")
        assert df.geometry.name == df.active_geometry_name == "geometry1"

        df.set_geometry("geometry2", inplace=True)
        assert df.geometry.name == df.active_geometry_name == "geometry2"

    def test_rename_geometry(self):
        points1 = [Point(x, x) for x in range(3)]
        points2 = [Point(x + 5, x + 5) for x in range(3)]

        data = {"geometry1": points1, "geometry2": points2, "attribute": [1, 2, 3]}
        df = GeoDataFrame(data)

        df = df.set_geometry("geometry1")
        assert df.geometry.name == "geometry1"

        df = df.rename_geometry("geometry3")
        assert df.geometry.name == "geometry3"

        # test inplace rename
        df.rename_geometry("geometry4", inplace=True)
        assert df.geometry.name == "geometry4"

    def test_area(self):
        # Create a GeoDataFrame with polygons to test area calculation
        from shapely.geometry import Polygon

        # Create polygons with known areas (1.0 and 4.0 square units)
        poly1 = Polygon([(0, 0), (1, 0), (1, 1), (0, 1)])  # 1 square unit
        poly2 = Polygon([(0, 0), (2, 0), (2, 2), (0, 2)])  # 4 square units

        data = {"geometry1": [poly1, poly2], "id": [1, 2], "value": ["a", "b"]}

        df = GeoDataFrame(data)
        df.set_geometry("geometry1", inplace=True)

        area_series = df.area

        assert isinstance(area_series, ps.Series)
        assert not isinstance(area_series, GeoSeries)

        # Check the actual area values
        area_values = area_series.to_list()
        assert len(area_series) == 2
        self.assert_almost_equal(area_values[0], 1.0)
        self.assert_almost_equal(area_values[1], 4.0)

    def test_buffer(self):
        point = Point(0, 0)
        square = Polygon([(0, 0), (1, 0), (1, 1), (0, 1)])

        data = {"geometry": [point, square], "id": [1, 2], "value": ["a", "b"]}
        df = GeoDataFrame(data)

        result = df.buffer(0.5)

        assert type(result) is GeoSeries
        # Calculate areas to verify buffer was applied correctly
        # Point buffer with radius 0.5 should have area approximately π * 0.5² ≈ 0.785
        # Square buffer with radius 0.5 should expand the 1x1 square to 2x2 square with rounded corners

        # Check that square buffer area is greater than original (1.0)
        assert result.area[1] > 1.0

    def test_to_parquet(self):
        pass

    def test_from_arrow(self):
        if parse_version(gpd.__version__) < parse_version("1.0.0"):
            return

        import pyarrow as pa

        table = pa.table({"a": [0, 1, 2], "b": [0.1, 0.2, 0.3]})
        with pytest.raises(ValueError, match="No geometry column found"):
            GeoDataFrame.from_arrow(table)

        gdf = gpd.GeoDataFrame(
            {
                "col": [1, 2, 3, 4],
                "geometry": [
                    LineString([(0, 0), (1, 1)]),
                    box(0, 0, 10, 10),
                    Polygon([(0, 0), (1, 0), (1, 1), (0, 1)]),
                    Point(1, 1),
                ],
            }
        )

        result = GeoDataFrame.from_arrow(gdf.to_arrow())
        self.check_sgpd_df_equals_gpd_df(result, gdf)

        if parse_version(gpd.__version__) >= parse_version("1.1.0"):
            result = GeoDataFrame.from_arrow(
                gdf.to_arrow(), to_pandas_kwargs={"use_threads": False}
            )
            self.check_sgpd_df_equals_gpd_df(result, gdf)
        else:
            with pytest.raises(
                NotImplementedError,
                match="to_pandas_kwargs requires GeoPandas >= 1.1",
            ):
                GeoDataFrame.from_arrow(
                    gdf.to_arrow(), to_pandas_kwargs={"use_threads": False}
                )

        gdf = gpd.GeoDataFrame(
            {
                "col": ["a", "b", "c", "d"],
                "geometry": [
                    Point(1, 1),
                    Polygon(),
                    LineString([(0, 0), (1, 1)]),
                    None,
                ],
            }
        )

        result = GeoDataFrame.from_arrow(gdf.to_arrow())

        self.check_sgpd_df_equals_gpd_df(result, gdf)

    def test_to_json(self):
        import json

        d = {"col1": ["name1", "name2"], "geometry": [Point(1, 2), Point(2, 1)]}

        # Currently, adding the crs information later requires us to join across partitions
        with ps.option_context("compute.ops_on_diff_frames", True):
            gdf = GeoDataFrame(d, crs="EPSG:3857")

        result = gdf.to_json()

        obj = json.loads(result)
        assert obj["type"] == "FeatureCollection"
        assert obj["features"][0]["geometry"]["type"] == "Point"
        assert obj["features"][0]["geometry"]["coordinates"] == [1.0, 2.0]
        assert obj["features"][1]["geometry"]["type"] == "Point"
        assert obj["features"][1]["geometry"]["coordinates"] == [2.0, 1.0]
        assert obj["crs"]["type"] == "name"
        assert obj["crs"]["properties"]["name"] == "urn:ogc:def:crs:EPSG::3857"

        expected = (
            '{"type": "FeatureCollection", "features": [{"id": "0", "type": "Feature", \
"properties": {"col1": "name1"}, "geometry": {"type": "Point", "coordinates": [1.0,\
 2.0]}}, {"id": "1", "type": "Feature", "properties": {"col1": "name2"}, "geometry"\
: {"type": "Point", "coordinates": [2.0, 1.0]}}], "crs": {"type": "name", "properti\
es": {"name": "urn:ogc:def:crs:EPSG::3857"}}}'
        )
        assert result == expected, f"Expected {expected}, but got {result}"

    def test_to_arrow(self):
        if parse_version(gpd.__version__) < parse_version("1.0.0"):
            return

        import pyarrow as pa
        from geopandas.testing import assert_geodataframe_equal

        data = {"col1": ["name1", "name2"], "geometry": [Point(1, 2), Point(2, 1)]}

        # Ensure index is not preserved for index=False
        sgpd_df = GeoDataFrame(data, index=pd.Index([1, 2]))
        result = pa.table(sgpd_df.to_arrow(index=False))

        expected = gpd.GeoDataFrame(data)

        # Ensure we can read it from using geopandas
        gpd_df = gpd.GeoDataFrame.from_arrow(result)
        assert_geodataframe_equal(gpd_df, expected)

        # Ensure we can read it using sedona geopandas
        sgpd_df = GeoDataFrame.from_arrow(result)
        self.check_sgpd_df_equals_gpd_df(sgpd_df, expected)

        # Ensure index is preserved for index=True
        sgpd_df = GeoDataFrame(data, index=pd.Index([1, 2]))
        result = pa.table(sgpd_df.to_arrow(index=True))

        expected = gpd.GeoDataFrame(data, pd.Index([1, 2]))

        gpd_df = gpd.GeoDataFrame.from_arrow(result)
        assert_geodataframe_equal(gpd_df, expected)

    def test_local_construction_no_spark_job_for_crs_discovery(self):
        """Accessing .crs on a locally constructed GeoDataFrame with no CRS
        metadata should not launch any Spark jobs - it should read metadata
        directly without SRID inference."""
        gdf = sgpd.GeoDataFrame(
            {"shape": [Point(0, 0), Point(1, 1)], "value": [1, 2]},
            geometry="shape",
        )

        job_group = "test_local_construction_no_spark_job_for_crs_discovery"
        self.sc.setJobGroup(job_group, "crs access should not trigger a job")
        try:
            crs_value = gdf.crs
            job_ids = self.sc.statusTracker().getJobIdsForGroup(job_group)
        finally:
            self.sc.setJobGroup(None, None)

        assert crs_value is None
        assert len(job_ids) == 0

        has_metadata, value = read_crs_metadata(gdf.geometry._internal.data_fields[0])
        assert has_metadata is True
        assert value is None

    def test_local_construction_no_python_plan_for_crs_access(self):
        """The optimized plan behind a locally constructed GeoDataFrame's
        geometry column must not contain a Python UDF/eval node stemming
        from a distributed SRID lookup for CRS discovery."""
        gdf = sgpd.GeoDataFrame(
            {"shape": [Point(0, 0), Point(1, 1)], "value": [1, 2]},
            geometry="shape",
        )

        assert gdf.crs is None

        plan = (
            gdf._internal.spark_frame._jdf.queryExecution().optimizedPlan().toString()
        )
        assert "BatchEvalPython" not in plan
        assert "ArrowEvalPython" not in plan
        assert "PythonUDF" not in plan

        has_metadata, value = read_crs_metadata(gdf.geometry._internal.data_fields[0])
        assert has_metadata is True
        assert value is None


# -----------------------------------------------------------------------------
# # Utils
# -----------------------------------------------------------------------------


def check_geodataframe(df):
    assert isinstance(df, GeoDataFrame)
