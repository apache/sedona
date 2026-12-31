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

import sys
import operator
import typing
import warnings
from typing import Any, Union, Literal, List

import numpy as np
import geopandas as gpd
from geopandas.array import GeometryArray
import sedona.spark.geopandas as sgpd
import pandas as pd
import pyspark.pandas as pspd
import pyspark
from pyproj import CRS
from pyspark.pandas import Series as PandasOnSparkSeries
from pyspark.pandas.frame import DataFrame as PandasOnSparkDataFrame
from pyspark.pandas.internal import InternalField, InternalFrame
from pyspark.pandas.series import first_series
from pyspark.pandas.utils import same_anchor, scol_for, verify_temp_column_name
from pyspark.sql.types import (
    ArrayType,
    BooleanType,
    DataType,
    DateType,
    DecimalType,
    DoubleType,
    FloatType,
    IntegralType,
    LongType,
    NumericType,
    NullType,
    StructField,
    StructType,
    TimestampType,
)
from sedona.spark.sql.types import (
    GeometryType,
    geometry_type,
    is_geometry_type,
    USES_NATIVE_SPATIAL_TYPES,
)
from sedona.spark.sql.functions import sedona_vectorized_udf, SedonaUDFType

from sedona.spark.sql import st_aggregates as sta
from sedona.spark.sql import st_constructors as stc
from sedona.spark.sql import st_functions as stf
from sedona.spark.sql import st_predicates as stp
from sedona.spark.sql._function_names import call_sedona_function_by_name

from pyspark.sql import Column as PySparkColumn
from pyspark.sql import functions as F


import shapely
from shapely.geometry.base import BaseGeometry

from sedona.spark.geopandas._geometry import geometry_srid, geometry_wkb
from sedona.spark.geopandas._crs import (
    NO_CRS_OVERRIDE,
    read_crs_metadata,
    warn_crs_mismatch,
    with_crs_metadata,
)
from sedona.spark.geopandas._explode import expand_geometry_column
from sedona.spark.geopandas._typing import Label
from sedona.spark.geopandas.base import GeoFrame
from sedona.spark.geopandas.geodataframe import GeoDataFrame
from sedona.spark.geopandas.sindex import SpatialIndex
from packaging.version import parse as parse_version

from pyspark.pandas.internal import (
    NATURAL_ORDER_COLUMN_NAME,
    SPARK_DEFAULT_SERIES_NAME,  # '0'
)

# ============================================================================
# IMPLEMENTATION STATUS TRACKING
# ============================================================================

IMPLEMENTATION_PRIORITY = {
    "HIGH": [
        "contains",
        "contains_properly",
        "convex_hull",
        "explode",
        "clip",
        "clip_by_rect",
        "from_shapely",
        "count_coordinates",
        "count_geometries",
        "is_ring",
        "is_closed",
        "reverse",
    ],
    "MEDIUM": [
        "force_2d",
        "force_3d",
        "transform",
        "segmentize",
        "line_merge",
        "unary_union",
        "union_all",
        "to_json",
        "from_file",
        "count_interior_rings",
    ],
    "LOW": [
        "delaunay_triangles",
        "voronoi_polygons",
        "minimum_bounding_circle",
        "representative_point",
        "extract_unique_points",
        "from_arrow",
        "to_arrow",
    ],
}


def _normalize_numeric_scalar(value, error_message: str) -> float:
    """Normalize an operation-wide numeric parameter to a Python float."""
    if (
        value is None
        or isinstance(value, (str, bytes, bytearray))
        or not np.isscalar(value)
    ):
        raise TypeError(error_message)
    try:
        return float(value)
    except (TypeError, ValueError, OverflowError) as exc:
        raise TypeError(error_message) from exc


def _is_dwithin_numeric_scalar(value) -> bool:
    """Return whether Shapely treats a distance value as a numeric scalar."""
    if isinstance(value, np.ndarray):
        return value.ndim == 0 and value.dtype.kind in "biuf"
    return isinstance(
        value,
        (bool, int, float, np.bool_, np.integer, np.floating),
    )


def _normalize_dwithin_numeric_scalar(value) -> float:
    """Normalize one dwithin threshold to the SQL engine's double type."""
    if not _is_dwithin_numeric_scalar(value):
        raise TypeError(
            "'distance' must be a numeric scalar or a one-dimensional "
            "numeric array-like"
        )
    try:
        return float(value)
    except (TypeError, ValueError, OverflowError) as exc:
        raise TypeError(
            "'distance' must be a numeric scalar or a one-dimensional "
            "numeric array-like"
        ) from exc


def _normalize_dwithin_distance_sequence(distance) -> List[float]:
    """Materialize and validate a local one-dimensional distance sequence."""
    if isinstance(distance, np.ndarray) and distance.ndim != 1:
        raise ValueError("'distance' must be one-dimensional")
    if isinstance(distance, (dict, set, frozenset)):
        raise TypeError("'distance' must be an ordered numeric array-like")
    try:
        values = list(distance)
    except TypeError as exc:
        raise TypeError(
            "'distance' must be a numeric scalar or a one-dimensional "
            "numeric array-like"
        ) from exc

    return [_normalize_dwithin_numeric_scalar(value) for value in values]


def _normalize_circle_tolerance_scalar(value, error_message: str) -> float:
    """Normalize the scalar types accepted by Shapely's tolerance ufunc."""
    if not isinstance(
        value,
        (bool, int, float, np.bool_, np.integer, np.floating),
    ):
        raise TypeError(error_message)
    return float(value)


def _normalize_affine_scalar(value, error_message: str) -> float:
    """Normalize an operation-wide affine parameter to a Python float."""
    return _normalize_numeric_scalar(value, error_message)


def _normalize_sample_size_scalar(size) -> int:
    """Normalize one sample size without accepting boolean values."""
    if isinstance(size, (bool, np.bool_)):
        raise TypeError(
            f"expected a sequence of integers or a single integer, got {size!r}"
        )
    try:
        size = operator.index(size)
    except TypeError as exc:
        raise TypeError(
            f"expected a sequence of integers or a single integer, got {size!r}"
        ) from exc
    if size < 0:
        raise ValueError("negative dimensions are not allowed")
    if size > 2_147_483_647:
        raise ValueError("sample size must be at most 2147483647")
    return size


def _normalize_sample_seed(rng) -> int:
    """Map a NumPy-compatible RNG argument to Sedona's positive seed range."""
    generator = np.random.default_rng(rng)
    return int(generator.integers(1, 2_147_483_647))


def _attach_ordered_sequence_column(
    sdf,
    order_column: PySparkColumn,
    sequence_column: str,
):
    """Attach dense positions without a single-partition window over all rows."""
    # Use pandas-on-Spark's native implementation so it owns the child
    # materialization lifecycle and avoids duplicate evaluation.
    return InternalFrame.attach_distributed_sequence_column(
        sdf.orderBy(order_column),
        sequence_column,
    )


def _fillna_index_columns_equal(
    left: PySparkColumn,
    right: PySparkColumn,
    left_type: DataType,
    right_type: DataType,
    positional: bool,
) -> PySparkColumn:
    """Compare index keys without Spark's unrelated-type coercions."""
    floating_types = (FloatType, DoubleType)
    decimal_floating = (
        isinstance(left_type, DecimalType) and isinstance(right_type, floating_types)
    ) or (isinstance(left_type, floating_types) and isinstance(right_type, DecimalType))
    both_numeric = (
        isinstance(left_type, NumericType)
        and isinstance(right_type, NumericType)
        and not decimal_floating
    )
    temporal_types = (DateType, TimestampType)
    both_temporal = isinstance(left_type, temporal_types) and isinstance(
        right_type, temporal_types
    )
    boolean_numeric = (
        isinstance(left_type, BooleanType) and isinstance(right_type, NumericType)
    ) or (isinstance(left_type, NumericType) and isinstance(right_type, BooleanType))
    # Spark's Decimal/float coercion can equate values that pandas keeps
    # distinct, such as Decimal("0.1") and binary 0.1. Exact cross-type
    # comparison is not available as a simple Catalyst expression, so keep
    # those key families distinct.
    #
    # pandas treats boolean/numeric axes as equal positionally, but does not
    # label-reindex between those types when their order differs.
    if (
        left_type == right_type
        or both_numeric
        or both_temporal
        or (positional and boolean_numeric)
    ):
        return left.eqNullSafe(right)
    # Missing labels can make otherwise incompatible axes positionally equal,
    # but pandas does not label-reindex between those index families.
    if positional:
        return left.isNull() & right.isNull()
    return F.lit(False)


def _fillna_index_dtypes_can_equal(
    left_dtype: Any,
    right_dtype: Any,
    left_type: DataType,
    right_type: DataType,
) -> bool:
    """Whether pandas can consider two index dtypes positionally equal."""
    if left_dtype == right_dtype:
        return True

    temporal_types = (DateType, TimestampType)
    if isinstance(left_type, temporal_types) and isinstance(right_type, temporal_types):
        return True

    # NumPy-backed indexes use value equality across dtypes, including object-
    # backed values such as Decimal. Pandas extension dtypes only compare equal
    # when the dtypes themselves match, which the first branch handles.
    return isinstance(left_dtype, np.dtype) and isinstance(right_dtype, np.dtype)


def _dwithin_expression(
    left: PySparkColumn,
    right: PySparkColumn,
    distance: PySparkColumn,
    invalid_distance_shape: PySparkColumn = None,
) -> PySparkColumn:
    """Build a null-safe native dwithin expression."""
    geometry_is_missing_or_empty = (
        left.isNull()
        | right.isNull()
        | F.coalesce(stf.ST_IsEmpty(left), F.lit(False))
        | F.coalesce(stf.ST_IsEmpty(right), F.lit(False))
    )
    result = F.when(geometry_is_missing_or_empty, F.lit(False)).otherwise(
        F.coalesce(stp.ST_DWithin(left, right, distance), F.lit(False))
    )
    if invalid_distance_shape is not None:
        result = F.when(
            invalid_distance_shape,
            F.raise_error(
                F.lit(
                    "The distance array must contain one value per geometry "
                    "after alignment."
                )
            ).cast("boolean"),
        ).otherwise(result)
    return result


def _sample_points_expression(
    geometry: PySparkColumn,
    size: PySparkColumn,
    seed: PySparkColumn,
    fallback_srid: int,
) -> PySparkColumn:
    """Build native expressions for uniform polygon and line sampling."""
    size = size.cast("long")
    output_srid = F.coalesce(stf.ST_SRID(geometry), F.lit(fallback_srid))
    empty_multipoint = stc.ST_GeomFromWKT(F.lit("MULTIPOINT EMPTY"), output_srid)
    geometry_type = stf.ST_GeometryType(geometry)
    is_polygonal = geometry_type.isin("ST_Polygon", "ST_MultiPolygon")
    is_linear = geometry_type.isin("ST_LineString", "ST_MultiLineString")

    polygon_samples = stf.ST_GeneratePoints(
        geometry, size.cast("int"), seed.cast("int")
    )

    # Spark's stable hash supplies one uniformly distributed fraction per
    # ordinal without evaluating Python code on geometry rows.
    ordinals = F.sequence(F.lit(0), size.cast("int") - F.lit(1))
    line_samples = F.transform(
        ordinals,
        lambda ordinal: stf.ST_LineInterpolatePoint(
            geometry,
            F.pmod(
                F.xxhash64(seed.cast("long"), ordinal.cast("long")),
                F.lit(9_007_199_254_740_992),
            ).cast("double")
            / F.lit(9_007_199_254_740_992.0),
        ),
    )
    collected_line_samples = stf.ST_Collect(line_samples)

    sampled = (
        F.when(geometry.isNull() | stf.ST_IsEmpty(geometry), empty_multipoint)
        .when(~(is_polygonal | is_linear), empty_multipoint)
        .when(size == 0, empty_multipoint)
        .when(is_polygonal, polygon_samples)
        .otherwise(collected_line_samples)
    )

    return (
        F.when(
            size.isNull(),
            F.raise_error(F.lit("sample size values must be integers")),
        )
        .when(
            size < 0,
            F.raise_error(F.lit("negative dimensions are not allowed")),
        )
        .when(
            size > 2_147_483_647,
            F.raise_error(F.lit("sample size must be at most 2147483647")),
        )
        .otherwise(sampled)
    )


def _maximum_inscribed_circle_expression(
    geometry: PySparkColumn,
    tolerance: typing.Optional[PySparkColumn],
) -> PySparkColumn:
    """Build GeoPandas-compatible maximum-inscribed-circle expressions."""
    geometry_type = stf.ST_GeometryType(geometry)
    is_polygonal = geometry_type.isin("ST_Polygon", "ST_MultiPolygon")
    # Derive a typed NULL from the input so CASE branches retain GeometryType.
    null_geometry = F.when(F.lit(False), geometry)

    circle = (
        stf.ST_MaximumInscribedCircle(geometry)
        if tolerance is None
        else stf.ST_MaximumInscribedCircle(geometry, tolerance)
    )
    # Extracting center and nearest directly from the same struct expression
    # duplicates this expensive CodegenFallback operation. Bind the struct as
    # a one-element array value so the circle search runs once per row.
    radius_line = F.transform(
        F.array(circle),
        lambda result: stf.ST_MakeLine(
            result.getField("center"),
            result.getField("nearest"),
        ),
    ).getItem(0)

    result = F.when(geometry.isNull(), null_geometry)
    if tolerance is not None:
        result = result.when(
            tolerance.isNull() | F.isnan(tolerance),
            null_geometry,
        ).when(
            tolerance < 0,
            F.raise_error(F.lit("'tolerance' should be positive")),
        )

    return (
        result.when(
            ~is_polygonal,
            F.raise_error(F.lit("Input geometry must be a Polygon or MultiPolygon")),
        )
        .when(
            stf.ST_IsEmpty(geometry),
            F.raise_error(F.lit("Empty input geometry is not supported")),
        )
        .otherwise(radius_line)
    )


def _interpret_origin(geometry: PySparkColumn, origin, with_z: bool):
    """Resolve a local affinity origin to distributed coordinate columns."""
    if isinstance(origin, str):
        if origin == "center":
            origin_geometry = stf.ST_Centroid(stf.ST_Envelope(geometry))
        elif origin == "centroid":
            origin_geometry = stf.ST_Centroid(geometry)
        else:
            raise ValueError(
                "origin must be 'center', 'centroid', a Point, or a "
                f"two- or three-element tuple, got {origin!r}"
            )
        origin_columns = (
            stf.ST_X(origin_geometry),
            stf.ST_Y(origin_geometry),
            F.lit(0.0),
        )
    elif isinstance(origin, tuple):
        if len(origin) not in (2, 3):
            raise ValueError("'origin' tuple must contain two or three coordinates")
        coordinates = [
            _normalize_affine_scalar(
                coordinate,
                "'origin' tuple must contain only numeric coordinates",
            )
            for coordinate in origin
        ]
        if len(coordinates) == 2:
            coordinates.append(0.0)
        origin_columns = tuple(F.lit(value) for value in coordinates)
    elif isinstance(origin, shapely.geometry.Point):
        if origin.is_empty:
            raise ValueError("'origin' Point must be a non-empty 2D or 3D Point")
        coordinates = tuple(origin.coords[0])
        if len(coordinates) not in (2, 3) or (
            len(coordinates) == 3 and not origin.has_z
        ):
            raise ValueError("'origin' Point must be a non-empty 2D or 3D Point")
        if len(coordinates) == 2:
            coordinates += (0.0,)
        origin_columns = tuple(F.lit(float(value)) for value in coordinates)
    else:
        raise TypeError(
            "origin must be 'center', 'centroid', a Point, or a "
            "two- or three-element tuple"
        )

    return origin_columns if with_z else origin_columns[:2]


def _not_implemented_error(method_name: str, additional_info: str = "") -> str:
    """
    Generate a standardized NotImplementedError message.

    Parameters
    ----------
    method_name : str
        The name of the method that is not implemented.
    additional_info : str, optional
        Additional information about the method or workarounds.

    Returns
    -------
    str
        Formatted error message.
    """
    base_message = (
        f"GeoSeries.{method_name}() is not implemented yet.\n"
        f"This method will be added in a future release."
    )

    if additional_info:
        base_message += f"\n\n{additional_info}"

    workaround = (
        "\n\nTemporary workaround - use GeoPandas:\n"
        "  gpd_series = sedona_series.to_geopandas()\n"
        f"  result = gpd_series.{method_name}(...)\n"
        "  # Note: This will collect all data to the driver."
    )

    return base_message + workaround


def _right_with_left_srid() -> PySparkColumn:
    """The right geometry of a row-wise operation, given the left one's SRID.

    GeoPandas evaluates the coordinates as they are, whatever the two CRSs, and
    Sedona's overlay functions take no mixed SRIDs.
    """
    return stf.ST_SetSRID(F.col("R"), stf.ST_SRID(F.col("L")))


def _geometry_literal(value):
    """Construct scalar geometry with Spark's public native WKB contract."""
    if USES_NATIVE_SPATIAL_TYPES:
        from sedona.spark.sql.types import to_spark_geometry

        value = to_spark_geometry(value)
        wkb = None if value is None else bytes(value.wkb)
        geometry = stc.ST_GeomFromWKB(F.lit(wkb).cast("binary"))
        if value is not None and value.srid != 0:
            geometry = stf.ST_SetSRID(geometry, value.srid)
        return geometry.cast(geometry_type())
    return stc.ST_GeomFromWKB(
        F.lit(None if value is None else value.wkb).cast("binary")
    )


class GeoSeries(GeoFrame, pspd.Series):
    """
    A pandas-on-Spark Series for geometric/spatial operations.

    GeoSeries extends pyspark.pandas.Series to provide spatial operations
    using Apache Sedona's spatial functions. It maintains compatibility
    with GeoPandas GeoSeries while operating on distributed datasets.

    Parameters
    ----------
    data : array-like, Iterable, dict, or scalar value
        Contains the data for the GeoSeries. Can be geometries, WKB bytes,
        or other GeoSeries/GeoDataFrame objects.
    index : array-like or Index (1d), optional
        Values must be hashable and have the same length as `data`.
    crs : pyproj.CRS, optional
        Coordinate Reference System for the geometries.
    dtype : dtype, optional
        Data type for the GeoSeries.
    name : str, optional
        Name of the GeoSeries.
    copy : bool, default False
        Whether to copy the input data.
    **kwargs
        Accepted for compatibility with GeoPandas and ignored.

    Examples
    --------
    >>> from shapely.geometry import Point, Polygon
    >>> from sedona.spark.geopandas import GeoSeries
    >>>
    >>> # Create from geometries
    >>> s = GeoSeries([Point(0, 0), Point(1, 1)], crs='EPSG:4326')
    >>> s
    0    POINT (0 0)
    1    POINT (1 1)
    dtype: geometry
    >>>
    >>> # Spatial operations
    >>> s.buffer(0.1).area
    0    0.031416
    1    0.031416
    dtype: float64
    >>>
    >>> # CRS operations
    >>> s_utm = s.to_crs('EPSG:32633')
    >>> s_utm.crs
    <Projected CRS: EPSG:32633>
    Name: WGS 84 / UTM zone 33N
    ...

    Notes
    -----
    This implementation differs from GeoPandas in several ways:
    - Uses Spark for distributed processing
    - Geometries are stored in WKB (Well-Known Binary) format internally
    - Some methods may have different performance characteristics
    - Not all GeoPandas methods are implemented yet (see Sedona GeoPandas docs).

    Performance Considerations:
    - Operations are distributed across Spark cluster
    - Avoid calling .to_geopandas() on large datasets
    - Use .sample() for testing with large datasets

    See Also
    --------
    geopandas.GeoSeries : The GeoPandas equivalent
    sedona.spark.geopandas.GeoDataFrame : DataFrame with geometry column
    """

    @property
    def iloc(self):
        if USES_NATIVE_SPATIAL_TYPES:
            from sedona.spark.geopandas._native import NativeGeometryILoc

            return NativeGeometryILoc(self)
        return super().iloc

    def _to_internal_pandas(self):
        if USES_NATIVE_SPATIAL_TYPES:
            from sedona.spark.geopandas._native import to_pandas

            return to_pandas(self._internal).iloc[:, 0].rename(self.name)
        return super()._to_internal_pandas()

    def count(self, axis=None, numeric_only=False):
        if USES_NATIVE_SPATIAL_TYPES:
            # The boolean projection retains Series axis/argument validation.
            return self._query_geometry_column(
                F.when(self.spark.column.isNotNull(), F.lit(True)), returns_geom=False
            ).count(axis=axis, numeric_only=numeric_only)
        return super().count(axis=axis, numeric_only=numeric_only)

    def __getitem__(self, key: Any) -> Any:
        return pspd.Series.__getitem__(self, key)

    def __init__(
        self,
        data=None,
        index=None,
        dtype=None,
        name=None,
        copy=False,
        fastpath=False,
        crs=None,
        **kwargs,
    ):
        """
        Initialize a GeoSeries object.

        Parameters
        ----------
        data : array-like, GeoDataFrame, GeoSeries, or pandas Series
            The input data for the GeoSeries.
        index : array-like, optional
            The index for the GeoSeries.
        crs : pyproj.CRS, optional
            Coordinate Reference System for the GeoSeries.
        dtype : dtype, optional
            Data type for the GeoSeries.
        name : str, optional
            Name of the GeoSeries.
        copy : bool, default False
            Whether to copy the input data.
        fastpath : bool, default False
            Internal parameter for fast initialization.

        Examples
        --------
        >>> from shapely.geometry import Point
        >>> import geopandas as gpd
        >>> import pandas as pd
        >>> from sedona.spark.geopandas import GeoSeries

        # Example 1: Initialize with GeoDataFrame
        >>> gdf = gpd.GeoDataFrame({'geometry': [Point(1, 1), Point(2, 2)]})
        >>> gs = GeoSeries(data=gdf)
        >>> print(gs)
        0    POINT (1 1)
        1    POINT (2 2)
        Name: geometry, dtype: geometry

        # Example 2: Initialize with GeoSeries
        >>> gseries = gpd.GeoSeries([Point(1, 1), Point(2, 2)])
        >>> gs = GeoSeries(data=gseries)
        >>> print(gs)
        0    POINT (1 1)
        1    POINT (2 2)
        dtype: geometry

        # Example 3: Initialize with pandas Series
        >>> pseries = pd.Series([Point(1, 1), Point(2, 2)])
        >>> gs = GeoSeries(data=pseries)
        >>> print(gs)
        0    POINT (1 1)
        1    POINT (2 2)
        dtype: geometry
        """
        assert data is not None
        if crs is None:
            if isinstance(data, gpd.GeoSeries):
                crs = data.crs
            elif isinstance(data, GeometryArray):
                crs = data.crs
            elif isinstance(data, pd.Series) and isinstance(
                getattr(data, "array", None), GeometryArray
            ):
                crs = data.array.crs

        # Locally owned data (a Python list, WKT/WKB, a plain pandas Series, a
        # bare geopandas.GeoSeries, ...) is distinct from wrapping an existing
        # Sedona-managed or raw distributed structure: only in the former case
        # do we know, right now, whether a CRS is set, so only there do we
        # need to record an authoritative "no CRS" state below when the user
        # didn't pass one. Wrapping an existing structure just inherits
        # whatever CRS state (known, known-absent, or unknown) it already had.
        is_locally_owned = not isinstance(
            data, (GeoDataFrame, GeoSeries, PandasOnSparkSeries, PandasOnSparkDataFrame)
        )

        self._anchor: GeoDataFrame
        self._col_label: Label
        self._sindex: SpatialIndex = None

        if isinstance(
            data, (GeoDataFrame, GeoSeries, PandasOnSparkSeries, PandasOnSparkDataFrame)
        ):
            assert dtype is None
            assert name is None
            assert not copy
            assert not fastpath

            # We don't check CRS validity to keep the operation lazy.
            # Keep the original code for now.
            # data_crs = None
            # if hasattr(data, "crs"):
            #     data_crs = data.crs
            # if data_crs is not None and crs is not None and data_crs != crs:
            #     raise ValueError(
            #         "CRS mismatch between CRS of the passed geometries "
            #         "and 'crs'. Use 'GeoSeries.set_crs(crs, "
            #         "allow_override=True)' to overwrite CRS or "
            #         "'GeoSeries.to_crs(crs)' to reproject geometries. "
            #     )

            # PySpark Pandas' ps.Series.__init__() does not support construction from a
            # ps.Series input. For now, we manually implement the logic.

            index = data._col_label if index is None else index
            ps_df = pspd.DataFrame(data._anchor)

            super().__init__(
                data=ps_df,
                index=index,
                dtype=dtype,
                name=name,
                copy=copy,
                **({} if USES_NATIVE_SPATIAL_TYPES else {"fastpath": fastpath}),
            )
        else:
            if isinstance(data, pd.Series):
                assert index is None
                assert dtype is None
                assert name is None
                assert not copy
                assert not fastpath
                pd_series = data
            else:
                pd_series = pd.Series(
                    data=data,
                    index=index,
                    dtype=dtype,
                    name=name,
                    copy=copy,
                    fastpath=fastpath,
                )

            pd_series = pd_series.astype(object)

            if USES_NATIVE_SPATIAL_TYPES:
                from sedona.spark.geopandas._native import from_pandas

                ps_series = first_series(from_pandas(pd_series.to_frame(), {0: crs}))
                if pd_series.name is None:
                    ps_series = ps_series.rename(None)
                super().__init__(data=ps_series._anchor, index=ps_series._col_label)
            elif (
                not pd_series.empty
                and pd_series.isna().iloc[0]
                and any(isinstance(value, BaseGeometry) for value in pd_series)
            ):
                # Spark 3.5 infers object UDTs from the first value. WKB lets
                # leading missing values retain geometry type without reordering.
                wkb_series = (
                    gpd.GeoSeries(pd_series.where(pd_series.notna(), None))
                    .to_wkb(include_srid=True)
                    .rename(pd_series.name)
                )
                ps_series = pspd.Series(wkb_series).spark.transform(stc.ST_GeomFromWKB)
                super().__init__(data=ps_series._anchor, index=ps_series._col_label)
            else:
                super().__init__(data=pd_series)

        # Ensure we're storing geometry types.
        if (
            not is_geometry_type(self.spark.data_type)
            and self.spark.data_type != NullType()
        ):
            raise TypeError(
                "Non geometry data passed to GeoSeries constructor, "
                f"received data of dtype '{self.spark.data_type.typeName()}'"
            )

        if crs is not None:
            self.set_crs(crs, inplace=True, allow_override=True)
        elif is_locally_owned:
            self._record_no_crs_metadata(inplace=True)

    def _record_no_crs_metadata(self, inplace: bool = False) -> "GeoSeries":
        """Record authoritative "no CRS" metadata without touching geometry bytes.

        Unlike ``set_crs``, this never calls ``ST_SetSRID``, so any SRID
        already embedded in the geometry (e.g. from WKB/EWKB input) survives
        untouched even though the public ``.crs`` becomes authoritatively
        ``None`` instead of falling back to a distributed SRID lookup.
        """
        result = self._query_geometry_column(
            self.spark.column,
            keep_name=True,
            crs_override=None,
        )
        if inplace:
            self._update_inplace(result, invalidate_sindex=False)
            return self
        return result

    def _is_empty(self) -> bool:
        """Check if this GeoSeries has no rows without triggering a full Spark scan."""
        return not self._internal.spark_frame.take(1)

    # ============================================================================
    # COORDINATE REFERENCE SYSTEM (CRS) OPERATIONS
    # ============================================================================

    @property
    def crs(self) -> Union["CRS", None]:
        """The Coordinate Reference System (CRS) as a ``pyproj.CRS`` object.

        Returns None if the CRS is not set, and to set the value it
        :getter: Returns a ``pyproj.CRS`` or None. When setting, the value
        can be anything accepted by
        :meth:`pyproj.CRS.from_user_input() <pyproj.crs.CRS.from_user_input>`,
        such as an authority string (eg "EPSG:4326") or a WKT string.

        Note: This assumes all records in the GeoSeries are assumed to have the same CRS.

        Examples
        --------
        >>> from shapely.geometry import Point
        >>> from sedona.spark.geopandas import GeoSeries
        >>> s = GeoSeries([Point(1, 1), Point(2, 2)], crs='EPSG:4326')
        >>> s.crs  # doctest: +SKIP
        <Geographic 2D CRS: EPSG:4326>
        Name: WGS 84
        Axis Info [ellipsoidal]:
        - Lat[north]: Geodetic latitude (degree)
        - Lon[east]: Geodetic longitude (degree)
        Area of Use:
        - name: World
        - bounds: (-180.0, -90.0, 180.0, 90.0)
        Datum: World Geodetic System 1984
        - Ellipsoid: WGS 84
        - Prime Meridian: Greenwich

        See Also
        --------
        GeoSeries.set_crs : assign CRS
        GeoSeries.to_crs : re-project to another CRS
        """
        has_crs_metadata, metadata_crs = read_crs_metadata(
            self._internal.data_fields[0]
        )
        if has_crs_metadata:
            return metadata_crs

        # F.first is non-deterministic, but it doesn't matter because all non-null values should be the same.
        spark_col = geometry_srid(
            F.first(self.spark.column, ignorenulls=True), self.spark.data_type
        )

        # Set this to avoid error complaining that we don't have a groupby column.
        tmp_series = self._query_geometry_column(
            spark_col,
            returns_geom=False,
            is_aggr=True,
        )

        # All geometries should have the same SRID,
        # so we just take the SRID of the first non-null element.
        srid = tmp_series.item()
        # Turn np.nan to 0 to avoid error.
        srid = 0 if np.isnan(srid) else srid

        # Sedona returns 0 if SRID doesn't exist.
        return CRS.from_user_input(srid) if srid != 0 else None

    @crs.setter
    def crs(self, value: Union["CRS", None]):
        self.set_crs(value, inplace=True, allow_override=True)

    def set_crs(
        self,
        crs: Union[Any, None] = None,
        epsg: Union[int, None] = None,
        inplace: bool = False,
        allow_override: bool = False,
    ) -> "GeoSeries":
        """
        Set the Coordinate Reference System (CRS) of a ``GeoSeries``.

        Pass ``None`` to remove CRS from the ``GeoSeries``.

        Notes
        -----
        The underlying geometries are not transformed to this CRS. To
        transform the geometries to a new CRS, use the ``to_crs`` method.

        Parameters
        ----------
        crs : pyproj.CRS | None, optional
            The value can be anything accepted
            by :meth:`pyproj.CRS.from_user_input() <pyproj.crs.CRS.from_user_input>`,
            such as an authority string (eg "EPSG:4326") or a WKT string.
        epsg : int, optional if `crs` is specified
            EPSG code specifying the projection.
        inplace : bool, default False
            If True, the CRS of the GeoSeries will be changed in place
            (while still returning the result) instead of making a copy of
            the GeoSeries.
        allow_override : bool, default False
            If the GeoSeries already has a CRS, allow to replace the
            existing CRS, even when both are not equal. Validation uses column
            metadata when available. Without it, validation performs a
            distributed lookup of the first non-null geometry's SRID.

        Returns
        -------
        GeoSeries

        Examples
        --------
        >>> from sedona.spark.geopandas import GeoSeries
        >>> from shapely.geometry import Point
        >>> s = GeoSeries([Point(1, 1), Point(2, 2), Point(3, 3)])
        >>> s
        0    POINT (1 1)
        1    POINT (2 2)
        2    POINT (3 3)
        dtype: geometry

        Setting CRS to a GeoSeries without one:

        >>> s.crs is None
        True

        >>> s = s.set_crs('epsg:3857')
        >>> s.crs  # doctest: +SKIP
        <Projected CRS: EPSG:3857>
        Name: WGS 84 / Pseudo-Mercator
        Axis Info [cartesian]:
        - X[east]: Easting (metre)
        - Y[north]: Northing (metre)
        Area of Use:
        - name: World - 85°S to 85°N
        - bounds: (-180.0, -85.06, 180.0, 85.06)
        Coordinate Operation:
        - name: Popular Visualisation Pseudo-Mercator
        - method: Popular Visualisation Pseudo Mercator
        Datum: World Geodetic System 1984
        - Ellipsoid: WGS 84
        - Prime Meridian: Greenwich

        Overriding existing CRS:

        >>> s = s.set_crs(4326, allow_override=True)

        Without ``allow_override=True``, ``set_crs`` returns an error if you try to
        override CRS.

        See Also
        --------
        GeoSeries.to_crs : re-project to another CRS

        """
        if crs is not None:
            crs = CRS.from_user_input(crs)
        elif epsg is not None:
            crs = CRS.from_epsg(epsg)

        # Reading legacy CRS values without metadata may require eager evaluation.
        if not allow_override:
            curr_crs = self.crs

            if curr_crs is not None and not curr_crs == crs:
                raise ValueError(
                    "The GeoSeries already has a CRS which is not equal to the passed "
                    "CRS. Specify 'allow_override=True' to allow replacing the existing "
                    "CRS without doing any transformation. If you actually want to "
                    "transform the geometries, use 'GeoSeries.to_crs' instead."
                )

        # 0 indicates no SRID in Sedona.
        new_epsg = (crs.to_epsg() or 0) if crs is not None else 0

        source_geometry = self.spark.column
        if USES_NATIVE_SPATIAL_TYPES and isinstance(self.spark.data_type, NullType):
            source_geometry = source_geometry.cast(geometry_type())
        spark_col = stf.ST_SetSRID(source_geometry, new_epsg)
        if USES_NATIVE_SPATIAL_TYPES:
            # Keep per-value SRIDs without requiring PySpark's fixed-CRS mapper.
            spark_col = spark_col.cast(GeometryType("ANY"))
        result = self._query_geometry_column(
            spark_col,
            keep_name=True,
            crs_override=crs,
        )

        if inplace:
            self._update_inplace(result, invalidate_sindex=False)
            return self

        return result

    # ============================================================================
    # INTERNAL HELPER METHODS
    # ============================================================================

    def _query_geometry_column(
        self,
        spark_col: PySparkColumn,
        df: pyspark.sql.DataFrame = None,
        returns_geom: bool = True,
        is_aggr: bool = False,
        keep_name: bool = False,
        crs_override: Any = NO_CRS_OVERRIDE,
    ) -> Union["GeoSeries", pspd.Series]:
        """
        Helper method to query a single geometry column with a specified operation.

        Parameters
        ----------
        spark_col : str
            The query to apply to the geometry column.
        df : pyspark.sql.DataFrame
            The dataframe to query. If not provided, the internal dataframe will be used.
        returns_geom : bool, default True
            If True, the geometry column will be converted back to EWKB format.
        is_aggr : bool, default False
            If True, the query is an aggregation query.

        Returns
        -------
        GeoSeries
            A GeoSeries with the operation applied to the geometry column.
        """

        df = self._internal.spark_frame if df is None else df

        # Series names are arbitrary hashable Python objects (including
        # falsy ones like 0 or ""), while Spark aliases must be strings.
        # Keep the physical name fixed and carry the logical Series name in
        # the rebuilt InternalFrame below, mirroring `_result_preserving_index`.
        rename = SPARK_DEFAULT_SERIES_NAME

        result_field = None
        if returns_geom:
            result_field = self._internal.data_fields[0].copy(name=rename)
            if crs_override is not NO_CRS_OVERRIDE:
                result_field = with_crs_metadata(result_field, crs_override)
            col_expr = spark_col.alias(rename, metadata=result_field.metadata)
        else:
            col_expr = spark_col.alias(rename)

        exprs = [col_expr]

        index_spark_columns = []
        index_fields = []
        index_names = []
        if not is_aggr:
            # Preserve every index level available in the projected frame.
            # Some binary-operation helpers intentionally project only the
            # first level until they support full MultiIndex alignment.
            available_columns = set(df.columns)
            index_metadata = [
                (column_name, field, index_name)
                for column_name, field, index_name in zip(
                    self._internal.index_spark_column_names,
                    self._internal.index_fields,
                    self._internal.index_names,
                )
                if column_name in available_columns
            ]
            index_spark_columns = [
                scol_for(df, column_name) for column_name, _, _ in index_metadata
            ]
            index_fields = [field for _, field, _ in index_metadata]
            index_names = [index_name for _, _, index_name in index_metadata]
            sdf = df.select(
                col_expr,
                *index_spark_columns,
                scol_for(df, NATURAL_ORDER_COLUMN_NAME),
            )
        # Otherwise, if is_aggr, we don't select the index columns.
        else:
            sdf = df.select(*exprs)

        if result_field is not None:
            schema_field = sdf.schema[rename]
            result_field = result_field.copy(
                spark_type=schema_field.dataType,
                nullable=schema_field.nullable,
            )

        if USES_NATIVE_SPATIAL_TYPES:
            from sedona.spark.geopandas._native import internal_field
        else:
            internal_field = InternalField.from_struct_field

        result_column_label = self._column_label if keep_name else None
        internal = self._internal.copy(
            spark_frame=sdf,
            index_fields=index_fields,
            index_spark_columns=index_spark_columns,
            index_names=index_names if index_spark_columns else [None],
            column_labels=[result_column_label],
            data_spark_columns=[scol_for(sdf, rename)],
            data_fields=[
                result_field if returns_geom else internal_field(sdf.schema[rename])
            ],
            column_label_names=(
                self._internal.column_label_names if keep_name else [None]
            ),
        )
        ps_series = first_series(PandasOnSparkDataFrame(internal))

        if returns_geom:
            return GeoSeries(ps_series)
        if USES_NATIVE_SPATIAL_TYPES:
            from sedona.spark.geopandas._native import NativeScalarSeries

            return NativeScalarSeries(
                data=ps_series._anchor, index=ps_series._column_label
            )
        return ps_series

    def _expand_geometry_array(
        self,
        array_builder,
        ignore_index: bool,
        index_parts: bool,
        temp_prefix: str,
    ) -> InternalFrame:
        """Expand a geometry-array expression while preserving index metadata."""
        return expand_geometry_column(
            self._internal,
            geometry_position=0,
            array_builder=array_builder,
            ignore_index=ignore_index,
            index_parts=index_parts,
            temp_prefix=temp_prefix,
        )

    # ============================================================================
    # CONVERSION AND SERIALIZATION METHODS
    # ============================================================================

    def to_geopandas(self) -> gpd.GeoSeries:
        """
        Convert the GeoSeries to a GeoPandas GeoSeries.

        Returns
        -------
        geopandas.GeoSeries
            A GeoPandas GeoSeries.
        """
        from pyspark.pandas.utils import log_advice

        log_advice(
            "`to_geopandas` loads all data into the driver's memory. "
            "It should only be used if the resulting GeoPandas GeoSeries is expected to be small."
        )
        return self._to_geopandas()

    def _to_geopandas(self) -> gpd.GeoSeries:
        """
        Same as `to_geopandas()`, without issuing the advice log for internal usage.
        """
        if USES_NATIVE_SPATIAL_TYPES:
            from sedona.spark.geopandas._native import to_pandas

            pd_series = to_pandas(self._internal).iloc[:, 0].rename(self.name)
        else:
            pd_series = self._to_internal_pandas()
        return gpd.GeoSeries(
            pd_series.array,
            index=pd_series.index,
            name=pd_series.name,
            crs=self.crs,
        )

    def to_spark_pandas(self) -> pspd.Series:
        """
        Return the geometries as a plain pandas-on-Spark Series.

        Returns
        -------
        pyspark.pandas.Series
            A Series with the same index and geometry values, without the
            GeoSeries spatial methods.
        """
        if USES_NATIVE_SPATIAL_TYPES:
            from sedona.spark.geopandas._native import NativeScalarSeries

            return NativeScalarSeries(
                data=pspd.DataFrame(self._internal), index=self._column_label
            )
        return pspd.Series(pspd.DataFrame(self._psdf._internal))

    # ============================================================================
    # PROPERTIES AND ATTRIBUTES
    # ============================================================================

    @property
    def geometry(self) -> "GeoSeries":
        """
        The GeoSeries itself.

        Lets code written for the active geometry column of a ``GeoDataFrame``
        (``gdf.geometry``) also accept a ``GeoSeries``.

        Returns
        -------
        GeoSeries
        """
        return self

    @property
    def sindex(self) -> SpatialIndex:
        if self._sindex is None:
            self._sindex = SpatialIndex(self)
        return self._sindex

    @property
    def has_sindex(self):
        return self._sindex is not None

    def copy(self, deep=False):
        """Make a copy of this GeoSeries object.

        Parameters
        ----------
        deep : bool, default False
            If True, a deep copy of the data is made. Otherwise, a shallow
            copy is made.

        Returns
        -------
        GeoSeries
            A copy of this GeoSeries object.

        Examples
        --------
        >>> from shapely.geometry import Point
        >>> from sedona.spark.geopandas import GeoSeries
        >>> gs = GeoSeries([Point(1, 1), Point(2, 2)])
        >>> gs_copy = gs.copy()
        >>> print(gs_copy)
        0    POINT (1 1)
        1    POINT (2 2)
        dtype: geometry
        """
        if deep:
            return GeoSeries(pspd.Series.copy(self, deep=True))
        return self

    @property
    def area(self) -> pspd.Series:
        spark_col = stf.ST_Area(self.spark.column)

        return self._query_geometry_column(
            spark_col,
            returns_geom=False,
        )

    @property
    def geom_type(self) -> pspd.Series:
        # ST_GeometryType returns string as 'ST_Point'
        # so strip the prefix to get 'Point'.
        spark_col = F.regexp_replace(
            stf.ST_GeometryType(self.spark.column), r"^ST_", ""
        )
        return self._query_geometry_column(
            spark_col,
            returns_geom=False,
        )

    @property
    def type(self):
        return self.geom_type

    @property
    def length(self) -> pspd.Series:
        spark_expr = (
            F.when(
                stf.ST_GeometryType(self.spark.column).isin(
                    ["ST_LineString", "ST_MultiLineString"]
                ),
                stf.ST_Length(self.spark.column),
            )
            .when(
                stf.ST_GeometryType(self.spark.column).isin(
                    ["ST_Polygon", "ST_MultiPolygon"]
                ),
                stf.ST_Perimeter(self.spark.column),
            )
            .when(
                stf.ST_GeometryType(self.spark.column).isin(
                    ["ST_Point", "ST_MultiPoint"]
                ),
                0.0,
            )
            .when(
                stf.ST_GeometryType(self.spark.column).isin(["ST_GeometryCollection"]),
                stf.ST_Length(self.spark.column) + stf.ST_Perimeter(self.spark.column),
            )
        )
        return self._query_geometry_column(
            spark_expr,
            returns_geom=False,
        )

    @property
    def is_valid(self) -> pspd.Series:
        spark_col = stf.ST_IsValid(self.spark.column)
        result = self._query_geometry_column(
            spark_col,
            returns_geom=False,
        )
        return _to_bool(result)

    def is_valid_reason(self) -> pspd.Series:
        spark_col = stf.ST_IsValidReason(self.spark.column)
        return self._query_geometry_column(
            spark_col,
            returns_geom=False,
        )

    def _coverage_invalid_edges_frame(self, gap_width: float):
        """Build the distributed per-row coverage-validation frame."""
        source_internal = self._internal.resolved_copy
        source_sdf = source_internal.spark_frame
        geometry_name = "__coverage_geometry__"
        polygonal_shape_name = "__coverage_polygonal_shape__"
        target_geometry_name = "__coverage_target_geometry__"
        target_shape_name = "__coverage_target_shape__"
        neighbor_geometry_name = "__coverage_neighbor_geometry__"
        neighbor_shape_name = "__coverage_neighbor_shape__"
        neighbors_name = "__coverage_neighbors__"
        gap_width_name = "__coverage_gap_width__"
        diagnostic_edges_name = "__coverage_diagnostic_edges__"
        invalid_edges_name = "__coverage_invalid_edges__"
        index_names = [
            f"__coverage_index_{level}__"
            for level in range(len(source_internal.index_spark_columns))
        ]

        geometry_field = source_internal.data_fields[0]
        geometry_source = source_sdf.select(
            source_internal.data_spark_columns[0].alias(
                geometry_name, metadata=geometry_field.metadata
            )
        )
        source = source_sdf.select(
            source_internal.data_spark_columns[0].alias(
                geometry_name, metadata=geometry_field.metadata
            ),
            *[
                index_column.alias(index_name)
                for index_column, index_name in zip(
                    source_internal.index_spark_columns, index_names
                )
            ],
            scol_for(source_sdf, NATURAL_ORDER_COLUMN_NAME),
        )

        empty_neighbors = F.array().cast(ArrayType(geometry_type(), containsNull=False))
        geometry = scol_for(geometry_source, geometry_name)
        nonempty_source = geometry_source.where(
            F.coalesce(
                geometry.isNotNull() & ~stf.ST_IsEmpty(geometry),
                F.lit(False),
            )
        )
        # Flattening mixed-layout collection members directly can create an
        # unserializable multipart geometry. Empty values are already excluded
        # because their declared layouts cannot always be normalized. Only the 2D
        # join shape is changed; the exact source value remains the key.
        polygonal_source = nonempty_source.withColumn(
            polygonal_shape_name,
            stf.ST_CollectionExtract(
                stf.ST_Force2D(scol_for(nonempty_source, geometry_name)), 3
            ),
        )
        polygonal_shape = scol_for(polygonal_source, polygonal_shape_name)
        active_source = polygonal_source.where(
            F.coalesce(~stf.ST_IsEmpty(polygonal_shape), F.lit(False))
        )

        # Coverage diagnostics are a function of an exact represented geometry
        # value and the multiset of physical candidate geometries. Validate each
        # distinct target value once, but retain duplicates on the candidate side
        # so duplicate coverage members remain observable as overlaps.
        target_key_name = "__coverage_target_key__"
        targets = active_source.select(
            scol_for(active_source, geometry_name).alias(
                target_geometry_name, metadata=geometry_field.metadata
            ),
            scol_for(active_source, polygonal_shape_name).alias(target_shape_name),
        )
        if USES_NATIVE_SPATIAL_TYPES:
            targets = targets.withColumn(
                target_key_name,
                F.struct(
                    stf.ST_AsBinary(F.col(target_geometry_name)),
                    stf.ST_SRID(F.col(target_geometry_name)),
                ),
            ).dropDuplicates([target_key_name])
        else:
            targets = targets.dropDuplicates([target_geometry_name])
        candidates = active_source.select(
            scol_for(active_source, geometry_name).alias(neighbor_geometry_name),
            scol_for(active_source, polygonal_shape_name).alias(neighbor_shape_name),
        )
        target_geometry = scol_for(targets, target_geometry_name)
        target_shape = scol_for(targets, target_shape_name)
        neighbor_geometry = scol_for(candidates, neighbor_geometry_name)
        neighbor_shape = scol_for(candidates, neighbor_shape_name)
        spatial_condition = stp.ST_DWithin(
            target_shape,
            neighbor_shape,
            gap_width,
        )
        pairs = targets.join(candidates, spatial_condition, "inner")

        if USES_NATIVE_SPATIAL_TYPES:
            diagnostics = pairs.groupBy(target_key_name).agg(
                F.first(scol_for(pairs, target_geometry_name)).alias(
                    target_geometry_name
                ),
                F.collect_list(scol_for(pairs, neighbor_geometry_name)).alias(
                    neighbors_name
                ),
            )
        else:
            diagnostics = pairs.groupBy(target_geometry_name).agg(
                F.collect_list(scol_for(pairs, neighbor_geometry_name)).alias(
                    neighbors_name
                ),
            )
        diagnostics = diagnostics.withColumn(gap_width_name, F.lit(gap_width))
        diagnostics = diagnostics.withColumn(
            diagnostic_edges_name,
            call_sedona_function_by_name(
                "__sedona_internal_coverage_invalid_edges_for_target",
                F.col(target_geometry_name),
                F.col(neighbors_name),
                F.col(gap_width_name),
            ),
        ).select(
            target_geometry_name,
            diagnostic_edges_name,
            *([target_key_name] if USES_NATIVE_SPATIAL_TYPES else []),
        )

        # Join the geometry-keyed diagnostics onto one final evaluation of the
        # source carrying index and ordering columns. Normal GeometryUDT equality
        # compares the exact represented value and maps one diagnostic back to
        # every physical duplicate row.
        if USES_NATIVE_SPATIAL_TYPES:
            match = F.struct(
                stf.ST_AsBinary(scol_for(source, geometry_name)),
                stf.ST_SRID(scol_for(source, geometry_name)),
            ) == scol_for(diagnostics, target_key_name)
        else:
            match = scol_for(source, geometry_name) == scol_for(
                diagnostics, target_geometry_name
            )
        validation_rows = source.join(diagnostics, match, "left")
        validation_rows = validation_rows.withColumn(
            neighbors_name, empty_neighbors
        ).withColumn(gap_width_name, F.lit(gap_width))
        unmatched_edges = call_sedona_function_by_name(
            "__sedona_internal_coverage_invalid_edges_for_target",
            F.col(geometry_name),
            F.col(neighbors_name),
            F.col(gap_width_name),
        )
        validation_rows = validation_rows.withColumn(
            invalid_edges_name,
            F.when(
                scol_for(validation_rows, target_geometry_name).isNotNull(),
                scol_for(validation_rows, diagnostic_edges_name),
            ).otherwise(unmatched_edges),
        ).select(
            invalid_edges_name,
            *[scol_for(validation_rows, name) for name in index_names],
            scol_for(validation_rows, NATURAL_ORDER_COLUMN_NAME),
        )
        # The spatial aggregation and lookup join do not preserve physical row
        # order. Restore the represented pandas-on-Spark natural order before
        # rebuilding the result. Project first so the sort does not shuffle
        # the full candidate arrays.
        validation_rows = validation_rows.orderBy(
            scol_for(validation_rows, NATURAL_ORDER_COLUMN_NAME).asc_nulls_last()
        )
        return (
            validation_rows,
            scol_for(validation_rows, invalid_edges_name),
            [scol_for(validation_rows, name) for name in index_names],
            source_internal,
        )

    def simplify_coverage(self, tolerance, *, simplify_boundary=True) -> "GeoSeries":
        from sedona.spark.geopandas._coverage import simplify_coverage

        tolerance = _normalize_numeric_scalar(
            tolerance, "'tolerance' must be a numeric scalar"
        )
        if tolerance < 0 or not np.isfinite(tolerance):
            raise ValueError("'tolerance' must be finite and non-negative")
        if not isinstance(simplify_boundary, (bool, np.bool_)):
            raise TypeError("'simplify_boundary' must be a boolean")

        source_internal = self._internal.resolved_copy
        source_frame = source_internal.spark_frame
        index_names = [
            f"__coverage_index_{level}__"
            for level in range(len(source_internal.index_spark_columns))
        ]
        source = source_frame.select(
            source_internal.data_spark_columns[0].alias(
                "geom", metadata=source_internal.data_fields[0].metadata
            ),
            *[
                column.alias(name)
                for column, name in zip(
                    source_internal.index_spark_columns, index_names
                )
            ],
            scol_for(source_frame, NATURAL_ORDER_COLUMN_NAME),
            # Index labels and natural-order values can both be duplicated or
            # null after alignment. The helper snapshots this physical ID
            # before branching, so every original row has a stable identity.
            F.monotonically_increasing_id().alias("id"),
        )
        result = simplify_coverage(source, tolerance, bool(simplify_boundary))
        result = result.orderBy(
            scol_for(result, NATURAL_ORDER_COLUMN_NAME).asc_nulls_last(),
            scol_for(result, "id"),
        )
        return self._result_preserving_index(
            scol_for(result, "geom"),
            result,
            [scol_for(result, name) for name in index_names],
            source_internal.index_fields,
            source_internal.index_names,
            returns_geom=True,
        )

    def invalid_coverage_edges(self, *, gap_width=0.0) -> "GeoSeries":
        gap_width = _normalize_numeric_scalar(
            gap_width, "'gap_width' must be a numeric scalar"
        )
        if gap_width < 0 or not np.isfinite(gap_width):
            raise ValueError("'gap_width' must be finite and non-negative")
        frame, invalid_edges, index_columns, source_internal = (
            self._coverage_invalid_edges_frame(gap_width)
        )
        return self._result_preserving_index(
            invalid_edges,
            frame,
            index_columns,
            source_internal.index_fields,
            source_internal.index_names,
            returns_geom=True,
        )

    def is_valid_coverage(self, *, gap_width=0.0) -> bool:
        edges = self.invalid_coverage_edges(gap_width=gap_width)
        frame = edges._internal.spark_frame
        geometry = edges.spark.column
        invalid = F.coalesce(
            geometry.isNotNull() & ~stf.ST_IsEmpty(geometry), F.lit(False)
        )
        summary = frame.agg(
            F.coalesce(F.max(invalid.cast("int")), F.lit(0)).alias(
                "__coverage_has_invalid_edges__"
            )
        ).first()
        return summary["__coverage_has_invalid_edges__"] == 0

    @property
    def is_empty(self) -> pspd.Series:
        spark_expr = stf.ST_IsEmpty(self.spark.column)
        result = self._query_geometry_column(
            spark_expr,
            returns_geom=False,
        )
        return _to_bool(result)

    def count_coordinates(self):
        spark_expr = stf.ST_NPoints(self.spark.column)
        return self._query_geometry_column(
            spark_expr,
            returns_geom=False,
        )

    def get_coordinates(
        self,
        include_z=False,
        ignore_index=False,
        index_parts=False,
        *,
        include_m=False,
    ) -> pspd.DataFrame:
        expanded_internal = self._expand_geometry_array(
            stf.ST_DumpPoints,
            ignore_index=ignore_index,
            index_parts=index_parts,
            temp_prefix="coordinates",
        )
        expanded_frame = expanded_internal.spark_frame
        index_column_names = expanded_internal.index_spark_column_names
        point_name = expanded_internal.data_spark_column_names[0]

        coordinate_names = ["x", "y"]
        coordinate_columns = [
            stf.ST_X(scol_for(expanded_frame, point_name)).alias("x"),
            stf.ST_Y(scol_for(expanded_frame, point_name)).alias("y"),
        ]
        if include_z:
            coordinate_names.append("z")
            coordinate_columns.append(
                stf.ST_Z(scol_for(expanded_frame, point_name)).alias("z")
            )
        if include_m:
            coordinate_names.append("m")
            coordinate_columns.append(
                stf.ST_M(scol_for(expanded_frame, point_name)).alias("m")
            )

        result_frame = expanded_frame.select(
            *[scol_for(expanded_frame, name) for name in index_column_names],
            *coordinate_columns,
            scol_for(expanded_frame, NATURAL_ORDER_COLUMN_NAME),
        )

        internal = InternalFrame(
            spark_frame=result_frame,
            index_spark_columns=[
                scol_for(result_frame, name) for name in index_column_names
            ],
            index_names=expanded_internal.index_names,
            index_fields=expanded_internal.index_fields,
            column_labels=[(name,) for name in coordinate_names],
            data_spark_columns=[
                scol_for(result_frame, name) for name in coordinate_names
            ],
            column_label_names=[None],
        )
        return pspd.DataFrame(internal)

    def count_geometries(self):
        spark_expr = stf.ST_NumGeometries(self.spark.column)
        return self._query_geometry_column(
            spark_expr,
            returns_geom=False,
        )

    def count_interior_rings(self):
        # Sedona's ST_NumInteriorRings returns NULL for non-polygon geometries
        # (including MultiPolygon). GeoPandas semantics require 0 for
        # non-polygon and empty geometries, so we wrap with coalesce.
        spark_expr = F.coalesce(stf.ST_NumInteriorRings(self.spark.column), F.lit(0))
        return self._query_geometry_column(
            spark_expr,
            returns_geom=False,
        )

    def dwithin(self, other, distance, align=None):
        attached_distance_column = None
        if isinstance(other, BaseGeometry):
            same_anchor_distance = isinstance(
                distance, PandasOnSparkSeries
            ) and same_anchor(self, distance)
            # Keep the shared source plan when the distance Series comes from the
            # same frame. A resolved copy of this GeoSeries projects away sibling
            # columns before the distance expression can be selected.
            source_internal = (
                self._internal if same_anchor_distance else self._internal.resolved_copy
            )
            source_frame = source_internal.spark_frame
            result_index_columns = [
                f"__index_level_{level}__"
                for level in range(len(source_internal.index_spark_columns))
            ]
            other_geometry = _geometry_literal(other)
            distance_columns = []
            if same_anchor_distance:
                distance_data_type = distance.spark.data_type
                if not isinstance(
                    distance_data_type,
                    (BooleanType, IntegralType, FloatType, DoubleType),
                ):
                    raise TypeError("distance values must be numeric")
                attached_distance_name = "__dwithin_same_anchor_distance__"
                distance_columns.append(
                    distance.spark.column.cast("double").alias(attached_distance_name)
                )
            aligned_frame = source_frame.select(
                source_internal.data_spark_columns[0].alias("L"),
                other_geometry.alias("R"),
                *distance_columns,
                *[
                    index_col.alias(result_index)
                    for index_col, result_index in zip(
                        source_internal.index_spark_columns,
                        result_index_columns,
                    )
                ],
                scol_for(source_frame, NATURAL_ORDER_COLUMN_NAME),
            )
            if distance_columns:
                attached_distance_column = scol_for(
                    aligned_frame,
                    attached_distance_name,
                )
            result_index_fields = source_internal.index_fields
            result_index_names = source_internal.index_names
        else:
            if not isinstance(
                other,
                (
                    GeoSeries,
                    GeoDataFrame,
                    PandasOnSparkSeries,
                    list,
                    np.ndarray,
                ),
            ):
                raise TypeError(
                    "'other' must be a GeoSeries, GeoDataFrame, "
                    "pandas-on-Spark Series, geometry, list, or NumPy array"
                )

            other_series, extended = self._make_series_of_val(other)
            align = False if extended else align
            (
                aligned_frame,
                result_index_columns,
                result_index_fields,
                result_index_names,
            ) = self._align_binary_geometry_series(other_series, align)

        if attached_distance_column is None:
            (
                result_frame,
                distance_column,
                invalid_distance_shape,
            ) = self._attach_dwithin_distance(aligned_frame, distance)
        else:
            result_frame = aligned_frame
            distance_column = attached_distance_column
            invalid_distance_shape = None
        spark_expr = _dwithin_expression(
            F.col("L"),
            F.col("R"),
            distance_column,
            invalid_distance_shape,
        )
        result = self._boolean_result_preserving_index(
            spark_expr,
            result_frame,
            [scol_for(result_frame, name) for name in result_index_columns],
            result_index_fields,
            result_index_names,
        )
        return _to_bool(result)

    def _attach_dwithin_distance(self, aligned_frame, distance):
        """Attach a distance array to already-aligned geometry rows by position."""
        if _is_dwithin_numeric_scalar(distance):
            return (
                aligned_frame,
                F.lit(_normalize_dwithin_numeric_scalar(distance)),
                None,
            )

        distance_is_series = isinstance(distance, (pd.Series, PandasOnSparkSeries))
        if isinstance(distance, PandasOnSparkSeries):
            distance_data_type = distance.spark.data_type
            if not isinstance(
                distance_data_type,
                (BooleanType, IntegralType, FloatType, DoubleType),
            ):
                raise TypeError("distance values must be numeric")
            local_distances = None
        else:
            if not pd.api.types.is_list_like(distance):
                raise TypeError(
                    "'distance' must be a numeric scalar or a one-dimensional "
                    "numeric array-like"
                )
            local_distances = _normalize_dwithin_distance_sequence(distance)
            if len(local_distances) == 1 and not distance_is_series:
                return aligned_frame, F.lit(local_distances[0]), None

        position_col = "__dwithin_position__"
        geometry_present_col = "__dwithin_geometry_present__"
        distance_value_col = "__dwithin_distance__"
        distance_present_col = "__dwithin_distance_present__"

        geometry_with_position = _attach_ordered_sequence_column(
            aligned_frame,
            scol_for(aligned_frame, NATURAL_ORDER_COLUMN_NAME),
            position_col,
        )
        geometry_frame = geometry_with_position.select(
            *[
                scol_for(geometry_with_position, name)
                for name in aligned_frame.columns
                if name != NATURAL_ORDER_COLUMN_NAME
            ],
            scol_for(geometry_with_position, position_col),
            F.lit(True).alias(geometry_present_col),
        )

        if isinstance(distance, PandasOnSparkSeries):
            distance_internal = distance._internal.resolved_copy
            distance_source = distance_internal.spark_frame
            distance_order_col = "__dwithin_distance_order__"
            distance_frame = distance_source.select(
                distance_internal.data_spark_columns[0]
                .cast("double")
                .alias(distance_value_col),
                scol_for(distance_source, NATURAL_ORDER_COLUMN_NAME).alias(
                    distance_order_col
                ),
                F.lit(True).alias(distance_present_col),
            )
            distance_frame = _attach_ordered_sequence_column(
                distance_frame,
                F.col(distance_order_col),
                position_col,
            ).select(
                F.col(position_col),
                F.col(distance_value_col),
                F.col(distance_present_col),
            )
        else:
            distance_schema = StructType(
                [
                    StructField(position_col, LongType(), nullable=False),
                    StructField(distance_value_col, DoubleType(), nullable=True),
                    StructField(distance_present_col, BooleanType(), nullable=False),
                ]
            )
            distance_rows = [
                (position, distance_value, True)
                for position, distance_value in enumerate(local_distances)
            ]
            distance_frame = aligned_frame.sparkSession.createDataFrame(
                distance_rows,
                schema=distance_schema,
            )

        joined_frame = geometry_frame.join(
            distance_frame,
            on=position_col,
            how="full",
        ).orderBy(position_col)
        result_frame = joined_frame.select(
            *[
                F.col(name)
                for name in aligned_frame.columns
                if name != NATURAL_ORDER_COLUMN_NAME
            ],
            F.col(distance_value_col),
            F.col(geometry_present_col),
            F.col(distance_present_col),
            F.col(position_col).alias(NATURAL_ORDER_COLUMN_NAME),
        )
        invalid_distance_shape = (
            F.col(geometry_present_col).isNull() | F.col(distance_present_col).isNull()
        )
        return result_frame, F.col(distance_value_col), invalid_distance_shape

    def clip_by_rect(self, xmin, ymin, xmax, ymax) -> "GeoSeries":
        if not all(
            isinstance(val, (int, float, np.integer, np.floating))
            for val in [xmin, ymin, xmax, ymax]
        ):
            raise TypeError(
                "clip_by_rect only accepts scalar numeric values for xmin/ymin/xmax/ymax"
            )
        rect = stc.ST_PolygonFromEnvelope(
            float(xmin), float(ymin), float(xmax), float(ymax)
        )
        # The rectangle has no SRID, and ST_Intersection takes no mixed SRIDs.
        rect = stf.ST_SetSRID(rect, stf.ST_SRID(self.spark.column))
        spark_expr = stf.ST_Intersection(self.spark.column, rect)
        return self._query_geometry_column(
            spark_expr,
            returns_geom=True,
        )

    def difference(self, other, align=None) -> "GeoSeries":
        other_series, extended = self._make_series_of_val(other)
        align = False if extended else align

        spark_expr = stf.ST_Difference(F.col("L"), _right_with_left_srid())
        return self._row_wise_operation(
            spark_expr,
            other_series,
            align=align,
            returns_geom=True,
        )

    def symmetric_difference(self, other, align=None) -> "GeoSeries":
        other_series, extended = self._make_series_of_val(other)
        align = False if extended else align

        spark_expr = stf.ST_SymDifference(F.col("L"), _right_with_left_srid())
        return self._row_wise_operation(
            spark_expr,
            other_series,
            align=align,
            returns_geom=True,
        )

    def union(self, other, align=None) -> "GeoSeries":
        other_series, extended = self._make_series_of_val(other)
        align = False if extended else align

        spark_expr = stf.ST_Union(F.col("L"), _right_with_left_srid())
        return self._row_wise_operation(
            spark_expr,
            other_series,
            align=align,
            returns_geom=True,
        )

    @property
    def is_simple(self) -> pspd.Series:
        spark_expr = stf.ST_IsSimple(self.spark.column)
        result = self._query_geometry_column(
            spark_expr,
            returns_geom=False,
        )
        return _to_bool(result)

    @property
    def is_ring(self):
        spark_expr = stf.ST_IsRing(self.spark.column)
        result = self._query_geometry_column(
            spark_expr,
            returns_geom=False,
        )
        return _to_bool(result)

    @property
    def is_ccw(self):
        geometry = self.spark.column
        # Apply JTS' ring-orientation algorithm to the original coordinate
        # sequence. Open lines must not be closed first because GEOS does not
        # do so when implementing GeoPandas' is_ccw property.
        spark_expr = stf.ST_IsLineStringCCW(geometry)
        result = self._query_geometry_column(
            spark_expr,
            returns_geom=False,
        )
        return _to_bool(result)

    @property
    def is_closed(self):
        # Only check LineStrings; return False for all other geometry types.
        # Like geopandas, compare X and Y only: ST_IsClosed also compares Z.
        spark_expr = F.when(
            stf.ST_GeometryType(self.spark.column) == "ST_LineString",
            stf.ST_IsClosed(stf.ST_Force2D(self.spark.column)),
        ).otherwise(False)

        result = self._query_geometry_column(
            spark_expr,
            returns_geom=False,
        )
        return _to_bool(result)

    @property
    def has_z(self) -> pspd.Series:
        # ST_HasZ checks the first coordinate. GeoPandas checks every component
        # of a mixed-dimensional GeometryCollection.
        spark_expr = F.when(
            stf.ST_GeometryType(self.spark.column) == "ST_GeometryCollection",
            F.exists(
                stf.ST_DumpPoints(self.spark.column),
                lambda point: stf.ST_HasZ(point),
            ),
        ).otherwise(stf.ST_HasZ(self.spark.column))
        result = self._query_geometry_column(
            spark_expr,
            returns_geom=False,
        )
        return _to_bool(result)

    @property
    def has_m(self) -> pspd.Series:
        # ST_HasM checks the first coordinate. GeoPandas checks every component
        # of a mixed-dimensional GeometryCollection.
        spark_expr = F.when(
            stf.ST_GeometryType(self.spark.column) == "ST_GeometryCollection",
            F.exists(
                stf.ST_DumpPoints(self.spark.column),
                lambda point: stf.ST_HasM(point),
            ),
        ).otherwise(stf.ST_HasM(self.spark.column))
        result = self._query_geometry_column(
            spark_expr,
            returns_geom=False,
        )
        return _to_bool(result)

    def get_precision(self):
        # Implementation of the abstract method.
        raise NotImplementedError("This method is not implemented yet.")

    def get_geometry(self, index) -> "GeoSeries":
        # GeoPandas indexes are 0-based and may be negative, while ST_GeometryN is
        # 1-based, so translate here: -1 is the last geometry.
        spark_expr = stf.ST_GeometryN(
            F.col("L"),
            F.when(
                stf.ST_NumGeometries(F.col("L")) + F.col("R") < 0,
                None,
            )
            .when(F.col("R") < 0, stf.ST_NumGeometries(F.col("L")) + F.col("R") + 1)
            .otherwise(F.col("R") + 1),
        )

        other, _ = self._make_series_of_val(index)

        # align = False either way
        align = False

        return self._row_wise_operation(
            spark_expr,
            other,
            align=align,
            returns_geom=True,
            default_val=None,
        )

    @property
    def boundary(self) -> "GeoSeries":
        # Geopandas and shapely return NULL for GeometryCollections, so we handle it separately
        # https://shapely.readthedocs.io/en/stable/reference/shapely.boundary.html
        spark_expr = F.when(
            stf.ST_GeometryType(self.spark.column).isin(["ST_GeometryCollection"]),
            None,
        ).otherwise(stf.ST_Boundary(self.spark.column))
        return self._query_geometry_column(
            spark_expr,
        )

    @property
    def centroid(self) -> "GeoSeries":
        spark_expr = stf.ST_Centroid(self.spark.column)
        return self._query_geometry_column(
            spark_expr,
            returns_geom=True,
        )

    def concave_hull(self, ratio=0.0, allow_holes=False) -> "GeoSeries":
        spark_expr = stf.ST_ConcaveHull(self.spark.column, ratio, allow_holes)
        return self._query_geometry_column(
            spark_expr,
            returns_geom=True,
        )

    @property
    def convex_hull(self) -> "GeoSeries":
        spark_expr = stf.ST_ConvexHull(self.spark.column)
        return self._query_geometry_column(
            spark_expr,
            returns_geom=True,
        )

    def delaunay_triangles(self, tolerance=0.0, only_edges=False):
        spark_expr = stf.ST_DelaunayTriangles(
            self.spark.column, tolerance, int(only_edges)
        )
        return self._query_geometry_column(
            spark_expr,
            returns_geom=True,
        )

    def constrained_delaunay_triangles(self) -> "GeoSeries":
        empty_collection = stc.ST_GeomFromWKT(
            F.lit("GEOMETRYCOLLECTION EMPTY"),
            stf.ST_SRID(self.spark.column),
        )
        # JTS cannot triangulate an empty polygon, while GeoPandas returns an
        # empty GeometryCollection.
        spark_expr = F.when(
            stf.ST_IsEmpty(self.spark.column),
            empty_collection,
        ).otherwise(stf.ST_TriangulatePolygon(self.spark.column))
        return self._query_geometry_column(
            spark_expr,
            returns_geom=True,
        )

    def voronoi_polygons(self, tolerance=0.0, extend_to=None, only_edges=False):
        if only_edges:
            raise NotImplementedError(
                "Sedona does not support only_edges=True for voronoi_polygons."
            )
        if extend_to is None:
            spark_expr = stf.ST_VoronoiPolygons(self.spark.column, tolerance, extend_to)
            return self._query_geometry_column(
                spark_expr,
                returns_geom=True,
            )
        if not isinstance(extend_to, BaseGeometry):
            raise TypeError("'extend_to' must be a geometry or None")

        geometry = self.spark.column
        source_envelope = stf.ST_Envelope(geometry)
        # Bind the source envelope once so its bounds are not recomputed from
        # the full input geometry for every coordinate accessor.
        default_extent = F.transform(
            F.array(source_envelope),
            lambda envelope: stf.ST_Expand(
                envelope,
                F.greatest(
                    stf.ST_XMax(envelope) - stf.ST_XMin(envelope),
                    stf.ST_YMax(envelope) - stf.ST_YMin(envelope),
                ),
            ),
        ).getItem(0)
        requested_envelope = extend_to.envelope
        requested_extent = _geometry_literal(requested_envelope)
        # JTS treats extendTo as a hard clip. GeoPandas only enlarges the
        # default Voronoi extent, so combine both envelopes before calling it.
        effective_extent = stf.ST_Envelope(
            stf.ST_Collect(F.array(default_extent, requested_extent))
        )
        spark_expr = stf.ST_VoronoiPolygons(geometry, tolerance, effective_extent)
        if not requested_envelope.is_empty and requested_envelope.area == 0:
            # For a single site aligned with the requested extent, GeoPandas
            # keeps the resulting line. SQL returns no cells for a zero-area clip.
            spark_expr = F.when(
                (stf.ST_Dimension(effective_extent) == 1)
                & ~stf.ST_IsEmpty(geometry)
                & stf.ST_IsEmpty(spark_expr),
                stf.ST_ForceCollection(effective_extent),
            ).otherwise(spark_expr)
        return self._query_geometry_column(
            spark_expr,
            returns_geom=True,
        )

    @property
    def envelope(self) -> "GeoSeries":
        spark_expr = stf.ST_Envelope(self.spark.column)
        return self._query_geometry_column(
            spark_expr,
            returns_geom=True,
        )

    def minimum_rotated_rectangle(self):
        spark_expr = stf.ST_OrientedEnvelope(self.spark.column)
        return self._query_geometry_column(
            spark_expr,
            returns_geom=True,
        )

    @property
    def exterior(self):
        spark_expr = stf.ST_ExteriorRing(self.spark.column)
        return self._query_geometry_column(
            spark_expr,
            returns_geom=True,
        )

    def extract_unique_points(self):
        geometry = self.spark.column
        # ST_Points keeps every vertex, including a polygon's closing point
        # and any other repeated vertex. GeoPandas deduplicates by XY (so
        # points differing only in Z still collapse, keeping the first),
        # so dump the vertices and keep the first occurrence of each XY
        # before collecting them back into a MultiPoint.
        points = stf.ST_DumpPoints(geometry)
        keys = F.transform(
            points,
            lambda point: F.struct(
                stf.ST_X(point).alias("x"), stf.ST_Y(point).alias("y")
            ),
        )
        paired = F.zip_with(
            points,
            keys,
            lambda point, key: F.struct(point.alias("point"), key.alias("key")),
        )
        unique_points = F.transform(
            F.filter(
                paired,
                lambda entry, index: F.array_position(keys, entry["key"])
                == index + 1,
            ),
            lambda entry: entry["point"],
        )
        empty_multipoint = stc.ST_GeomFromWKT(
            F.lit("MULTIPOINT EMPTY"), stf.ST_SRID(geometry)
        )
        # ST_Collect does not accept a null or empty array, so missing and
        # empty geometries are handled before it is reached.
        spark_expr = (
            F.when(geometry.isNull(), F.lit(None))
            .when(stf.ST_IsEmpty(geometry), empty_multipoint)
            .otherwise(
                stf.ST_SetSRID(stf.ST_Collect(unique_points), stf.ST_SRID(geometry))
            )
        )
        return self._query_geometry_column(
            spark_expr,
            returns_geom=True,
        )

    def offset_curve(self, distance, quad_segs=8, join_style="round", mitre_limit=5.0):
        # ST_OffsetCurve returns null for empty geometries, but GeoPandas returns LINESTRING EMPTY.
        # Preserve the input's SRID on the empty fallback so CRS is not silently dropped.
        empty_line = stf.ST_SetSRID(
            stc.ST_GeomFromText(F.lit("LINESTRING EMPTY")),
            stf.ST_SRID(self.spark.column),
        )
        spark_col = F.when(
            stf.ST_IsEmpty(self.spark.column),
            empty_line,
        ).otherwise(stf.ST_OffsetCurve(self.spark.column, distance, quad_segs))
        return self._query_geometry_column(spark_col, returns_geom=True)

    @property
    def interiors(self):
        geometry = self.spark.column
        ring_count = stf.ST_NumInteriorRings(geometry)
        empty_rings = F.slice(stf.ST_Dump(geometry), 1, 0)
        rings = F.transform(
            F.sequence(F.lit(1), ring_count),
            lambda index: stf.ST_InteriorRingN(geometry, index),
        )
        # Spark creates a descending sequence for sequence(1, 0), so this guard
        # is required to keep polygons without interior rings as an empty array.
        polygon_rings = F.when(ring_count > 0, rings).otherwise(empty_rings)
        spark_expr = F.when(
            stf.ST_GeometryType(geometry) == "ST_Polygon",
            polygon_rings,
        )
        return self._query_geometry_column(
            spark_expr,
            returns_geom=False,
        )

    def remove_repeated_points(self, tolerance=0.0):
        args = (self.spark.column, tolerance) if tolerance else (self.spark.column,)
        spark_expr = stf.ST_RemoveRepeatedPoints(*args)
        return self._query_geometry_column(
            spark_expr,
            returns_geom=True,
        )

    def set_precision(self, grid_size, mode="valid_output"):
        # Implementation of the abstract method.
        raise NotImplementedError("This method is not implemented yet.")

    def representative_point(self):
        spark_expr = stf.ST_PointOnSurface(self.spark.column)
        return self._query_geometry_column(
            spark_expr,
            returns_geom=True,
        )

    def minimum_bounding_circle(self) -> "GeoSeries":
        spark_expr = stf.ST_MinimumBoundingCircle(self.spark.column)
        return self._query_geometry_column(
            spark_expr,
            returns_geom=True,
        )

    def maximum_inscribed_circle(self, *, tolerance=None) -> "GeoSeries":
        tolerance_error = (
            "tolerance must be a numeric scalar, array-like, pandas Series, "
            "or same-frame pandas-on-Spark Series"
        )
        tolerance_column = None
        if isinstance(tolerance, PandasOnSparkSeries):
            if not same_anchor(self, tolerance):
                raise ValueError(
                    "A distributed tolerance Series must share the same frame "
                    "and index as the GeoSeries; align both columns in one "
                    "DataFrame before calling maximum_inscribed_circle"
                )
            spark_type = tolerance.spark.data_type
            if not isinstance(
                spark_type,
                (BooleanType, IntegralType, FloatType, DoubleType, NullType),
            ):
                raise TypeError(tolerance_error)
            tolerance_column = tolerance.spark.column.cast("double")
        elif isinstance(tolerance, pd.Series) or (
            tolerance is not None and pd.api.types.is_list_like(tolerance)
        ):
            return self._maximum_inscribed_circle_with_local_tolerance(
                tolerance,
                tolerance_error,
            )
        elif tolerance is not None:
            if isinstance(tolerance, np.ndarray) and tolerance.ndim == 0:
                tolerance = tolerance.item()
            normalized_tolerance = _normalize_circle_tolerance_scalar(
                tolerance,
                tolerance_error,
            )
            if normalized_tolerance < 0:
                raise ValueError("'tolerance' should be positive")
            tolerance_column = F.lit(normalized_tolerance)

        spark_expr = _maximum_inscribed_circle_expression(
            self.spark.column,
            tolerance_column,
        )
        return self._query_geometry_column(
            spark_expr,
            returns_geom=True,
        )

    def _maximum_inscribed_circle_with_local_tolerance(
        self,
        tolerance,
        tolerance_error: str,
    ) -> "GeoSeries":
        """Positionally align a local tolerance vector without collecting rows."""
        normalized_values = None
        if not isinstance(tolerance, pd.Series):
            normalized_values = [
                _normalize_circle_tolerance_scalar(value, tolerance_error)
                for value in list(tolerance)
            ]
            if len(normalized_values) == 1:
                spark_expr = _maximum_inscribed_circle_expression(
                    self.spark.column,
                    F.lit(normalized_values[0]),
                )
                return self._query_geometry_column(
                    spark_expr,
                    returns_geom=True,
                )

        source_internal = self._internal.resolved_copy
        source_sdf = source_internal.spark_frame
        reserved_names = set(source_sdf.columns)

        def temp_column_name(base: str) -> str:
            suffix = 0
            candidate = f"__maximum_inscribed_circle_{base}__"
            while candidate in reserved_names:
                suffix += 1
                candidate = f"__maximum_inscribed_circle_{base}_{suffix}__"
            reserved_names.add(candidate)
            return typing.cast(
                str,
                verify_temp_column_name(source_sdf, candidate),
            )

        geometry_col = temp_column_name("geometry")
        tolerance_col = temp_column_name("tolerance")
        position_col = temp_column_name("position")
        left_present_col = temp_column_name("left_present")
        right_present_col = temp_column_name("right_present")
        left_order_col = temp_column_name("left_order")

        left_frame = source_sdf.select(
            source_internal.data_spark_columns[0].alias(geometry_col),
            *[
                scol_for(source_sdf, name)
                for name in source_internal.index_spark_column_names
            ],
            scol_for(source_sdf, NATURAL_ORDER_COLUMN_NAME).alias(left_order_col),
            F.lit(True).alias(left_present_col),
        )
        left_frame = _attach_ordered_sequence_column(
            left_frame,
            F.col(left_order_col),
            position_col,
        ).withColumnRenamed(left_order_col, NATURAL_ORDER_COLUMN_NAME)

        if isinstance(tolerance, pd.Series):
            if not (
                pd.api.types.is_bool_dtype(tolerance.dtype)
                or pd.api.types.is_integer_dtype(tolerance.dtype)
                or pd.api.types.is_float_dtype(tolerance.dtype)
            ):
                raise TypeError(tolerance_error)

            local_series = pspd.Series(tolerance)
            right_internal = local_series._internal.resolved_copy
            right_sdf = right_internal.spark_frame
            right_order_col = temp_column_name("right_order")
            right_index_cols = [
                temp_column_name(f"right_index_{level}")
                for level in range(len(right_internal.index_spark_column_names))
            ]
            right_frame = right_sdf.select(
                right_internal.data_spark_columns[0]
                .cast("double")
                .alias(tolerance_col),
                *[
                    scol_for(right_sdf, name).alias(alias)
                    for name, alias in zip(
                        right_internal.index_spark_column_names,
                        right_index_cols,
                    )
                ],
                scol_for(right_sdf, NATURAL_ORDER_COLUMN_NAME).alias(right_order_col),
                F.lit(True).alias(right_present_col),
            )
            right_frame = _attach_ordered_sequence_column(
                right_frame,
                F.col(right_order_col),
                position_col,
            )

            if len(right_index_cols) == len(source_internal.index_spark_column_names):
                index_mismatch = F.lit(False)
                for left_index, right_index in zip(
                    source_internal.index_spark_column_names,
                    right_index_cols,
                ):
                    index_mismatch = index_mismatch | ~F.col(left_index).eqNullSafe(
                        F.col(right_index)
                    )
            else:
                index_mismatch = F.lit(True)
        else:
            right_schema = StructType(
                [
                    StructField(position_col, LongType(), nullable=False),
                    StructField(tolerance_col, DoubleType(), nullable=False),
                    StructField(right_present_col, BooleanType(), nullable=False),
                ]
            )
            right_frame = source_sdf.sparkSession.createDataFrame(
                [
                    (position, value, True)
                    for position, value in enumerate(normalized_values)
                ],
                schema=right_schema,
            )
            index_mismatch = F.lit(False)

        aligned_frame = left_frame.join(
            right_frame,
            on=position_col,
            how="full",
        ).orderBy(position_col)
        length_mismatch = (
            F.col(left_present_col).isNull() | F.col(right_present_col).isNull()
        )
        radius_line = _maximum_inscribed_circle_expression(
            F.col(geometry_col),
            F.col(tolerance_col),
        )
        spark_expr = (
            F.when(
                length_mismatch,
                F.raise_error(
                    F.lit("Length of tolerance does not match length of GeoSeries")
                ),
            )
            .when(
                index_mismatch,
                F.raise_error(
                    F.lit(
                        "Index of the Series passed as 'tolerance' does not "
                        "match index of the GeoSeries"
                    )
                ),
            )
            .otherwise(radius_line)
        )
        return self._query_geometry_column(
            spark_expr,
            aligned_frame,
            returns_geom=True,
        )

    def minimum_bounding_radius(self) -> pspd.Series:
        spark_struct = stf.ST_MinimumBoundingRadius(self.spark.column)
        spark_radius = spark_struct.getField("radius")
        return self._query_geometry_column(
            spark_radius,
            returns_geom=False,
        )

    def minimum_clearance(self) -> pspd.Series:
        spark_col = stf.ST_MinimumClearance(self.spark.column)
        # JTS returns Double.MAX_VALUE for degenerate geometries (e.g. Point, empty);
        # convert to float('inf') to match geopandas/shapely behaviour.
        spark_expr = F.when(
            spark_col >= sys.float_info.max, F.lit(float("inf"))
        ).otherwise(spark_col)
        return self._query_geometry_column(spark_expr, returns_geom=False)

    def minimum_clearance_line(self) -> "GeoSeries":
        spark_expr = stf.ST_SetSRID(
            stf.ST_MinimumClearanceLine(self.spark.column),
            stf.ST_SRID(self.spark.column),
        )
        return self._query_geometry_column(
            spark_expr,
            returns_geom=True,
        )

    def normalize(self):
        spark_expr = stf.ST_Normalize(self.spark.column)
        return self._query_geometry_column(
            spark_expr,
            returns_geom=True,
        )

    def orient_polygons(self, *, exterior_cw=False):
        if not isinstance(exterior_cw, (bool, np.bool_, int, np.integer)):
            raise TypeError("'exterior_cw' must be a boolean")

        geometry = self.spark.column
        oriented = (
            stf.ST_ForcePolygonCW(geometry)
            if bool(exterior_cw)
            else stf.ST_ForcePolygonCCW(geometry)
        )
        return self._query_geometry_column(
            oriented,
            returns_geom=True,
        )

    def make_valid(self, *, method="linework", keep_collapsed=True) -> "GeoSeries":
        if method != "structure":
            raise ValueError(
                "Sedona only supports the 'structure' method for make_valid"
            )

        spark_expr = stf.ST_MakeValid(self.spark.column, keep_collapsed)
        return self._query_geometry_column(
            spark_expr,
            returns_geom=True,
        )

    def reverse(self):
        spark_expr = stf.ST_Reverse(self.spark.column)
        return self._query_geometry_column(
            spark_expr,
            returns_geom=True,
        )

    def sample_points(
        self,
        size,
        method="uniform",
        seed=None,
        rng=None,
        **kwargs,
    ) -> "GeoSeries":
        if method != "uniform":
            raise NotImplementedError(
                "Sedona only supports method='uniform' for distributed sampling"
            )

        if seed is not None:
            warnings.warn(
                "The 'seed' keyword is deprecated. Use 'rng' instead.",
                FutureWarning,
                stacklevel=2,
            )
            rng = seed

        stateful_rng = isinstance(rng, (np.random.Generator, np.random.BitGenerator))
        randomize_per_row = rng is None or stateful_rng
        engine_seed = _normalize_sample_seed(rng)

        has_crs_metadata, metadata_crs = read_crs_metadata(
            self._internal.data_fields[0]
        )
        fallback_srid = (
            (metadata_crs.to_epsg() or 0)
            if has_crs_metadata and metadata_crs is not None
            else 0
        )

        def seed_column(row_key: PySparkColumn) -> PySparkColumn:
            if not randomize_per_row:
                return F.lit(engine_seed)
            return (
                F.pmod(
                    F.xxhash64(F.lit(engine_seed), row_key.cast("long")),
                    F.lit(2_147_483_646),
                )
                + F.lit(1)
            ).cast("int")

        def temp_column_name(base: str, reserved_columns) -> str:
            suffix = 0
            candidate = f"__sample_points_{base}__"
            while candidate in reserved_columns:
                suffix += 1
                candidate = f"__sample_points_{base}_{suffix}__"
            reserved_columns.add(candidate)
            return candidate

        if isinstance(size, PandasOnSparkSeries):
            size_series = size
            local_sizes = None
        elif pd.api.types.is_list_like(size):
            size_series = None
            local_sizes = [_normalize_sample_size_scalar(value) for value in size]
        else:
            normalized_size = _normalize_sample_size_scalar(size)
            source_internal = self._internal.resolved_copy
            source_frame = source_internal.spark_frame
            geometry_column = source_internal.data_spark_columns[0]
            row_key = scol_for(source_frame, NATURAL_ORDER_COLUMN_NAME)
            if stateful_rng:
                # Natural-order IDs encode Spark partition IDs. Compress them
                # to row positions so fresh, equivalently seeded stateful RNGs
                # remain reproducible when the partition layout changes.
                reserved_columns = set(source_frame.columns)
                position_col = temp_column_name("position", reserved_columns)
                source_frame = _attach_ordered_sequence_column(
                    source_frame,
                    scol_for(source_frame, NATURAL_ORDER_COLUMN_NAME),
                    position_col,
                )
                row_key = F.col(position_col)
            spark_expr = _sample_points_expression(
                geometry_column,
                F.lit(normalized_size),
                seed_column(row_key),
                fallback_srid,
            )
            return GeoSeries(
                self._query_geometry_column(
                    spark_expr,
                    source_frame,
                    returns_geom=True,
                ).rename("sampled_points")
            )

        size_type_is_integral = size_series is None or isinstance(
            size_series.spark.data_type, IntegralType
        )

        reserved_columns = set(self._internal.spark_frame.columns)
        if size_series is not None:
            reserved_columns.update(size_series._internal.spark_frame.columns)

        geometry_value_col = temp_column_name("geometry", reserved_columns)
        size_value_col = temp_column_name("size", reserved_columns)
        position_col = temp_column_name("position", reserved_columns)
        right_present_col = temp_column_name("right_present", reserved_columns)

        if size_series is not None and same_anchor(self, size_series):
            source_internal = self._internal
            source_frame = source_internal.spark_frame.select(
                self.spark.column.alias(geometry_value_col),
                size_series.spark.column.alias(size_value_col),
                *[
                    index_col.alias(index_name)
                    for index_col, index_name in zip(
                        source_internal.index_spark_columns,
                        source_internal.index_spark_column_names,
                    )
                ],
                scol_for(
                    source_internal.spark_frame,
                    NATURAL_ORDER_COLUMN_NAME,
                ).alias(NATURAL_ORDER_COLUMN_NAME),
            )
            row_key = F.col(NATURAL_ORDER_COLUMN_NAME)
            if stateful_rng:
                # A dense position keeps stateful RNG results stable across
                # equivalent partition layouts. Both values already share one
                # plan, so only the source needs to be sequenced.
                source_frame = _attach_ordered_sequence_column(
                    source_frame,
                    row_key,
                    position_col,
                )
                row_key = F.col(position_col)

            size_value = F.col(size_value_col)
            if not size_type_is_integral:
                size_value = F.raise_error(
                    F.lit("sample size values must be integers")
                ).cast("long")
            spark_expr = _sample_points_expression(
                F.col(geometry_value_col),
                size_value,
                seed_column(row_key),
                fallback_srid,
            )
            return GeoSeries(
                self._query_geometry_column(
                    spark_expr,
                    source_frame,
                    returns_geom=True,
                ).rename("sampled_points")
            )

        left_frame = self._internal.spark_frame.select(
            self.spark.column.alias(geometry_value_col),
            *[
                index_col.alias(index_name)
                for index_col, index_name in zip(
                    self._internal.index_spark_columns,
                    self._internal.index_spark_column_names,
                )
            ],
            scol_for(self._internal.spark_frame, NATURAL_ORDER_COLUMN_NAME).alias(
                NATURAL_ORDER_COLUMN_NAME
            ),
        )
        left_frame = _attach_ordered_sequence_column(
            left_frame,
            F.col(NATURAL_ORDER_COLUMN_NAME),
            position_col,
        )
        if size_series is not None:
            right_order_col = temp_column_name("right_order", reserved_columns)
            right_frame = size_series._internal.spark_frame.select(
                size_series.spark.column.alias(size_value_col),
                scol_for(
                    size_series._internal.spark_frame,
                    NATURAL_ORDER_COLUMN_NAME,
                ).alias(right_order_col),
                F.lit(True).alias(right_present_col),
            )
            right_frame = _attach_ordered_sequence_column(
                right_frame,
                F.col(right_order_col),
                position_col,
            )
        else:
            # A local sequence already has a driver-side position. Keep those
            # positions as Spark rows instead of sorting a temporary
            # pandas-on-Spark Series or embedding a large Catalyst literal.
            right_schema = StructType(
                [
                    StructField(position_col, LongType(), nullable=False),
                    StructField(size_value_col, LongType(), nullable=False),
                    StructField(right_present_col, BooleanType(), nullable=False),
                ]
            )
            # Materialize the validated values once before constructing the
            # explicitly typed Spark DataFrame, including for an empty input.
            right_rows = [
                (position, size_value, True)
                for position, size_value in enumerate(local_sizes)
            ]
            right_frame = self._internal.spark_frame.sparkSession.createDataFrame(
                right_rows,
                schema=right_schema,
            )
        # GeoPandas zips geometries with array-like sizes: missing sizes are an
        # error, while extra sizes are ignored (including for an empty source).
        aligned_frame = left_frame.join(
            right_frame, on=position_col, how="left"
        ).orderBy(position_col)

        size_value = F.col(size_value_col)
        if not size_type_is_integral:
            # Keep validation lazy so an empty source follows GeoPandas and
            # returns empty even when the unused size Series has another dtype.
            size_value = F.raise_error(
                F.lit("sample size values must be integers")
            ).cast("long")

        spark_expr = _sample_points_expression(
            F.col(geometry_value_col),
            size_value,
            seed_column(F.col(position_col)),
            fallback_srid,
        )
        spark_expr = F.when(
            F.col(right_present_col).isNull(),
            F.raise_error(
                F.lit("Length of sample sizes does not match length of GeoSeries")
            ),
        ).otherwise(spark_expr)
        return GeoSeries(
            self._query_geometry_column(
                spark_expr,
                aligned_frame,
                returns_geom=True,
            ).rename("sampled_points")
        )

    def segmentize(self, max_segment_length):
        other_series, extended = self._make_series_of_val(max_segment_length)
        align = not extended

        spark_expr = stf.ST_Segmentize(F.col("L"), F.col("R"))
        return self._row_wise_operation(
            spark_expr,
            other_series,
            align=align,
            returns_geom=True,
        )

    def affine_transform(self, matrix) -> "GeoSeries":
        invalid_matrix_types = (
            str,
            bytes,
            bytearray,
            dict,
            set,
            frozenset,
            PandasOnSparkSeries,
            PandasOnSparkDataFrame,
            pspd.Index,
        )
        if (
            isinstance(matrix, invalid_matrix_types)
            or not hasattr(matrix, "__len__")
            or not hasattr(matrix, "__iter__")
        ):
            raise TypeError("'matrix' must be a local ordered sequence")

        try:
            matrix_length = len(matrix)
        except (TypeError, ValueError, OverflowError) as exc:
            raise TypeError("'matrix' must be a local ordered sequence") from exc

        if matrix_length not in (6, 12):
            raise ValueError("'matrix' expects either 6 or 12 coefficients")

        try:
            matrix = tuple(matrix)
        except (TypeError, ValueError) as exc:
            raise TypeError("'matrix' must be a local ordered sequence") from exc

        if len(matrix) not in (6, 12):
            raise ValueError("'matrix' expects either 6 or 12 coefficients")

        coefficients = [
            _normalize_affine_scalar(
                coefficient, "'matrix' must contain only numeric coefficients"
            )
            for coefficient in matrix
        ]

        if len(coefficients) == 6:
            a, b, d, e, xoff, yoff = coefficients
            spark_expr = stf.ST_Affine(self.spark.column, a, b, d, e, xoff, yoff)
        else:
            a, b, c, d, e, f, g, h, i, xoff, yoff, zoff = coefficients
            # ST_Affine's Python wrapper lists the 2D coefficients first, so
            # reorder the GeoPandas matrix before selecting its 3D overload.
            spark_expr = stf.ST_Affine(
                self.spark.column,
                a,
                b,
                d,
                e,
                xoff,
                yoff,
                c,
                f,
                g,
                h,
                i,
                zoff,
            )

        return self._query_geometry_column(spark_expr, returns_geom=True)

    def transform(self, transformation, include_z=False):
        if not callable(transformation):
            raise TypeError("'transformation' must be callable")
        if parse_version(pyspark.__version__) < parse_version("3.5.0"):
            raise NotImplementedError("transform requires Spark 3.5 or newer")
        if parse_version(shapely.__version__) < parse_version("2.0.0"):
            raise ImportError("transform requires Shapely 2.0 or newer")

        @sedona_vectorized_udf(
            return_type=geometry_type(), udf_type=SedonaUDFType.GEO_SERIES
        )
        def transform_batch(batch: gpd.GeoSeries) -> gpd.GeoSeries:
            return gpd.GeoSeries(
                shapely.transform(
                    np.asarray(batch.array), transformation, include_z=include_z
                ),
                index=batch.index,
            )

        # GeometryUDT's Python serializer does not retain SRIDs. Restore them
        # from the input column without resolving CRS metadata on the driver.
        transformed = stf.ST_SetSRID(
            transform_batch(self.spark.column), stf.ST_SRID(self.spark.column)
        )
        return self._query_geometry_column(transformed, returns_geom=True)

    def rotate(self, angle, origin="center", use_radians=False) -> "GeoSeries":
        import math

        if not use_radians:
            angle = angle * math.pi / 180.0
        if isinstance(origin, str):
            if origin == "center":
                origin_x = stf.ST_X(stf.ST_Centroid(stf.ST_Envelope(self.spark.column)))
                origin_y = stf.ST_Y(stf.ST_Centroid(stf.ST_Envelope(self.spark.column)))
                spark_expr = stf.ST_Rotate(self.spark.column, angle, origin_x, origin_y)
            elif origin == "centroid":
                origin_x = stf.ST_X(stf.ST_Centroid(self.spark.column))
                origin_y = stf.ST_Y(stf.ST_Centroid(self.spark.column))
                spark_expr = stf.ST_Rotate(self.spark.column, angle, origin_x, origin_y)
            else:
                raise ValueError(
                    f"origin must be 'center', 'centroid', a Point, or (x, y) tuple, got {origin!r}"
                )
        elif isinstance(origin, (tuple, list)) and len(origin) == 2:
            spark_expr = stf.ST_Rotate(
                self.spark.column, angle, float(origin[0]), float(origin[1])
            )
        elif isinstance(origin, shapely.geometry.Point):
            spark_expr = stf.ST_Rotate(self.spark.column, angle, origin.x, origin.y)
        else:
            raise TypeError(
                "origin must be 'center', 'centroid', a Point, or a two-element tuple/list"
            )
        return self._query_geometry_column(spark_expr, returns_geom=True)

    def scale(self, xfact=1.0, yfact=1.0, zfact=1.0, origin="center") -> "GeoSeries":
        xfact = _normalize_affine_scalar(xfact, "'xfact' must be a numeric scalar")
        yfact = _normalize_affine_scalar(yfact, "'yfact' must be a numeric scalar")
        zfact = _normalize_affine_scalar(zfact, "'zfact' must be a numeric scalar")

        geometry = self.spark.column
        origin_x, origin_y, origin_z = _interpret_origin(geometry, origin, with_z=True)

        xoff = origin_x - origin_x * F.lit(xfact)
        yoff = origin_y - origin_y * F.lit(yfact)
        zoff = origin_z - origin_z * F.lit(zfact)

        # ST_Affine's Python wrapper order is geometry, a, b, d, e, xoff,
        # yoff, c, f, g, h, i, zoff. Use its 3D overload for zfact while
        # keeping 2D input geometries 2D.
        scaled = stf.ST_Affine(
            geometry,
            xfact,
            0.0,
            0.0,
            yfact,
            xoff,
            yoff,
            0.0,
            0.0,
            0.0,
            0.0,
            zfact,
            zoff,
        )
        spark_expr = F.when(stf.ST_IsEmpty(geometry), geometry).otherwise(scaled)
        return self._query_geometry_column(spark_expr, returns_geom=True)

    def skew(self, xs=0.0, ys=0.0, origin="center", use_radians=False) -> "GeoSeries":
        import math

        xs = _normalize_affine_scalar(xs, "'xs' must be a numeric scalar")
        ys = _normalize_affine_scalar(ys, "'ys' must be a numeric scalar")
        if not isinstance(use_radians, (bool, np.bool_, int, np.integer)):
            raise TypeError("'use_radians' must be a boolean")

        if not bool(use_radians):
            xs = xs * math.pi / 180.0
            ys = ys * math.pi / 180.0
        tan_x = math.tan(xs)
        tan_y = math.tan(ys)
        if abs(tan_x) < 2.5e-16:
            tan_x = 0.0
        if abs(tan_y) < 2.5e-16:
            tan_y = 0.0

        geometry = self.spark.column
        origin_x, origin_y = _interpret_origin(geometry, origin, with_z=False)

        xoff = -origin_y * F.lit(tan_x)
        yoff = -origin_x * F.lit(tan_y)
        skewed = stf.ST_Affine(
            geometry,
            1.0,
            tan_x,
            tan_y,
            1.0,
            xoff,
            yoff,
        )
        spark_expr = F.when(stf.ST_IsEmpty(geometry), geometry).otherwise(skewed)
        return self._query_geometry_column(spark_expr, returns_geom=True)

    def translate(self, xoff=0.0, yoff=0.0, zoff=0.0) -> "GeoSeries":
        xoff = _normalize_affine_scalar(xoff, "'xoff' must be a numeric scalar")
        yoff = _normalize_affine_scalar(yoff, "'yoff' must be a numeric scalar")
        zoff = _normalize_affine_scalar(zoff, "'zoff' must be a numeric scalar")
        spark_expr = stf.ST_Translate(self.spark.column, xoff, yoff, zoff)
        return self._query_geometry_column(spark_expr, returns_geom=True)

    def force_2d(self) -> "GeoSeries":
        spark_expr = stf.ST_Force2D(self.spark.column)
        return self._query_geometry_column(spark_expr, returns_geom=True)

    def force_3d(self, z=0.0) -> "GeoSeries":
        other_series, extended = self._make_series_of_val(z)
        align = not extended

        spark_expr = stf.ST_Force3D(F.col("L"), F.col("R"))
        return self._row_wise_operation(
            spark_expr,
            other_series,
            align=align,
            returns_geom=True,
        )

    def line_merge(self, directed=False):
        if directed:
            raise NotImplementedError(
                "Sedona does not support directed line_merge; "
                "the 'directed' argument must be False."
            )
        spark_expr = stf.ST_LineMerge(self.spark.column)
        return self._query_geometry_column(
            spark_expr,
            returns_geom=True,
        )

    def build_area(self, node=True):
        if self._is_empty():
            return GeoSeries([], name="polygons", crs=None)

        if node:
            aggr_expr = sta.ST_Union_Aggr(self.spark.column)
        else:
            aggr_expr = sta.ST_Collect_Agg(self.spark.column)

        build_expr = stf.ST_BuildArea(aggr_expr)
        dump_expr = F.explode(stf.ST_Dump(build_expr))

        sdf = self._internal.spark_frame.select(dump_expr.alias("polygons"))

        if not sdf.take(1):
            return GeoSeries([], name="polygons", crs=self.crs)

        from pyspark.pandas.internal import InternalField

        internal = InternalFrame(
            spark_frame=sdf,
            index_spark_columns=None,
            column_labels=[("polygons",)],
            data_spark_columns=[scol_for(sdf, "polygons")],
            data_fields=[InternalField(np.dtype("object"), sdf.schema["polygons"])],
            column_label_names=[("polygons",)],
        )
        ps_series = first_series(PandasOnSparkDataFrame(internal))
        ps_series.rename("polygons", inplace=True)
        result = GeoSeries(ps_series, crs=self.crs)
        return result

    def polygonize(self, node=True, full=False):
        if full:
            raise NotImplementedError(
                "Sedona does not support full=True for polygonize."
            )

        if self._is_empty():
            return GeoSeries([], name="polygons", crs=None)

        if node:
            aggr_expr = sta.ST_Union_Aggr(self.spark.column)
        else:
            aggr_expr = sta.ST_Collect_Agg(self.spark.column)

        poly_expr = stf.ST_Polygonize(aggr_expr)
        dump_expr = F.explode(stf.ST_Dump(poly_expr))

        sdf = self._internal.spark_frame.select(dump_expr.alias("polygons"))

        if not sdf.take(1):
            return GeoSeries([], name="polygons", crs=self.crs)

        from pyspark.pandas.internal import InternalField

        internal = InternalFrame(
            spark_frame=sdf,
            index_spark_columns=None,
            column_labels=[("polygons",)],
            data_spark_columns=[scol_for(sdf, "polygons")],
            data_fields=[InternalField(np.dtype("object"), sdf.schema["polygons"])],
            column_label_names=[("polygons",)],
        )
        ps_series = first_series(PandasOnSparkDataFrame(internal))
        ps_series.rename("polygons", inplace=True)
        result = GeoSeries(ps_series, crs=self.crs)
        return result

    # ============================================================================
    # GEOMETRIC OPERATIONS
    # ============================================================================

    @property
    def unary_union(self):
        import warnings

        warnings.warn(
            "The 'unary_union' attribute is deprecated, use the 'union_all()' method instead.",
            FutureWarning,
            stacklevel=2,
        )
        return self.union_all()

    def union_all(self, method="unary", grid_size=None) -> BaseGeometry:
        if grid_size is not None:
            raise NotImplementedError("Sedona does not support the grid_size argument")
        if method != "unary":
            import warnings

            warnings.warn(
                f"Sedona does not support manually specifying different union methods. Ignoring non-default method argument of {method}"
            )

        if self._is_empty():
            # While it's not explicitly defined in GeoPandas docs, this is what GeoPandas returns for empty GeoSeries.
            # If it ever changes for some reason, we'll catch that with the test
            from shapely.geometry import GeometryCollection

            return GeometryCollection()

        spark_expr = sta.ST_Union_Aggr(self.spark.column)
        tmp = self._query_geometry_column(spark_expr, returns_geom=False, is_aggr=True)

        return tmp.to_pandas().iloc[0]

    def intersection_all(self) -> BaseGeometry:
        if self._is_empty():
            from shapely.geometry import GeometryCollection

            return GeometryCollection()
        spark_expr = sta.ST_Intersection_Aggr(self.spark.column)
        tmp = self._query_geometry_column(spark_expr, returns_geom=False, is_aggr=True)

        return tmp.to_pandas().iloc[0]

    def crosses(self, other, align=None) -> pspd.Series:
        other_series, extended = self._make_series_of_val(other)
        align = False if extended else align

        spark_expr = stp.ST_Crosses(F.col("L"), F.col("R"))
        result = self._row_wise_operation(
            spark_expr,
            other_series,
            align,
            default_val=False,
        )

        return _to_bool(result)

    def disjoint(self, other, align=None) -> pspd.Series:
        other_series, extended = self._make_series_of_val(other)
        align = False if extended else align

        spark_expr = stp.ST_Disjoint(F.col("L"), F.col("R"))
        result = self._row_wise_operation(
            spark_expr,
            other_series,
            align,
            default_val=False,
        )
        return _to_bool(result)

    def intersects(
        self, other: Union["GeoSeries", BaseGeometry], align: Union[bool, None] = None
    ) -> pspd.Series:
        other_series, extended = self._make_series_of_val(other)
        align = False if extended else align

        spark_expr = stp.ST_Intersects(F.col("L"), F.col("R"))
        result = self._row_wise_operation(
            spark_expr,
            other_series,
            align,
            default_val=False,
        )
        return _to_bool(result)

    def overlaps(self, other, align=None) -> pspd.Series:
        # Note: We cannot efficiently match GeoPandas behavior because Sedona's ST_Overlaps returns True for equal geometries.
        # ST_Overlaps(`L`, `R`) AND ST_Equals(`L`, `R`) does not work because ST_Equals errors on invalid geometries

        other_series, extended = self._make_series_of_val(other)
        align = False if extended else align

        spark_expr = stp.ST_Overlaps(F.col("L"), F.col("R"))
        result = self._row_wise_operation(
            spark_expr,
            other_series,
            align,
            default_val=False,
        )
        return _to_bool(result)

    def touches(self, other, align=None) -> pspd.Series:
        other_series, extended = self._make_series_of_val(other)
        align = False if extended else align

        spark_expr = stp.ST_Touches(F.col("L"), F.col("R"))
        result = self._row_wise_operation(
            spark_expr,
            other_series,
            align,
            default_val=False,
        )
        return _to_bool(result)

    def within(self, other, align=None) -> pspd.Series:
        other_series, extended = self._make_series_of_val(other)
        align = False if extended else align

        spark_expr = stp.ST_Within(F.col("L"), F.col("R"))
        result = self._row_wise_operation(
            spark_expr,
            other_series,
            align,
            default_val=False,
        )
        return _to_bool(result)

    def covers(self, other, align=None) -> pspd.Series:
        other_series, extended = self._make_series_of_val(other)
        align = False if extended else align

        spark_expr = stp.ST_Covers(F.col("L"), F.col("R"))
        result = self._row_wise_operation(
            spark_expr,
            other_series,
            align,
            default_val=False,
        )
        return _to_bool(result)

    def covered_by(self, other, align=None) -> pspd.Series:
        other_series, extended = self._make_series_of_val(other)
        align = False if extended else align

        spark_expr = stp.ST_CoveredBy(F.col("L"), F.col("R"))
        result = self._row_wise_operation(
            spark_expr,
            other_series,
            align,
            default_val=False,
        )
        return _to_bool(result)

    def distance(self, other, align=None) -> pspd.Series:
        other_series, extended = self._make_series_of_val(other)
        align = False if extended else align

        spark_expr = stf.ST_Distance(F.col("L"), F.col("R"))
        result = self._row_wise_operation(
            spark_expr,
            other_series,
            align,
            default_val=None,
        )
        return result

    def frechet_distance(self, other, align=None, densify=None) -> pspd.Series:
        if densify is not None:
            raise NotImplementedError(
                "Sedona does not support the densify parameter for frechet_distance."
            )

        other_series, extended = self._make_series_of_val(other)
        align = False if extended else align

        spark_expr = stf.ST_FrechetDistance(F.col("L"), F.col("R"))
        result = self._row_wise_operation(
            spark_expr,
            other_series,
            align,
            default_val=None,
        )
        return result

    def hausdorff_distance(self, other, align=None, densify=None) -> pspd.Series:
        other_series, extended = self._make_series_of_val(other)
        align = False if extended else align

        if densify is not None:
            spark_expr = stf.ST_HausdorffDistance(F.col("L"), F.col("R"), densify)
        else:
            spark_expr = stf.ST_HausdorffDistance(F.col("L"), F.col("R"))
        result = self._row_wise_operation(
            spark_expr,
            other_series,
            align,
            default_val=None,
        )
        return result

    def geom_equals(self, other, align=None) -> pspd.Series:
        return self._geom_equals_impl(other, align, warning_stacklevel=4)

    def _geom_equals_impl(
        self,
        other,
        align,
        *,
        warning_stacklevel: int,
    ) -> pspd.Series:
        other_series, extended = self._make_series_of_val(other)
        align = False if extended else align
        other_series, other_crs = self._geometry_series_and_crs(
            other_series,
            extended,
        )
        if other_crs is not NO_CRS_OVERRIDE:
            warn_crs_mismatch(
                self.crs,
                other_crs,
                stacklevel=warning_stacklevel,
            )

        spark_expr = stp.ST_Equals(F.col("L"), F.col("R"))
        result = self._row_wise_operation(
            spark_expr,
            other_series,
            align,
            returns_geom=False,
            default_val=False,
            alignment_warning_stacklevel=warning_stacklevel + 1,
        )
        return _to_bool(result)

    def geom_equals_exact(self, other, tolerance, align=None) -> pspd.Series:
        return self._geom_equals_exact_impl(
            other,
            tolerance,
            align,
            warning_stacklevel=4,
        )

    def _geom_equals_exact_impl(
        self,
        other,
        tolerance,
        align,
        *,
        warning_stacklevel: int,
    ) -> pspd.Series:
        tolerance = _normalize_numeric_scalar(
            tolerance, "'tolerance' must be a numeric scalar"
        )

        if isinstance(other, BaseGeometry):
            other_geometry = _geometry_literal(other)
            spark_expr = stp.ST_EqualsExact(
                self.spark.column, other_geometry, tolerance
            )
            result = self._boolean_result_preserving_index(
                F.coalesce(spark_expr, F.lit(False)),
                self._internal.spark_frame,
                self._internal.index_spark_columns,
                self._internal.index_fields,
                self._internal.index_names,
            )
            return _to_bool(result)

        if not isinstance(other, (GeoSeries, GeoDataFrame, PandasOnSparkSeries)):
            raise TypeError(
                "'other' must be a GeoSeries, GeoDataFrame, "
                "pandas-on-Spark Series, or geometry"
            )

        other_series, extended = self._make_series_of_val(other)
        align = False if extended else align
        other_series, other_crs = self._geometry_series_and_crs(
            other_series,
            extended,
        )
        if other_crs is not NO_CRS_OVERRIDE:
            warn_crs_mismatch(
                self.crs,
                other_crs,
                stacklevel=warning_stacklevel,
            )

        return self._geom_equals_exact_series(
            other_series,
            tolerance,
            align,
            alignment_warning_stacklevel=warning_stacklevel + 2,
        )

    def _geometry_series_and_crs(self, other, extended):
        """Normalize a geometry Series and return its CRS when applicable."""
        if extended:
            return other, NO_CRS_OVERRIDE
        if isinstance(other, GeoSeries):
            return other, other.crs
        if isinstance(other, PandasOnSparkSeries):
            internal = other._psdf._internal
            column_label = other._column_label
            if column_label not in internal.column_labels:
                if len(internal.column_labels) != 1:
                    return other, NO_CRS_OVERRIDE
                # pandas-on-Spark may expose an unnamed Series as ``None``
                # while its one-column InternalFrame uses ``(None,)``.
                other = first_series(PandasOnSparkDataFrame(internal))
            geometry_series = GeoSeries(other)
            return geometry_series, geometry_series.crs
        return other, NO_CRS_OVERRIDE

    def geom_equals_identical(self, other, align=None) -> pspd.Series:
        if isinstance(other, BaseGeometry):
            # JTS's WKB reader loses measure metadata on typed empty values,
            # while its WKT reader retains the explicit M/ZM layout tags.
            if other.is_empty:
                other_wkt = other.wkt
                if other.geom_type == "LinearRing":
                    # GeometryUDT stores standalone rings as LineStrings.
                    other_wkt = other_wkt.replace("LINEARRING", "LINESTRING", 1)
                other_geometry = stc.ST_GeomFromWKT(F.lit(other_wkt))
            else:
                other_geometry = _geometry_literal(other)
            spark_expr = stp.ST_EqualsIdentical(
                self.spark.column,
                other_geometry,
            )
            result = self._boolean_result_preserving_index(
                F.coalesce(spark_expr, F.lit(False)),
                self._internal.spark_frame,
                self._internal.index_spark_columns,
                self._internal.index_fields,
                self._internal.index_names,
            )
            return _to_bool(result)

        if not isinstance(other, (GeoSeries, GeoDataFrame, PandasOnSparkSeries)):
            raise TypeError(
                "'other' must be a GeoSeries, GeoDataFrame, "
                "pandas-on-Spark Series, or geometry"
            )

        other_series, extended = self._make_series_of_val(other)
        align = False if extended else align
        if isinstance(other_series, GeoSeries):
            warn_crs_mismatch(self.crs, other_series.crs)

        return self._geom_equals_identical_series(other_series, align)

    def interpolate(self, distance, normalized=False) -> "GeoSeries":
        other_series, extended = self._make_series_of_val(distance)
        align = not extended

        if normalized:
            spark_expr = stf.ST_LineInterpolatePoint(F.col("L"), F.col("R"))
        else:
            length = stf.ST_Length(F.col("L"))
            fraction = F.when(length == 0, F.lit(0.0)).otherwise(F.col("R") / length)
            spark_expr = stf.ST_LineInterpolatePoint(F.col("L"), fraction)
        return self._row_wise_operation(
            spark_expr,
            other_series,
            align=align,
            returns_geom=True,
        )

    def project(self, other, normalized=False, align=None) -> pspd.Series:
        other_series, extended = self._make_series_of_val(other)
        align = False if extended else align

        if normalized:
            spark_expr = stf.ST_LineLocatePoint(F.col("L"), F.col("R"))
        else:
            locate = stf.ST_LineLocatePoint(F.col("L"), F.col("R"))
            length = stf.ST_Length(F.col("L"))
            spark_expr = F.when(locate.isNull(), F.lit(None)).otherwise(
                F.when(length == 0, F.lit(0.0)).otherwise(locate * length)
            )
        result = self._row_wise_operation(
            spark_expr,
            other_series,
            align,
            default_val=None,
        )
        return result

    def intersection(
        self, other: Union["GeoSeries", BaseGeometry], align: Union[bool, None] = None
    ) -> "GeoSeries":
        other_series, extended = self._make_series_of_val(other)
        align = False if extended else align

        # GeoPandas evaluates the coordinates as they are, whatever the two CRSs,
        # and ST_Intersection takes no mixed SRIDs: the right side gets the left's.
        right_geometry = stf.ST_SetSRID(F.col("R"), stf.ST_SRID(F.col("L")))
        spark_expr = stf.ST_Intersection(F.col("L"), right_geometry)
        result = self._row_wise_operation(
            spark_expr,
            other_series,
            align,
            returns_geom=True,
            default_val=None,
        )
        return result

    def shortest_line(self, other, align=None) -> "GeoSeries":
        other_series, extended = self._make_series_of_val(other)
        align = False if extended else align

        spark_expr = stf.ST_ShortestLine(F.col("L"), F.col("R"))
        return self._row_wise_operation(
            spark_expr,
            other_series,
            align=align,
            returns_geom=True,
        )

    def shared_paths(self, other, align=None) -> "GeoSeries":
        if isinstance(other, BaseGeometry):
            other_geometry = _geometry_literal(other)
            # A standalone Shapely geometry carries no SRID. When CRS metadata
            # is available, use its scalar SRID so Catalyst can fold this whole
            # literal expression instead of copying the geometry for every row.
            has_crs_metadata, metadata_crs = read_crs_metadata(
                self._internal.data_fields[0]
            )
            if has_crs_metadata:
                scalar_srid = (
                    (metadata_crs.to_epsg() or 0) if metadata_crs is not None else 0
                )
                other_geometry = stf.ST_SetSRID(other_geometry, scalar_srid)
            else:
                # Spark-created geometry columns may carry an SRID without CRS
                # metadata, so retain per-row SRID matching for that case.
                other_geometry = stf.ST_SetSRID(
                    other_geometry, stf.ST_SRID(self.spark.column)
                )
            spark_expr = stf.ST_SharedPaths(self.spark.column, other_geometry)
            return self._query_geometry_column(spark_expr, returns_geom=True)

        if not isinstance(other, (GeoSeries, GeoDataFrame, PandasOnSparkSeries)):
            raise TypeError(
                "'other' must be a GeoSeries, GeoDataFrame, "
                "pandas-on-Spark Series, or geometry"
            )

        other_series, extended = self._make_series_of_val(other)
        align = False if extended else align
        normalize_right_srid = True
        if isinstance(other_series, GeoSeries):
            left_crs = self.crs
            right_crs = other_series.crs
            normalize_right_srid = warn_crs_mismatch(left_crs, right_crs)

        # GeoPandas warns for a CRS mismatch but still evaluates coordinates
        # as-is. Assigning the left SRID here preserves that layer contract;
        # direct ST_SharedPaths calls remain PostGIS-strict about mixed SRIDs.
        right_geometry = F.col("R")
        if normalize_right_srid:
            right_geometry = stf.ST_SetSRID(right_geometry, stf.ST_SRID(F.col("L")))
        spark_expr = stf.ST_SharedPaths(F.col("L"), right_geometry)
        return self._row_wise_operation(
            spark_expr,
            other_series,
            align,
            returns_geom=True,
            validate_alignment=True,
        )

    def snap(self, other, tolerance, align=None) -> "GeoSeries":
        if not isinstance(tolerance, (float, int)):
            raise NotImplementedError(
                "Array-like values for tolerance are not supported yet."
            )

        # Both sgpd and gpd implementations simply call the snap functions
        # in JTS and GEOs, respectively. The results often differ slightly, but these
        # must be differences inside of the engines themselves.

        other_series, extended = self._make_series_of_val(other)
        align = False if extended else align

        spark_expr = stf.ST_Snap(F.col("L"), _right_with_left_srid(), tolerance)
        result = self._row_wise_operation(
            spark_expr,
            other_series,
            align,
            returns_geom=True,
        )
        return result

    def _result_preserving_index(
        self,
        spark_col: PySparkColumn,
        df: pyspark.sql.DataFrame,
        index_spark_columns: List[PySparkColumn],
        index_fields: List,
        index_names: List,
        returns_geom: bool = False,
        keep_name: bool = False,
    ) -> Union["GeoSeries", pspd.Series]:
        """Build a Series while retaining every result index level."""
        result_index_names = [
            f"__index_level_{level}__" for level in range(len(index_spark_columns))
        ]
        # Series names are arbitrary hashable Python objects, while Spark
        # aliases must be strings. Keep the physical name private and apply
        # the logical Series name only after rebuilding the result.
        result_name = SPARK_DEFAULT_SERIES_NAME
        result_field = None
        if returns_geom:
            result_field = self._internal.data_fields[0].copy(name=result_name)
            result_column = spark_col.alias(result_name, metadata=result_field.metadata)
        else:
            result_column = spark_col.alias(result_name)
        sdf = df.select(
            result_column,
            *[
                index_col.alias(result_index_name)
                for index_col, result_index_name in zip(
                    index_spark_columns, result_index_names
                )
            ],
            scol_for(df, NATURAL_ORDER_COLUMN_NAME),
        )

        schema_fields = {field.name: field for field in sdf.schema.fields}
        result_index_fields = [
            source_field.copy(
                name=result_index_name,
                spark_type=schema_fields[result_index_name].dataType,
                nullable=schema_fields[result_index_name].nullable,
                metadata=schema_fields[result_index_name].metadata,
            )
            for source_field, result_index_name in zip(index_fields, result_index_names)
        ]
        if result_field is None:
            result_field = InternalField.from_struct_field(schema_fields[result_name])
        else:
            result_schema_field = schema_fields[result_name]
            result_field = result_field.copy(
                spark_type=result_schema_field.dataType,
                nullable=result_schema_field.nullable,
                metadata=result_schema_field.metadata,
            )
        internal = InternalFrame(
            spark_frame=sdf,
            index_spark_columns=[
                scol_for(sdf, result_index_name)
                for result_index_name in result_index_names
            ],
            index_names=index_names,
            index_fields=result_index_fields,
            column_labels=[(result_name,)],
            data_spark_columns=[scol_for(sdf, result_name)],
            data_fields=[result_field],
            column_label_names=[None],
        )
        result = first_series(PandasOnSparkDataFrame(internal)).rename(
            self.name if keep_name else None
        )
        return GeoSeries(result) if returns_geom else result

    def _boolean_result_preserving_index(
        self,
        spark_col: PySparkColumn,
        df: pyspark.sql.DataFrame,
        index_spark_columns: List[PySparkColumn],
        index_fields: List,
        index_names: List,
    ) -> pspd.Series:
        """Build a boolean Series while retaining every result index level."""
        return self._result_preserving_index(
            spark_col,
            df,
            index_spark_columns,
            index_fields,
            index_names,
        )

    def _align_binary_geometry_series(
        self,
        other: pspd.Series,
        align: Union[bool, None],
        validate_alignment: bool = True,
        warning_stacklevel: int = 3,
    ):
        """Align two geometry Series and preserve every resulting index level."""
        position_col = "__binary_geometry_position__"
        left_present_col = "__binary_geometry_left_present__"
        right_present_col = "__binary_geometry_right_present__"
        left_order_col = "__binary_geometry_left_order__"
        right_order_col = "__binary_geometry_right_order__"

        left_index_aliases = [
            f"__binary_geometry_left_index_{level}__"
            for level in range(len(self._internal.index_spark_columns))
        ]
        right_index_aliases = [
            f"__binary_geometry_right_index_{level}__"
            for level in range(len(other._internal.index_spark_columns))
        ]

        left_frame = self._internal.spark_frame.select(
            self.spark.column.alias("L"),
            *[
                index_col.alias(alias)
                for index_col, alias in zip(
                    self._internal.index_spark_columns, left_index_aliases
                )
            ],
            scol_for(self._internal.spark_frame, NATURAL_ORDER_COLUMN_NAME).alias(
                left_order_col
            ),
            F.lit(True).alias(left_present_col),
        )
        right_frame = other._internal.spark_frame.select(
            other.spark.column.alias("R"),
            *[
                index_col.alias(alias)
                for index_col, alias in zip(
                    other._internal.index_spark_columns, right_index_aliases
                )
            ],
            scol_for(other._internal.spark_frame, NATURAL_ORDER_COLUMN_NAME).alias(
                right_order_col
            ),
            F.lit(True).alias(right_present_col),
        )
        left_frame = InternalFrame.attach_distributed_sequence_column(
            left_frame.orderBy(left_order_col), position_col
        )
        right_frame = InternalFrame.attach_distributed_sequence_column(
            right_frame.orderBy(right_order_col), position_col
        )
        positional_join = left_frame.join(right_frame, on=position_col, how="outer")

        indices_match = False
        if validate_alignment:
            missing_side = (
                F.col(left_present_col).isNull() | F.col(right_present_col).isNull()
            )
            same_index_structure = len(left_index_aliases) == len(right_index_aliases)
            if same_index_structure:
                index_mismatch = missing_side
                for left_index, right_index in zip(
                    left_index_aliases, right_index_aliases
                ):
                    index_mismatch = index_mismatch | ~F.col(left_index).eqNullSafe(
                        F.col(right_index)
                    )
            else:
                index_mismatch = F.lit(True)

            status = (
                positional_join.select(
                    F.col(left_present_col),
                    F.col(right_present_col),
                    index_mismatch.alias("__index_mismatch__"),
                )
                .agg(
                    F.count(F.col(left_present_col)).alias("left_count"),
                    F.count(F.col(right_present_col)).alias("right_count"),
                    F.max(F.col("__index_mismatch__").cast("int")).alias(
                        "index_mismatch"
                    ),
                )
                .first()
            )
            left_count = status["left_count"]
            right_count = status["right_count"]
            lengths_match = left_count == right_count
            indices_match = (
                same_index_structure
                and lengths_match
                and not bool(status["index_mismatch"] or False)
            )

            if align is False and not lengths_match:
                raise ValueError(
                    "Lengths of inputs do not match. "
                    f"Left: {left_count}, Right: {right_count}"
                )

            if align is None and not indices_match:
                warnings.warn(
                    "The indices of the left and right GeoSeries' are not equal, "
                    "and therefore they will be aligned (reordering and/or "
                    "introducing missing values) before executing the operation. "
                    "If this alignment is the desired behaviour, you can silence "
                    "this warning by passing 'align=True'. If you don't want "
                    "alignment and protect yourself of accidentally aligning, "
                    "you can pass 'align=False'.",
                    stacklevel=warning_stacklevel,
                )

        if align is False or indices_match:
            result_index_columns = [
                f"__index_level_{level}__" for level in range(len(left_index_aliases))
            ]
            aligned_frame = positional_join.select(
                F.col("L"),
                F.col("R"),
                *[
                    F.col(left_index).alias(result_index)
                    for left_index, result_index in zip(
                        left_index_aliases, result_index_columns
                    )
                ],
                F.col(position_col).alias(NATURAL_ORDER_COLUMN_NAME),
            )
            result_index_fields = self._internal.index_fields
            result_index_names = self._internal.index_names
        else:
            left_index_names = self._internal.index_names
            right_index_names = other._internal.index_names
            left_level_count = len(left_index_aliases)
            right_level_count = len(right_index_aliases)

            if left_level_count == right_level_count == 1:
                join_pairs = [(0, 0)]
                output_levels = [(0, 0)]
                result_index_names = [
                    (
                        left_index_names[0]
                        if left_index_names[0] == right_index_names[0]
                        else None
                    )
                ]
                join_how = "outer"
                preserve_multiindex_order = False
            elif (
                left_level_count == right_level_count
                and left_index_names == right_index_names
            ):
                join_pairs = [(level, level) for level in range(left_level_count)]
                output_levels = join_pairs
                result_index_names = left_index_names
                join_how = "outer"
                preserve_multiindex_order = False
            else:
                left_name_positions = {}
                right_name_positions = {}
                for level, name in enumerate(left_index_names):
                    if name is not None:
                        left_name_positions.setdefault(name, []).append(level)
                for level, name in enumerate(right_index_names):
                    if name is not None:
                        right_name_positions.setdefault(name, []).append(level)

                shared_names = []
                for name in left_index_names:
                    if (
                        name is not None
                        and name in right_name_positions
                        and name not in shared_names
                    ):
                        shared_names.append(name)
                if not shared_names:
                    raise ValueError("cannot join with no overlapping index names")

                for name in shared_names:
                    if (
                        len(left_name_positions[name]) != 1
                        or len(right_name_positions[name]) != 1
                    ):
                        display_name = name[0] if len(name) == 1 else name
                        raise ValueError(
                            f"The name {display_name} occurs multiple times, "
                            "use a level number"
                        )

                join_pairs = [
                    (
                        left_name_positions[name][0],
                        right_name_positions[name][0],
                    )
                    for name in shared_names
                ]
                shared_right_levels = {right_level for _, right_level in join_pairs}

                if left_level_count == 1 or right_level_count == 1:
                    left_is_multiindex = left_level_count > 1
                    multiindex_names = (
                        left_index_names if left_is_multiindex else right_index_names
                    )
                    output_levels = []
                    for level in range(len(multiindex_names)):
                        if left_is_multiindex:
                            matching_right = next(
                                (
                                    right_level
                                    for left_level, right_level in join_pairs
                                    if left_level == level
                                ),
                                None,
                            )
                            output_levels.append((level, matching_right))
                        else:
                            matching_left = next(
                                (
                                    left_level
                                    for left_level, right_level in join_pairs
                                    if right_level == level
                                ),
                                None,
                            )
                            output_levels.append((matching_left, level))
                    result_index_names = multiindex_names
                    join_how = "left" if left_is_multiindex else "right"
                    preserve_multiindex_order = True
                else:
                    right_for_left = {
                        left_level: right_level
                        for left_level, right_level in join_pairs
                    }
                    output_levels = [
                        (left_level, right_for_left.get(left_level))
                        for left_level in range(left_level_count)
                    ]
                    output_levels.extend(
                        (None, right_level)
                        for right_level in range(right_level_count)
                        if right_level not in shared_right_levels
                    )
                    result_index_names = list(left_index_names)
                    result_index_names.extend(
                        right_index_names[right_level]
                        for right_level in range(right_level_count)
                        if right_level not in shared_right_levels
                    )
                    join_how = "outer"
                    preserve_multiindex_order = False

            result_index_columns = [
                f"__index_level_{level}__" for level in range(len(output_levels))
            ]

            left_alias = left_frame.alias("left")
            right_alias = right_frame.alias("right")
            first_left_level, first_right_level = join_pairs[0]
            join_condition = left_alias[
                left_index_aliases[first_left_level]
            ].eqNullSafe(right_alias[right_index_aliases[first_right_level]])
            for left_level, right_level in join_pairs[1:]:
                join_condition = join_condition & left_alias[
                    left_index_aliases[left_level]
                ].eqNullSafe(right_alias[right_index_aliases[right_level]])

            joined_by_index = left_alias.join(
                right_alias, on=join_condition, how=join_how
            )
            result_index_expressions = []
            for (left_level, right_level), result_index in zip(
                output_levels, result_index_columns
            ):
                if left_level is None:
                    index_expression = right_alias[right_index_aliases[right_level]]
                elif right_level is None:
                    index_expression = left_alias[left_index_aliases[left_level]]
                else:
                    index_expression = F.coalesce(
                        left_alias[left_index_aliases[left_level]],
                        right_alias[right_index_aliases[right_level]],
                    )
                result_index_expressions.append(index_expression.alias(result_index))

            selected_frame = joined_by_index.select(
                left_alias["L"].alias("L"),
                right_alias["R"].alias("R"),
                *result_index_expressions,
                left_alias[position_col].alias(left_order_col),
                right_alias[position_col].alias(right_order_col),
            )
            if preserve_multiindex_order:
                order_columns = (
                    [F.col(left_order_col), F.col(right_order_col)]
                    if left_level_count > 1
                    else [F.col(right_order_col), F.col(left_order_col)]
                )
            else:
                shared_result_levels = [
                    output_levels.index(join_pair) for join_pair in join_pairs
                ]
                remaining_result_levels = [
                    level
                    for level in range(len(result_index_columns))
                    if level not in shared_result_levels
                ]
                order_columns = [
                    F.col(result_index_columns[level]).asc_nulls_last()
                    for level in shared_result_levels + remaining_result_levels
                ]
                order_columns.extend(
                    [
                        F.col(left_order_col).asc_nulls_last(),
                        F.col(right_order_col).asc_nulls_last(),
                    ]
                )
            ordered_frame = selected_frame.orderBy(*order_columns)
            aligned_frame = InternalFrame.attach_distributed_sequence_column(
                ordered_frame.drop(left_order_col, right_order_col),
                NATURAL_ORDER_COLUMN_NAME,
            )
            aligned_schema = {
                field.name: field for field in aligned_frame.schema.fields
            }
            result_index_fields = [
                InternalField.from_struct_field(aligned_schema[result_index])
                for result_index in result_index_columns
            ]

        return (
            aligned_frame,
            result_index_columns,
            result_index_fields,
            result_index_names,
        )

    def _geom_equals_exact_series(
        self,
        other: pspd.Series,
        tolerance: float,
        align: Union[bool, None],
        alignment_warning_stacklevel: int = 5,
    ) -> pspd.Series:
        """Execute exact equality with GeoPandas-compatible row alignment."""
        spark_expr = stp.ST_EqualsExact(F.col("L"), F.col("R"), tolerance)
        return self._boolean_result_with_alignment(
            other,
            align,
            spark_expr,
            warning_stacklevel=alignment_warning_stacklevel,
        )

    def _geom_equals_identical_series(
        self,
        other: pspd.Series,
        align: Union[bool, None],
    ) -> pspd.Series:
        """Execute identical equality with GeoPandas-compatible row alignment."""
        spark_expr = stp.ST_EqualsIdentical(F.col("L"), F.col("R"))
        return self._boolean_result_with_alignment(other, align, spark_expr)

    def _boolean_result_with_alignment(
        self,
        other: pspd.Series,
        align: Union[bool, None],
        spark_expr: PySparkColumn,
        warning_stacklevel: int = 5,
    ) -> pspd.Series:
        """Evaluate a native boolean expression after binary row alignment."""
        (
            aligned_frame,
            result_index_columns,
            result_index_fields,
            result_index_names,
        ) = self._align_binary_geometry_series(
            other,
            align,
            warning_stacklevel=warning_stacklevel,
        )

        return _to_bool(
            self._boolean_result_preserving_index(
                F.coalesce(spark_expr, F.lit(False)),
                aligned_frame,
                [scol_for(aligned_frame, name) for name in result_index_columns],
                result_index_fields,
                result_index_names,
            )
        )

    def _align_single_index_series_lazily(
        self,
        other: pspd.Series,
        align: Union[bool, None],
    ):
        """Retain the established one-join plan for single-level indexes."""
        result_index_column = "__index_level_0__"
        left_source = self._internal.spark_frame
        right_source = other._internal.spark_frame

        if align is False:
            # Natural-order IDs are partition-dependent, so replace them with
            # distributed sequence IDs before positional pairing.
            left_frame = InternalFrame.attach_distributed_sequence_column(
                left_source.drop(NATURAL_ORDER_COLUMN_NAME),
                NATURAL_ORDER_COLUMN_NAME,
            ).select(
                self.spark.column.alias("L"),
                self._internal.index_spark_columns[0].alias(result_index_column),
                F.col(NATURAL_ORDER_COLUMN_NAME),
            )
            right_frame = InternalFrame.attach_distributed_sequence_column(
                right_source.drop(NATURAL_ORDER_COLUMN_NAME),
                NATURAL_ORDER_COLUMN_NAME,
            ).select(
                other.spark.column.alias("R"),
                F.col(NATURAL_ORDER_COLUMN_NAME),
            )
            aligned_frame = left_frame.join(
                right_frame,
                on=NATURAL_ORDER_COLUMN_NAME,
                how="outer",
            )
            result_index_names = self._internal.index_names
        else:
            left_frame = left_source.select(
                self.spark.column.alias("L"),
                self._internal.index_spark_columns[0].alias(result_index_column),
                scol_for(left_source, NATURAL_ORDER_COLUMN_NAME),
            )
            right_frame = right_source.select(
                other.spark.column.alias("R"),
                other._internal.index_spark_columns[0].alias(result_index_column),
            )
            aligned_frame = left_frame.join(
                right_frame,
                on=result_index_column,
                how="outer",
            )
            result_index_names = [
                (
                    self._internal.index_names[0]
                    if self._internal.index_names[0] == other._internal.index_names[0]
                    else None
                )
            ]

        return (
            aligned_frame,
            [result_index_column],
            self._internal.index_fields,
            result_index_names,
        )

    def _row_wise_operation(
        self,
        spark_col: PySparkColumn,
        other: pspd.Series,
        align: Union[bool, None],
        returns_geom: bool = False,
        default_val: Any = None,
        keep_name: bool = False,
        validate_alignment: bool = False,
        alignment_warning_stacklevel: int = 4,
    ):
        """
        Helper function to perform a row-wise operation on two GeoSeries.
        The self column and other column are aliased to `L` and `R`, respectively.

        align : bool or None (default None)
            If True, automatically aligns GeoSeries based on their indices. None defaults to True.
            If False, the order of elements is preserved.
            Note: align should also be set to False when 'other' a geoseries created from a single object
            (e.g. GeoSeries([Point(0, 0) * len(self)])), so that we align based on natural ordering in case
            the index is not the default range index from 0.
            Alternatively, we could create 'other' using the same index as self,
            but that would require index=self.index.to_pandas() which is less scalable.

        default_val : Any (default None)
            The value to use if either L or R is null. If None, nulls are not handled.

        validate_alignment : bool, default False
            If True, validate lengths and index equality eagerly and reproduce
            GeoPandas' default-alignment warning. Established single-index
            binary APIs retain their lazy execution path.
        """
        # Equal duplicate MultiIndexes pair positionally, while unequal ones
        # form a Cartesian product per key. Distinguishing those cases needs
        # the bounded distributed index-status aggregation.
        validate_alignment = validate_alignment or (
            align is not False
            and (
                len(self._internal.index_spark_columns) > 1
                or len(other._internal.index_spark_columns) > 1
            )
        )
        single_index_layout = (
            len(self._internal.index_spark_columns) == 1
            and len(other._internal.index_spark_columns) == 1
        )
        if not validate_alignment and single_index_layout:
            alignment_result = self._align_single_index_series_lazily(other, align)
        else:
            alignment_result = self._align_binary_geometry_series(
                other,
                align,
                validate_alignment=validate_alignment,
                warning_stacklevel=alignment_warning_stacklevel,
            )
        (
            aligned_frame,
            result_index_columns,
            result_index_fields,
            result_index_names,
        ) = alignment_result

        if default_val is not None:
            # ps.Series.fillna() doesn't always work for the output for some reason
            # so we manually handle the nulls here.
            spark_col = F.when(
                F.col("L").isNull() | F.col("R").isNull(),
                default_val,
            ).otherwise(spark_col)

        return self._result_preserving_index(
            spark_col,
            aligned_frame,
            [scol_for(aligned_frame, name) for name in result_index_columns],
            result_index_fields,
            result_index_names,
            returns_geom=returns_geom,
            keep_name=keep_name,
        )

    # ============================================================================
    # Binary Predicates
    # ============================================================================
    def relate(self, other, align=None) -> pspd.Series:
        other, extended = self._make_series_of_val(other)
        align = False if extended else align

        spark_col = stp.ST_Relate(F.col("L"), F.col("R"))
        result = self._row_wise_operation(
            spark_col,
            other,
            align,
            returns_geom=False,
            default_val=None,
        )
        return result

    def relate_pattern(self, other, pattern, align=None) -> pspd.Series:
        other, extended = self._make_series_of_val(other)
        align = False if extended else align

        spark_col = stp.ST_Relate(F.col("L"), F.col("R"), F.lit(pattern))
        result = self._row_wise_operation(
            spark_col,
            other,
            align,
            returns_geom=False,
            default_val=False,
        )
        return _to_bool(result)

    # ============================================================================
    # SPATIAL PREDICATES
    # ============================================================================

    def contains(self, other, align=None) -> pspd.Series:
        other, extended = self._make_series_of_val(other)
        align = False if extended else align

        spark_col = stp.ST_Contains(F.col("L"), F.col("R"))
        result = self._row_wise_operation(
            spark_col,
            other,
            align,
            returns_geom=False,
            default_val=False,
        )
        return _to_bool(result)

    def contains_properly(self, other, align=None) -> pspd.Series:
        other, extended = self._make_series_of_val(other)
        align = False if extended else align

        spark_col = stp.ST_Relate(F.col("L"), F.col("R"), F.lit("T**FF*FF*"))
        result = self._row_wise_operation(
            spark_col,
            other,
            align,
            returns_geom=False,
            default_val=False,
        )
        return _to_bool(result)

    def buffer(
        self,
        distance,
        resolution=16,
        cap_style="round",
        join_style="round",
        mitre_limit=5.0,
        single_sided=False,
        **kwargs,
    ) -> "GeoSeries":
        if single_sided:
            # Reverse the logic in org.apache.sedona.common.Functions.buffer() to avoid negating the distance.
            #   if (bufferParameters.isSingleSided()
            #       && (params.toLowerCase().contains("left") && radius < 0
            #           || params.toLowerCase().contains("right") && radius > 0)) {
            #     radius = -radius;
            #   }
            side = "left" if distance >= 0 else "right"
        else:
            side = "both"
        assert side in [
            "left",
            "right",
            "both",
        ], "single-sided must be one of 'left', 'right', or 'both', True, or False"

        parameters = F.lit(
            f"quad_segs={resolution} endcap={cap_style} join={join_style} mitre_limit={mitre_limit} side={side}"
        )
        spark_col = stf.ST_Buffer(
            self.spark.column, distance, useSpheroid=False, parameters=parameters
        )
        return self._query_geometry_column(
            spark_col,
            returns_geom=True,
        )

    def simplify(self, tolerance=None, preserve_topology=True) -> "GeoSeries":
        spark_expr = (
            stf.ST_SimplifyPreserveTopology(self.spark.column, tolerance)
            if preserve_topology
            else stf.ST_Simplify(self.spark.column, tolerance)
        )

        return self._query_geometry_column(spark_expr)

    def plot(self, *args, **kwargs):
        """
        Plot a GeoSeries.

        Generate a plot of a GeoSeries geometry with matplotlib.

        Note: This method is not scalable and requires collecting all data to the driver.

        Currently Polygon, MultiPolygon, LineString, MultiLineString, Point and
        MultiPoint geometries can be plotted.

        Parameters
        ----------
        *args
            Positional arguments passed to :meth:`geopandas.GeoSeries.plot`, in
            the order of the options below.
        cmap : str (default None)
            The name of a colormap recognized by matplotlib. Any
            colormap will work, but categorical colormaps are
            generally recommended. Examples of useful discrete
            colormaps include:

                tab10, tab20, Accent, Dark2, Paired, Pastel1, Set1, Set2

        color : str, np.array, pd.Series, List (default None)
            If specified, all objects will be colored uniformly.
        ax : matplotlib.pyplot.Artist (default None)
            axes on which to draw the plot
        figsize : pair of floats (default None)
            Size of the resulting matplotlib.figure.Figure. If the argument
            ax is given explicitly, figsize is ignored.
        aspect : 'auto', 'equal', None or float (default 'auto')
            Set aspect of axis. If 'auto', the default aspect for map plots is 'equal'; if
            however data are not projected (coordinates are long/lat), the aspect is by
            default set to 1/cos(s_y * pi/180) with s_y the y coordinate of the middle of
            the GeoSeries (the mean of the y range of bounding box) so that a long/lat
            square appears square in the middle of the plot. This implies an
            Equirectangular projection. If None, the aspect of `ax` won't be changed. It can
            also be set manually (float) as the ratio of y-unit to x-unit.
        autolim : bool (default True)
            Update axes data limits to contain the new geometries.
        **style_kwds : dict
            Color options to be passed on to the actual plot function, such
            as ``edgecolor``, ``facecolor``, ``linewidth``, ``markersize``,
            ``alpha``.
        **kwargs
            Keyword arguments passed to :meth:`geopandas.GeoSeries.plot`,
            including the options above.

        Returns
        -------
        ax : matplotlib axes instance
        """
        return self.to_geopandas().plot(*args, **kwargs)

    # GeoSeries-only (not in GeoDataFrame)
    @property
    def x(self) -> pspd.Series:
        """Return the x location of point geometries in a GeoSeries

        Returns
        -------
        pandas.Series

        Examples
        --------

        >>> from sedona.spark.geopandas import GeoSeries
        >>> from shapely.geometry import Point
        >>> s = GeoSeries([Point(1, 1), Point(2, 2), Point(3, 3)])
        >>> s.x
        0    1.0
        1    2.0
        2    3.0
        dtype: float64

        See Also
        --------

        GeoSeries.y
        GeoSeries.z

        """
        spark_col = stf.ST_X(self.spark.column)
        return self._query_geometry_column(
            spark_col,
            returns_geom=False,
        )

    # GeoSeries-only (not in GeoDataFrame)
    @property
    def y(self) -> pspd.Series:
        """Return the y location of point geometries in a GeoSeries

        Returns
        -------
        pandas.Series

        Examples
        --------

        >>> from sedona.spark.geopandas import GeoSeries
        >>> from shapely.geometry import Point
        >>> s = GeoSeries([Point(1, 1), Point(2, 2), Point(3, 3)])
        >>> s.y
        0    1.0
        1    2.0
        2    3.0
        dtype: float64

        See Also
        --------

        GeoSeries.x
        GeoSeries.z
        GeoSeries.m

        """
        spark_col = stf.ST_Y(self.spark.column)
        return self._query_geometry_column(
            spark_col,
            returns_geom=False,
        )

    # GeoSeries-only (not in GeoDataFrame)
    @property
    def z(self) -> pspd.Series:
        """Return the z location of point geometries in a GeoSeries

        Returns
        -------
        pandas.Series

        Examples
        --------

        >>> from sedona.spark.geopandas import GeoSeries
        >>> from shapely.geometry import Point
        >>> s = GeoSeries([Point(1, 1, 1), Point(2, 2, 2), Point(3, 3, 3)])
        >>> s.z
        0    1.0
        1    2.0
        2    3.0
        dtype: float64

        See Also
        --------

        GeoSeries.x
        GeoSeries.y
        GeoSeries.m

        """
        spark_col = stf.ST_Z(self.spark.column)
        return self._query_geometry_column(
            spark_col,
            returns_geom=False,
        )

    # GeoSeries-only (not in GeoDataFrame)
    @property
    def m(self) -> pspd.Series:
        """Return the m coordinate of point geometries in a GeoSeries

        Returns
        -------
        pandas.Series

        Examples
        --------

        >>> from sedona.spark.geopandas import GeoSeries
        >>> from shapely.geometry import Point
        >>> s = GeoSeries([Point(1, 1), Point(2, 2), Point(3, 3)])
        >>> s.m
        0    NaN
        1    NaN
        2    NaN
        dtype: float64

        See Also
        --------

        GeoSeries.x
        GeoSeries.y
        GeoSeries.z

        """
        spark_col = stf.ST_M(self.spark.column)
        return self._query_geometry_column(
            spark_col,
            returns_geom=False,
        )

    # ============================================================================
    # CONSTRUCTION METHODS
    # ============================================================================

    # GeoSeries-only (not in GeoDataFrame)
    @classmethod
    def from_file(
        cls, filename: str, format: Union[str, None] = None, **kwargs
    ) -> "GeoSeries":
        """Alternate constructor to create a ``GeoSeries`` from a file.

        Parameters
        ----------
        filename : str
            File path or file handle to read from. If the path is a directory,
            Sedona will read all files in that directory.
        format : str, optional
            The format of the file to read, by default None. If None, Sedona
            infers the format from the file extension. Note that format
            inference is not supported for directories. Available formats are
            "shapefile", "geojson", "geopackage", and "geoparquet".
        table_name : str, optional
            The name of the table to read from a GeoPackage file, by default
            None. This is required if ``format`` is "geopackage".
        **kwargs
            Keyword arguments passed to :func:`sedona.spark.geopandas.read_file`,
            such as ``table_name``.

        See Also
        --------
        GeoDataFrame.to_file : Write a ``GeoDataFrame`` to a file.
        """
        df = sgpd.io.read_file(filename, format, **kwargs)
        # File-backed columns have distributed provenance. Until a reader
        # exposes authoritative CRS field metadata, retain the unknown state
        # so `.crs` can use the embedded-SRID fallback on demand rather than
        # launching an eager aggregation during construction.
        return GeoSeries(df.geometry)

    # GeoSeries-only (not in GeoDataFrame)
    @classmethod
    def from_wkb(
        cls,
        data,
        index=None,
        crs: Union[Any, None] = None,
        on_invalid="raise",
        **kwargs,
    ) -> "GeoSeries":
        r"""
        Alternate constructor to create a ``GeoSeries``
        from a list or array of WKB objects

        Parameters
        ----------
        data : array-like or Series
            Series, list or array of WKB objects
        index : array-like or Index
            The index for the GeoSeries.
        crs : value, optional
            Coordinate Reference System of the geometry objects. Can be anything
            accepted by
            :meth:`pyproj.CRS.from_user_input() <pyproj.crs.CRS.from_user_input>`,
            such as an authority string (eg "EPSG:4326") or a WKT string.
        on_invalid: {"raise", "warn", "ignore"}, default "raise"
            - raise: an exception will be raised if a WKB input geometry is invalid.
            - warn: a warning will be raised and invalid WKB geometries will be returned
              as None.
            - ignore: invalid WKB geometries will be returned as None without a warning.
            - fix: an effort is made to fix invalid input geometries (e.g. close
              unclosed rings). If this is not possible, they are returned as ``None``
              without a warning. Requires GEOS >= 3.11 and shapely >= 2.1.

        **kwargs
            Only ``name`` is supported, the name of the resulting GeoSeries.
            Other keyword arguments raise ``TypeError``.

        Returns
        -------
        GeoSeries

        See Also
        --------
        GeoSeries.from_wkt

        Examples
        --------

        >>> wkbs = [
        ... (
        ...     b"\x01\x01\x00\x00\x00\x00\x00\x00\x00"
        ...     b"\x00\x00\xf0?\x00\x00\x00\x00\x00\x00\xf0?"
        ... ),
        ... (
        ...     b"\x01\x01\x00\x00\x00\x00\x00\x00\x00"
        ...     b"\x00\x00\x00@\x00\x00\x00\x00\x00\x00\x00@"
        ... ),
        ... (
        ...    b"\x01\x01\x00\x00\x00\x00\x00\x00\x00\x00"
        ...    b"\x00\x08@\x00\x00\x00\x00\x00\x00\x08@"
        ... ),
        ... ]
        >>> s = GeoSeries.from_wkb(wkbs)
        >>> s
        0    POINT (1 1)
        1    POINT (2 2)
        2    POINT (3 3)
        dtype: geometry
        """
        unsupported = set(kwargs) - {"name"}
        if unsupported:
            arguments = ", ".join(sorted(unsupported))
            raise TypeError(f"Unsupported GeoSeries.from_wkb arguments: {arguments}")
        if on_invalid != "raise":
            raise NotImplementedError(
                "GeoSeries.from_wkb(): only on_invalid='raise' is implemented"
            )

        from pyspark.sql.types import StructType, StructField, BinaryType

        schema = StructType([StructField("data", BinaryType(), True)])
        return cls._create_from_select(
            stc.ST_GeomFromWKB(F.col("data")),
            data,
            schema,
            index,
            crs,
            **kwargs,
        )

    # GeoSeries-only (not in GeoDataFrame)
    @classmethod
    def from_wkt(
        cls,
        data,
        index=None,
        crs: Union[Any, None] = None,
        on_invalid="raise",
        **kwargs,
    ) -> "GeoSeries":
        """
        Alternate constructor to create a ``GeoSeries``
        from a list or array of WKT objects

        Parameters
        ----------
        data : array-like, Series
            Series, list, or array of WKT objects
        index : array-like or Index
            The index for the GeoSeries.
        crs : value, optional
            Coordinate Reference System of the geometry objects. Can be anything
            accepted by
            :meth:`pyproj.CRS.from_user_input() <pyproj.crs.CRS.from_user_input>`,
            such as an authority string (eg "EPSG:4326") or a WKT string.
        on_invalid : {"raise", "warn", "ignore"}, default "raise"
            - raise: an exception will be raised if a WKT input geometry is invalid.
            - warn: a warning will be raised and invalid WKT geometries will be
              returned as ``None``.
            - ignore: invalid WKT geometries will be returned as ``None`` without a
              warning.
            - fix: an effort is made to fix invalid input geometries (e.g. close
              unclosed rings). If this is not possible, they are returned as ``None``
              without a warning. Requires GEOS >= 3.11 and shapely >= 2.1.

        **kwargs
            Only ``name`` is supported, the name of the resulting GeoSeries.
            Other keyword arguments raise ``TypeError``.

        Returns
        -------
        GeoSeries

        See Also
        --------
        GeoSeries.from_wkb

        Examples
        --------

        >>> from sedona.spark.geopandas import GeoSeries
        >>> wkts = [
        ... 'POINT (1 1)',
        ... 'POINT (2 2)',
        ... 'POINT (3 3)',
        ... ]
        >>> s = GeoSeries.from_wkt(wkts)
        >>> s
        0    POINT (1 1)
        1    POINT (2 2)
        2    POINT (3 3)
        dtype: geometry
        """
        unsupported = set(kwargs) - {"name"}
        if unsupported:
            arguments = ", ".join(sorted(unsupported))
            raise TypeError(f"Unsupported GeoSeries.from_wkt arguments: {arguments}")
        if on_invalid != "raise":
            raise NotImplementedError(
                "GeoSeries.from_wkt(): only on_invalid='raise' is implemented"
            )

        from pyspark.sql.types import StructType, StructField, StringType

        schema = StructType([StructField("data", StringType(), True)])
        return cls._create_from_select(
            stc.ST_GeomFromText(F.col("data")),
            data,
            schema,
            index,
            crs,
            **kwargs,
        )

    # GeoSeries-only (not in GeoDataFrame)
    @classmethod
    def from_xy(cls, x, y, z=None, index=None, crs=None, **kwargs) -> "GeoSeries":
        """
        Alternate constructor to create a :class:`~geopandas.GeoSeries` of Point
        geometries from lists or arrays of x, y(, z) coordinates

        In case of geographic coordinates, it is assumed that longitude is captured
        by ``x`` coordinates and latitude by ``y``.

        Parameters
        ----------
        x : iterable
            X coordinates (longitude for geographic coordinates).
        y : iterable
            Y coordinates (latitude for geographic coordinates).
        z : iterable, optional
            Z coordinates. If omitted, 2D points are created.
        index : array-like or Index, optional
            The index for the GeoSeries. If not given and all coordinate inputs
            are Series with an equal index, that index is used.
        crs : value, optional
            Coordinate Reference System of the geometry objects. Can be anything
            accepted by
            :meth:`pyproj.CRS.from_user_input() <pyproj.crs.CRS.from_user_input>`,
            such as an authority string (eg "EPSG:4326") or a WKT string.
        **kwargs
            Only ``name`` is supported, the name of the resulting GeoSeries.
            Other keyword arguments raise ``TypeError``.

        Returns
        -------
        GeoSeries

        See Also
        --------
        GeoSeries.from_wkt
        points_from_xy

        Examples
        --------

        >>> x = [2.5, 5, -3.0]
        >>> y = [0.5, 1, 1.5]
        >>> s = GeoSeries.from_xy(x, y, crs="EPSG:4326")
        >>> s
        0    POINT (2.5 0.5)
        1    POINT (5 1)
        2    POINT (-3 1.5)
        dtype: geometry
        """
        from sedona.spark.geopandas.array import _points_from_xy

        unsupported = set(kwargs) - {"name"}
        if unsupported:
            arguments = ", ".join(sorted(unsupported))
            raise TypeError(f"Unsupported GeoSeries.from_xy arguments: {arguments}")
        return _points_from_xy(
            x,
            y,
            z=z,
            crs=crs,
            index=index,
            name=kwargs.get("name"),
        )

    @classmethod
    def from_shapely(
        cls, data, index=None, crs: Union[Any, None] = None, **kwargs
    ) -> "GeoSeries":
        raise NotImplementedError(
            _not_implemented_error(
                "from_shapely", "Creates GeoSeries from Shapely geometry objects."
            )
        )

    @classmethod
    def from_arrow(cls, arr, **kwargs) -> "GeoSeries":
        """
        Construct a GeoSeries from a Arrow array object with a GeoArrow
        extension type.

        See https://geoarrow.org/ for details on the GeoArrow specification.

        This functions accepts any Arrow array object implementing
        the `Arrow PyCapsule Protocol`_ (i.e. having an ``__arrow_c_array__``
        method).

        .. _Arrow PyCapsule Protocol: https://arrow.apache.org/docs/format/CDataInterface/PyCapsuleInterface.html

        Note: Requires geopandas versions >= 1.0.0 to use with Sedona.

        Parameters
        ----------
        arr : pyarrow.Array, Arrow array
            Any array object implementing the Arrow PyCapsule Protocol
            (i.e. has an ``__arrow_c_array__`` or ``__arrow_c_stream__``
            method). The type of the array should be one of the
            geoarrow geometry types.
        **kwargs
            Other parameters passed to the GeoSeries constructor.

        Returns
        -------
        GeoSeries

        See Also
        --------
        GeoSeries.to_arrow
        GeoDataFrame.from_arrow

        Examples
        --------

        >>> from sedona.spark.geopandas import GeoSeries
        >>> import geoarrow.pyarrow as ga
        >>> array = ga.as_geoarrow([None, "POLYGON ((0 0, 1 1, 0 1, 0 0))", "LINESTRING (0 0, -1 1, 0 -1)"])
        >>> geoseries = GeoSeries.from_arrow(array)
        >>> geoseries
        0                              None
        1    POLYGON ((0 0, 1 1, 0 1, 0 0))
        2      LINESTRING (0 0, -1 1, 0 -1)
        dtype: geometry

        """
        gpd_series = gpd.GeoSeries.from_arrow(arr, **kwargs)
        return GeoSeries(gpd_series)

    @classmethod
    def _create_from_select(
        cls, spark_col: PySparkColumn, data, schema, index, crs, **kwargs
    ) -> "GeoSeries":

        from pyspark.pandas.utils import default_session
        from pyspark.pandas.internal import InternalField

        if isinstance(data, list) and not isinstance(data[0], (tuple, list)):
            data = [(obj,) for obj in data]

        name = kwargs.get("name", SPARK_DEFAULT_SERIES_NAME)

        if isinstance(data, pspd.Series):
            # A public Series rename can remain a lazy alias in the InternalFrame.
            # Resolve the Spark frame and its physical data-column name together.
            data_internal = data._internal.resolved_copy
            spark_df = data_internal.spark_frame
            assert len(schema) == 1
            spark_df = spark_df.withColumnRenamed(
                data_internal.data_spark_column_names[0], schema[0].name
            )
        else:
            spark_df = default_session().createDataFrame(data, schema=schema)

        spark_df = spark_df.select(spark_col.alias(name))

        internal = InternalFrame(
            spark_frame=spark_df,
            index_spark_columns=None,
            column_labels=[(name,)],
            data_spark_columns=[scol_for(spark_df, name)],
            data_fields=[InternalField(np.dtype("object"), spark_df.schema[name])],
            column_label_names=[(name,)],
        )
        ps_series = first_series(PandasOnSparkDataFrame(internal))
        name = None if name == SPARK_DEFAULT_SERIES_NAME else name
        ps_series.rename(name, inplace=True)
        result = GeoSeries(ps_series, index, crs=crs)
        if crs is None:
            # WKT and ordinary WKB are generally SRID-less, though EWKB may
            # carry an embedded SRID (ST_GeomFromWKB preserves it). Either
            # way the caller passed no explicit crs, so the resulting column
            # is authoritatively CRS-less rather than of unknown provenance;
            # this is metadata-only and must not rewrite any embedded SRID.
            result._record_no_crs_metadata(inplace=True)
        return result

    # ============================================================================
    # DATA ACCESS AND MANIPULATION
    # ============================================================================

    # GeoSeries-only (not in GeoDataFrame)
    def isna(self) -> pspd.Series:
        """
        Detect missing values.

        Returns
        -------
        A boolean Series of the same size as the GeoSeries,
        True where a value is NA.

        Examples
        --------

        >>> from sedona.spark.geopandas import GeoSeries
        >>> from shapely.geometry import Polygon
        >>> s = GeoSeries(
        ...     [Polygon([(0, 0), (1, 1), (0, 1)]), None, Polygon([])]
        ... )
        >>> s
        0    POLYGON ((0 0, 1 1, 0 1, 0 0))
        1                              None
        2                     POLYGON EMPTY
        dtype: geometry

        >>> s.isna()
        0    False
        1     True
        2    False
        dtype: bool

        See Also
        --------
        GeoSeries.notna : inverse of isna
        GeoSeries.is_empty : detect empty geometries
        """
        spark_expr = F.isnull(self.spark.column)
        result = self._query_geometry_column(
            spark_expr,
            returns_geom=False,
        )
        return _to_bool(result)

    # GeoSeries-only (not in GeoDataFrame)
    def isnull(self) -> pspd.Series:
        """Alias for `isna` method. See `isna` for more detail."""
        return self.isna()

    # GeoSeries-only (not in GeoDataFrame)
    def notna(self) -> pspd.Series:
        """
        Detect non-missing values.

        Returns
        -------
        A boolean pandas Series of the same size as the GeoSeries,
        False where a value is NA.

        Examples
        --------

        >>> from sedona.spark.geopandas import GeoSeries
        >>> from shapely.geometry import Polygon
        >>> s = GeoSeries(
        ...     [Polygon([(0, 0), (1, 1), (0, 1)]), None, Polygon([])]
        ... )
        >>> s
        0    POLYGON ((0 0, 1 1, 0 1, 0 0))
        1                              None
        2                     POLYGON EMPTY
        dtype: geometry

        >>> s.notna()
        0     True
        1    False
        2     True
        dtype: bool

        See Also
        --------
        GeoSeries.isna : inverse of notna
        GeoSeries.is_empty : detect empty geometries
        """
        # After Sedona's minimum Spark version is 3.5.0, we can use F.isnotnull(self.spark.column) instead.
        spark_expr = ~F.isnull(self.spark.column)
        result = self._query_geometry_column(
            spark_expr,
            returns_geom=False,
        )
        return _to_bool(result)

    # GeoSeries-only (not in GeoDataFrame)
    def notnull(self) -> pspd.Series:
        """Alias for `notna` method. See `notna` for more detail."""
        return self.notna()

    def _align_fillna_series(self, replacement: "GeoSeries"):
        """Align to the exact left axis; callers restore natural row order."""
        position = "__fillna_position__"
        left_order = "__fillna_left_order__"
        right_order = "__fillna_right_order__"
        left_present = "__fillna_left_present__"
        right_present = "__fillna_right_present__"
        left_indexes = [
            f"__fillna_left_index_{level}__"
            for level in range(len(self._internal.index_spark_columns))
        ]
        right_indexes = [
            f"__fillna_right_index_{level}__"
            for level in range(len(replacement._internal.index_spark_columns))
        ]

        left_source = self._internal.spark_frame
        if same_anchor(self, replacement):
            aligned_frame = left_source.select(
                self.spark.column.alias("L"),
                replacement.spark.column.alias("R"),
                *[
                    column.alias(alias)
                    for column, alias in zip(
                        self._internal.index_spark_columns, left_indexes
                    )
                ],
                scol_for(left_source, NATURAL_ORDER_COLUMN_NAME).alias(left_order),
            )
            aligned_frame = aligned_frame.withColumnRenamed(
                left_order, NATURAL_ORDER_COLUMN_NAME
            )
            return aligned_frame, left_indexes

        left_frame = left_source.select(
            self.spark.column.alias("L"),
            *[
                column.alias(alias)
                for column, alias in zip(
                    self._internal.index_spark_columns, left_indexes
                )
            ],
            scol_for(left_source, NATURAL_ORDER_COLUMN_NAME).alias(left_order),
            F.lit(True).alias(left_present),
        )
        right_source = replacement._internal.spark_frame
        right_frame = right_source.select(
            replacement.spark.column.alias("R"),
            *[
                column.alias(alias)
                for column, alias in zip(
                    replacement._internal.index_spark_columns, right_indexes
                )
            ],
            scol_for(right_source, NATURAL_ORDER_COLUMN_NAME).alias(right_order),
            F.lit(True).alias(right_present),
        )
        left_index_types = [
            left_frame.schema[column].dataType for column in left_indexes
        ]
        right_index_types = [
            right_frame.schema[column].dataType for column in right_indexes
        ]
        index_dtypes_can_equal = all(
            _fillna_index_dtypes_can_equal(
                left_field.dtype,
                right_field.dtype,
                left_type,
                right_type,
            )
            for left_field, right_field, left_type, right_type in zip(
                self._internal.index_fields,
                replacement._internal.index_fields,
                left_index_types,
                right_index_types,
            )
        )

        same_index_structure = len(left_indexes) == len(right_indexes)
        positioned_left = _attach_ordered_sequence_column(
            left_frame, F.col(left_order), position
        )
        positioned_right = _attach_ordered_sequence_column(
            right_frame, F.col(right_order), position
        )
        positional_join = positioned_left.join(
            positioned_right,
            on=position,
            how="outer",
        )

        # Exact axes, including duplicate labels, pair positionally. Otherwise,
        # GeoPandas reindexes a unique replacement onto the complete left key.
        index_mismatch = F.col(left_present).isNull() | F.col(right_present).isNull()
        for left_index, right_index, left_type, right_type in zip(
            left_indexes,
            right_indexes,
            left_index_types,
            right_index_types,
        ):
            index_mismatch = index_mismatch | ~_fillna_index_columns_equal(
                F.col(left_index),
                F.col(right_index),
                left_type,
                right_type,
                positional=True,
            )
        # Both validation and filling consume this alignment. Hash the complete
        # row so column pruning cannot give the consumers different exchanges;
        # With spark.sql.exchange.reuse enabled (the default), Spark shares this
        # shuffle within the query without a user-managed cache.
        row = "__fillna_row__"
        if USES_NATIVE_SPATIAL_TYPES:
            packed = positional_join.select(
                F.struct(
                    *[
                        (
                            F.struct(
                                stf.ST_AsBinary(F.col(name)).alias("wkb"),
                                stf.ST_SRID(F.col(name)).alias("srid"),
                            )
                            if name in ("L", "R")
                            else F.col(name)
                        ).alias(name)
                        for name in positional_join.columns
                    ]
                ).alias(row)
            )
            shared = packed.repartition(row)
            represented = shared.select(f"{row}.*")
            aligned = represented.select(
                *[
                    (
                        stf.ST_SetSRID(
                            stc.ST_GeomFromWKB(F.col(name)["wkb"]), F.col(name)["srid"]
                        )
                        if name in ("L", "R")
                        else F.col(name)
                    ).alias(name)
                    for name in positional_join.columns
                ]
            )
        else:
            shared = positional_join.select(F.struct("*").alias(row)).repartition(row)
            aligned = shared.select(f"{row}.*")
        status = aligned.agg(
            F.count(F.col(left_present)).alias("left_count"),
            F.count(F.col(right_present)).alias("right_count"),
            F.countDistinct(
                F.when(
                    F.col(right_present).isNotNull(),
                    F.struct(*[F.col(column) for column in right_indexes]),
                )
            ).alias("right_unique_count"),
            F.max(index_mismatch.cast("int")).alias("index_mismatch"),
        )
        axes_equal = "__fillna_axes_equal__"
        invalid = "__fillna_invalid_index__"
        status = status.withColumn(
            axes_equal,
            F.lit(same_index_structure and index_dtypes_can_equal)
            & (F.col("left_count") == F.col("right_count"))
            & (F.coalesce(F.col("index_mismatch"), F.lit(0)) == 0),
        ).select(
            F.col(axes_equal),
            (
                ~F.col(axes_equal)
                & (F.col("right_count") != F.col("right_unique_count"))
            ).alias(invalid),
        )
        # Join this single-row summary without broadcasting it: with AQE off,
        # the broadcast timeout would also cover all upstream alignment work.
        # The non-broadcast join buffers only its single right-hand row.
        status = status.hint("SHUFFLE_REPLICATE_NL")
        message = "GeoSeries.fillna: " + (
            "cannot handle a non-unique multi-index!"
            if len(right_indexes) > 1
            else "cannot reindex on an axis with duplicate labels"
        )
        left = aligned.crossJoin(status).where(
            # Keep validation in the row filter, including right-only rows, so
            # it is not skipped for non-null geometries or an empty left axis.
            F.when(F.col(invalid), F.raise_error(message).cast("boolean")).otherwise(
                F.col(left_present).isNotNull()
            )
        )

        if not same_index_structure:
            # A flat Index and a MultiIndex have no complete keys in common.
            aligned_frame = left.select(
                F.col("L"),
                stc.ST_GeomFromWKB(F.lit(None).cast("binary")).alias("R"),
                *[F.col(column) for column in left_indexes],
                F.col(left_order),
            )
        else:
            # Exact axes use the positional value already in `left`. Only feed
            # the label join when reindexing is needed, avoiding duplicate-label
            # expansion on the exact-axis path.
            right = aligned.crossJoin(status).where(
                F.when(F.col(axes_equal) | F.col(invalid), F.lit(False)).otherwise(
                    F.col(right_present).isNotNull()
                )
            )
            left_alias = left.select(
                "L", "R", *left_indexes, left_order, axes_equal
            ).alias("left")
            right_alias = right.select(
                *[F.col(column).alias(column) for column in ["R", *right_indexes]]
            ).alias("right")
            join_condition = _fillna_index_columns_equal(
                left_alias[left_indexes[0]],
                right_alias[right_indexes[0]],
                left_index_types[0],
                right_index_types[0],
                positional=False,
            )
            for left_index, right_index, left_type, right_type in zip(
                left_indexes[1:],
                right_indexes[1:],
                left_index_types[1:],
                right_index_types[1:],
            ):
                join_condition = join_condition & _fillna_index_columns_equal(
                    left_alias[left_index],
                    right_alias[right_index],
                    left_type,
                    right_type,
                    positional=False,
                )
            aligned_frame = left_alias.join(
                right_alias,
                on=join_condition,
                how="left",
            ).select(
                left_alias["L"].alias("L"),
                F.when(left_alias[axes_equal], left_alias["R"])
                .otherwise(right_alias["R"])
                .alias("R"),
                *[left_alias[column].alias(column) for column in left_indexes],
                left_alias[left_order].alias(left_order),
            )

        aligned_frame = aligned_frame.withColumnRenamed(
            left_order, NATURAL_ORDER_COLUMN_NAME
        )
        return aligned_frame, left_indexes

    def _fillna_with_limit(
        self,
        replacement: Union[PySparkColumn, "GeoSeries"],
        limit: int,
    ) -> "GeoSeries":
        """Fill the first missing rows while preserving the exact left axis."""
        fill_rank = "__fillna_rank__"

        if isinstance(replacement, GeoSeries):
            aligned_frame, left_indexes = self._align_fillna_series(replacement)
        else:
            source_frame = self._internal.spark_frame
            left_indexes = [
                f"__fillna_left_index_{level}__"
                for level in range(len(self._internal.index_spark_columns))
            ]
            aligned_frame = source_frame.select(
                self.spark.column.alias("L"),
                replacement.alias("R"),
                *[
                    column.alias(alias)
                    for column, alias in zip(
                        self._internal.index_spark_columns, left_indexes
                    )
                ],
                scol_for(source_frame, NATURAL_ORDER_COLUMN_NAME),
            )

        # Rank missing rows first, avoiding separate branches that repeat alignment.
        ranked_frame = _attach_ordered_sequence_column(
            aligned_frame,
            F.struct(F.col("L").isNotNull(), F.col(NATURAL_ORDER_COLUMN_NAME)),
            fill_rank,
        ).orderBy(NATURAL_ORDER_COLUMN_NAME)

        left_crs = self.crs
        left_srid = (left_crs.to_epsg() or 0) if left_crs is not None else 0
        result_expression = F.when(
            F.col("L").isNull() & (F.col(fill_rank) < F.lit(limit)),
            stf.ST_SetSRID(F.col("R"), left_srid),
        ).otherwise(F.col("L"))
        return self._result_preserving_index(
            result_expression,
            ranked_frame,
            [scol_for(ranked_frame, name) for name in left_indexes],
            self._internal.index_fields,
            self._internal.index_names,
            returns_geom=True,
            keep_name=True,
        )

    # GeoSeries-only (not in GeoDataFrame)
    def fillna(
        self, value=None, inplace: bool = False, limit=None, **kwargs
    ) -> Union["GeoSeries", None]:
        """
        Fill NA values with geometry (or geometries).

        Parameters
        ----------
        value : shapely geometry or GeoSeries, default None
            If None is passed, NA values will be filled with GEOMETRYCOLLECTION EMPTY.
            If a shapely geometry object is passed, it will be
            used to fill all missing values. If a ``GeoSeries``
            is passed, missing values will be filled based on the corresponding index
            locations. If pd.NA or np.nan are passed, values will be filled with
            ``None`` (not GEOMETRYCOLLECTION EMPTY).
        limit : int, default None
            This is the maximum number of entries along the entire axis
            where NaNs will be filled. Must be greater than 0 if not None.
        inplace : bool, default False
            If True, fill the missing values in place and return None.
        **kwargs
            Accepted for compatibility with GeoPandas and ignored.

        Returns
        -------
        GeoSeries or None
            The filled GeoSeries, or None if ``inplace=True``.

        Notes
        -----
        Index alignment with another ``GeoSeries`` is lazy. Invalid duplicate
        replacement indexes raise a Spark error when the result is evaluated,
        rather than a Python ``ValueError`` when calling ``fillna``. This also
        applies to ``inplace=True``. A query that skips evaluating the result may
        skip this validation.

        On Spark 3.5.0--3.5.3, evaluating the same failed result again can hang
        with adaptive query execution enabled (SPARK-49979). This also affects
        failed ``inplace=True`` results. Use Spark 3.5.4 or newer to avoid this
        upstream issue.

        Sharing the alignment relies on ``spark.sql.exchange.reuse=true`` (the
        default). Disabling it can execute the alignment four times instead of
        once. Validation does not force a broadcast; normal Spark broadcast
        settings still apply to the separate label join.

        Using ``limit`` requires distributed global ordering and can be expensive
        for large GeoSeries.

        Examples
        --------

        >>> from sedona.spark.geopandas import GeoSeries
        >>> from shapely.geometry import Polygon
        >>> s = GeoSeries(
        ...     [
        ...         Polygon([(0, 0), (1, 1), (0, 1)]),
        ...         None,
        ...         Polygon([(0, 0), (-1, 1), (0, -1)]),
        ...     ]
        ... )
        >>> s
        0      POLYGON ((0 0, 1 1, 0 1, 0 0))
        1                                None
        2    POLYGON ((0 0, -1 1, 0 -1, 0 0))
        dtype: geometry

        Filled with an empty polygon.

        >>> s.fillna()
        0      POLYGON ((0 0, 1 1, 0 1, 0 0))
        1            GEOMETRYCOLLECTION EMPTY
        2    POLYGON ((0 0, -1 1, 0 -1, 0 0))
        dtype: geometry

        Filled with a specific polygon.

        >>> s.fillna(Polygon([(0, 1), (2, 1), (1, 2)]))
        0      POLYGON ((0 0, 1 1, 0 1, 0 0))
        1      POLYGON ((0 1, 2 1, 1 2, 0 1))
        2    POLYGON ((0 0, -1 1, 0 -1, 0 0))
        dtype: geometry

        Filled with another GeoSeries.

        >>> from shapely.geometry import Point
        >>> s_fill = GeoSeries(
        ...     [
        ...         Point(0, 0),
        ...         Point(1, 1),
        ...         Point(2, 2),
        ...     ]
        ... )
        >>> s.fillna(s_fill)
        0      POLYGON ((0 0, 1 1, 0 1, 0 0))
        1                         POINT (1 1)
        2    POLYGON ((0 0, -1 1, 0 -1, 0 0))
        dtype: geometry

        See Also
        --------
        GeoSeries.isna : detect missing values
        """
        from shapely.geometry.base import BaseGeometry

        if limit is not None:
            if isinstance(limit, (bool, np.bool_)):
                raise ValueError("Limit must be an integer")
            try:
                limit = operator.index(limit)
            except TypeError as exc:
                raise ValueError("Limit must be an integer") from exc
            if limit <= 0:
                raise ValueError("Limit must be greater than 0")
            # Distributed sequence positions use Spark LongType.
            limit = min(limit, 9_223_372_036_854_775_807)

        align = True

        if isinstance(value, (GeoSeries, gpd.GeoSeries)):

            if isinstance(value, gpd.GeoSeries):
                value_crs = value.crs
                value = GeoSeries(
                    pd.Series(
                        value.to_numpy(dtype=object, copy=False),
                        index=value.index,
                        name=value.name,
                        dtype=object,
                    ),
                    crs=value_crs,
                )

            if limit is not None:
                result = self._fillna_with_limit(value, limit)
            else:
                aligned_frame, left_indexes = self._align_fillna_series(value)
                aligned_frame = aligned_frame.orderBy(NATURAL_ORDER_COLUMN_NAME)
                left_crs = self.crs
                left_srid = (left_crs.to_epsg() or 0) if left_crs is not None else 0
                result = self._result_preserving_index(
                    F.coalesce(
                        F.col("L"),
                        stf.ST_SetSRID(F.col("R"), left_srid),
                    ),
                    aligned_frame,
                    [scol_for(aligned_frame, name) for name in left_indexes],
                    self._internal.index_fields,
                    self._internal.index_names,
                    returns_geom=True,
                    keep_name=True,
                )

        elif pd.isna(value) == True or isinstance(value, BaseGeometry):
            if (
                value is not None and pd.isna(value) == True
            ):  # ie. value is np.nan or pd.NA:
                value = None
            else:
                if value is None:
                    from shapely.geometry import GeometryCollection

                    value = GeometryCollection()

            if value is None and USES_NATIVE_SPATIAL_TYPES:
                result = self._query_geometry_column(self.spark.column, keep_name=True)
            elif limit is not None:
                replacement = _geometry_literal(value)
                result = self._fillna_with_limit(replacement, limit)
            else:
                other, extended = self._make_series_of_val(value)
                align = False if extended else align

                left_crs = self.crs
                left_srid = (left_crs.to_epsg() or 0) if left_crs is not None else 0
                spark_expr = F.coalesce(
                    F.col("L"), stf.ST_SetSRID(F.col("R"), left_srid)
                )
                result = self._row_wise_operation(
                    spark_expr,
                    other,
                    align=align,
                    returns_geom=True,
                    default_val=None,
                    keep_name=True,
                )

        else:
            raise ValueError(f"Invalid value type: {type(value)}")

        if inplace:
            self._update_inplace(result)
            return None

        return result

    def explode(self, ignore_index=False, index_parts=False) -> "GeoSeries":
        """
        Explode multi-part geometries into multiple single geometries.

        Single rows can become multiple rows. This is analogous to PostGIS
        ``ST_Dump``. Geometry collections are expanded by one level, so a
        multi-part geometry nested in a collection remains multi-part.

        Parameters
        ----------
        ignore_index : bool, default False
            If True, the resulting index is labelled 0, 1, ..., n - 1 and
            ``index_parts`` is ignored.
        index_parts : bool, default False
            If True, append a zero-based index level identifying each geometry
            produced from an input row.

        Returns
        -------
        GeoSeries
            Exploded geometries. The original index is repeated by default.

        Examples
        --------
        >>> from sedona.spark.geopandas import GeoSeries
        >>> from shapely.geometry import MultiPoint
        >>> s = GeoSeries(
        ...     [MultiPoint([(0, 0), (1, 1)]), MultiPoint([(2, 2), (3, 3)])]
        ... )
        >>> s.explode(index_parts=True)
        0  0    POINT (0 0)
           1    POINT (1 1)
        1  0    POINT (2 2)
           1    POINT (3 3)
        dtype: geometry
        """
        result_internal = self._expand_geometry_array(
            stf.ST_Dump,
            ignore_index=ignore_index,
            index_parts=index_parts,
            temp_prefix="explode",
        )
        return GeoSeries(first_series(PandasOnSparkDataFrame(result_internal)))

    def to_crs(
        self, crs: Union[Any, None] = None, epsg: Union[int, None] = None
    ) -> "GeoSeries":
        """Returns a ``GeoSeries`` with all geometries transformed to a new
        coordinate reference system.

        Transform all geometries in a GeoSeries to a different coordinate
        reference system.  The ``crs`` attribute on the current GeoSeries must
        be set.  Either ``crs`` or ``epsg`` may be specified for output.

        This method will transform all points in all objects.  It has no notion
        of projecting entire geometries.  All segments joining points are
        assumed to be lines in the current projection, not geodesics.  Objects
        crossing the dateline (or other projection boundary) will have
        undesirable behavior.

        Parameters
        ----------
        crs : pyproj.CRS, optional if `epsg` is specified
            The value can be anything accepted
            by :meth:`pyproj.CRS.from_user_input() <pyproj.crs.CRS.from_user_input>`,
            such as an authority string (eg "EPSG:4326") or a WKT string.
        epsg : int, optional if `crs` is specified
            EPSG code specifying output projection.

        Returns
        -------
        GeoSeries

        Examples
        --------
        >>> from shapely.geometry import Point
        >>> from sedona.spark.geopandas import GeoSeries
        >>> geoseries = GeoSeries([Point(1, 1), Point(2, 2), Point(3, 3)], crs=4326)
        >>> geoseries.crs
        <Geographic 2D CRS: EPSG:4326>
        Name: WGS 84
        Axis Info [ellipsoidal]:
        - Lat[north]: Geodetic latitude (degree)
        - Lon[east]: Geodetic longitude (degree)
        Area of Use:
        - name: World
        - bounds: (-180.0, -90.0, 180.0, 90.0)
        Datum: World Geodetic System 1984
        - Ellipsoid: WGS 84
        - Prime Meridian: Greenwich

        >>> geoseries = geoseries.to_crs(3857)
        >>> print(geoseries)
        0    POINT (111319.491 111325.143)
        1    POINT (222638.982 222684.209)
        2    POINT (333958.472 334111.171)
        dtype: geometry
        >>> geoseries.crs
        <Projected CRS: EPSG:3857>
        Name: WGS 84 / Pseudo-Mercator
        Axis Info [cartesian]:
        - X[east]: Easting (metre)
        - Y[north]: Northing (metre)
        Area of Use:
        - name: World - 85°S to 85°N
        - bounds: (-180.0, -85.06, 180.0, 85.06)
        Coordinate Operation:
        - name: Popular Visualisation Pseudo-Mercator
        - method: Popular Visualisation Pseudo Mercator
        Datum: World Geodetic System 1984
        - Ellipsoid: WGS 84
        - Prime Meridian: Greenwich

        """

        if crs is not None:
            crs = CRS.from_user_input(crs)
        elif epsg is not None:
            crs = CRS.from_epsg(epsg)
        else:
            raise ValueError("Must pass either crs or epsg.")

        spark_expr = stf.ST_Transform(
            self.spark.column,
            F.lit(f"EPSG:{crs.to_epsg()}"),
        )
        return self._query_geometry_column(
            spark_expr,
            keep_name=True,
            crs_override=crs,
        )

    @property
    def bounds(self) -> pspd.DataFrame:
        selects = [
            stf.ST_XMin(self.spark.column).alias("minx"),
            stf.ST_YMin(self.spark.column).alias("miny"),
            stf.ST_XMax(self.spark.column).alias("maxx"),
            stf.ST_YMax(self.spark.column).alias("maxy"),
        ]

        df = self._internal.spark_frame

        sdf = df.select(*selects)
        internal = InternalFrame(
            spark_frame=sdf,
            index_spark_columns=None,
            column_labels=[("minx",), ("miny",), ("maxx",), ("maxy",)],
            data_spark_columns=[
                scol_for(sdf, "minx"),
                scol_for(sdf, "miny"),
                scol_for(sdf, "maxx"),
                scol_for(sdf, "maxy"),
            ],
            column_label_names=None,
        )
        result = pspd.DataFrame(internal)
        # Convert max/min float values to NaN
        # e.g POINT EMPTY, represented as POINT (NaN NaN), should result in all NaN
        result = result.replace(np.finfo(np.float64).max, np.nan).replace(
            -np.finfo(np.float64).max, np.nan
        )
        return result

    @property
    def total_bounds(self):
        max_float = np.finfo(np.float64).max

        def valid_bound(bound):
            # ST_X/YMin/Max return null for empty geometries. Preserve the
            # existing bounds behavior by also treating NaNs and
            # +/- Double.MAX_VALUE as missing.
            return F.when(
                bound.isNull()
                | F.isnan(bound)
                | (bound == max_float)
                | (bound == -max_float),
                F.lit(None).cast("double"),
            ).otherwise(bound)

        geometry = self.spark.column
        minx = valid_bound(stf.ST_XMin(geometry))
        miny = valid_bound(stf.ST_YMin(geometry))
        maxx = valid_bound(stf.ST_XMax(geometry))
        maxy = valid_bound(stf.ST_YMax(geometry))

        bounds = (
            self._internal.spark_frame.agg(
                F.min(minx).alias("minx"),
                F.min(miny).alias("miny"),
                F.max(maxx).alias("maxx"),
                F.max(maxy).alias("maxy"),
            )
            .first()
            .asDict()
        )
        return np.array(
            [
                np.nan if bounds[name] is None else bounds[name]
                for name in ("minx", "miny", "maxx", "maxy")
            ]
        )

    def hilbert_distance(self, total_bounds=None, level=16) -> pspd.Series:
        try:
            level = operator.index(level)
        except TypeError as exc:
            raise TypeError("level must be an integer") from exc
        if level > 16:
            raise ValueError("Level out of range")

        explicit_bounds = None
        if total_bounds is not None:
            # Preserve GeoPandas' ordinary Python unpacking errors for malformed
            # inputs instead of silently accepting the wrong extent shape.
            xmin, ymin, xmax, ymax = total_bounds
            # Evaluate both ranges before float coercion so invalid values such
            # as strings fail instead of being treated as Spark column names.
            float(xmax - xmin)
            float(ymax - ymin)
            explicit_bounds = tuple(float(value) for value in (xmin, ymin, xmax, ymax))

        source_internal = self._internal.resolved_copy
        source_frame = source_internal.spark_frame
        geometry = source_internal.data_spark_columns[0]
        x_midpoint = (stf.ST_XMin(geometry) + stf.ST_XMax(geometry)) / F.lit(2.0)
        y_midpoint = (stf.ST_YMin(geometry) + stf.ST_YMax(geometry)) / F.lit(2.0)
        invalid_geometry = geometry.isNull() | F.coalesce(
            stf.ST_IsEmpty(geometry), F.lit(False)
        )

        summary_expressions = [
            F.count(F.lit(1)).alias("row_count"),
            F.count(F.when(invalid_geometry, F.lit(1))).alias("invalid_geometry_count"),
        ]
        if explicit_bounds is None:

            def valid_midpoint(midpoint):
                return F.when(
                    midpoint.isNull() | F.isnan(midpoint),
                    F.lit(None).cast("double"),
                ).otherwise(midpoint)

            valid_x = valid_midpoint(x_midpoint)
            valid_y = valid_midpoint(y_midpoint)
            summary_expressions.extend(
                [
                    F.min(valid_x).alias("xmin"),
                    F.min(valid_y).alias("ymin"),
                    F.max(valid_x).alias("xmax"),
                    F.max(valid_y).alias("ymax"),
                ]
            )

        # Validation is intentionally eager, matching GeoPandas. Only one
        # aggregate row is materialized; geometry rows remain distributed.
        summary = source_frame.agg(*summary_expressions).first()
        if summary["invalid_geometry_count"]:
            raise ValueError(
                "Hilbert distance cannot be computed on a GeoSeries with empty or "
                "missing geometries."
            )

        if explicit_bounds is None:
            if summary["row_count"] == 0:
                raise ValueError(
                    "Hilbert distance cannot infer total bounds from an empty "
                    "GeoSeries."
                )
            xmin, ymin, xmax, ymax = (
                np.nan if summary[name] is None else summary[name]
                for name in ("xmin", "ymin", "xmax", "ymax")
            )
        else:
            xmin, ymin, xmax, ymax = explicit_bounds

        # Keep the fixed-width encoder inside the JVM. Expressing its prefix
        # scan with higher-order Catalyst lambdas adds per-row array/struct
        # allocation and is substantially slower on large distributed inputs.
        distance = stf.ST_HilbertDistance(
            geometry,
            xmin,
            ymin,
            xmax,
            ymax,
            level,
        )
        return self._query_geometry_column(
            distance,
            source_frame,
            returns_geom=False,
        ).rename("hilbert_distance")

    def estimate_utm_crs(self, datum_name: str = "WGS 84") -> CRS:
        """Returns the estimated UTM CRS based on the bounds of the dataset.

        Parameters
        ----------
        datum_name : str, optional
            The name of the datum to use in the query. Default is WGS 84.

        Returns
        -------
        pyproj.CRS

        Examples
        --------
        >>> import geodatasets  # requires: pip install geodatasets
        >>> import geopandas as gpd
        >>> df = gpd.read_file(
        ...     geodatasets.get_path("geoda.chicago_commpop")
        ... )
        >>> df.geometry.values.estimate_utm_crs()  # doctest: +SKIP
        <Derived Projected CRS: EPSG:32616>
        Name: WGS 84 / UTM zone 16N
        Axis Info [cartesian]:
        - E[east]: Easting (metre)
        - N[north]: Northing (metre)
        Area of Use:
        - name: Between 90°W and 84°W, northern hemisphere between equator and 84°N,...
        - bounds: (-90.0, 0.0, -84.0, 84.0)
        Coordinate Operation:
        - name: UTM zone 16N
        - method: Transverse Mercator
        Datum: World Geodetic System 1984 ensemble
        - Ellipsoid: WGS 84
        - Prime Meridian: Greenwich
        """
        import numpy as np
        from pyproj.aoi import AreaOfInterest
        from pyproj.database import query_utm_crs_info

        # This implementation replicates the implementation in GeoPandas's implementation exactly.
        # https://github.com/geopandas/geopandas/blob/main/geopandas/array.py
        # The only difference is that we use Sedona's total_bounds property which is more efficient and scalable
        # than the GeoPandas implementation. The rest of the implementation always executes on 4 points (minx, miny, maxx, maxy),
        # so the numpy and pyproj implementations are reasonable.

        source_crs = self.crs
        if not source_crs:
            raise RuntimeError("crs must be set to estimate UTM CRS.")

        minx, miny, maxx, maxy = self.total_bounds
        if source_crs.is_geographic:
            x_center = np.mean([minx, maxx])
            y_center = np.mean([miny, maxy])
        # ensure using geographic coordinates
        else:
            from pyproj import Transformer
            from functools import lru_cache

            TransformerFromCRS = lru_cache(Transformer.from_crs)

            transformer = TransformerFromCRS(source_crs, "EPSG:4326", always_xy=True)
            minx, miny, maxx, maxy = transformer.transform_bounds(
                minx, miny, maxx, maxy
            )
            y_center = np.mean([miny, maxy])
            # crossed the antimeridian
            if minx > maxx:
                # shift maxx from [-180,180] to [0,360]
                # so both numbers are positive for center calculation
                # Example: -175 to 185
                maxx += 360
                x_center = np.mean([minx, maxx])
                # shift back to [-180,180]
                x_center = ((x_center + 180) % 360) - 180
            else:
                x_center = np.mean([minx, maxx])

        utm_crs_list = query_utm_crs_info(
            datum_name=datum_name,
            area_of_interest=AreaOfInterest(
                west_lon_degree=x_center,
                south_lat_degree=y_center,
                east_lon_degree=x_center,
                north_lat_degree=y_center,
            ),
        )
        try:
            return CRS.from_epsg(utm_crs_list[0].code)
        except IndexError:
            raise RuntimeError("Unable to determine UTM CRS")

    def to_json(
        self,
        show_bbox: bool = True,
        drop_id: bool = False,
        to_wgs84: bool = False,
        **kwargs,
    ) -> str:
        """
        Returns a GeoJSON string representation of the GeoSeries.

        Parameters
        ----------
        show_bbox : bool, optional, default: True
            Include bbox (bounds) in the geojson
        drop_id : bool, default: False
            Whether to retain the index of the GeoSeries as the id property
            in the generated GeoJSON. Default is False, but may want True
            if the index is just arbitrary row numbers.
        to_wgs84: bool, optional, default: False
            If the CRS is set on the active geometry column it is exported as
            WGS84 (EPSG:4326) to meet the `2016 GeoJSON specification
            <https://tools.ietf.org/html/rfc7946>`_.
            Set to True to force re-projection and set to False to ignore CRS. False by
            default.
        **kwargs
            Keyword arguments passed to ``json.dumps()``.

        Returns
        -------
        JSON string

        Notes
        -----
        Unlike GeoPandas, Sedona's implementation replaces 'LinearRing' with
        'LineString' in the GeoJSON output.

        Examples
        --------
        >>> from sedona.spark.geopandas import GeoSeries
        >>> from shapely.geometry import Point
        >>> s = GeoSeries([Point(1, 1), Point(2, 2), Point(3, 3)])
        >>> s
        0    POINT (1 1)
        1    POINT (2 2)
        2    POINT (3 3)
        dtype: geometry

        >>> s.to_json()
        '{"type": "FeatureCollection", "features": [{"id": "0", "type": "Feature", "pr\
operties": {}, "geometry": {"type": "Point", "coordinates": [1.0, 1.0]}, "bbox": [1.0,\
 1.0, 1.0, 1.0]}, {"id": "1", "type": "Feature", "properties": {}, "geometry": {"type"\
: "Point", "coordinates": [2.0, 2.0]}, "bbox": [2.0, 2.0, 2.0, 2.0]}, {"id": "2", "typ\
e": "Feature", "properties": {}, "geometry": {"type": "Point", "coordinates": [3.0, 3.\
0]}, "bbox": [3.0, 3.0, 3.0, 3.0]}], "bbox": [1.0, 1.0, 3.0, 3.0]}'

        See Also
        --------
        GeoSeries.to_file : write GeoSeries to file
        """
        return self.to_geoframe(name="geometry").to_json(
            na="null", show_bbox=show_bbox, drop_id=drop_id, to_wgs84=to_wgs84, **kwargs
        )

    def to_wkb(self, hex: bool = False, **kwargs) -> pspd.Series:
        """
        Convert GeoSeries geometries to WKB

        Parameters
        ----------
        hex : bool
            If true, export the WKB as a hexadecimal string.
            The default is to return a binary bytes object.
        kwargs
            Additional keyword args will be passed to
            :func:`shapely.to_wkb`.

        Returns
        -------
        Series
            WKB representations of the geometries

        See also
        --------
        GeoSeries.to_wkt

        Examples
        --------
        >>> from shapely.geometry import Point, Polygon
        >>> s = GeoSeries(
        ...     [
        ...         Point(0, 0),
        ...         Polygon(),
        ...         Polygon([(0, 0), (1, 1), (1, 0)]),
        ...         None,
        ...     ]
        ... )

        >>> s.to_wkb()
        0    b'\x01\x01\x00\x00\x00\x00\x00\x00\x00\x00\x00...
        1              b'\x01\x03\x00\x00\x00\x00\x00\x00\x00'
        2    b'\x01\x03\x00\x00\x00\x01\x00\x00\x00\x04\x00...
        3                                                 None
        dtype: object

        >>> s.to_wkb(hex=True)
        0           010100000000000000000000000000000000000000
        1                                   010300000000000000
        2    0103000000010000000400000000000000000000000000...
        3                                                 None
        dtype: object

        """
        spark_expr = geometry_wkb(self.spark.column, self.spark.data_type)

        if hex:
            spark_expr = F.hex(spark_expr)
        return self._query_geometry_column(
            spark_expr,
            returns_geom=False,
        )

    def to_wkt(self, **kwargs) -> pspd.Series:
        """
        Convert GeoSeries geometries to WKT

        Note: Using shapely < 1.0.0 may return different geometries for empty geometries.

        Parameters
        ----------
        kwargs
            Keyword args will be passed to :func:`shapely.to_wkt`.

        Returns
        -------
        Series
            WKT representations of the geometries

        Examples
        --------
        >>> from shapely.geometry import Point
        >>> s = GeoSeries([Point(1, 1), Point(2, 2), Point(3, 3)])
        >>> s
        0    POINT (1 1)
        1    POINT (2 2)
        2    POINT (3 3)
        dtype: geometry

        >>> s.to_wkt()
        0    POINT (1 1)
        1    POINT (2 2)
        2    POINT (3 3)
        dtype: object

        See also
        --------
        GeoSeries.to_wkb
        """
        spark_expr = stf.ST_AsText(self.spark.column)
        return self._query_geometry_column(
            spark_expr,
            returns_geom=False,
        )

    def to_arrow(self, geometry_encoding="WKB", interleaved=True, include_z=None):
        """Encode a GeoSeries to GeoArrow format.

        See https://geoarrow.org/ for details on the GeoArrow specification.

        This functions returns a generic Arrow array object implementing
        the `Arrow PyCapsule Protocol`_ (i.e. having an ``__arrow_c_array__``
        method). This object can then be consumed by your Arrow implementation
        of choice that supports this protocol.

        .. _Arrow PyCapsule Protocol: https://arrow.apache.org/docs/format/CDataInterface/PyCapsuleInterface.html

        Note: Requires geopandas versions >= 1.0.0 to use with Sedona.

        Parameters
        ----------
        geometry_encoding : {'WKB', 'geoarrow' }, default 'WKB'
            The GeoArrow encoding to use for the data conversion.
        interleaved : bool, default True
            Only relevant for 'geoarrow' encoding. If True, the geometries'
            coordinates are interleaved in a single fixed size list array.
            If False, the coordinates are stored as separate arrays in a
            struct type.
        include_z : bool, default None
            Only relevant for 'geoarrow' encoding (for WKB, the dimensionality
            of the individual geometries is preserved).
            If False, return 2D geometries. If True, include the third dimension
            in the output (if a geometry has no third dimension, the z-coordinates
            will be NaN). By default, will infer the dimensionality from the
            input geometries. Note that this inference can be unreliable with
            empty geometries (for a guaranteed result, it is recommended to
            specify the keyword).

        Returns
        -------
        GeoArrowArray
            A generic Arrow array object with geometry data encoded to GeoArrow.

        Examples
        --------
        >>> from sedona.spark.geopandas import GeoSeries
        >>> from shapely.geometry import Point
        >>> gser = GeoSeries([Point(1, 2), Point(2, 1)])
        >>> gser
        0    POINT (1 2)
        1    POINT (2 1)
        dtype: geometry

        >>> arrow_array = gser.to_arrow()
        >>> arrow_array
        <geopandas.io._geoarrow.GeoArrowArray object at ...>

        The returned array object needs to be consumed by a library implementing
        the Arrow PyCapsule Protocol. For example, wrapping the data as a
        pyarrow.Array (requires pyarrow >= 14.0):

        >>> import pyarrow as pa
        >>> array = pa.array(arrow_array)
        >>> array
        <pyarrow.lib.BinaryArray object at ...>
        [
          0101000000000000000000F03F0000000000000040,
          01010000000000000000000040000000000000F03F
        ]

        """
        # Because this function returns the Arrow array in memory, we simply rely on GeoPandas's implementation.
        # This also returns a GeoPandas-specific data type, which can be converted to an actual PyArrow array,
        # so there is no direct Sedona equivalent. This way we also get all of the arguments implemented for free.
        return self.to_geopandas().to_arrow(
            geometry_encoding=geometry_encoding,
            interleaved=interleaved,
            include_z=include_z,
        )

    def to_file(
        self,
        path: str,
        driver: Union[str, None] = None,
        schema: Union[dict, None] = None,
        index: Union[bool, None] = None,
        **kwargs,
    ):
        """Write the ``GeoSeries`` to a file.

        Parameters
        ----------
        path : str
            File path or file handle to write to.
        driver : str, optional
            The format driver used to write the file, by default None. If not
            specified, it's inferred from the file extension. Available formats
            are "geojson", "geopackage", and "geoparquet".
        schema : dict, optional
            Not applicable to Sedona's implementation.
        index : bool, optional
            If True, writes the index as a column. If False, no index is
            written. By default None, the index is written only if it is named,
            is a MultiIndex, or has a non-integer data type.
        mode : str, default 'w'
            The write mode: 'w' to overwrite the existing file or 'a' to append.
        crs : pyproj.CRS, optional
            The coordinate reference system to write. If None, it is determined
            from the ``GeoSeries`` `crs` attribute. The value can be anything
            accepted by :meth:`pyproj.CRS.from_user_input()`, such as an
            authority string (e.g., "EPSG:4326") or a WKT string.
        **kwargs
            Additional keyword arguments passed to the underlying writing engine.

        Examples
        --------
        >>> from shapely.geometry import Point, LineString
        >>> from sedona.spark.geopandas import GeoSeries
        >>> # Note: Examples write to temporary files for demonstration
        >>> import tempfile
        >>> import os

        Create a GeoSeries:
        >>> gs = GeoSeries(
        ...     [Point(0, 0), LineString([(1, 1), (2, 2)])],
        ...     index=["a", "b"]
        ... )

        Save to a GeoParquet file:
        >>> path_parquet = os.path.join(tempfile.gettempdir(), "data.parquet")
        >>> gs.to_file(path_parquet, driver="geoparquet")

        Append to a GeoJSON file:
        >>> path_json = os.path.join(tempfile.gettempdir(), "data.json")
        >>> gs.to_file(path_json, driver="geojson", mode='a')
        """
        self.to_geoframe().to_file(path, driver, index=index, **kwargs)

    def to_parquet(self, path, **kwargs):
        """Write the GeoSeries to a GeoParquet file.

        Parameters
        ----------
        path : str
            The file path where the GeoParquet file will be written.
        **kwargs
            Additional keyword arguments passed to the underlying writing function.

        Returns
        -------
        None

        Examples
        --------
        >>> from shapely.geometry import Point
        >>> from sedona.spark.geopandas import GeoSeries
        >>> import tempfile
        >>> import os
        >>> gs = GeoSeries([Point(1, 1), Point(2, 2)])
        >>> file_path = os.path.join(tempfile.gettempdir(), "my_geodata.parquet")
        >>> gs.to_parquet(file_path)
        """
        self.to_geoframe().to_file(path, driver="geoparquet", **kwargs)

    # -----------------------------------------------------------------------------
    # # Utils
    # -----------------------------------------------------------------------------

    def _update_inplace(self, result: "GeoSeries", invalidate_sindex: bool = True):
        if self._column_label != result._column_label:
            self.rename(result.name, inplace=True)
        self._update_anchor(result._anchor)
        if invalidate_sindex:
            self._sindex = None

    def _make_series_of_val(self, value: Any):
        """
        A helper method to turn single objects into series (ps.Series or GeoSeries when possible)
        Returns:
            tuple[pspd.Series, bool]:
                - The series of the value
                - Whether returned value was a extended into a series (useful for row-wise 'align' parameter)
        """
        # generator instead of a in-memory list
        if isinstance(value, GeoDataFrame):
            return value.geometry, False
        elif isinstance(value, (list, np.ndarray)):
            return pspd.Series(value), True
        elif not isinstance(value, pspd.Series):
            lst = [value for _ in range(len(self))]
            if isinstance(value, BaseGeometry):
                return GeoSeries(lst), True
            else:
                # e.g int input
                return pspd.Series(lst), True
        else:
            return value, False

    def to_geoframe(self, name=None):
        """
        Convert the GeoSeries to a GeoDataFrame with the series as its active
        geometry column.

        Parameters
        ----------
        name : str, optional
            Name of the geometry column. If None, the series name is used, or
            ``"geometry"`` if the series is unnamed.

        Returns
        -------
        GeoDataFrame

        Examples
        --------
        >>> from shapely.geometry import Point
        >>> from sedona.spark.geopandas import GeoSeries
        >>> s = GeoSeries([Point(0, 0), Point(1, 1)])
        >>> s.to_geoframe().geometry.name
        'geometry'
        """
        if name is not None:
            renamed = self.rename(name)
        elif self._column_label is None or self._column_label == (None,):
            renamed = self.rename("geometry")
        else:
            renamed = self

        result = GeoDataFrame(pspd.DataFrame(renamed._internal))
        result._geometry_column_name = renamed.name
        return result


def _to_bool(ps_series: pspd.Series, default: bool = False) -> pspd.Series:
    """
    Convert null values to the default and return a non-nullable boolean Series.
    """
    return ps_series.fillna(default).astype(bool)
