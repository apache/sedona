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

import inspect
import os
from typing import Union
import warnings
import pandas as pd
import pyspark.pandas as ps
from sedona.spark.geopandas import GeoDataFrame
from pyspark.pandas.utils import default_session, scol_for
from pyspark.pandas.internal import SPARK_DEFAULT_INDEX_NAME, NATURAL_ORDER_COLUMN_NAME
from pyspark.pandas.frame import InternalFrame
from pyspark.pandas.utils import validate_mode, log_advice
from pyspark.sql import functions as F
from pandas.api.types import is_integer_dtype
from sedona.spark.sql.types import GeometryType


def list_layers(filename: Union[str, os.PathLike]) -> pd.DataFrame:
    """
    List vector layers and nonspatial tables in a GeoPackage.

    .. versionadded:: 2.0.0

    Parameters
    ----------
    filename : str or path-like
        Path to one GeoPackage (``.gpkg``) file, including Hadoop-supported
        paths such as ``s3a://bucket/data.gpkg``. Bytes and file-like objects
        are not supported. A glob must resolve to exactly one file.

    Returns
    -------
    pandas.DataFrame
        Columns ``name`` and ``geometry_type``, sorted by name. Registered
        nonspatial tables, including legacy ``aspatial`` tables, have ``None``
        as their geometry type. Raster tile tables are excluded.

    Notes
    -----
    Unlike GeoPandas, this currently supports GeoPackage only. It uses
    Sedona's Spark reader, not Pyogrio. Only layer metadata is collected to
    the driver; no feature geometries are read. The reader copies remote
    GeoPackages in full to executor-local temporary storage, so remote
    I/O and temporary disk space scale with the file size.

    Types describe declared metadata, including empty layers. Concrete
    types permitting Z use a `` Z`` suffix; M is not represented, matching
    GeoPandas with Pyogrio.
    Generic geometry layers report ``Unknown``. Only core GeoPackage
    geometry types are supported.

    Examples
    --------
    >>> layers = list_layers("city.gpkg")
    >>> layers.columns.tolist()
    ['name', 'geometry_type']
    """
    if not isinstance(filename, (str, os.PathLike)):
        raise TypeError("filename must be a string or path-like object")
    filename = os.fspath(filename)
    if not isinstance(filename, str):
        raise TypeError(
            "filename must be a string or path-like object returning a string"
        )
    if not filename.lower().endswith(".gpkg"):
        raise ValueError("list_layers currently supports GeoPackage (.gpkg) files only")

    metadata = (
        default_session()
        .read.format("geopackage")
        .option("showMetadata", "true")
        .option("includeGeometryType", "true")
        .load(filename)
    )
    layers = (
        metadata.where("data_type IN ('features', 'attributes', 'aspatial')")
        .selectExpr("table_name AS name", "geometry_type")
        .toPandas()
    )
    return layers.sort_values("name").reset_index(drop=True)


def _to_file(
    df: GeoDataFrame,
    path: str,
    driver: Union[str, None] = None,
    index: Union[bool, None] = True,
    **kwargs,
):
    """
    Write the ``GeoDataFrame`` to a file.

    Parameters
    ----------
    path : string
        File path or file handle to write to.
    driver : string, default None
        The format driver used to write the file.
        If not specified, it attempts to infer it from the file extension.
        If no extension is specified, Sedona will error.
        Options:
            - "geojson"
            - "geopackage"
            - "geoparquet"
    schema : dict, default None
        Not applicable to Sedona's implementation.
    index : bool, default None
        If True, write index into one or more columns (for MultiIndex).
        Default None writes the index into one or more columns only if
        the index is named, is a MultiIndex, or has a non-integer data
        type. If False, no index is written.
    mode : string, default 'w'
        The write mode, 'w' to overwrite the existing file and 'a' to append.
        'overwrite' and 'append' are equivalent to 'w' and 'a' respectively.
    crs : pyproj.CRS, default None
        If specified, the CRS is passed to Fiona to
        better control how the file is written. If None, GeoPandas
        will determine the CRS based on CRS df attribute.
        The value can be anything accepted
        by :meth:`pyproj.CRS.from_user_input() <pyproj.crs.CRS.from_user_input>`,
        such as an authority string (eg "EPSG:4326") or a WKT string.
    engine : str
        Not applicable to Sedona's implementation.
    metadata : dict[str, str], default None
        Optional metadata to be stored in the file. Keys and values must be
        strings. Supported only for "GPKG" driver. Not supported by Sedona.
    **kwargs :
        Keyword args to be passed to the engine, and can be used to write
        to multi-layer data, store data within archives (zip files), etc.
        In case of the "pyogrio" engine, the keyword arguments are passed to
        `pyogrio.write_dataframe`. In case of the "fiona" engine, the keyword
        arguments are passed to fiona.open`. For more information on possible
        keywords, type: ``import pyogrio; help(pyogrio.write_dataframe)``.

    Examples
    --------

    >>> gdf = GeoDataFrame({"geometry": [Point(0, 0), LineString([(0, 0), (1, 1)])], "int": [1, 2]}
    >>> gdf.to_file(filepath, format="geoparquet")

    With selected drivers you can also append to a file with `mode="a"`:

    >>> gdf.to_file(gdf, driver="geojson", mode="a")

    When the index is of non-integer dtype, index=None (default) is treated as True, writing the index to the file.

    >>> gdf = GeoDataFrame({"geometry": [Point(0, 0)]}, index=["a", "b"])
    >>> gdf.to_file(gdf, driver="geoparquet")
    """

    ext_to_driver = {
        ".parquet": "GeoParquet",
        ".json": "GeoJSON",
        ".geojson": "GeoJSON",
    }

    # Auto detect driver from filename if not provided.
    if driver is None:
        _, extension = os.path.splitext(path)
        if extension not in ext_to_driver:
            raise ValueError(f"Unsupported file extension: {extension}")
        driver = ext_to_driver[extension]

    spark_fmt = driver.lower()

    crs = kwargs.pop("crs", None)
    if crs:
        from pyproj import CRS

        crs = CRS.from_user_input(crs)

    # The frame is resolved once so that the columns written and the column names used
    # for the options below are the same: renames live in the internal fields and only
    # reach the Spark frame when it is resolved.
    internal = df._internal.resolved_copy
    spark_df = internal.spark_frame.drop(NATURAL_ORDER_COLUMN_NAME)

    if index is None:
        # Determine if index attribute(s) should be saved to file
        # (only if they are named or are non-integer).
        index = list(df.index.names) != [None] or not is_integer_dtype(df.index.dtype)

    if not index:
        log_advice(
            "If index is not True is not specified for `to_file`, "
            "the existing index is lost when writing to a file."
        )
        spark_df = spark_df.drop(SPARK_DEFAULT_INDEX_NAME)

    if spark_fmt == "geoparquet":
        from sedona.spark.sql.types import USES_NATIVE_SPATIAL_TYPES
        from sedona.spark.geopandas._crs import read_crs_metadata

        if USES_NATIVE_SPATIAL_TYPES:
            from sedona.spark.geopandas._native import fixed_srid

            for column_name, field in zip(
                internal.data_spark_column_names, internal.data_fields
            ):
                if not isinstance(field.spark_type, GeometryType):
                    continue
                has_crs_metadata, column_crs = read_crs_metadata(field)
                if has_crs_metadata:
                    srid = column_crs.to_epsg() if column_crs is not None else 0
                    if srid is None:
                        raise ValueError(
                            "Native GeoParquet requires a supported EPSG CRS"
                        )
                    spark_df = spark_df.withColumn(
                        column_name, fixed_srid(scol_for(spark_df, column_name), srid)
                    )
        writer = spark_df.write.format("geoparquet")

        # A CRS assigned on a frame lives in column metadata, not necessarily in the
        # geometry SRIDs the writer derives CRS from, so pass it through explicitly.
        # geoparquet.crs would apply to every geometry column, so each column gets its
        # own option and anything the caller set is left alone.
        if "geoparquet.crs" not in kwargs:
            from sedona.spark.geopandas._crs import read_crs_metadata

            for column_name, field in zip(
                internal.data_spark_column_names, internal.data_fields
            ):
                option = f"geoparquet.crs.{column_name}"
                if option in kwargs or not isinstance(field.spark_type, GeometryType):
                    continue

                has_crs_metadata, column_crs = read_crs_metadata(field)
                if has_crs_metadata and column_crs is not None:
                    writer = writer.option(option, column_crs.to_json())

    elif spark_fmt == "geojson":
        writer = spark_df.write.format("geojson")

    else:
        raise ValueError(f"Unsupported spark format: {spark_fmt}")

    default_mode = "overwrite"
    mode = validate_mode(kwargs.pop("mode", default_mode))

    writer.mode(mode).save(path, **kwargs)


def read_file(filename: str, format: Union[str, None] = None, **kwargs):
    """
    Alternate constructor to create a ``GeoDataFrame`` from a file.

    Parameters
    ----------
    filename : str
        File path or file handle to read from. If the path is a directory,
        Sedona will read all files in the directory into a dataframe.
    format : str, default None
        The format of the file to read. If None, Sedona will infer the format
        from the file extension. Note, inferring the format from the file extension
        is not supported for directories.
        Options:
            - "shapefile"
            - "geojson"
            - "geopackage"
            - "geoparquet"
    **kwargs
        Reader options. Only ``table_name`` is used: the name of the table to
        read, required when ``format`` is "geopackage". Sedona warns about any
        other keyword argument, since other GeoPandas reader options are not
        supported.

    See also
    --------
    GeoDataFrame.to_file : write GeoDataFrame to file
    """

    # We warn the user if they try to use arguments that GeoPandas supports but not Sedona.
    unsupported = {k: v for k, v in kwargs.items() if k != "table_name"}
    if unsupported:
        warnings.warn(f"The given arguments are not supported in Sedona: {unsupported}")

    spark = default_session()

    # If format is not specified, infer it from the file extension
    if format is None:
        if os.path.isdir(filename):
            raise ValueError(
                f"Inferring the format from the file extension is not supported for directories: {filename}"
            )
        if filename.lower().endswith(".shp"):
            format = "shapefile"
        elif filename.lower().endswith((".json", ".geojson")):
            format = "geojson"
        elif filename.lower().endswith(".parquet"):
            format = "geoparquet"
        elif filename.lower().endswith(".gpkg"):
            format = "geopackage"
        else:
            raise ValueError(f"Unsupported file type: {filename}")
    else:
        format = format.lower()

    if format == "shapefile":
        sdf = spark.read.format("shapefile").load(filename)
        return GeoDataFrame(sdf)
    elif format == "geojson":
        sdf = spark.read.format("geojson").option("multiLine", "true").load(filename)
        if "features" in sdf.columns:
            # A FeatureCollection is read as one row that holds all of its features.
            sdf = sdf.select(F.explode("features").alias("feature")).select("feature.*")
        # select all non-geometry columns (which are under properties)
        sdf = sdf.select("geometry", "properties.*")
        # GeoJSON also has a 'type' field, but we ignore it.

    elif format == "geopackage":
        table_name = kwargs.get("table_name", None)
        if not table_name:
            raise ValueError("table_name is required for geopackage")
        sdf = (
            spark.read.format("geopackage")
            .option("tableName", table_name)
            .load(filename)
        )

    elif format == "geoparquet":
        sdf = spark.read.format("geoparquet").load(filename)

    else:
        raise NotImplementedError(f"Unsupported file type: {filename}")

    index_spark_columns = []

    # If index was retained, we sort by it so the DataFrame has the same order as the original one.
    if SPARK_DEFAULT_INDEX_NAME in sdf.columns:
        sdf = sdf.orderBy(SPARK_DEFAULT_INDEX_NAME)
        index_spark_columns = [scol_for(sdf, SPARK_DEFAULT_INDEX_NAME)]

    from sedona.spark.sql.types import USES_NATIVE_SPATIAL_TYPES

    if USES_NATIVE_SPATIAL_TYPES:
        from sedona.spark.geopandas._native import from_spark

        wrapped = from_spark(
            sdf,
            index_col=SPARK_DEFAULT_INDEX_NAME if index_spark_columns else None,
        )
        if index_spark_columns:
            wrapped = ps.DataFrame(wrapped._internal.copy(index_names=[None]))
        result = GeoDataFrame(wrapped)
    else:
        internal = InternalFrame(
            spark_frame=sdf, index_spark_columns=index_spark_columns
        )
        result = GeoDataFrame(ps.DataFrame(internal))

    # Most readers use "geometry", but formats such as GeoPackage retain the
    # source geometry column name (for example, "geom"). Selecting the sole
    # GeometryType makes single-geometry file constructors usable without
    # inspecting rows or triggering CRS inference. Prefer the conventional
    # name when present; an ambiguous multi-geometry source needs reader-level
    # primary-column metadata before one can be selected safely.
    geometry_columns = [
        field.name
        for field in sdf.schema.fields
        if isinstance(field.dataType, GeometryType)
    ]
    if "geometry" in geometry_columns:
        result._geometry_column_name = "geometry"
    elif len(geometry_columns) == 1:
        result._geometry_column_name = geometry_columns[0]

    return result


def read_parquet(
    path,
    columns=None,
    storage_options=None,
    bbox=None,
    to_pandas_kwargs=None,
    **kwargs,
):
    """
    Load a Parquet object from the file path, returning a GeoDataFrame.

    * if no geometry columns are read, this will raise a ``ValueError`` - you
      should use the pandas `read_parquet` method instead.

    If 'crs' key is not present in the GeoParquet metadata associated with the
    Parquet object, it will default to "OGC:CRS84" according to the specification.

    Parameters
    ----------
    path : str, path object
        Path to a GeoParquet file or a directory of GeoParquet files.
    columns : list-like of strings, default=None
        Not currently supported in Sedona
    storage_options : dict, optional
        Not currently supported in Sedona
    bbox : tuple, optional
        Not currently supported in Sedona
    to_pandas_kwargs : dict, optional
        Not currently supported in Sedona
    **kwargs
        Not currently supported in Sedona. Any keyword argument is ignored with
        a warning.

    Returns
    -------
    GeoDataFrame

    Examples
    --------
    >>> from sedona.spark.geopandas import read_parquet
    >>> df = read_parquet("data.parquet")  # doctest: +SKIP
    """
    if kwargs:
        warnings.warn(f"The given arguments are not supported in Sedona: {kwargs}")

    return read_file(path, format="geoparquet")


def read_feather(path, columns=None, to_pandas_kwargs=None, **kwargs):
    """
    Load a Feather object from the file path, returning a GeoDataFrame.

    .. versionadded:: 2.0.0

    You can read a subset of columns in the file using the ``columns`` parameter.
    However, the structure of the returned GeoDataFrame will depend on which
    columns you read:

    * if no geometry columns are read, this will raise a ``ValueError`` - you
      should use the pandas `read_feather` method instead.
    * if the primary geometry column saved to this file is not included in
      columns, the first available geometry column will be set as the geometry
      column of the returned GeoDataFrame.

    If 'crs' key is not present in the Feather metadata associated with the
    Feather object, it will default to "OGC:CRS84" according to the specification.

    Note: Feather is a single-file format with no distributed reader, so this
    reads the whole file into the driver's memory with GeoPandas and then
    distributes it. It should only be used if the file is expected to be small.
    This is the counterpart of :meth:`GeoDataFrame.to_feather`.

    Requires 'pyarrow' >= 0.17.

    Parameters
    ----------
    path : str, path object or file-like object
        String, path object (implementing os.PathLike[str]) or file-like object
        implementing a binary read() function. The path is read on the driver,
        so it must be accessible from the driver.
    columns : list-like of strings, default=None
        If not None, only these columns will be read from the file.  If
        the primary geometry column is not included, the first secondary
        geometry read from the file will be set as the geometry column
        of the returned GeoDataFrame.  If no geometry columns are present,
        a ``ValueError`` will be raised.
    to_pandas_kwargs : dict, optional
        Arguments passed to the `pa.Table.to_pandas` method for non-geometry
        columns. Requires a GeoPandas version whose ``read_feather`` accepts it.
    **kwargs
        Any additional kwargs passed to :func:`pyarrow.feather.read_table`.

    Returns
    -------
    GeoDataFrame

    Examples
    --------
    >>> from sedona.spark.geopandas import read_feather
    >>> df = read_feather("data.feather")  # doctest: +SKIP

    Specifying columns to read:

    >>> df = read_feather(
    ...     "data.feather",
    ...     columns=["geometry", "pop_est"]
    ... )  # doctest: +SKIP

    See Also
    --------
    GeoDataFrame.to_feather : write GeoDataFrame to Feather
    read_parquet : read GeoParquet with Spark's distributed reader
    """
    import geopandas as gpd

    if to_pandas_kwargs is not None:
        # GeoPandas added to_pandas_kwargs to read_feather after its first releases.
        if "to_pandas_kwargs" not in inspect.signature(gpd.read_feather).parameters:
            raise NotImplementedError(
                "to_pandas_kwargs is not supported by the installed GeoPandas version"
            )
        kwargs["to_pandas_kwargs"] = to_pandas_kwargs

    # Feather has no distributed reader, so we rely on GeoPandas's implementation,
    # the same way GeoDataFrame.to_feather() does. This also keeps GeoPandas's
    # handling of the geo metadata: the active geometry column, CRS and index.
    log_advice(
        "`read_feather` loads all data into the driver's memory. "
        "It should only be used if the file is expected to be small."
    )
    gpd_df = gpd.read_feather(path, columns=columns, **kwargs)
    return GeoDataFrame._from_local_geopandas(gpd_df)
