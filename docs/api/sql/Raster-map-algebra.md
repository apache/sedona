<!--
 Licensed to the Apache Software Foundation (ASF) under one
 or more contributor license agreements.  See the NOTICE file
 distributed with this work for additional information
 regarding copyright ownership.  The ASF licenses this file
 to you under the Apache License, Version 2.0 (the
 "License"); you may not use this file except in compliance
 with the License.  You may obtain a copy of the License at

   http://www.apache.org/licenses/LICENSE-2.0

 Unless required by applicable law or agreed to in writing,
 software distributed under the License is distributed on an
 "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 KIND, either express or implied.  See the License for the
 specific language governing permissions and limitations
 under the License.
 -->

## Map Algebra

Map algebra is a way to perform raster calculations using mathematical expressions. The expression can be a simple arithmetic operation or a complex combination of multiple operations. The expression can be applied to a single raster band or multiple raster bands. The result of the expression is a new raster.

In Sedona, map algebra is written as a [Raster UDF](Raster-UDF.md): a Python function that receives the pixels of a raster as a NumPy array and returns a new raster on the same grid. A UDF takes one raster or several, and the pixels are available to NumPy, SciPy, scikit-learn and rasterio.

!!!note
    The script-based `RS_MapAlgebra` function has been removed. See the
    [migration guide](../../setup/migration-2.0.md#rs_mapalgebra-removed) for how to rewrite a script as a
    Raster UDF.

!!!tip
    To visually inspect the result of a map algebra operation in a Jupyter notebook, use `SedonaUtils.display_image(df)`. It automatically detects raster columns and renders them as images. See [Raster Output docs](Raster-Functions.md#raster-output) for details.

The examples on this page use these imports:

```python
import numpy as np
from pyspark.sql.functions import col, udf

from sedona.spark.sql.types import RasterType
```

### NDVI

The Normalized Difference Vegetation Index (NDVI) is a simple graphical indicator that can be used to analyze remote sensing measurements, typically, but not necessarily, from a space platform, and assess whether the target being observed contains live green vegetation or not. NDVI has become a de facto standard index used to determine whether a given area contains live green vegetation or not. The NDVI is calculated from these individual measurements as follows:

```
NDVI = (NIR - Red) / (NIR + Red)
```

where NIR is the near-infrared band and Red is the red band.

Assume that we have a bunch of rasters with 4 bands: red, green, blue, and near-infrared. We want to calculate the NDVI for each raster. We can use a Raster UDF to do this:

```python
@udf(returnType=RasterType())
def ndvi(raster):
    a = raster.as_numpy().astype(np.float64)  # (bands, height, width)
    red, nir = a[0], a[3]
    return raster.with_bands((nir - red) / (nir + red), nodata=float("nan"))


df.select(ndvi(col("rast")).alias("ndvi"))
```

`as_numpy()` returns the pixels of the raster as an array of shape (bands, height, width), so `a[0]` and `a[3]` are the red and near-infrared bands. NumPy evaluates the expression for all the pixels at once. `with_bands()` puts the new values on the grid of the input raster, and `nodata=float("nan")` says that the result has no NODATA value. Without `nodata=`, the result inherits the NODATA value of the input band in the same position, which here is the red band.

The result of the UDF is a raster with a single band. The band is of type double, since the array is `float64`.

### AWEI

The Automated Water Extraction Index (AWEI) is a spectral index that can be used to extract water bodies from remote sensing imagery. The AWEI is calculated from these individual measurements as follows:

```
AWEI = 4 * (Green - SWIR2) - (0.25 * NIR + 2.75 * SWIR1)
```

AWEI can be implemented in the same way:

```python
# Assume that the raster includes all 13 Sentinel-2 bands
@udf(returnType=RasterType())
def awei(raster):
    a = raster.as_numpy().astype(np.float64)
    green, nir, swir2, swir1 = a[2], a[7], a[11], a[12]
    index = 4 * (green - swir2) - (0.25 * nir + 2.75 * swir1)
    return raster.with_bands(index, nodata=float("nan"))


df.select(awei(col("rast")).alias("awei"))
```

### More than one raster, and NODATA

A UDF can take several raster columns, for example to subtract one scene from another. See [Two rasters](Raster-UDF.md#two-rasters). The examples above read the raw pixel values and return a raster with no NODATA value. If a raster carries NODATA, read it with `as_numpy_masked()` and declare the NODATA value of the result with `with_bands(..., nodata=)`, as the same section shows.

### Array based functions

!!!warning
    The [Map Algebra Operators](Raster-Functions.md#map-algebra-operators) that work on band arrays,
    such as `RS_Add` and `RS_NormalizedDifference`, are deprecated since `v2.0.0` and will be removed
    in a future release. Use [Raster UDFs](Raster-UDF.md) instead.
    The conversion functions `RS_BandAsArray` and `RS_AddBandFromArray` remain supported.

To preserve the SQL result type, declare the UDF return type as `DOUBLE` for `RS_Mean`, `INT` for
`RS_CountValue`, or `ARRAY<DOUBLE>` for `RS_Mode` and `RS_FetchRegion`. Return array results as a
flat list of floats. Use `with_bands()` only when returning a raster on the original grid.

We can implement the same NDVI calculation using the array based map algebra functions:

```sql
SELECT RS_Divide(
        RS_Subtract(RS_BandAsArray(rast, 1), RS_BandAsArray(rast, 4)),
        RS_Add(RS_BandAsArray(rast, 1), RS_BandAsArray(rast, 4))) as ndvi FROM raster_table
```

The `RS_BandAsArray` function extracts the specified band of the input raster to an array of double, and the `RS_Add`, `RS_Subtract`, and `RS_Divide` functions perform the arithmetic operations on the arrays. The code using the array based map algebra functions is more verbose. However, there is a `RS_NormalizedDifference` function that can be used to calculate the NDVI more concisely:

```sql
SELECT RS_NormalizedDifference(RS_BandAsArray(rast, 1), RS_BandAsArray(rast, 4)) as ndvi FROM raster_table
```

Both NDVI queries return an array of doubles. Use `RS_AddBandFromArray` to add the array to a raster as a new band.

We can also implement the same AWEI calculation using array based map algebra functions. The code looks more verbose:

```sql
SELECT RS_Subtract(
    RS_Add(RS_MultiplyFactor(band_nir, 0.25), RS_MultiplyFactor(band_swir1, 2.75)),
    RS_MultiplyFactor(RS_Subtract(band_swir2, band_green), 4)) as awei
FROM (
SELECT RS_BandAsArray(rast, 3) AS band_green,
       RS_BandAsArray(rast, 12) AS band_swir2,
       RS_BandAsArray(rast, 13) AS band_swir1,
       RS_BandAsArray(rast, 8) AS band_nir
FROM raster_table) t
```

### Further Reading

* [Raster UDFs](Raster-UDF.md) — reading pixels, NODATA, UDFs over two rasters, rasterio, and the limits
* [Raster operators](Raster-Functions.md#raster-operators)
