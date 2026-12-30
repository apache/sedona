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

Map algebra is a way to perform raster calculations using mathematical expressions. The expression can be a simple arithmetic operation or a complex combination of multiple operations. The expression can be applied to a single raster band or multiple raster bands. The result of the expression is a new band.

!!!note
    The script-based `RS_MapAlgebra` function has been removed. See the
    [migration guide](../../setup/migration-2.0.md#rs_mapalgebra-removed) for how to rewrite a script with the
    functions on this page or as a [Raster UDF](Raster-UDF.md).

!!!tip
    To visually inspect the result of a map algebra operation in a Jupyter notebook, use `SedonaUtils.display_image(df)`. It automatically detects raster columns and renders them as images. See [Raster Output docs](Raster-Functions.md#raster-output) for details.

In Sedona SQL, map algebra works on arrays of band values, in three steps:

1. [`RS_BandAsArray`](Raster-Map-Algebra-Operators/RS_BandAsArray.md) extracts a band of a raster as an array of doubles, one value per pixel, row by row. Bands are numbered from 1.
2. The array based map algebra functions, such as `RS_Add`, `RS_Subtract`, `RS_Multiply`, `RS_Divide`, `RS_MultiplyFactor` and `RS_NormalizedDifference`, calculate a new array from one or two arrays, pixel by pixel. [Map Algebra Operators](Raster-Functions.md#map-algebra-operators) lists all of them.
3. [`RS_AddBandFromArray`](Raster-Map-Algebra-Operators/RS_AddBandFromArray.md) writes an array into a raster as a band.

For a calculation that these functions do not cover, write a [Raster UDF](Raster-UDF.md). A UDF receives the pixels as a NumPy array, so it can run any calculation that NumPy, SciPy, scikit-learn or rasterio can express.

### NDVI

The Normalized Difference Vegetation Index (NDVI) is a simple graphical indicator that can be used to analyze remote sensing measurements, typically, but not necessarily, from a space platform, and assess whether the target being observed contains live green vegetation or not. NDVI has become a de facto standard index used to determine whether a given area contains live green vegetation or not. The NDVI is calculated from these individual measurements as follows:

```
NDVI = (NIR - Red) / (NIR + Red)
```

where NIR is the near-infrared band and Red is the red band.

Assume that we have a bunch of rasters with 4 bands: red, green, blue, and near-infrared. We want to calculate the NDVI for each raster. We can use the array based map algebra functions to do this:

```sql
SELECT RS_Divide(
        RS_Subtract(RS_BandAsArray(rast, 1), RS_BandAsArray(rast, 4)),
        RS_Add(RS_BandAsArray(rast, 1), RS_BandAsArray(rast, 4))) as ndvi FROM raster_table
```

The `RS_BandAsArray` function extracts the specified band of the input raster to an array of double, and the `RS_Add`, `RS_Subtract`, and `RS_Divide` functions perform the arithmetic operations on the arrays. Note that `RS_Subtract(band1, band2)` returns `band2 - band1`. There is also a `RS_NormalizedDifference` function that can be used to calculate the NDVI more concisely:

```sql
SELECT RS_NormalizedDifference(RS_BandAsArray(rast, 1), RS_BandAsArray(rast, 4)) as ndvi FROM raster_table
```

`RS_Divide` and `RS_NormalizedDifference` round each value to two decimal places, and `RS_NormalizedDifference` reads a band value of `0` as `-1`. The result of array based map algebra functions is an array of double. User can use `RS_AddBandFromArray` to add the array to a raster as a new band, as shown [below](#writing-the-result-into-a-raster).

### AWEI

The Automated Water Extraction Index (AWEI) is a spectral index that can be used to extract water bodies from remote sensing imagery. The AWEI is calculated from these individual measurements as follows:

```
AWEI = 4 * (Green - SWIR2) - (0.25 * NIR + 2.75 * SWIR1)
```

AWEI can be implemented using the array based map algebra functions:

```sql
-- Assume that the raster includes all 13 Sentinel-2 bands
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

### Other expressions

The arrays are ordinary Spark arrays, so Spark's own array functions work on them as well. `transform` applies an expression to every pixel of a band, and `zip_with` applies one to every pair of pixels of two bands. Both keep the full precision of the result:

```sql
SELECT zip_with(RS_BandAsArray(rast, 4), RS_BandAsArray(rast, 1),
                (nir, red) -> (nir - red) / (nir + red + 1e-6)) as ndvi FROM raster_table
```

Spark returns `NULL` for a division by zero, or raises an error in ANSI mode, so the expression adds a small constant to the denominator.

### Writing the result into a raster

`RS_AddBandFromArray(raster, array)` appends the array to the raster as a new band, and `RS_AddBandFromArray(raster, array, bandIndex)` replaces the band at `bandIndex`. The values are cast to the pixel type of the raster, so an index such as NDVI, which lies between -1 and 1, loses its fraction in a raster of integers. Convert the raster with `RS_SetPixelType` first. The following query returns the NDVI as a raster with a single band of type double, on the same grid as the input raster:

```sql
SELECT RS_Band(
         RS_AddBandFromArray(
           RS_SetPixelType(rast, 'D'),
           RS_NormalizedDifference(RS_BandAsArray(rast, 1), RS_BandAsArray(rast, 4)),
           1),
         ARRAY(1)) AS ndvi
FROM raster_table
```

`RS_SetPixelType` returns a copy of the raster whose bands are of type double, `RS_AddBandFromArray` replaces band 1 of that copy with the NDVI values, and `RS_Band` keeps only that band. A fourth argument to `RS_AddBandFromArray` sets the nodata value of the band.

### Further Reading

* [Map Algebra Operators](Raster-Functions.md#map-algebra-operators)
* [Raster UDFs](Raster-UDF.md) — the same operations in Python, with NumPy and rasterio
* [Raster operators](Raster-Functions.md#raster-operators)
