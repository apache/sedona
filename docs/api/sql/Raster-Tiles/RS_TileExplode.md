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

# RS_TileExplode

Introduction: Generates records containing raster tiles resulting from the split of the input raster based upon the desired dimensions of the output rasters.

![RS_TileExplode](../../../image/RS_TileExplode/RS_TileExplode.svg "RS_TileExplode")

Format: `RS_TileExplode(raster: Raster, width: Int, height: Int, padWithNoData: Boolean = false, noDataVal: Double = null)`

Format: `RS_TileExplode(raster: Raster, bandIndex: Int, width: Int, height: Int, padWithNoData: Boolean = false, noDataVal: Double = null)`

Format: `RS_TileExplode(raster: Raster, bandIndices: Array[Int], width: Int, height: Int, padWithNoData: Boolean = false, noDataVal: Double = null)`

Return type: `Struct<x: Integer, y: Integer, tile: Raster>`

Since: `v1.5.0`

`width` and `height` specifies the size of generated tiles. If `bandIndices` is NULL or not specified, all bands will be included in the output tiles,
otherwise bands specified by `bandIndices` will be included. `bandIndex` can be specified if there is only one selected band, which is equivalent to
specifying `bandIndices` as `ARRAY(bandIndex)`.Band indices are 1-based.

A `NULL` raster, width or height yields no tiles. In `RS_TileExplode(raster, width, height, NULL, 0D)`,
the numeric fifth argument identifies the fourth argument as `padWithNoData`, which defaults to `false`.

If `padWithNoData` = false, edge tiles on the right and bottom sides of the raster may have different dimensions than the rest of
the tiles. If `padWithNoData` = true, all tiles will have the same dimensions with the possibility that edge tiles being padded with
NODATA values. If raster band(s) do not have NODATA value(s) specified, one can be specified by setting `noDataVal`. A `NaN` `noDataVal` pads floating point bands with `NaN` and declares `NaN` as the NODATA value of the padded tiles.

The returned records have the following schema:

- `x`: The index of the tile along X axis (0-based).
- `y`: The index of the tile along Y axis (0-based).
- `tile`: The tile.

For large GeoTIFFs in a `binaryFile` DataFrame, nest `RS_FromGeoTiff` directly inside `RS_TileExplode`:

```sql
SELECT RS_TileExplode(RS_FromGeoTiff(content), 256, 256)
FROM binary_rasters
```

Here, `binary_rasters` is a view of the `binaryFile` DataFrame. `RS_TileExplode` accepts a `Raster`, so raw TIFF bytes such as `content` must first pass through `RS_FromGeoTiff`. Nesting the calls avoids serializing the whole raster as one value. Materializing the whole raster first, for example by caching or writing it, can exceed the [single raster size limit](../Raster-Constructors/RS_FromGeoTiff.md) before tiling runs. Each resulting tile must also fit within that limit.

SQL example:

```sql
WITH raster_table AS (SELECT RS_MakeEmptyRaster(1, 6, 6, 300, 400, 10) rast)
SELECT RS_TileExplode(rast, 2, 2) FROM raster_table
```

Output:

```
+---+---+--------------------+
|  x|  y|                tile|
+---+---+--------------------+
|  0|  0|GridCoverage2D["g...|
|  1|  0|GridCoverage2D["g...|
|  2|  0|GridCoverage2D["g...|
|  0|  1|GridCoverage2D["g...|
|  1|  1|GridCoverage2D["g...|
|  2|  1|GridCoverage2D["g...|
|  0|  2|GridCoverage2D["g...|
|  1|  2|GridCoverage2D["g...|
|  2|  2|GridCoverage2D["g...|
+---+---+--------------------+
```
