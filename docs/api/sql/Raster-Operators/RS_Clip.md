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

# RS_Clip

Introduction: Returns a raster that is clipped by the given geometry.

If `crop` is not specified then it will default to `true`, meaning it will make the resulting raster shrink to the geometry's extent and if `noDataValue` is not specified then the resulting raster will have the minimum possible value for the band pixel data type.

For polygon geometries, the `allTouched` parameter (Since `v1.7.1`) determines how pixels are selected:

- When true, pixel selection also includes cells entered by the polygon's boundary, following the [RS_AsRaster](RS_AsRaster.md) rules.
- When false (default), pixels whose centroid intersects the polygon will be included.

A polygon never selects a pixel it touches only on the pixel's boundary, whichever edge that is. A polygon aligned with grid lines selects only pixels inside it.

Point geometries select the single pixel containing the point under the half-open rule, regardless of `allTouched`. A point or line lying on an internal grid edge selects the pixel after it in pixel order; one lying on the raster's last edge selects none. When `allTouched` is false, a line selects the pixels GDAL selects by default: each segment selects the pixels that contain its two ends and one pixel in every pixel column between them, or in every pixel row when the ends are more rows apart than columns. That is fewer pixels than the segment passes through, it can include a pixel the segment does not pass through, and a line and its reverse can select different pixels. When `allTouched` is true, a line selects the pixels GDAL selects with `ALL_TOUCHED`: every pixel a segment passes through, and a pixel it meets only at a single point when that point belongs to the pixel under the half-open rule. Both rules are described for [RS_AsRaster](RS_AsRaster.md). Whether a coordinate lies on a grid line is decided in decimal, as described for [RS_AsRaster](RS_AsRaster.md).

For `LineString` geometries, `allTouched` can also change the rasterization window at grid boundaries and therefore the selected pixels.

!!!Note
    - Since `v1.5.1`, if the coordinate reference system (CRS) of the input `geom` geometry differs from that of the `raster`, then `geom` will be transformed to match the CRS of the `raster`. If the `raster` or `geom` doesn't have a CRS then it will default to `4326/WGS84`.
    - Since `v1.7.0`, `RS_Clip` function will return `null` if the `raster` and `geometry` geometry do not intersect. If you want to throw an exception in this case, you can set the `lenient` parameter to `false`.
    - Since `v2.0.0`, whether the two intersect is decided on `geom` as it is in the CRS of the `raster`: its vertices there, with straight sides between them, which is the geometry that selects pixels. So a tile of a raster is clipped where the raster is. If the CRS of the `raster` has no coordinates for a vertex of `geom`, such as a place in another continent for a UTM zone, the point, line or polygon of `geom` with that vertex is first cut to the area where that CRS has coordinates: for a UTM zone, 11 to 14 degrees of longitude either side of its central meridian. A point outside that area is left out. A side that leaves the area keeps the path it has in the CRS of `geom` up to the edge of the area, within a sixteenth of a pixel of the `raster`. A line is cut side by side, in its order, and a polygon in longitude and latitude, about 30 m inside the edge of the area, so that each side of what is left stays where that CRS has coordinates. A polygon in a projected CRS is moved into longitude and latitude to be cut, with straight sides between its vertices there; if two of its rings, or two sides of one, cross there, `RS_Clip` throws an error that names the two CRSs, in lenient mode as well. More vertices along its long sides, such as from `ST_Segmentize`, keep them apart. The other points, lines and polygons of `geom` keep their vertices.
    - `RS_Intersects` does not compare the two in this way. `RS_Intersects(raster, geom)` can be false for a tile that `RS_Clip` selects pixels of: a straight side of `geom` in the CRS of the `raster` can cross the tile where the side itself passes beside it. A join `ON RS_Intersects(raster, geom)` before `RS_Clip` leaves such a tile out.

![RS_Clip](../../../image/RS_Clip/RS_Clip.svg "RS_Clip")

Format:

```
RS_Clip(raster: Raster, band: Integer, geom: Geometry)
```

```
RS_Clip(raster: Raster, band: Integer, geom: Geometry, allTouched: Boolean)
```

```
RS_Clip(raster: Raster, band: Integer, geom: Geometry, allTouched: Boolean, noDataValue: Double)
```

```
RS_Clip(raster: Raster, band: Integer, geom: Geometry, allTouched: Boolean, noDataValue: Double, crop: Boolean)
```

```
RS_Clip(raster: Raster, band: Integer, geom: Geometry, allTouched: Boolean, noDataValue: Double, crop: Boolean, lenient: Boolean)
```

Return type: `Raster`

Since: `v1.5.1`

SQL Example

```sql
SELECT RS_Clip(
        RS_FromGeoTiff(content), 1,
        ST_GeomFromWKT('POLYGON ((236722 4204770, 243900 4204770, 243900 4197590, 221170 4197590, 236722 4204770))'),
        false, 200, true
    )
```

SQL Example

```sql
SELECT RS_Clip(
        RS_FromGeoTiff(content), 1,
        ST_GeomFromWKT('POLYGON ((236722 4204770, 243900 4204770, 243900 4197590, 221170 4197590, 236722 4204770))'),
        false, 200, false
    )
```
