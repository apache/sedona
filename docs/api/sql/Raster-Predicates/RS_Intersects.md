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

# RS_Intersects

Introduction: Returns true if raster or geometry on the left side intersects with the raster or geometry on the right side.
The convex hull of the raster is considered in the test.

![RS_Intersects](../../../image/RS_Intersects/RS_Intersects.svg "RS_Intersects")

Rules for testing spatial relationship:

- If neither side has a CRS, the two are compared as they are. A raster has no CRS when [RS_CRS](../Raster-Operators/RS_CRS.md) returns `'0'` for it, and a geometry has none when its SRID is 0.
- If only one side has a CRS, the function raises an error: a value without a CRS is not compared with a value that has one. A raster whose CRS has no EPSG code has a CRS, although its SRID is 0. Set the missing CRS with `RS_SetSRID`, `RS_SetCRS` or `ST_SetSRID`. To compare the coordinates as they are, remove the other CRS with `RS_SetCRS(raster, '0')` or `ST_SetSRID(geom, 0)`.
- A raster in a local CRS, such as one given as `LOCAL_CS[...]`, is compared with a raster in the same CRS only: nothing can be transformed into a local CRS or out of it.
- If both sides are in the same CRS, then perform the relationship test directly.
- A raster and a point or a multipoint in different CRSs are compared in the CRS of the raster, where the sides of the raster are straight. The point is transformed into that CRS. Each point of a multipoint is compared on its own. A point that is on a side of the raster as nearly as the transformation is exact is on that side: the raster intersects it and does not contain it. A point that comes back from the raster's CRS only as nearly as a change of datum lets it is compared there as well: from the projection of a sphere, such as EPSG:3408 or EPSG:2163, to WGS84 and back, a point misses where it was by up to 130 m. A point in longitude and latitude outside the ranges of its CRS, such as 184.93 degrees west, is in no raster. A CRS with a height, such as EPSG:4979 or EPSG:5498, is used without the height, with its longitude first.
- Otherwise, both sides will be transformed to WGS84 before the relationship test. That is the rule for a raster and a line or a polygon, for two rasters, and for a raster and a point that the CRS of the raster has no coordinates for. A projection has coordinates for a part of the globe only: a UTM zone for the longitudes around its central meridian, a Mercator projection for everything but the poles.

In a join on this predicate the rule holds for the two columns as a whole: every value of both columns has a CRS, or none has, or every value is a raster in the same local CRS. Otherwise the join raises an error, whichever pairs would have matched. See [Raster join](../Optimizer.md#raster-join).

Before `v2.0.0`, a raster or a geometry without a CRS was taken to be in WGS84.

Before `v2.0.0`, a raster and a point in different CRSs were both transformed to WGS84. A raster was the quadrilateral through its four corners there, which is not its shape when its CRS is far from longitude and latitude: every point inside a raster around a pole was reported as outside it.

Format:

`RS_Intersects(raster: Raster, geom: Geometry)`

`RS_Intersects(geom: Geometry, raster: Raster)`

`RS_Intersects(raster0: Raster, raster1: Raster)`

Return type: `Boolean`

Since: `v1.5.0`

SQL Example

```sql
SELECT RS_Intersects(RS_MakeEmptyRaster(1, 20, 20, 2, 22, 1, -1, 0, 0, 4326), ST_SetSRID(ST_PolygonFromEnvelope(0, 0, 10, 10), 4326)) rast_geom,
    RS_Intersects(RS_MakeEmptyRaster(1, 20, 20, 2, 22, 1), RS_MakeEmptyRaster(1, 10, 10, 1, 11, 1)) rast_rast
```

Output:

```
+---------+---------+
|rast_geom|rast_rast|
+---------+---------+
|     true|     true|
+---------+---------+
```
