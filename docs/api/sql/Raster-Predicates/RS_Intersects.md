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

- If the raster or geometry does not have a defined SRID, it is assumed to be in WGS84.
- If both sides are in the same CRS, then perform the relationship test directly.
- A raster and a geometry in different CRSs are compared in the CRS of the raster, where the sides of the raster are straight. A side of the geometry is the straight line between two of its vertices in the geometry's CRS, which is a curve in the raster's, and the test follows that curve: the side of a box of 15 degrees of longitude is about 26 km from the straight line between its two ends in a UTM zone. So a wide query window gets the same answer as the points in it.
- Each side of a geometry is compared with the raster on its own. The answer is the same whichever way the vertices of a geometry run, whatever order its parts are in, and whatever it has far from the raster.
- Each point of a multipoint is compared on its own. A point, or a vertex of a line or a polygon, that is on a side of the raster as nearly as the transformation is exact is on that side. So a raster intersects a point or a line on one of its sides, and two tiles that share a side both intersect a line along it. A raster does not contain a point on one of its sides.
- The antimeridian has two longitudes, 180 and -180 degrees. A raster in a projected CRS that ends at the antimeridian, such as the last tile of a row of Web Mercator tiles, has a place on the antimeridian on its side under either of them. So the last and the first tile of the row both intersect a point there, and a line or a polygon that ends there. A raster that runs past the antimeridian of its CRS, such as a Web Mercator mosaic from 170 to 190 degrees east, has the places on both sides of it. A longitude outside -180 to 180 degrees is no place of a raster in a projected CRS.
- A projection has coordinates for a part of the globe only: a UTM zone for the longitudes around its central meridian, a Mercator projection for everything but the poles. A part of a geometry that the CRS of the raster has no coordinates for is not in the raster: a raster in a UTM zone intersects a line from it to another continent. Neither is a part that is nowhere on the globe in the CRS of the geometry itself, such as a vertex 100,000 km east of a UTM zone.
- A raster that itself reaches further than its CRS has coordinates for, such as a raster 2,000 km wide in one UTM zone, is compared with a geometry in WGS84: both sides are transformed there before the relationship test. So is a geometry with a side that cannot be followed in the CRS of the raster. Such a side is not taken to be outside the raster.
- A geometry in a CRS with a height, such as EPSG:4979, is compared in that CRS without the height.
- `RS_Contains` and `RS_Within` compare a raster and a line or a polygon in different CRSs in WGS84, and the three predicates compare two rasters in different CRSs there: both sides are transformed to WGS84 before the relationship test.
- A join on this predicate returns the pairs that it is true for as a filter.

Before `v2.0.0`, a raster and a geometry in different CRSs were both transformed to WGS84. A raster was the quadrilateral through its four corners there, which is not its shape when its CRS is far from longitude and latitude: every point inside a raster around a pole was reported as outside it.

Format:

`RS_Intersects(raster: Raster, geom: Geometry)`

`RS_Intersects(geom: Geometry, raster: Raster)`

`RS_Intersects(raster0: Raster, raster1: Raster)`

Return type: `Boolean`

Since: `v1.5.0`

SQL Example

```sql
SELECT RS_Intersects(RS_MakeEmptyRaster(1, 20, 20, 2, 22, 1), ST_SetSRID(ST_PolygonFromEnvelope(0, 0, 10, 10), 4326)) rast_geom,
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
