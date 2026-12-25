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

# Geography Functions

The `Geography` type in Sedona represents spatial objects on a spherical (geodesic) model of the Earth. Unlike the planar [Geometry](../Geometry-Functions.md) type, distance, area, and other measurements performed on `Geography` objects account for the curvature of the Earth and return results in real-world units (e.g., meters).

## Geography Constructors

These functions create geography objects from various formats.

| Function | Return type | Description | Since |
| :--- | :--- | :--- | :--- |
| [ST_GeogCollFromText](Geography-Constructors/ST_GeogCollFromText.md) | Geography | Construct a GeometryCollection Geography from WKT. It returns `null` if the WKT is not a `GEOMETRYCOLLECTION`. | v1.8.0 |
| [ST_GeogFromEWKB](Geography-Constructors/ST_GeogFromEWKB.md) | Geography | Construct a Geography from EWKB Binary. This function is an alias of [ST_GeogFromWKB](Geography-Constructors/ST_GeogFromWKB.md). | v1.8.0 |
| [ST_GeogFromEWKT](Geography-Constructors/ST_GeogFromEWKT.md) | Geography | Construct a Geography from OGC Extended WKT. | v1.8.0 |
| [ST_GeogFromGeoHash](Geography-Constructors/ST_GeogFromGeoHash.md) | Geography | Create Geography from geohash string and optional precision | v1.8.0 |
| [ST_GeogFromText](Geography-Constructors/ST_GeogFromText.md) | Geography | Construct a Geography from WKT. This function is an alias of [ST_GeogFromWKT](Geography-Constructors/ST_GeogFromWKT.md). | v1.8.0 |
| [ST_GeogFromWKB](Geography-Constructors/ST_GeogFromWKB.md) | Geography | Construct a Geography from WKB Binary. | v1.8.0 |
| [ST_GeogFromWKT](Geography-Constructors/ST_GeogFromWKT.md) | Geography | Construct a Geography from WKT. If SRID is not set, it defaults to 0 (unknown), or to 4326 on Spark 4.2, where Sedona uses Spark's native spatial types. | v1.8.0 |
| [ST_GeogToGeometry](Geography-Constructors/ST_GeogToGeometry.md) | Geometry | This function constructs a planar Geometry object from a Geography. While Sedona makes every effort to preserve the original spatial object, the conversion is not always exact because Geography and... | v1.8.0 |
| [ST_GeomToGeography](Geography-Constructors/ST_GeomToGeography.md) | Geography | This function constructs a Geography object from a planar Geometry. This function is intended for geometries defined in a Geographic Coordinate Reference System (CRS), most commonly WGS84 (EPSG:432... | v1.8.0 |

## Geography Functions

These functions operate on geography type objects.

| Function | Return type | Description | Since |
| :--- | :--- | :--- | :--- |
| [ST_Area](Geography-Functions/ST_Area.md) | Double | Return the spherical area of a geography in square meters, computed on a sphere of mean Earth radius (`R = 6 371 008 m`), not the WGS84 ellipsoid. | v1.9.1 |
| [ST_AsEWKT](Geography-Functions/ST_AsEWKT.md) | String | Return the Extended Well-Known Text representation of a geography. | v1.8.0 |
| [ST_AsText](Geography-Functions/ST_AsText.md) | String | Return the Well-Known Text (WKT) representation of a geography. | v1.9.1 |
| [ST_Centroid](Geography-Functions/ST_Centroid.md) | Geography | Return the planar centroid of a geography as a Geography point (computed in projected lon/lat space). | v1.9.1 |
| [ST_Buffer](Geography-Functions/ST_Buffer.md) | Geography | Return the metric ε-buffer of a geography. Distance is always interpreted as meters along the spheroid. | v1.9.1 |
| [ST_Collect](../Geometry-Editors/ST_Collect.md) | Geography | Collect Geography values without dissolving boundaries, returning a `MultiPoint`, `MultiLineString`, `MultiPolygon`, or OGC/WKT `GeometryCollection`. The first non-null input supplies the output SRID. | v1.9.1 |
| [ST_Collect_Agg](../Aggregate-Functions/ST_Collect_Agg.md) | Geography | Aggregate Geography values without dissolving boundaries. All non-null values in a group must have the same SRID. | v1.9.1 |
| [ST_ConvexHull](../Geometry-Processing/ST_ConvexHull.md) | Geography | Return the spherical convex hull with geodesic edges. When no open hemisphere holds the input, the hull is the full sphere, `POLYGON ((0 -90, 0 -90))`. | v1.9.1 |
| [ST_Envelope](Geography-Functions/ST_Envelope.md) | Geography | Return the bounding box (envelope) of a geography. Supports anti-meridian splitting. | v1.8.0 |
| [ST_GeometryType](Geography-Functions/ST_GeometryType.md) | String | Return the type of a geography as a string (e.g., "ST_Point", "ST_Polygon"). | v1.9.1 |
| [ST_Intersection](Geography-Functions/ST_Intersection.md) | Geography | Return the closed-set spherical intersection of two geographies with geodesic edges. | v1.9.1 |
| [ST_MakeLine](Geography-Functions/ST_MakeLine.md) | Geography | Create a geography LineString from two Point, MultiPoint, or LineString geographies. | v1.9.1 |
| [ST_NPoints](Geography-Functions/ST_NPoints.md) | Integer | Return the number of points (vertices) in a geography. | v1.9.0 |
| [ST_NumGeometries](Geography-Functions/ST_NumGeometries.md) | Integer | Return the number of sub-geometries in a geography (1 for single geometries). | v1.9.1 |
| [ST_Distance](Geography-Functions/ST_Distance.md) | Double | Return the minimum geodesic distance between two geographies in meters. | v1.9.0 |
| [ST_Length](Geography-Functions/ST_Length.md) | Double | Return the spherical length of a geography in meters, summed along great-circle edges. | v1.9.1 |
| [ST_LocalOutlierFactor](../Clustering-Functions/ST_LocalOutlierFactor.md) | Double | Computes the Local Outlier Factor of each geography from its `k` nearest geographies, ranked and measured on the sphere. | v2.0.0 |
| [ST_DBSCAN](../Clustering-Functions/ST_DBSCAN.md) | Struct | Clusters geographies with the DBSCAN algorithm, measured on the sphere in meters. | v2.0.0 |
| [ST_BinaryDistanceBandColumn](../Spatial-Statistics/ST_BinaryDistanceBandColumn.md) | Array | Returns the geographies within a distance on the sphere, in meters, each with the weight 1.0. | v2.0.0 |
| [ST_WeightedDistanceBandColumn](../Spatial-Statistics/ST_WeightedDistanceBandColumn.md) | Array | Returns the geographies within a distance on the sphere, in meters, each weighted by its distance to the power alpha. | v2.0.0 |
| [ST_Contains](Geography-Functions/ST_Contains.md) | Boolean | Test whether geography A fully contains geography B. | v1.9.0 |
| [ST_Intersects](Geography-Functions/ST_Intersects.md) | Boolean | Test whether two geographies intersect. | v1.9.1 |
| [ST_DWithin](Geography-Functions/ST_DWithin.md) | Boolean | Test whether two geographies are within a given geodesic distance (in meters) of each other. | v1.9.1 |
| [ST_KNN](../NearestNeighbourSearching.md#st_knn-on-geography) | Boolean | Join condition that matches each geography with its `k` nearest geographies, ranked by geodesic distance. | v2.0.0 |
| [ST_Within](Geography-Functions/ST_Within.md) | Boolean | Test whether geography A is fully within geography B. | v1.9.1 |
| [ST_Equals](Geography-Functions/ST_Equals.md) | Boolean | Test whether two geographies are spatially equal. | v1.9.1 |
| [ST_X](Geography-Functions/ST_X.md) | Double | Return the longitude (X coordinate) of a point geography. | v1.9.1 |
| [ST_Y](Geography-Functions/ST_Y.md) | Double | Return the latitude (Y coordinate) of a point geography. | v1.9.1 |
