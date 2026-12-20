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

# CRS Transformation

Sedona provides coordinate reference system (CRS) transformation through the `ST_Transform` function. Since v1.9.0, Sedona uses the proj4sedona library, a pure Java implementation that supports multiple CRS input formats and grid-based transformations.

## Supported CRS Formats

Sedona supports the following formats for specifying source and target coordinate reference systems:

### Authority Code

The most common way to specify a CRS is using an authority code in the format `AUTHORITY:CODE`. Sedona uses [spatialreference.org](https://spatialreference.org/projjson_index.json) as an open-source CRS database, which supports multiple authorities:

| Authority | Description | Example |
|-----------|-------------|---------|
| EPSG | European Petroleum Survey Group | `EPSG:4326`, `EPSG:3857` |
| ESRI | Esri coordinate systems | `ESRI:102008`, `ESRI:54012` |
| IAU | International Astronomical Union (planetary CRS) | `IAU:30100` |
| SR-ORG | User-contributed definitions | `SR-ORG:6864` |

```sql
-- Transform from WGS84 (EPSG:4326) to Web Mercator (EPSG:3857)
SELECT ST_Transform(
    ST_GeomFromText('POINT(-122.4194 37.7749)'),
    'EPSG:4326',
    'EPSG:3857'
) AS transformed_point
```

Output:

```
POINT (-13627665.271218014 4548257.702387721)
```

```sql
-- Transform using ESRI authority code (North America Albers Equal Area Conic)
SELECT ST_Transform(
    ST_GeomFromText('POINT(-122.4194 37.7749)'),
    'EPSG:4326',
    'ESRI:102008'
) AS transformed_point
```

```sql
-- Transform from WGS84 to UTM Zone 10N (EPSG:32610)
SELECT ST_Transform(
    ST_GeomFromText('POLYGON((-122.5 37.5, -122.5 38.0, -122.0 38.0, -122.0 37.5, -122.5 37.5))'),
    'EPSG:4326',
    'EPSG:32610'
) AS transformed_polygon
```

When transforming in either direction between WGS 84 (EPSG:4326) and a built-in UTM zone (EPSG:32601–32660 or EPSG:32701–32760), the default backend for `ST_Transform` and `SpatialRDD.CRSTransform` uses the traditional transverse Mercator series within 3° of the central meridian, from the equator to 84°N or 80°S in the zone’s hemisphere. This can change coordinates by a few hundredths of a millimetre compared with the extended calculation. To keep the result continuous, Sedona transitions linearly to the extended calculation over the last 0.01° inside the zone and uses it for all vertices at or beyond the boundary.

You can browse available CRS codes at [spatialreference.org](https://spatialreference.org/projjson_index.json) or [EPSG.io](https://epsg.io/).

### WKT1 (OGC Well-Known Text)

WKT1 is the OGC Well-Known Text format for CRS definitions. It starts with `PROJCS[...]` for projected CRS or `GEOGCS[...]` for geographic CRS.

```sql
-- Transform using WKT1 format for target CRS
SELECT ST_Transform(
    ST_GeomFromText('POINT(-122.4194 37.7749)'),
    'EPSG:4326',
    'PROJCS["WGS 84 / Pseudo-Mercator",
        GEOGCS["WGS 84",
            DATUM["WGS_1984",
                SPHEROID["WGS 84",6378137,298.257223563]],
            PRIMEM["Greenwich",0],
            UNIT["degree",0.0174532925199433]],
        PROJECTION["Mercator_1SP"],
        PARAMETER["central_meridian",0],
        PARAMETER["scale_factor",1],
        PARAMETER["false_easting",0],
        PARAMETER["false_northing",0],
        UNIT["metre",1],
        AUTHORITY["EPSG","3857"]]'
) AS transformed_point
```

### WKT2 (ISO 19162:2019)

WKT2 is the modern ISO 19162:2019 standard format. It starts with `PROJCRS[...]` for projected CRS or `GEOGCRS[...]` for geographic CRS.

```sql
-- Transform using WKT2 format for target CRS
SELECT ST_Transform(
    ST_GeomFromText('POINT(-122.4194 37.7749)'),
    'EPSG:4326',
    'PROJCRS["WGS 84 / UTM zone 10N",
        BASEGEOGCRS["WGS 84",
            DATUM["World Geodetic System 1984",
                ELLIPSOID["WGS 84",6378137,298.257223563]]],
        CONVERSION["UTM zone 10N",
            METHOD["Transverse Mercator"],
            PARAMETER["Latitude of natural origin",0],
            PARAMETER["Longitude of natural origin",-123],
            PARAMETER["Scale factor at natural origin",0.9996],
            PARAMETER["False easting",500000],
            PARAMETER["False northing",0]],
        CS[Cartesian,2],
            AXIS["easting",east],
            AXIS["northing",north],
        UNIT["metre",1],
        ID["EPSG",32610]]'
) AS transformed_point
```

### PROJ String

PROJ strings provide a compact way to define CRS using projection parameters. They start with `+proj=`.

```sql
-- Transform using PROJ string for UTM Zone 10N
SELECT ST_Transform(
    ST_GeomFromText('POINT(-122.4194 37.7749)'),
    '+proj=longlat +datum=WGS84 +no_defs',
    '+proj=utm +zone=10 +datum=WGS84 +units=m +no_defs'
) AS transformed_point
```

```sql
-- Transform using PROJ string for Lambert Conformal Conic
SELECT ST_Transform(
    ST_GeomFromText('POINT(-122.4194 37.7749)'),
    'EPSG:4326',
    '+proj=lcc +lat_1=33 +lat_2=45 +lat_0=39 +lon_0=-96 +x_0=0 +y_0=0 +datum=NAD83 +units=m +no_defs'
) AS transformed_point
```

To keep longitudes past ±180°, add `+over` to the PROJ string. See [Longitudes Past ±180°](#longitudes-past-180).

### PROJJSON

PROJJSON is a JSON representation of CRS, useful when working with JSON-based workflows.

```sql
-- Transform using PROJJSON for target CRS
SELECT ST_Transform(
    ST_GeomFromText('POINT(-122.4194 37.7749)'),
    'EPSG:4326',
    '{
        "type": "ProjectedCRS",
        "name": "WGS 84 / UTM zone 10N",
        "base_crs": {
            "name": "WGS 84",
            "datum": {
                "type": "GeodeticReferenceFrame",
                "name": "World Geodetic System 1984",
                "ellipsoid": {
                    "name": "WGS 84",
                    "semi_major_axis": 6378137,
                    "inverse_flattening": 298.257223563
                }
            },
            "coordinate_system": {
                "subtype": "ellipsoidal",
                "axis": [
                    {"name": "Longitude", "abbreviation": "lon", "direction": "east", "unit": "degree"},
                    {"name": "Latitude", "abbreviation": "lat", "direction": "north", "unit": "degree"}
                ]
            }
        },
        "conversion": {
            "name": "UTM zone 10N",
            "method": {"name": "Transverse Mercator"},
            "parameters": [
                {"name": "Latitude of natural origin", "value": 0, "unit": "degree"},
                {"name": "Longitude of natural origin", "value": -123, "unit": "degree"},
                {"name": "Scale factor at natural origin", "value": 0.9996},
                {"name": "False easting", "value": 500000, "unit": "metre"},
                {"name": "False northing", "value": 0, "unit": "metre"}
            ]
        },
        "coordinate_system": {
            "subtype": "Cartesian",
            "axis": [
                {"name": "Easting", "abbreviation": "E", "direction": "east", "unit": "metre"},
                {"name": "Northing", "abbreviation": "N", "direction": "north", "unit": "metre"}
            ]
        },
        "id": {"authority": "EPSG", "code": 32610}
    }'
) AS transformed_point
```

## URL CRS Provider

Since v1.9.0, Sedona supports resolving CRS definitions from a remote HTTP server. This is useful when you need custom or internal CRS definitions that are not included in the built-in database, or when you want to use your own CRS definition service.

When configured, the URL provider is consulted **before** the built-in CRS database. If the URL provider returns a valid CRS definition, it is used directly. If the URL returns a 404 or an error, Sedona falls back to the built-in definitions.

### Hosting CRS definitions

You can host your custom CRS definitions on any HTTP-accessible location. Two common approaches:

- **GitHub repository**: Store CRS definition files in a public GitHub repo and use the raw content URL. This is the easiest way to get started — no server infrastructure required.
- **Public S3 bucket**: Upload CRS definition files to an Amazon S3 bucket with public read access and use the S3 static website URL or CloudFront distribution.

Each file should contain a single CRS definition in the format you specify via `spark.sedona.crs.url.format` (PROJJSON, PROJ string, WKT1, or WKT2).

### Configuration

Set the following Spark configuration properties when creating your Sedona session:

```python
config = (
    SedonaContext.builder()
    .config("spark.sedona.crs.url.base", "https://crs.example.com")
    .config("spark.sedona.crs.url.pathTemplate", "/{authority}/{code}.json")
    .config("spark.sedona.crs.url.format", "projjson")
    .getOrCreate()
)
sedona = SedonaContext.create(config)
```

With the default path template, resolving `EPSG:4326` will fetch:

```
https://crs.example.com/epsg/4326.json
```

Only `spark.sedona.crs.url.base` is required. The other two properties have sensible defaults (`/{authority}/{code}.json` and `projjson`).

### Supported response formats

| Format value | Description | Content example |
|-------------|-------------|----------------|
| `projjson` | PROJJSON (default) | `{"type": "GeographicCRS", ...}` |
| `proj` | PROJ string | `+proj=longlat +datum=WGS84 +no_defs` |
| `wkt1` | OGC WKT1 | `GEOGCS["WGS 84", ...]` |
| `wkt2` | ISO 19162 WKT2 | `GEOGCRS["WGS 84", ...]` |

### Example: GitHub repository

Suppose you have a GitHub repo `myorg/crs-definitions` with the following structure:

```
crs-definitions/
  epsg/
    990001.proj
    990002.proj
```

where `epsg/990001.proj` contains a PROJ string like:

```
+proj=merc +a=6378137 +b=6378137 +lat_ts=0 +lon_0=0 +x_0=0 +y_0=0 +k=1 +units=m +no_defs
```

Point Sedona to the raw GitHub content URL:

```python
config = (
    SedonaContext.builder()
    .config(
        "spark.sedona.crs.url.base",
        "https://raw.githubusercontent.com/myorg/crs-definitions/main",
    )
    .config("spark.sedona.crs.url.pathTemplate", "/epsg/{code}.proj")
    .config("spark.sedona.crs.url.format", "proj")
    .getOrCreate()
)
sedona = SedonaContext.create(config)

# Resolves EPSG:990001 from:
# https://raw.githubusercontent.com/myorg/crs-definitions/main/epsg/990001.proj
sedona.sql("""
    SELECT ST_Transform(
        ST_GeomFromText('POINT(-122.4194 37.7749)'),
        'EPSG:4326',
        'EPSG:990001'
    ) AS transformed_point
""").show()
```

### Example: self-hosted CRS server

```python
config = (
    SedonaContext.builder()
    .config("spark.sedona.crs.url.base", "https://crs.mycompany.com")
    .config("spark.sedona.crs.url.pathTemplate", "/epsg/{code}.proj")
    .config("spark.sedona.crs.url.format", "proj")
    .getOrCreate()
)
sedona = SedonaContext.create(config)

# Now ST_Transform will try https://crs.mycompany.com/epsg/3857.proj
# before falling back to built-in definitions
sedona.sql("""
    SELECT ST_Transform(
        ST_GeomFromText('POINT(-122.4194 37.7749)'),
        'EPSG:4326',
        'EPSG:3857'
    ) AS transformed_point
""").show()
```

### Example: custom authority codes

The URL provider is especially useful for custom or internal authority codes that are not in any public database. With the default path template `/{authority}/{code}.json`, the `{authority}` placeholder is replaced by the authority name from the CRS string (lowercased):

```python
config = (
    SedonaContext.builder()
    .config("spark.sedona.crs.url.base", "https://crs.mycompany.com")
    .config("spark.sedona.crs.url.format", "proj")
    .getOrCreate()
)
sedona = SedonaContext.create(config)

# Resolves MYORG:1001 from:
# https://crs.mycompany.com/myorg/1001.json
sedona.sql("""
    SELECT ST_Transform(
        ST_GeomFromText('POINT(-122.4194 37.7749)'),
        'EPSG:4326',
        'MYORG:1001'
    ) AS transformed_point
""").show()
```

### Example: using geometry SRID with URL provider

If the geometry already has an SRID set (e.g., via `ST_SetSRID`), you can omit the source CRS parameter. The source CRS is derived from the geometry's SRID as an EPSG code:

```python
config = (
    SedonaContext.builder()
    .config("spark.sedona.crs.url.base", "https://crs.mycompany.com")
    .config("spark.sedona.crs.url.format", "proj")
    .getOrCreate()
)
sedona = SedonaContext.create(config)

# The source CRS is taken from the geometry's SRID (4326 → EPSG:4326).
# Only the target CRS string is needed.
sedona.sql("""
    SELECT ST_Transform(
        ST_SetSRID(ST_GeomFromText('POINT(-122.4194 37.7749)'), 4326),
        'EPSG:3857'
    ) AS transformed_point
""").show()
```

### Disabling the URL provider

To avoid enabling the URL provider, omit `spark.sedona.crs.url.base` or leave it as an empty string (the default). Note that once a URL provider has been registered in an executor JVM, it remains active for the lifetime of that JVM.

See also: [Configuration parameters](Parameter.md#crs-transformation) for the full list of URL CRS provider settings.

## Grid File Support

Grid files enable high-accuracy datum transformations, such as NAD27 to NAD83 or OSGB36 to ETRS89.

### Grid File Sources

Grid files can be specified using the `+nadgrids` parameter in PROJ strings:

| Source | Format | Example |
|--------|--------|---------|
| Local file | Absolute path | `+nadgrids=/path/to/us_noaa_conus.tif` |
| HTTPS URL | Full URL | `+nadgrids=https://cdn.proj.org/us_noaa_conus.tif` |

Sedona loads a grid only from a local path or a full URL. It does not download a grid from a bare file name, so `+nadgrids=@us_noaa_conus.tif` does not fetch anything. To use a grid from the [PROJ CDN](https://cdn.proj.org/), give its full URL. A local file must exist at the same path on every executor. A grid from a URL is downloaded once per executor JVM.

### Optional vs Mandatory Grids

- **`@` prefix (optional)**: If the grid cannot be loaded, the transformation continues without it and applies no datum shift.
- **No prefix (mandatory)**: An error is thrown if the grid cannot be loaded.

A point outside every loaded grid cannot be transformed, and `ST_Transform` raises an error.

### NAD27 EPSG Codes

EPSG codes for NAD27, such as EPSG:4267, EPSG:26714 or the NAD27 State Plane zones like EPSG:32041, use the NAD27 datum. Its most accurate datum shift needs NADCON or NTv2 grid files, and Sedona does not ship or download them. Without a grid, a transformation between NAD27 and another datum, such as WGS84 or NAD83, uses the EPSG:4267 Helmert shift (-8, 160, 176 m). In the contiguous US, the result is a few meters from the grid result, for example 2.5 m in south Texas and 4 m in San Francisco. Transformations between two NAD27 coordinate systems apply no datum shift and are exact. For grid accuracy, give the NAD27 side as a PROJ string with the grid file:

```sql
-- NAD27 / Texas South (EPSG:32041) to WGS84 with the NADCON grid
SELECT ST_Transform(
    ST_Point(2200000, 400000),
    '+proj=lcc +lat_1=27.83333333333333 +lat_2=26.16666666666667 +lat_0=25.66666666666667 +lon_0=-98.5 +x_0=609601.2192024384 +y_0=0 +ellps=clrk66 +units=us-ft +nadgrids=https://cdn.proj.org/us_noaa_conus.tif +no_defs',
    'EPSG:4326'
) AS transformed_point
```

Only add the grid to the NAD27 side. For a transformation between two NAD27 coordinate systems, use the EPSG codes or PROJ strings without `+nadgrids`.

### SQL Examples with Grid Files

```sql
-- Transform NAD27 to NAD83 using a PROJ CDN grid (optional)
SELECT ST_Transform(
    ST_GeomFromText('POINT(-122.4194 37.7749)'),
    '+proj=longlat +datum=NAD27 +nadgrids=@https://cdn.proj.org/us_noaa_conus.tif +no_defs',
    'EPSG:4269'
) AS transformed_point
```

```sql
-- Transform using a mandatory local grid file (error if not found)
SELECT ST_Transform(
    ST_GeomFromText('POINT(-122.4194 37.7749)'),
    '+proj=longlat +datum=NAD27 +nadgrids=/path/to/us_noaa_conus.tif +no_defs',
    'EPSG:4269'
) AS transformed_point
```

```sql
-- Transform OSGB36 to ETRS89 using the UK grid
SELECT ST_Transform(
    ST_GeomFromText('POINT(-0.1276 51.5074)'),
    '+proj=longlat +datum=OSGB36 +nadgrids=https://cdn.proj.org/uk_os_OSTN15_NTv2_OSGBtoETRS.tif +no_defs',
    'EPSG:4258'
) AS transformed_point
```

## Points That Cannot Be Transformed

If a coordinate cannot be transformed, `ST_Transform` raises an error and the query fails. For example, Web Mercator (EPSG:3857) cannot represent the poles, so a point at latitude 90 or -90 fails, as it does with GeoTools. A point outside every loaded grid of a `+nadgrids` list also fails. Sedona 1.9.0 and 1.9.1 returned `NaN` coordinates for such points instead. To skip these geometries, filter them out before the transformation:

```sql
SELECT ST_Transform(geom, 'EPSG:4326', 'EPSG:3857') AS transformed
FROM geometries
WHERE ST_YMin(geom) > -90 AND ST_YMax(geom) < 90
```

A few projections return infinite or `NaN` coordinates for some points without reporting an error, for example the point opposite the center of a stereographic projection. `ST_Transform` returns these coordinates unchanged.

## Longitudes Past ±180°

Since Sedona 1.9.0, `ST_Transform` follows PROJ and wraps longitudes into the range -180 to 180. For example, the Web Mercator (EPSG:3857) point `POINT (20037600 0)` is a little east of the 180° meridian. Sedona 1.9.0 and later, and PROJ, transform it to longitude -179.9992. Sedona 1.7 (GeoTools) gave 180.0008. The wrap also occurs in the other direction. Longitude 181 in EPSG:4326 transforms to x = -19926188.85 in EPSG:3857, near the west edge of the map.

Because of this, a geometry that crosses the 180° meridian (the antimeridian) can break. For example, a buffer that you make in EPSG:3857 around a point near 180° and transform back to EPSG:4326 becomes a polygon almost 360° wide. It does not contain its own center point:

```sql
-- 50 km buffer around (179.9, -16.5)
SELECT ST_Transform(
    ST_Buffer(ST_Transform(ST_Point(179.9, -16.5), 'EPSG:4326', 'EPSG:3857'), 50000),
    'EPSG:3857',
    'EPSG:4326'
) AS buffer
-- Longitudes from -179.93 to 179.99
```

To keep longitudes past ±180°, give the CRS as a PROJ string with `+over`, as in PROJ. The buffer then stays in one piece:

```sql
SELECT ST_Transform(
    ST_Buffer(ST_Transform(ST_Point(179.9, -16.5), 'EPSG:4326', 'EPSG:3857'), 50000),
    '+proj=merc +a=6378137 +b=6378137 +lat_ts=0 +lon_0=0 +x_0=0 +y_0=0 +k=1 +units=m +nadgrids=@null +wktext +no_defs +over',
    'EPSG:4326'
) AS buffer
-- Longitudes from 179.45 to 180.35
```

You can also use `+over` in the target CRS. Then longitude 181 transforms to x = 20148827.83, past the east edge of the map. A PROJ string has no EPSG code, so the result has SRID 0. When you transform this result again, give the same PROJ string as the source CRS. If you leave out the source CRS, `ST_Transform` raises an error because the geometry has no SRID. If you give `EPSG:3857` as the source CRS, the longitudes are wrapped again.

## Coordinate Order

Sedona expects geometries to be in **longitude/latitude (lon/lat)** order. If your data is in lat/lon order, use `ST_FlipCoordinates` to swap the coordinates before transformation.

```sql
-- If your data is in lat/lon order, flip first
SELECT ST_Transform(
    ST_FlipCoordinates(ST_GeomFromText('POINT(37.7749 -122.4194)')),
    'EPSG:4326',
    'EPSG:3857'
) AS transformed_point
```

Sedona automatically handles coordinate order in the CRS definition, ensuring the source and target CRS use lon/lat order internally.

## Using Geometry SRID

If the geometry already has an SRID set, you can omit the source CRS parameter:

```sql
-- Set SRID on geometry and transform using only target CRS
SELECT ST_Transform(
    ST_SetSRID(ST_GeomFromText('POINT(-122.4194 37.7749)'), 4326),
    'EPSG:3857'
) AS transformed_point
```

## See Also

- [ST_Transform](Spatial-Reference-System/ST_Transform.md) - Function reference
- [ST_SetSRID](Spatial-Reference-System/ST_SetSRID.md) - Set the SRID of a geometry
- [ST_SRID](Spatial-Reference-System/ST_SRID.md) - Get the SRID of a geometry
- [ST_FlipCoordinates](Geometry-Editors/ST_FlipCoordinates.md) - Swap X and Y coordinates
