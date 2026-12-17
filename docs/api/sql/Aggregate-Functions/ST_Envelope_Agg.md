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

# ST_Envelope_Agg

Introduction: Return the entire envelope boundary of all geometries in A. Empty geometries and null values are skipped. If all inputs are empty or null, the result is null. This behavior is consistent with PostGIS's `ST_Extent`. The result has the SRID of the input geometries, or SRID 0 when they have different SRIDs.

![ST_Envelope_Agg](../../../image/ST_Envelope_Agg/ST_Envelope_Agg.svg "ST_Envelope_Agg")

Format: `ST_Envelope_Agg (A: geometryColumn)`

Return type: `Geometry`

Since: `v1.0.0`

!!!note
    This function was previously named `ST_Envelope_Aggr`, which is deprecated since `v1.8.1`.

!!!warning
    The aggregation buffer of `ST_Envelope_Agg` and `ST_Envelope_Aggr` now also holds the SRID, and Spark can't read a buffer saved by Sedona 2.0.0 or earlier. A Structured Streaming query that uses either name can't restart from a checkpoint taken with those versions. Start it with a new checkpoint location and replay its input.

SQL Example

```sql
SELECT ST_Envelope_Agg(ST_GeomFromText('MULTIPOINT(1.1 101.1,2.1 102.1,3.1 103.1,4.1 104.1,5.1 105.1,6.1 106.1,7.1 107.1,8.1 108.1,9.1 109.1,10.1 110.1)'))
```

Output:

```
POLYGON ((1.1 101.1, 1.1 120.1, 20.1 120.1, 20.1 101.1, 1.1 101.1))
```
