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

# ST_Union

Introduction: Return the union of geometry A and B

![ST_Union](../../../../image/ST_Union/ST_Union.svg "ST_Union")

Format: `ST_Union (A:geometry, B:geometry)`

Return type: `Geometry`

!!!warning
    The inputs must have the same SRID. Different SRIDs raise an error, also when one of them has no SRID (SRID 0). Sedona 2.0.0 and earlier accepted them. Give the inputs the same SRID first, with `ST_SetSRID` or `ST_Transform`.

Example:

```sql
SELECT ST_Union(ST_GeomFromWKT('POLYGON ((-3 -3, 3 -3, 3 3, -3 3, -3 -3))'), ST_GeomFromWKT('POLYGON ((1 -2, 5 0, 1 2, 1 -2))'))
```

Result:

```
POLYGON ((3 -1, 3 -3, -3 -3, -3 3, 3 3, 3 1, 5 0, 3 -1))
```
