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

# ST_GLocal

Introduction: Computes Getis and Ord's local statistic for a numeric column using spatial weights. Set `star` to `true` for Gi* and include the focal observation in the weights.

Getis and Ord's Gi and Gi* statistics are used to identify data points with locally high values (hot spots) and low
values (cold spots) in a spatial dataset.

The `ST_WeightedDistanceBandColumn` and `ST_BinaryDistanceBandColumn` functions can generate the `weights` column. Each `neighbor` struct must have a field with the same name as the focal column. For a computed focal value, give it a column name in a subquery or with `withColumn` and use that name in the neighbor struct.

Format: `ST_GLocal(x: Integer or Double, weights: Array<Struct>, star: Boolean)`

Return type: `Struct<G: Double, EG: Double, VG: Double, Z: Double, P: Double>`

Since: `v1.7.1`

SQL Example

```sql
ST_GLocal(myVariable, ST_BinaryDistanceBandColumn(geometry, 1.0, true, true, false, struct(myVariable, geometry)), true)
```

Output:

```
{0.5238095238095238, 0.4444444444444444, 0.001049802637104223, 2.4494897427831814, 0.00715293921771476}
```
