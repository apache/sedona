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

Sedona 的空间算子完全支持 Apache SparkSQL 的查询优化器。它具备以下查询优化特性：

* 自动优化范围连接查询和距离连接查询。
* 自动执行谓词下推。

!!! tip
	Sedona 连接的性能受分区数影响很大。如果连接性能不理想，请在创建原始 DataFrame 之后执行 `df.repartition(XXX)` 以增加分区数。

## 范围连接（Range join）

简介：从 A 与 B 中查找满足某个谓词的几何对象配对。SedonaSQL 支持的大多数谓词都可以触发范围连接。

SQL 示例

```sql
SELECT *
FROM polygondf, pointdf
WHERE ST_Contains(polygondf.polygonshape,pointdf.pointshape)
```

```sql
SELECT *
FROM polygondf, pointdf
WHERE ST_Intersects(polygondf.polygonshape,pointdf.pointshape)
```

```sql
SELECT *
FROM pointdf, polygondf
WHERE ST_Within(pointdf.pointshape, polygondf.polygonshape)
```

```sql
SELECT *
FROM pointdf, polygondf
WHERE ST_DWithin(pointdf.pointshape, polygondf.polygonshape, 10.0)
```

Spark SQL 物理计划：

```
== Physical Plan ==
RangeJoin polygonshape#20: geometry, pointshape#43: geometry, false
:- Project [st_polygonfromenvelope(cast(_c0#0 as decimal(24,20)), cast(_c1#1 as decimal(24,20)), cast(_c2#2 as decimal(24,20)), cast(_c3#3 as decimal(24,20)), mypolygonid) AS polygonshape#20]
:  +- *FileScan csv
+- Project [st_point(cast(_c0#31 as decimal(24,20)), cast(_c1#32 as decimal(24,20)), myPointId) AS pointshape#43]
   +- *FileScan csv

```

!!!note
	SedonaSQL 中所有的连接查询都是内连接

## 距离连接（Distance join）

简介：从 A 与 B 中查找彼此之间的距离小于或等于某个阈值的几何对象配对。支持平面欧氏距离计算器 `ST_Distance`、`ST_HausdorffDistance`、`ST_FrechetDistance`，以及基于米制的大地测量距离计算器 `ST_DistanceSpheroid` 与 `ST_DistanceSphere`。

平面欧氏距离的 Spark SQL 示例：

*仅考虑==完全位于某个距离之内==*

```sql
SELECT *
FROM pointdf1, pointdf2
WHERE ST_Distance(pointdf1.pointshape1,pointdf2.pointshape2) < 2
```

```sql
SELECT *
FROM pointDf, polygonDF
WHERE ST_HausdorffDistance(pointDf.pointshape, polygonDf.polygonshape, 0.3) < 2
```

```sql
SELECT *
FROM pointDf, polygonDF
WHERE ST_FrechetDistance(pointDf.pointshape, polygonDf.polygonshape) < 2
```

*考虑==与某个距离范围相交==*

```sql
SELECT *
FROM pointdf1, pointdf2
WHERE ST_Distance(pointdf1.pointshape1,pointdf2.pointshape2) <= 2
```

```sql
SELECT *
FROM pointDf, polygonDF
WHERE ST_HausdorffDistance(pointDf.pointshape, polygonDf.polygonshape) <= 2
```

```sql
SELECT *
FROM pointDf, polygonDF
WHERE ST_FrechetDistance(pointDf.pointshape, polygonDf.polygonshape) <= 2
```

Spark SQL 物理计划：

```
== Physical Plan ==
DistanceJoin pointshape1#12: geometry, pointshape2#33: geometry, 2.0, true
:- Project [st_point(cast(_c0#0 as decimal(24,20)), cast(_c1#1 as decimal(24,20)), myPointId) AS pointshape1#12]
:  +- *FileScan csv
+- Project [st_point(cast(_c0#21 as decimal(24,20)), cast(_c1#22 as decimal(24,20)), myPointId) AS pointshape2#33]
   +- *FileScan csv
```

!!!warning
	如果使用 `ST_Distance`、`ST_HausdorffDistance` 或 `ST_FrechetDistance` 等平面欧氏距离函数作为谓词，Sedona 不会管理距离的单位（度或米），它与几何对象保持一致。如果坐标位于经纬度系统下，`distance` 的单位应是度，而不是米或英里。若想更换几何对象的单位，请将坐标参考系转换到基于米的坐标系。参见 [ST_Transform](Spatial-Reference-System/ST_Transform.md)。如果不想转换数据，请考虑使用 `ST_DistanceSpheroid` 或 `ST_DistanceSphere`。

基于米制大地测量距离 `ST_DistanceSpheroid` 的 Spark SQL 示例（对 `ST_DistanceSphere` 同样适用）：

*==小于某个距离==*

```sql
SELECT *
FROM pointdf1, pointdf2
WHERE ST_DistanceSpheroid(pointdf1.pointshape1,pointdf2.pointshape2) < 2
```

*==小于等于某个距离==*

```sql
SELECT *
FROM pointdf1, pointdf2
WHERE ST_DistanceSpheroid(pointdf1.pointshape1,pointdf2.pointshape2) <= 2
```

!!!warning
	如果使用 `ST_DistanceSpheroid` 或 `ST_DistanceSphere` 作为谓词，距离单位为米。目前，使用大地测量距离计算器的距离连接对点数据效果最好。对于非点数据，仅会考虑它们的质心。

## 空间左连接（Spatial Left Join）

简介：以范围连接或距离连接的空间性能来执行左连接。
这样既可以找到 A 与 B 中满足连接条件的几何对象配对，同时还能保留 A 中那些在 B 中找不到任何匹配几何的记录。

范围连接与距离连接==不支持==如下所示的 LEFT JOIN：

```sql
SELECT a.*, b.* FROM a
LEFT JOIN b ON ST_INTERSECTS(a.geometry, b.geometry)
```

这会导致使用 **BroadcastIndexJoin**，在两个大数据集上会非常低效。
否则就会触发 **BroadcastNestedLoopJoin**，这是最慢的选项。

为了利用 Sedona 的空间连接性能，可以通过将一次 INNER JOIN 与一次 LEFT JOIN 组合，来生成左连接的结果。

1. 通过内连接，我们收集左侧的 ID 以及右侧所有需要的列（把结果视为 **A'**）
2. 第二步，将左侧 A 与内连接结果 **A'** 合并。
   A 中的所有记录被原样保留，而右侧 B 的记录通过 **A'** 传递出来。

```sql
WITH inner_join AS (
    SELECT
        dfA.a_id
        , dfB.b_id
    FROM dfA, dfB
    WHERE ST_INTERSECTS(dfA.geometry, dfB.geometry)
)

SELECT
    dfA.*,
    inner_join.b_id
FROM dfA
LEFT JOIN inner_join
   ON dfA.a_id = inner_join.a_id;
```

!!!note
	可以将这种策略定义为一个存储过程或 DBT 宏，以避免重复编写相同的代码。

## 广播索引连接（Broadcast index join）

简介：执行范围连接或距离连接，但将其中一侧广播。这样可以保留非广播侧的分区，避免 shuffle。

Sedona 会在被广播的表上构建空间索引。

只有当正确的一侧带有 broadcast 提示时，Sedona 才会使用广播连接。
支持的连接类型——广播侧组合如下：

* Inner —— 两侧任一，如果两侧都带有提示则优先广播左侧
* Left semi —— 广播右侧
* Left anti —— 广播右侧
* Left outer —— 广播右侧
* Right outer —— 广播左侧

```scala
pointDf.alias("pointDf").join(broadcast(polygonDf).alias("polygonDf"), expr("ST_Contains(polygonDf.polygonshape, pointDf.pointshape)"))
```

在 SQL 中指定 broadcast 提示，使用以下语法：

```sql
SELECT /*+ BROADCAST(polygonDf) */
  pointDf.*,
  polygonDf.*
FROM pointDf
JOIN polygonDf
  ON ST_Contains(polygonDf.polygonshape, pointDf.pointshape);
```

Spark SQL 物理计划：

```
== Physical Plan ==
BroadcastIndexJoin pointshape#52: geometry, BuildRight, BuildRight, false ST_Contains(polygonshape#30, pointshape#52)
:- Project [st_point(cast(_c0#48 as decimal(24,20)), cast(_c1#49 as decimal(24,20))) AS pointshape#52]
:  +- FileScan csv
+- SpatialIndex polygonshape#30: geometry, QUADTREE, [id=#62]
   +- Project [st_polygonfromenvelope(cast(_c0#22 as decimal(24,20)), cast(_c1#23 as decimal(24,20)), cast(_c2#24 as decimal(24,20)), cast(_c3#25 as decimal(24,20))) AS polygonshape#30]
      +- FileScan csv
```

这同样适用于使用 `ST_Distance`、`ST_DistanceSpheroid`、`ST_DistanceSphere`、`ST_HausdorffDistance` 或 `ST_FrechetDistance` 的距离连接：

```scala
pointDf1.alias("pointDf1").join(broadcast(pointDf2).alias("pointDf2"), expr("ST_Distance(pointDf1.pointshape, pointDf2.pointshape) <= 2"))
```

Spark SQL 物理计划：

```
== Physical Plan ==
BroadcastIndexJoin pointshape#52: geometry, BuildRight, BuildLeft, true, 2.0 ST_Distance(pointshape#52, pointshape#415) <= 2.0
:- Project [st_point(cast(_c0#48 as decimal(24,20)), cast(_c1#49 as decimal(24,20))) AS pointshape#52]
:  +- FileScan csv
+- SpatialIndex pointshape#415: geometry, QUADTREE, [id=#1068]
   +- Project [st_point(cast(_c0#48 as decimal(24,20)), cast(_c1#49 as decimal(24,20))) AS pointshape#415]
      +- FileScan csv
```

注意：如果 distance 是一个表达式，它只会在 ST_Distance 的第一个参数（上例中的 `pointDf1`）上求值。

## 自动广播索引连接

当参与空间连接的某张表小于阈值时，Sedona 会自动选择广播索引连接而不是 Sedona 优化连接。当前阈值由 [sedona.join.autoBroadcastJoinThreshold](Parameter.md) 控制，默认与 `spark.sql.autoBroadcastJoinThreshold` 保持一致。

## 栅格连接（Raster join）

空间连接的优化同样适用于栅格谓词，例如 `RS_Intersects`、`RS_Contains` 与 `RS_Within`。

自 `v2.0.0` 起，基于栅格谓词的连接会在比较任何行对之前检查两列的坐标参考系（CRS）。两列中的值必须属于同一类：每个栅格和几何都有 CRS，或者都没有 CRS，或者每个值都是处于同一个本地 CRS 的栅格。没有 CRS 的值不会被当作 WGS84，因此不会与有 CRS 的值进行比较。否则，无论哪些行对本应匹配，连接都会报错。基于 `RS_DWithin` 的连接要求每个值都有 CRS，且不能是本地 CRS。当 `RS_CRS(raster)` 返回 `'0'` 时栅格没有 CRS，当几何的 SRID 为 0 时几何没有 CRS。

这项检查不会多读取任何一侧输入。分区连接在把各值洗牌到分区的过程中统计它们，并在两侧都洗牌完成后检查两列。广播连接在构建索引时统计广播一侧的值，并在读取另一侧输入的各行时逐行检查。

这项检查属于空间连接本身。如果连接条件除了栅格谓词之外还有等值条件，例如 `a.id = b.id AND RS_Intersects(a.rast, b.geom)`，那么除非 `sedona.join.optimizationmode` 设为 `all`（参见 [Parameter](Parameter.md)），否则它由 Spark 按等值条件执行。Spark 没有这两列的空间索引，因此不会有行对因为不属于同一类的坐标而被丢弃：谓词会对每个键相等的行对求值，遇到无法比较的行对时由谓词自身报错。

SQL 示例：

```sql
-- Raster-geometry join
SELECT df1.id, df2.id, RS_Value(df1.rast, df2.geom) FROM df1 JOIN df2 ON RS_Intersects(df1.rast, df2.geom)

-- Raster-raster join
SELECT df1.id, df2.id FROM df1 JOIN df2 ON RS_Intersects(df1.rast, df2.rast)
```

这些查询可被规划为 RangeJoin 或 BroadcastIndexJoin。下面是一个使用 RangeJoin 的物理计划示例：

```
== Physical Plan ==
*(1) Project [id#14, id#25]
+- RangeJoin rast#13: raster, geom#24: geometry, INTERSECTS,  **org.apache.spark.sql.sedona_sql.expressions.RS_Intersects**
   :- LocalTableScan [rast#13, id#14]
   +- LocalTableScan [geom#24, id#25]
```

## 基于 Google S2 的近似等值连接

如果 Sedona 优化连接性能不理想（可能由复杂且相互重叠的几何对象导致），可以借助 Sedona 内置的、基于 Google S2 的近似等值连接。该等值连接利用 Spark 内部的等值连接算法，并且如果你愿意牺牲一些查询精度跳过精化步骤，性能可能更佳。

请按以下步骤操作：

### 1. 为两张表生成 S2 id

使用 [ST_S2CellIDs](Spatial-Indexing/ST_S2CellIDs.md) 生成 cell ID。每个几何对象可能产生一个或多个 ID。

```sql
SELECT id, geom, name, explode(ST_S2CellIDs(geom, 15)) as cellId
FROM lefts
```

```sql
SELECT id, geom, name, explode(ST_S2CellIDs(geom, 15)) as cellId
FROM rights
```

### 2. 执行等值连接

通过两张表的 S2 cellId 进行连接

```sql
SELECT lcs.id as lcs_id, lcs.geom as lcs_geom, lcs.name as lcs_name, rcs.id as rcs_id, rcs.geom as rcs_geom, rcs.name as rcs_name
FROM lcs JOIN rcs ON lcs.cellId = rcs.cellId
```

### 3. 可选：精化结果

由于 S2 Cellid 的特性，依据所选 S2 层级的不同，等值连接结果中可能会有少量误报。层级越小，cell 越大，膨胀（exploded）后的行数越少，但误报越多。

为保证正确性，可以使用 [空间谓词](Geometry-Functions.md#predicates) 之一来过滤掉误报。使用下面的查询替换第 2 步中的查询。

```sql
SELECT lcs.id as lcs_id, lcs.geom as lcs_geom, lcs.name as lcs_name, rcs.id as rcs_id, rcs.geom as rcs_geom, rcs.name as rcs_name
FROM lcs, rcs
WHERE lcs.cellId = rcs.cellId AND ST_Contains(lcs.geom, rcs.geom)
```

如你所见，相比第 2 步的查询，我们额外加了一个过滤条件 `ST_Contains`，用于去除误报。也可以使用 `ST_Intersects` 等其他谓词。

!!!tip
	如果不需要 100% 的精度并希望获得更快的查询速度，可以跳过该步骤。

### 4. 可选：去重

由于在生成 S2 Cell Ids 时使用了 explode 函数，结果 DataFrame 中可能会有若干重复的 <lcs_geom, rcs_geom> 匹配。可以通过 GroupBy 查询移除它们。

```sql
SELECT lcs_id, rcs_id, first(lcs_geom), first(lcs_name), first(rcs_geom), first(rcs_name)
FROM joinresult
GROUP BY (lcs_id, rcs_id)
```

`first` 函数用于在一组重复值中取第一个。

如果你没有每个几何对象的唯一 id，也可以按几何对象本身分组。见下：

```sql
SELECT lcs_geom, rcs_geom, first(lcs_name), first(rcs_name)
FROM joinresult
GROUP BY (lcs_geom, rcs_geom)
```

!!!note
	如果你做的是 point-in-polygon 连接，则不存在此问题，可以放心忽略。该问题仅在 polygon-polygon、polygon-linestring、linestring-linestring 连接中出现。

### S2 用于距离连接

这也适用于距离连接。你需要先用 `ST_Buffer(geometry, distance)` 包装其中一个原始几何列。如果原始几何列是点，这次 `ST_Buffer` 会将它们变成半径为 `distance` 的圆。

由于坐标位于经纬度系统下，`distance` 的单位应是度而非米或英里。可以通过 `METER_DISTANCE/111000.0` 得到近似值，然后过滤掉误报。注意，当数据接近极点或反子午线时，这种做法可能导致不准确的结果。

简而言之，在第 1 步之前先对左表运行下面的查询。请将 `METER_DISTANCE` 替换为以米为单位的距离。在第 1 步中，基于 `buffered_geom` 列生成 S2 ID。然后在原始的 `geom` 列上运行第 2、3、4 步。

```sql
SELECT id, geom, ST_Buffer(geom, METER_DISTANCE/111000.0) as buffered_geom, name
FROM lefts
```

## 常规空间谓词下推

简介：当同一个 WHERE 子句中同时包含一个连接查询和一个谓词时，先将谓词作为过滤条件执行，再执行连接查询。

SQL 示例

```sql
SELECT *
FROM polygondf, pointdf
WHERE ST_Contains(polygondf.polygonshape,pointdf.pointshape)
AND ST_Contains(ST_PolygonFromEnvelope(1.0,101.0,501.0,601.0), polygondf.polygonshape)
```

Spark SQL 物理计划：

```
== Physical Plan ==
RangeJoin polygonshape#20: geometry, pointshape#43: geometry, false
:- Project [st_polygonfromenvelope(cast(_c0#0 as decimal(24,20)), cast(_c1#1 as decimal(24,20)), cast(_c2#2 as decimal(24,20)), cast(_c3#3 as decimal(24,20)), mypolygonid) AS polygonshape#20]
:  +- Filter  **org.apache.spark.sql.sedona_sql.expressions.ST_Contains$**
:     +- *FileScan csv
+- Project [st_point(cast(_c0#31 as decimal(24,20)), cast(_c1#32 as decimal(24,20)), myPointId) AS pointshape#43]
   +- *FileScan csv
```

## 将空间谓词下推到 GeoParquet

Sedona 支持对 GeoParquet 文件进行空间谓词下推。当对由 GeoParquet 文件支撑的 dataframe 应用空间过滤时，Sedona 会利用
[元数据中的 `bbox` 属性](https://github.com/opengeospatial/geoparquet/blob/v1.0.0-beta.1/format-specs/geoparquet.md#bbox)
来判断该文件中的全部数据是否会被该空间谓词过滤掉。当 GeoParquet 数据集按空间临近性进行分区时，
这种优化可以减少需要扫描的文件数量。

在 GeoParquet 2.0 文件内部，Sedona 还会跳过行组。Sedona 读取行组的地理空间统计信息中该几何列的边界框，并用对文件 `bbox` 所做的同一判断来跳过行组。因此，几何对象按空间临近性排序的文件只会被部分读取，即使它是数据集中唯一的文件。这适用于 Spark 4.1 及以上版本。GeoParquet 1.1 文件没有这种统计信息，未被跳过的文件的所有行组都会被读取。Sedona 会为 GeoParquet 2.0 文件写出这些统计信息，参见[写出 GeoParquet 2.0](../../tutorial/files/geoparquet-sedona-spark.md)。

为了最大化 Sedona 对 GeoParquet 的过滤下推性能，建议按几何对象的 geohash 值（参见 [ST_GeoHash](Geometry-Output/ST_GeoHash.md)）对数据排序后再保存为 GeoParquet 文件。示例如下：

```
SELECT col1, col2, geom, ST_GeoHash(geom, 5) as geohash
FROM spatialDf
ORDER BY geohash
```

下图展示了一个 GeoParquet 数据集的可视化。所有 GeoParquet 文件的 `bbox` 以蓝色矩形绘制，查询窗口以红色矩形绘制。Sedona 只会扫描 6 个文件中的 1 个就能
回答类似 `SELECT * FROM geoparquet_dataset WHERE ST_Intersects(geom, <query window>)` 的查询，因此只需要扫描浅绿色矩形覆盖的部分数据。

![Visualization of a GeoParquet dataset](../../image/geoparquet-pred-pushdown.png "Visualization of a GeoParquet dataset")

我们可以对比启用与不启用空间谓词时查询 GeoParquet 数据集的指标，可以观察到使用空间谓词时扫描的行数明显减少。

| 不使用空间谓词                                                                       | 使用空间谓词 |
|-------------------------------------------------------------------------------------------------| ----------- |
| ![Scan geoparquet without spatial predicate](../../image/scan-parquet-without-spatial-pred.png) | ![Scan geoparquet with spatial predicate](../../image/scan-parquet-with-spatial-pred.png) |

将空间谓词下推到 GeoParquet 默认启用。用户可以通过将 Spark 配置 `spark.sedona.geoparquet.spatialFilterPushDown` 设置为 `false` 来手动禁用。

如果读取的任意一列（不论过滤器是否作用于该列）在文件中有值，且其 SRID 与读取时模式为该列指定的 SRID 不同，该文件总是会被扫描：读取这样的文件会像没有过滤器时一样失败。这适用于 Spark 4.2 及以上版本，其列类型会指定 SRID。

### 按距离过滤

[ST_DWithin](Predicates/ST_DWithin.md)，以及用 `<` 或 `<=` 把 [ST_Distance](Measurement-Functions/ST_Distance.md) 与常量比较的谓词，在距离是平面距离（单位与坐标相同）时会跳过文件和行组。文件或行组的边界框与查询几何对象的边界框之间的距离不超过该距离时，才会读取这个文件或行组。

两个几何对象之间以米为单位的距离不会跳过任何文件或行组。[ST_DistanceSphere](Measurement-Functions/ST_DistanceSphere.md)、[ST_DistanceSpheroid](Measurement-Functions/ST_DistanceSpheroid.md) 以及 `useSpheroid` 为 `true` 的 `ST_DWithin` 都是如此。它们在球面或椭球面上度量两个几何对象质心之间的距离，并且可以跨越 180° 经线。文件或行组的边界框是平面上的边界框，无法限定这种距离，因此 Sedona 会对每一行计算这样的谓词。

!!!tip
    要按以米为单位的距离过滤 GeoParquet 数据集，请把该列存为地理列，并用 `ST_DWithin` 过滤。这是推荐的做法。该过滤条件按球面上的边界框跳过行组，参见下文“将地理谓词下推到 GeoParquet”一节，并且度量的是两个地理对象之间的最短距离，而不是它们质心之间的距离。

对于经纬度数据集，把几何列作为地理列写出一次，写成 GeoParquet 2.0 文件。这需要 Spark 4.1 及以上版本。

=== "Spark 4.2 及以上版本"

    ```python
    (
        df.selectExpr("*", "ST_GeogFromWKB(ST_AsBinary(geom)) AS geog")
        .write.format("geoparquet")
        .option("geoparquet.version", "2.0.0")
        .save(path)
    )
    ```

=== "Spark 4.1"

    ```python
    (
        df.selectExpr("*", "ST_GeomToGeography(geom) AS geog")
        .write.format("geoparquet")
        .option("geoparquet.version", "2.0.0")
        .save(path)
    )
    ```

在 Spark 4.2 及以上版本中，地理列使用 Spark 原生的地理类型，其类型会指定该列的 SRID。此时只带一个参数的 `ST_GeogFromWKB` 是 Spark 自带的函数，返回 SRID 为 4326 的地理对象。[ST_GeomToGeography](geography/Geography-Constructors/ST_GeomToGeography.md) 返回的地理对象沿用其几何对象的 SRID，所在列的类型不指定 SRID，GeoParquet 文件不接受这样的列。

然后对地理列进行过滤：

```sql
SELECT *
FROM geoparquet_dataset
WHERE ST_DWithin(geog, ST_GeogFromWKT('POINT (-122.33 47.61)', 4326), 5000.0)
```

#### 以几何列存储的数据集

查询也可以用 [ST_GeomToGeography](geography/Geography-Constructors/ST_GeomToGeography.md) 把几何列当作地理对象读取，Sedona 同样会为它跳过文件和行组：

```sql
SELECT *
FROM geoparquet_dataset
WHERE ST_DWithin(ST_GeomToGeography(geom), ST_GeogFromWKT('POINT (-122.33 47.61)', 4326), 5000.0)
```

这样无需重写数据集，就能按以米为单位的距离过滤，适用于所有 Spark 版本，也适用于 GeoParquet 1.x 文件。它保留的行与地理列上同样的过滤条件保留的行相同：距离是两个地理对象之间的最短距离。该列的坐标必须是经度和纬度。

对这种过滤条件，Sedona 读取几何列在平面上的边界框：文件的 `bbox`，以及在 Spark 4.1 及以上版本中 GeoParquet 2.0 文件行组的边界框。地理对象的边会朝两极方向超出其顶点的平面边界框，因此 Sedona 先把边界框相应扩大，再与查询的地理对象比较。地理列能跳过更多数据，因为它的边界框就是地理对象的边界框。如果文件或行组的平面边界框跨越一半或更多的经度（例如几何对象分布在 180° 经线两侧时），或者边界框到达极点，或者其边界不是经度和纬度，该文件或行组总是会被读取。

`ST_GeomToGeography(geom)` 与查询的地理对象之间的 [ST_Intersects](Predicates/ST_Intersects.md)、[ST_Contains](Predicates/ST_Contains.md)、[ST_Within](Predicates/ST_Within.md) 和 [ST_Equals](Predicates/ST_Equals.md) 也以同样的方式跳过数据。

在 Spark 4.2 及以上版本中，地理对象带有 SRID，如果几何对象的 SRID 不属于地理坐标参考系（例如没有 SRID 的几何列），调用 `ST_GeomToGeography` 会失败。请在查询中设置 SRID，例如 `ST_GeomToGeography(ST_SetSRID(geom, 4326))`。这种写法同样会下推过滤条件。只有在已知所有几何对象都具有同一个地理类型接受的 SRID 时，才会下推过滤条件。对于其他 SRID（例如 3857），查询会像没有过滤器时一样失败；对于包含多个 SRID 的列，则会读取每个文件。

## 将地理谓词下推到 GeoParquet

地理列与查询中的地理对象之间的谓词会跳过 GeoParquet 2.0 文件的行组。Sedona 读取行组的地理空间统计信息中该列的边界框，当查询的地理对象在该边界框之外时跳过这个行组。这个边界框是球面上的边界框：它覆盖地理对象的边，而不仅是顶点，并且可以跨越 180° 经线。

```sql
SELECT *
FROM geoparquet_dataset
WHERE ST_DWithin(geog, ST_GeogFromWKT('POINT (-122.33 47.61)', 4326), 5000.0)
```

支持的谓词如下，列可以是任一参数：

| 谓词 | 行组的边界框满足以下条件时读取该行组 |
| --- | --- |
| [ST_Intersects](Predicates/ST_Intersects.md)、[ST_Contains](Predicates/ST_Contains.md)、[ST_Within](Predicates/ST_Within.md)、[ST_Equals](Predicates/ST_Equals.md) | 与查询的地理对象的边界框有公共点 |
| 距离为常量的 [ST_DWithin](Predicates/ST_DWithin.md) | 与按该距离扩大后的上述边界框有公共点 |

没有这种边界框的行组总是会被读取，写入时未生成这些统计信息的文件就是如此。如果读取的任意一列（不论过滤器是否作用于该列）在文件中有值，且其 SRID 与读取时模式为该列指定的 SRID 不同，该文件的所有行组也都会被读取：读取这样的文件会像没有过滤器时一样失败。Sedona 会为 GeoParquet 2.0 文件写出这些统计信息。文件的 GeoParquet 元数据没有地理列的边界框，因此不会据此跳过整个文件，每个文件的页脚都会被读取。

该功能需要 Spark 4.1 或更高版本，其 Parquet 库具有 `GEOGRAPHY` 逻辑类型及其统计信息。它默认启用，把 `spark.sedona.geoparquet.spatialFilterPushDown` 设为 `false` 即可关闭。与几何列一样，写入前请按位置对数据排序，使同一行组中的地理对象彼此靠近。
