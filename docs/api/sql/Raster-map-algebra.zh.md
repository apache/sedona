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

## 地图代数（Map Algebra）

地图代数是一种使用数学表达式来执行栅格计算的方法。表达式可以是简单的算术运算，也可以是多种运算的复杂组合。该表达式可以作用在单个栅格波段，也可以作用在多个栅格波段上。表达式的结果是一个新的波段。

!!!note
    基于脚本的 `RS_MapAlgebra` 函数已被移除。如何用本页介绍的函数或[栅格 UDF](Raster-UDF.md) 改写原有脚本，请参阅
    [迁移指南](../../setup/migration-2.0.md#rs_mapalgebra-removed)。

!!!tip
    要在 Jupyter notebook 中直观地查看地图代数运算的结果，可以使用 `SedonaUtils.display_image(df)`。它会自动识别栅格列并以图像形式渲染。详情请参阅 [Raster Output 文档](Raster-Functions.md#raster-output)。

在 Sedona SQL 中，地图代数作用于波段值数组，分为三步：

1. [`RS_BandAsArray`](Raster-Map-Algebra-Operators/RS_BandAsArray.md) 将栅格的一个波段提取为 double 数组，每个像素对应一个值，按行排列。波段编号从 1 开始。
2. 基于数组的地图代数函数，例如 `RS_Add`、`RS_Subtract`、`RS_Multiply`、`RS_Divide`、`RS_MultiplyFactor` 与 `RS_NormalizedDifference`，逐像素地由一个或两个数组计算出新的数组。全部函数见 [Map Algebra Operators](Raster-Functions.md#map-algebra-operators)。
3. [`RS_AddBandFromArray`](Raster-Map-Algebra-Operators/RS_AddBandFromArray.md) 将数组作为一个波段写入栅格。

如果这些函数无法表达所需的计算，请编写[栅格 UDF](Raster-UDF.md)。UDF 以 NumPy 数组的形式获得像素，因此可以执行 NumPy、SciPy、scikit-learn 或 rasterio 能够表达的任何计算。

### NDVI

归一化植被指数（NDVI, Normalized Difference Vegetation Index）是一种简单的图形化指标，可用于分析遥感测量数据（通常但并非必然来自太空平台），评估目标区域是否含有活的绿色植被。NDVI 已成为判断给定区域是否含有活绿色植被的事实标准。NDVI 的计算公式如下：

```
NDVI = (NIR - Red) / (NIR + Red)
```

其中 NIR 表示近红外波段，Red 表示红光波段。

假设我们有若干个 4 波段的栅格，分别对应红、绿、蓝、近红外四个波段。我们希望为每个栅格计算 NDVI。可以使用基于数组的地图代数函数来实现：

```sql
SELECT RS_Divide(
        RS_Subtract(RS_BandAsArray(rast, 1), RS_BandAsArray(rast, 4)),
        RS_Add(RS_BandAsArray(rast, 1), RS_BandAsArray(rast, 4))) as ndvi FROM raster_table
```

`RS_BandAsArray` 函数会将输入栅格中指定的波段提取为一个 double 数组，而 `RS_Add`、`RS_Subtract` 与 `RS_Divide` 函数则在数组上执行算术运算。注意 `RS_Subtract(band1, band2)` 返回 `band2 - band1`。此外，还有一个 `RS_NormalizedDifference` 函数可以更简洁地计算 NDVI：

```sql
SELECT RS_NormalizedDifference(RS_BandAsArray(rast, 1), RS_BandAsArray(rast, 4)) as ndvi FROM raster_table
```

`RS_Divide` 与 `RS_NormalizedDifference` 会将每个值四舍五入到两位小数，并且 `RS_NormalizedDifference` 会把值为 `0` 的波段值当作 `-1`。基于数组的地图代数函数的结果是一个 double 数组。用户可以使用 `RS_AddBandFromArray` 将该数组作为新的波段添加到栅格中，详见[下文](#writing-the-result-into-a-raster)。

### AWEI

自动水体提取指数（AWEI, Automated Water Extraction Index）是一种光谱指数，可用于从遥感影像中提取水体。AWEI 的计算公式如下：

```
AWEI = 4 * (Green - SWIR2) - (0.25 * NIR + 2.75 * SWIR1)
```

可以使用基于数组的地图代数函数实现 AWEI：

```sql
-- Assume that the raster includes all 13 Sentinel-2 bands
SELECT RS_Subtract(
    RS_Add(RS_MultiplyFactor(band_nir, 0.25), RS_MultiplyFactor(band_swir1, 2.75)),
    RS_MultiplyFactor(RS_Subtract(band_swir2, band_green), 4)) as awei
FROM (
SELECT RS_BandAsArray(rast, 3) AS band_green,
       RS_BandAsArray(rast, 12) AS band_swir2,
       RS_BandAsArray(rast, 13) AS band_swir1,
       RS_BandAsArray(rast, 8) AS band_nir
FROM raster_table) t
```

### 其他表达式

这些数组就是普通的 Spark 数组，因此 Spark 自带的数组函数同样适用。`transform` 对一个波段的每个像素应用一个表达式，`zip_with` 则对两个波段中每一对像素应用一个表达式。两者都保留结果的完整精度：

```sql
SELECT zip_with(RS_BandAsArray(rast, 4), RS_BandAsArray(rast, 1),
                (nir, red) -> (nir - red) / (nir + red + 1e-6)) as ndvi FROM raster_table
```

在 Spark 中，除以零会返回 `NULL`，在 ANSI 模式下则会报错，因此该表达式在分母上加了一个很小的常数。

### 将结果写入栅格 { #writing-the-result-into-a-raster }

`RS_AddBandFromArray(raster, array)` 会把数组作为新的波段追加到栅格末尾，而 `RS_AddBandFromArray(raster, array, bandIndex)` 会替换 `bandIndex` 处的波段。数组中的值会被转换为栅格的像素类型，因此像 NDVI 这样取值在 -1 到 1 之间的指数，写入整数类型的栅格时会丢失小数部分。请先用 `RS_SetPixelType` 转换栅格。下面的查询返回一个单波段、类型为 double 的 NDVI 栅格，其网格与输入栅格相同：

```sql
SELECT RS_Band(
         RS_AddBandFromArray(
           RS_SetPixelType(rast, 'D'),
           RS_NormalizedDifference(RS_BandAsArray(rast, 1), RS_BandAsArray(rast, 4)),
           1),
         ARRAY(1)) AS ndvi
FROM raster_table
```

`RS_SetPixelType` 返回一个波段类型为 double 的栅格副本，`RS_AddBandFromArray` 用 NDVI 值替换该副本的第 1 个波段，`RS_Band` 则只保留这一个波段。`RS_AddBandFromArray` 的第四个参数用于设置该波段的 nodata 值。

### 延伸阅读

* [Map Algebra Operators](Raster-Functions.md#map-algebra-operators)
* [栅格 UDF](Raster-UDF.md) —— 用 Python、NumPy 与 rasterio 实现同样的运算
* [Raster operators](Raster-Functions.md#raster-operators)
