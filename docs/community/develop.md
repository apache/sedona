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

# Develop Sedona

## Scala/Java developers

### IDE

We recommend [Intellij IDEA](https://www.jetbrains.com/idea/) with Scala plugin installed. Please make sure that the Project has the SDK set to a JDK 1.8.

### Import the project

#### Choose `Open`

![Import the project by clicking Open](../image/ide-java-1.png)

#### Go to the Sedona root folder (not a submodule folder) and choose `open`

![Open the Sedona root folder](../image/ide-java-2.png)

#### The IDE might show errors

The IDE usually has trouble understanding the complex project structure in Sedona.

![The IDE usually has trouble understanding the project](../image/ide-java-4.png)

#### Fix errors by changing `pom.xml`

You need to comment out the following lines in `pom.xml` at the root folder, as follows. ==Remember that you should NOT submit this change to Sedona.==

```xml
<!--    <parent>-->
<!--        <groupId>org.apache</groupId>-->
<!--        <artifactId>apache</artifactId>-->
<!--        <version>23</version>-->
<!--        <relativePath />-->
<!--    </parent>-->
```

#### Reload `pom.xml`

Make sure you reload the `pom.xml` or reload the maven project. The IDE will ask you to remove some modules. Please select `yes`.

![Reload the Maven project](../image/ide-java-5.png)

#### The final project structure should be like this:

![The final correct project structure](../image/ide-java-3.png)

### Scalar function inputs

SQL scalar functions return `NULL` when a required argument is `NULL`. This includes numeric arguments
and whole arrays. Individual null array elements and rows passed to aggregates have function-specific
semantics.

- In Flink, add the scalar class to the usual expression file and register it in `Catalog` through
  the generated `expressions.sql` package. Maven generates a typed adapter for every `eval` overload.
  It checks required inputs before unboxing and preserves Flink type hints. Mark a parameter with
  `@PassNull` if the implementation must receive a null value, for example to choose a default
  delimiter or preserve Flink's `ST_IsClosed(NULL) = false`. Use a boxed type for that parameter.
- In Spark, use `InferredExpression` with the standard function converters. Choose a converter
  that passes through a null argument only when the implementation handles it. Use
  `StrictExpression` for custom Catalyst conversions. Override `requiredInputs` for overloads
  that ignore arguments.
- Snowflake generates `RETURNS NULL ON NULL INPUT` by default. Use `@CallOnNull` for handlers
  that need to inspect null values themselves.

### Empty geometry policies

An empty geometry is a value. For example, `ST_IsEmpty(ST_GeomFromWKT('POINT EMPTY'))` returns
true and `ST_Area` returns zero. Choose the behavior when you add a function or an overload.

During `generate-sources`, Maven checks every public method in Common's `src/main/java` and
`src/main/function-templates` that takes JTS geometries. Declare a policy on the method or on
each geometry parameter. A parameter annotation overrides the method policy.

The generator asks javac to resolve types on the module's compile classpath. New subclasses of
JTS `Geometry` inherit the policy requirement automatically, including when used in arrays or
generic parameters. Unrelated types named `Point` or `Polygon` are unaffected.

- Use `@PassEmpty` to evaluate the original implementation with the empty input. This includes
  methods that validate inputs, delegate to another overload or handle array and collection
  elements individually. This annotation has no runtime cost.
- Use `@NullOnEmpty` when a calculation needs coordinates and should return null for an empty
  geometry. Put the source under `common/src/main/function-templates` with its usual package
  path. Maven inserts null and empty checks and preserves the Java signature. The return type
  must be nullable. Use a restriction such as `@NullOnEmpty(Polygonal.class)` when other
  geometry types must still fail validation.
- For a geometry that accepts SQL null through `@PassNull`, explicitly use `@PassEmpty` and
  handle both cases in the implementation. For a geometry array or list, use `@PassEmpty`
  and decide what to do with individual elements.

If validation depends on multiple inputs, an empty geometry can hide an error in another argument.
For example, `interpolatePoint` handles nulls and checks both geometry types and SRIDs before
calling a private helper annotated with `@NullOnEmpty`.

The guard applies to the entire input geometry. A collection with one nonempty member still
has a value. Functions that can ignore empty members, such as `getHausdorffDistance`, use
`GeomUtils.withoutEmptyComponents` after the guard. Point accessors share the guarded
`pointOrdinate` helper, which checks the coordinate layout before reading Z or M.

Register every SQL name, including aliases, in `common/src/main/codegen/empty-geometry-policies.txt`.
Each row lists the policy and the engines that implement it. Use `NO_GEOMETRY` for functions
without geometry inputs, `NULL_ON_EMPTY` for a null result on valid empty inputs, `PASS_EMPTY`
for ordinary evaluation and `CUSTOM` for special rules such as aggregation or per-element
handling. A single row covers the SQL name across overloads. Common checks each Java overload
separately.

During `process-classes`, Maven compares this file with the compiled Spark, Flink and Snowflake
catalogs. Each engine's `CheckCatalog.java` in `src/main/codegen` calls its registry directly.
If a registry API changes, update its adapter in the same commit. Maven compiles these checks
under `target/policy-check` and keeps them out of the engine JARs. The checks report missing,
duplicate, invalid and stale entries even with `-DskipTests`.
Run `mvn -pl common,spark/common,flink,snowflake process-classes` to check all three catalogs.
The Spark `NullInputSuite` exercises each `NULL_ON_EMPTY` name and checks inferred input types.
Add a valid example there for any new signature and test the function's normal, null and empty inputs.

Maven runs the generators with the build JDK. Run `mvn -pl common,flink generate-sources` and
reload Maven in the IDE after changing a declaration. Inspect generated files under each module's
`target/generated-sources/functions` directory. Edit only the original declarations.

### Run unit tests

#### Run all unit tests

In a terminal, go to the Sedona root folder. Run `mvn clean install`. All tests will take more than 15 minutes. To only build the project jars, run `mvn clean install -DskipTests`.
!!!Note
    `mvn clean install` will compile Sedona with Spark 3.5 and Scala 2.12. If you have a different version of Spark in $SPARK_HOME, make sure to specify that using -Dspark command line arg.
    For example, to compile sedona with Spark 4.0 and Scala 2.13, use: `mvn clean install -Dspark=4.0 -Dscala=2.13`

More details can be found on [Compile Sedona](../setup/compile.md)

#### Run a single unit test

In the IDE, right-click a test case and run this test case.

![Right click a test case to run](../image/ide-java-6.png)

When you run a test case written in Scala, the IDE might tell you that the "Path does not exist" as follows:

![Path does not exist](../image/ide-java-7.png)

Go to `Edit Configuration`

![Edit Configuration](../image/ide-java-8.png)

Change the value of `Working Directory` to `$MODULE_WORKING_DIR$`.

![Change the working directory](../image/ide-java-9.png)

Re-run the test case. Do NOT right-click the test case to re-run. Instead, click the button as shown in the figure below.

![Re-run test case by clicking the button](../image/ide-java-10.png)

If you don't want to change the `Working Directory` configuration every time, you can change the default value of `Working Directory`
in the `Run/Debug Configurations` window. Click `Edit configuration templates...` and change the value
of `Working Directory` of ScalaTest to `$MODULE_WORKING_DIR$`.

![Run/Debug Configurations click Edit configuration templates](../image/ide-java-11.png)
![Set ScalaTest Working directory](../image/ide-java-12.png)

Now newly created run configurations for ScalaTest will have the correct value set for `Working Directory`.

### IDE Configurations When Using Java 11

If you are using Java 11, you may encounter the following error when running tests:

```
/path/to/sedona/common/src/main/java/org/apache/sedona/common/geometrySerde/UnsafeGeometryBuffer.java
package sun.misc does not exist
sun.misc.Unsafe
```

You can fix this issue by disabling `Use '--release' option for cross-compilation` in the IDE settings.

![Disable "Use '--release' option for cross-compilation" when using Java 11](../image/ide-java-13.png)

### Run Tests with Different Spark/Scala Versions

If you want to test changes with different Spark/Scala versions, you can select the Spark and Scala profile in the Maven panel. Once you have selected the desired versions, reload the sedona-parent project. See picture below

!!!Note
    The profile change won't update the module names in the IDE. Don't be misled if a module still has a `-3.3-2.12` suffix in the name.

!!!Note
    Not all combinations of spark and scala versions are supported and so they will fail to compile.

![Select Spark and Scala Profiles](../image/ide-java-14.png)

## Python developers

### IDE

We recommend [PyCharm](https://www.jetbrains.com/pycharm/).

### Run tests

#### Run all Python tests

To run all Python test cases, follow steps mentioned [here](../setup/compile.md#run-python-test).

Once the environment is set up, you can run all tests using the following command in python directory:

```bash
cd python
uv run pytest -v tests
```

#### Run a single test

To run a particular Python test file, specify the path of the `.py`.

For example, to run all tests in `test_function.py` located in `python/tests/sql/`, use:

```bash
cd python
uv run pytest -v tests/sql/test_function.py
```

To run a particular test in a particular `.py` test file, specify `file_name::class_name::test_name` to the `pytest` command.

For example, to run the test on `ST_Contains` function located in `sql/test_predicate.py`, use:

```bash
cd python
uv run pytest -v tests/sql/test_predicate.py::TestPredicate::test_st_contains
```

### Build packages

The following command will build the sdist and whl packages in the `dist` folder.

```bash
cd python
uv build
```

## R developers

More details to come.

### IDE

We recommend [RStudio](https://posit.co/products/open-source/rstudio/)

### Import the project
