/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.sedona.codegen;

import com.sun.source.tree.AnnotatedTypeTree;
import com.sun.source.tree.AnnotationTree;
import com.sun.source.tree.ArrayTypeTree;
import com.sun.source.tree.AssignmentTree;
import com.sun.source.tree.ClassTree;
import com.sun.source.tree.CompilationUnitTree;
import com.sun.source.tree.ExpressionTree;
import com.sun.source.tree.MemberSelectTree;
import com.sun.source.tree.MethodTree;
import com.sun.source.tree.ModifiersTree;
import com.sun.source.tree.ParameterizedTypeTree;
import com.sun.source.tree.PrimitiveTypeTree;
import com.sun.source.tree.Tree;
import com.sun.source.tree.TypeParameterTree;
import com.sun.source.tree.VariableTree;
import com.sun.source.tree.WildcardTree;
import com.sun.source.util.JavacTask;
import com.sun.source.util.SourcePositions;
import com.sun.source.util.TreePathScanner;
import com.sun.source.util.Trees;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.StringJoiner;
import java.util.stream.Collectors;
import javax.lang.model.element.Modifier;
import javax.tools.Diagnostic;
import javax.tools.ToolProvider;

/**
 * Maven generate-sources entry point. Parse declarations with the build JDK before dependencies are
 * compiled. Only generated Java contains the guards. No compiler or reflection dependency is needed
 * on an executor.
 */
public final class GenerateFunctions {
  private enum Target {
    COMMON,
    FLINK
  }

  private static final String FLINK = "org.apache.sedona.flink.expressions";
  private static final Set<String> GEOMETRIES =
      Set.of(
          "Geometry",
          "Point",
          "LineString",
          "LinearRing",
          "Polygon",
          "MultiPoint",
          "MultiLineString",
          "MultiPolygon",
          "GeometryCollection",
          "Circle");

  private final Set<String> geometryNames = new HashSet<>(GEOMETRIES);
  private final CompilationUnitTree unit;
  private final SourcePositions positions;
  private final String source;

  private GenerateFunctions(CompilationUnitTree unit, SourcePositions positions)
      throws IOException {
    this.unit = unit;
    // Some raster and projection utilities import java.awt.Point or proj4sedona.core.Point.
    unit.getImports()
        .forEach(
            i -> {
              String name = i.getQualifiedIdentifier().toString();
              if (!isQualifiedGeometry(name))
                geometryNames.remove(name.substring(name.lastIndexOf('.') + 1));
            });
    this.positions = positions;
    this.source = unit.getSourceFile().getCharContent(true).toString();
  }

  public static void main(String[] args) throws IOException {
    boolean flink = Target.valueOf(args[0]) == Target.FLINK;
    Path main = Path.of(args[1]).toAbsolutePath().normalize();
    Path output = Path.of(args[2]);
    Path input =
        flink
            ? main.resolve("java").resolve(FLINK.replace('.', '/'))
            : main.resolve("function-templates");
    Set<Path> generated = new HashSet<>();
    var compiler = ToolProvider.getSystemJavaCompiler();
    try (var files = Files.walk(flink ? input : main);
        var manager = compiler.getStandardFileManager(null, null, StandardCharsets.UTF_8)) {
      List<Path> paths =
          files
              .filter(p -> p.startsWith(input) || p.startsWith(main.resolve("java")))
              .filter(p -> p.toString().endsWith(".java"))
              .sorted()
              .collect(Collectors.toList());
      JavacTask task =
          (JavacTask)
              compiler.getTask(
                  null,
                  manager,
                  diagnostic -> {
                    if (diagnostic.getKind() == Diagnostic.Kind.ERROR)
                      throw new IllegalArgumentException(diagnostic.toString());
                  },
                  List.of("-proc:none"),
                  null,
                  manager.getJavaFileObjectsFromPaths(paths));
      SourcePositions positions = Trees.instance(task).getSourcePositions();
      for (CompilationUnitTree unit : task.parse()) {
        if (unit.getTypeDecls().isEmpty()) continue;
        GenerateFunctions generator = new GenerateFunctions(unit, positions);
        boolean template = Path.of(unit.getSourceFile().toUri()).startsWith(input);
        String code = flink ? generator.flinkAdapters() : generator.commonFunctions(template);
        if (code == null) continue;
        String pkg = unit.getPackageName().toString();
        if (flink) pkg = pkg.replace(FLINK, FLINK + ".sql");
        Path target =
            output
                .resolve(pkg.replace('.', '/'))
                .resolve(Path.of(unit.getSourceFile().toUri()).getFileName());
        if (!generated.add(target))
          throw new IllegalArgumentException("Duplicate source " + target);
        code =
            "// Generated from "
                + input.relativize(Path.of(unit.getSourceFile().toUri()))
                + ". Do not edit.\n"
                + code;
        if (!Files.exists(target) || !Files.readString(target).equals(code)) {
          Files.createDirectories(target.getParent());
          Files.writeString(target, code);
        }
      }
    }
    if (generated.isEmpty()) throw new IllegalStateException("No functions found in " + input);
    // A deleted or renamed template must also disappear on an incremental build.
    try (var files = Files.walk(output)) {
      for (Path file :
          files.filter(p -> p.toString().endsWith(".java")).collect(Collectors.toList())) {
        if (!generated.contains(file)) Files.delete(file);
      }
    }
  }

  private int start(Tree tree) {
    return Math.toIntExact(positions.getStartPosition(unit, tree));
  }

  private int end(Tree tree) {
    return Math.toIntExact(positions.getEndPosition(unit, tree));
  }

  private static AnnotationTree annotation(ModifiersTree modifiers, String name) {
    for (AnnotationTree annotation : modifiers.getAnnotations()) {
      String type = annotation.getAnnotationType().toString();
      if (type.equals(name) || type.equals("org.apache.sedona.common.annotations." + name))
        return annotation;
    }
    return null;
  }

  private static String emptyCheck(AnnotationTree policy, String name) {
    if (policy.getArguments().isEmpty()) return name + ".isEmpty()";
    // Keep invalid geometry types on the implementation's existing validation path.
    ExpressionTree literal = policy.getArguments().get(0);
    if (literal instanceof AssignmentTree) literal = ((AssignmentTree) literal).getExpression();
    ExpressionTree type = ((MemberSelectTree) literal).getExpression();
    return "(" + name + " instanceof " + type + " && " + name + ".isEmpty())";
  }

  private IllegalArgumentException invalid(MethodTree method, String message) {
    return new IllegalArgumentException(
        unit.getSourceFile().getName()
            + ":"
            + unit.getLineMap().getLineNumber(start(method))
            + " "
            + method.getName()
            + ": "
            + message);
  }

  private static boolean isQualifiedGeometry(String type) {
    return (type.startsWith("org.locationtech.jts.geom.")
            && GEOMETRIES.contains(type.substring("org.locationtech.jts.geom.".length())))
        || type.equals("org.apache.sedona.common.geometryObjects.Circle");
  }

  private static boolean isGeometry(Tree type, Set<String> names) {
    if (type instanceof AnnotatedTypeTree)
      return isGeometry(((AnnotatedTypeTree) type).getUnderlyingType(), names);
    return names.contains(type.toString()) || isQualifiedGeometry(type.toString());
  }

  private static boolean containsGeometry(Tree type, Set<String> names) {
    if (type instanceof ArrayTypeTree)
      return containsGeometry(((ArrayTypeTree) type).getType(), names);
    if (type instanceof AnnotatedTypeTree)
      return containsGeometry(((AnnotatedTypeTree) type).getUnderlyingType(), names);
    if (type instanceof ParameterizedTypeTree)
      return ((ParameterizedTypeTree) type)
          .getTypeArguments().stream().anyMatch(t -> containsGeometry(t, names));
    if (type instanceof WildcardTree) {
      Tree bound = ((WildcardTree) type).getBound();
      return bound != null && containsGeometry(bound, names);
    }
    return isGeometry(type, names);
  }

  /** Check ordinary Java sources too, so a new function cannot bypass the template generator. */
  private String commonFunctions(boolean template) {
    StringBuilder code = new StringBuilder(source);
    new TreePathScanner<Void, Set<String>>() {
      // Type variables are scoped to their declaring class or method.
      private Set<String> withBounds(
          Set<String> names, List<? extends TypeParameterTree> parameters) {
        if (parameters.isEmpty()) return names;
        Set<String> local = new HashSet<>(names);
        for (TypeParameterTree parameter : parameters) {
          String name = parameter.getName().toString();
          local.remove(name);
          if (parameter.getBounds().stream().anyMatch(bound -> isGeometry(bound, local)))
            local.add(name);
        }
        return local;
      }

      @Override
      public Void visitClass(ClassTree owner, Set<String> names) {
        return super.visitClass(owner, withBounds(names, owner.getTypeParameters()));
      }

      @Override
      public Void visitMethod(MethodTree method, Set<String> inherited) {
        if (method.getReturnType() == null) return super.visitMethod(method, inherited);
        Set<String> names = withBounds(inherited, method.getTypeParameters());
        Set<Modifier> flags = method.getModifiers().getFlags();
        boolean required =
            flags.contains(Modifier.PUBLIC)
                || (getCurrentPath().getParentPath().getLeaf().getKind() == Tree.Kind.INTERFACE
                    && !flags.contains(Modifier.PRIVATE));
        AnnotationTree all = annotation(method.getModifiers(), "NullOnEmpty");
        boolean passAll = annotation(method.getModifiers(), "PassEmpty") != null;
        if (all != null && passAll) throw invalid(method, "Conflicting empty geometry policies");
        boolean passed = false;
        StringJoiner checks = new StringJoiner(" || ");
        for (VariableTree p : method.getParameters()) {
          AnnotationTree explicit = annotation(p.getModifiers(), "NullOnEmpty");
          boolean pass = annotation(p.getModifiers(), "PassEmpty") != null;
          if (!containsGeometry(p.getType(), names)) {
            if (pass || explicit != null) throw invalid(method, "Not a geometry: " + p.getName());
            continue;
          }
          if (pass && explicit != null)
            throw invalid(method, "Conflicting empty geometry policies on " + p.getName());
          if (pass || (passAll && explicit == null)) {
            passed = true;
            continue;
          }
          AnnotationTree policy = explicit != null ? explicit : all;
          if (policy == null) {
            if (required)
              throw invalid(method, "Declare @NullOnEmpty or @PassEmpty for " + p.getName());
            continue;
          }
          if (!template) throw invalid(method, "Move @NullOnEmpty to src/main/function-templates");
          if (!isGeometry(p.getType(), names) || annotation(p.getModifiers(), "PassNull") != null)
            throw invalid(method, "Invalid @NullOnEmpty on " + p.getName() + ", use @PassEmpty");
          String name = p.getName().toString();
          checks.add(name + " == null").add(emptyCheck(policy, name));
        }
        if ((all != null && checks.length() == 0) || (passAll && !passed))
          throw invalid(method, "No applicable geometry parameters");
        if (checks.length() > 0) {
          if (method.getReturnType() instanceof PrimitiveTypeTree || method.getBody() == null)
            throw invalid(method, "@NullOnEmpty requires a body and nullable result");
          // Visit methods in source order. Earlier insertions shift the next position by their
          // size.
          int offset = start(method.getBody()) + 1 + code.length() - source.length();
          code.insert(offset, "\n    if (" + checks + ") return null;");
        }
        return super.visitMethod(method, names);
      }
    }.scan(unit, geometryNames);
    return template ? code.toString() : null;
  }

  /** Generate SQL-only adapters so the original Flink Java classes keep their binary signatures. */
  private String flinkAdapters() {
    ClassTree owner = (ClassTree) unit.getTypeDecls().get(0);
    StringBuilder code = new StringBuilder();
    for (Tree member : owner.getMembers()) {
      if (!(member instanceof ClassTree)) continue;
      ClassTree function = (ClassTree) member;
      if (!"ScalarFunction".equals(String.valueOf(function.getExtendsClause()))) continue;
      String name = function.getSimpleName().toString();
      String delegate = unit.getPackageName() + "." + owner.getSimpleName() + "." + name;
      code.append("  public static final class ")
          .append(name)
          .append(" extends ScalarFunction {\n")
          .append("    private final ")
          .append(delegate)
          .append(" delegate = new ")
          .append(delegate)
          .append("();\n");
      for (Tree child : function.getMembers()) {
        if (!(child instanceof MethodTree)) continue;
        MethodTree method = (MethodTree) child;
        if (method.getReturnType() == null
            || method.getModifiers().getFlags().contains(Modifier.PRIVATE)) continue;
        String methodName = method.getName().toString();
        if (!methodName.equals("eval") && !methodName.equals("getTypeInference")) {
          throw invalid(method, "Unsupported scalar function override");
        }
        StringJoiner names = new StringJoiner(", ");
        StringJoiner checks = new StringJoiner(" || ");
        List<Tree> types = new ArrayList<>();
        types.add(method.getReturnType());
        for (VariableTree p : method.getParameters()) {
          types.add(p.getType());
          names.add(p.getName());
          if (annotation(p.getModifiers(), "PassNull") == null)
            checks.add(p.getName() + " == null");
          else if (p.getType() instanceof PrimitiveTypeTree)
            throw invalid(method, "@PassNull requires a nullable parameter");
        }
        // Retain Flink's DataTypeHint annotations, overloads and checked exceptions verbatim.
        int offset = start(method);
        StringBuilder header = new StringBuilder(source.substring(offset, start(method.getBody())));
        Collections.reverse(types);
        for (Tree type : types) {
          if (!(type instanceof PrimitiveTypeTree)) continue;
          String boxed = boxedType(type.toString());
          header.replace(start(type) - offset, end(type) - offset, boxed);
        }
        code.append("    ").append(header).append("{\n");
        if (methodName.equals("eval") && checks.length() > 0) {
          code.append("      if (").append(checks).append(") return null;\n");
        }
        code.append("      return delegate.")
            .append(methodName)
            .append("(")
            .append(names)
            .append(");\n    }\n");
      }
      code.append("  }\n");
    }
    if (code.length() == 0) return null;
    return source.substring(0, start(unit.getPackageName()))
        + unit.getPackageName().toString().replace(FLINK, FLINK + ".sql")
        + source.substring(end(unit.getPackageName()), start(owner))
        + "public final class "
        + owner.getSimpleName()
        + " {\n"
        + code
        + "}\n";
  }

  private static String boxedType(String primitive) {
    switch (primitive) {
      case "int":
        return "Integer";
      case "boolean":
        return "Boolean";
      case "double":
        return "Double";
      case "long":
        return "Long";
      case "byte":
        return "Byte";
      case "char":
        return "Character";
      case "float":
        return "Float";
      case "short":
        return "Short";
      default:
        throw new IllegalArgumentException("Unsupported scalar type " + primitive);
    }
  }
}
