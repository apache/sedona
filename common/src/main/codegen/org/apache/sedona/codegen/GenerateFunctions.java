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

import com.sun.source.tree.ClassTree;
import com.sun.source.tree.CompilationUnitTree;
import com.sun.source.tree.MethodTree;
import com.sun.source.tree.PrimitiveTypeTree;
import com.sun.source.tree.Tree;
import com.sun.source.tree.VariableTree;
import com.sun.source.util.JavacTask;
import com.sun.source.util.SourcePositions;
import com.sun.source.util.TreePath;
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
import javax.lang.model.element.AnnotationMirror;
import javax.lang.model.element.Element;
import javax.lang.model.element.ExecutableElement;
import javax.lang.model.element.Modifier;
import javax.lang.model.element.TypeElement;
import javax.lang.model.element.VariableElement;
import javax.lang.model.type.ArrayType;
import javax.lang.model.type.DeclaredType;
import javax.lang.model.type.IntersectionType;
import javax.lang.model.type.PrimitiveType;
import javax.lang.model.type.TypeMirror;
import javax.lang.model.type.TypeVariable;
import javax.lang.model.type.WildcardType;
import javax.lang.model.util.Types;
import javax.tools.Diagnostic;
import javax.tools.StandardLocation;
import javax.tools.ToolProvider;
import org.locationtech.jts.geom.Geometry;

/**
 * Resolve declarations against Maven's compile classpath using the build JDK. Only generated Java
 * contains the guards. No compiler or reflection dependency is needed on an executor.
 */
public final class GenerateFunctions {
  private enum Target {
    COMMON,
    FLINK
  }

  private static final String FLINK = "org.apache.sedona.flink.expressions";

  private final CompilationUnitTree unit;
  private final Trees trees;
  private final SourcePositions positions;
  private final String source;
  private final Types types;
  private final TypeMirror geometry;
  private final TypeElement nullOnEmpty;
  private final TypeElement passEmpty;
  private final TypeElement passNull;

  private GenerateFunctions(CompilationUnitTree unit, JavacTask task) throws IOException {
    this.unit = unit;
    this.trees = Trees.instance(task);
    this.positions = trees.getSourcePositions();
    this.source = unit.getSourceFile().getCharContent(true).toString();
    this.types = task.getTypes();
    this.geometry = requireType(task, Geometry.class.getCanonicalName()).asType();
    // These annotations are themselves part of the Common sources being compiled.
    this.nullOnEmpty = requireType(task, "org.apache.sedona.common.annotations.NullOnEmpty");
    this.passEmpty = requireType(task, "org.apache.sedona.common.annotations.PassEmpty");
    this.passNull = requireType(task, "org.apache.sedona.common.annotations.PassNull");
  }

  /** A moved declaration must fail the build instead of silently disabling its policy. */
  private static TypeElement requireType(JavacTask task, String name) {
    TypeElement type = task.getElements().getTypeElement(name);
    if (type == null) throw new IllegalStateException("Cannot resolve required type " + name);
    return type;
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
      // Flink needs its serializers and the Common declarations even on a clean
      // generate-sources run, before either module has been compiled.
      List<Path> sourcePath = new ArrayList<>();
      sourcePath.add(main.resolve("java"));
      if (flink && args.length > 3) {
        Path common = Path.of(args[3]);
        sourcePath.add(common.resolve("java"));
        sourcePath.add(common.resolve("function-templates"));
      }
      manager.setLocationFromPaths(StandardLocation.SOURCE_PATH, sourcePath);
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
      List<CompilationUnitTree> units = new ArrayList<>();
      task.parse().forEach(units::add);
      task.analyze();
      TypeElement scalarFunction =
          flink ? requireType(task, "org.apache.flink.table.functions.ScalarFunction") : null;
      for (CompilationUnitTree unit : units) {
        if (unit.getTypeDecls().isEmpty()) continue;
        GenerateFunctions generator = new GenerateFunctions(unit, task);
        boolean template = Path.of(unit.getSourceFile().toUri()).startsWith(input);
        String code =
            flink ? generator.flinkAdapters(scalarFunction) : generator.commonFunctions(template);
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

  private static AnnotationMirror annotation(Element element, TypeElement type) {
    for (AnnotationMirror annotation : element.getAnnotationMirrors()) {
      if (annotation.getAnnotationType().asElement().equals(type)) return annotation;
    }
    return null;
  }

  private static String emptyCheck(AnnotationMirror policy, String name) {
    if (policy.getElementValues().isEmpty()) return name + ".isEmpty()";
    // Keep invalid geometry types on the implementation's existing validation path.
    Object type = policy.getElementValues().values().iterator().next().getValue();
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

  /** Containers need a policy too, but only a scalar geometry can receive an isEmpty guard. */
  private boolean containsGeometry(TypeMirror type, Set<Element> visited) {
    if (types.isSubtype(type, geometry)) return true;
    switch (type.getKind()) {
      case ARRAY:
        return containsGeometry(((ArrayType) type).getComponentType(), visited);
      case DECLARED:
        return ((DeclaredType) type)
            .getTypeArguments().stream().anyMatch(t -> containsGeometry(t, visited));
      case WILDCARD:
        WildcardType wildcard = (WildcardType) type;
        TypeMirror bound = wildcard.getExtendsBound();
        if (bound == null) bound = wildcard.getSuperBound();
        return bound != null && containsGeometry(bound, visited);
      case TYPEVAR:
        // Recursive bounds such as T extends Comparable<T> must terminate.
        TypeVariable variable = (TypeVariable) type;
        return visited.add(variable.asElement())
            && containsGeometry(variable.getUpperBound(), visited);
      case INTERSECTION:
        return ((IntersectionType) type)
            .getBounds().stream().anyMatch(t -> containsGeometry(t, visited));
      default:
        return false;
    }
  }

  /** Check ordinary Java sources too, so a new function cannot bypass the template generator. */
  private String commonFunctions(boolean template) {
    StringBuilder code = new StringBuilder(source);
    new TreePathScanner<Void, Void>() {
      @Override
      public Void visitMethod(MethodTree method, Void unused) {
        if (method.getReturnType() == null) return super.visitMethod(method, unused);
        ExecutableElement executable = (ExecutableElement) trees.getElement(getCurrentPath());
        boolean required = executable.getModifiers().contains(Modifier.PUBLIC);
        AnnotationMirror all = annotation(executable, nullOnEmpty);
        boolean passAll = annotation(executable, passEmpty) != null;
        if (all != null && passAll) throw invalid(method, "Conflicting empty geometry policies");
        boolean passed = false;
        StringJoiner checks = new StringJoiner(" || ");
        for (VariableElement p : executable.getParameters()) {
          AnnotationMirror explicit = annotation(p, nullOnEmpty);
          boolean pass = annotation(p, passEmpty) != null;
          if (!containsGeometry(p.asType(), new HashSet<>())) {
            if (pass || explicit != null)
              throw invalid(method, "Not a geometry: " + p.getSimpleName());
            continue;
          }
          if (pass && explicit != null)
            throw invalid(method, "Conflicting empty geometry policies on " + p.getSimpleName());
          if (pass || (passAll && explicit == null)) {
            passed = true;
            continue;
          }
          AnnotationMirror policy = explicit != null ? explicit : all;
          if (policy == null) {
            if (required)
              throw invalid(method, "Declare @NullOnEmpty or @PassEmpty for " + p.getSimpleName());
            continue;
          }
          if (!template) throw invalid(method, "Move @NullOnEmpty to src/main/function-templates");
          if (!types.isSubtype(p.asType(), geometry) || annotation(p, passNull) != null)
            throw invalid(
                method, "Invalid @NullOnEmpty on " + p.getSimpleName() + ", use @PassEmpty");
          String name = p.getSimpleName().toString();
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
        return super.visitMethod(method, unused);
      }
    }.scan(unit, null);
    return template ? code.toString() : null;
  }

  /** Generate SQL-only adapters so the original Flink Java classes keep their binary signatures. */
  private String flinkAdapters(TypeElement scalarFunction) {
    ClassTree owner = (ClassTree) unit.getTypeDecls().get(0);
    TreePath ownerPath = TreePath.getPath(unit, owner);
    StringBuilder code = new StringBuilder();
    for (Tree member : owner.getMembers()) {
      if (!(member instanceof ClassTree)) continue;
      ClassTree function = (ClassTree) member;
      TreePath functionPath = new TreePath(ownerPath, function);
      TypeElement declaration = (TypeElement) trees.getElement(functionPath);
      if (!types.isSameType(declaration.getSuperclass(), scalarFunction.asType())) continue;
      String name = function.getSimpleName().toString();
      String delegate = unit.getPackageName() + "." + owner.getSimpleName() + "." + name;
      code.append("  public static final class ")
          .append(name)
          .append(" extends ")
          .append(scalarFunction.getQualifiedName())
          .append(" {\n")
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
        TreePath methodPath = new TreePath(functionPath, method);
        List<Tree> signature = new ArrayList<>();
        signature.add(method.getReturnType());
        for (VariableTree p : method.getParameters()) {
          signature.add(p.getType());
          names.add(p.getName());
          Element parameter = trees.getElement(new TreePath(methodPath, p));
          if (annotation(parameter, passNull) == null) checks.add(p.getName() + " == null");
          else if (p.getType() instanceof PrimitiveTypeTree)
            throw invalid(method, "@PassNull requires a nullable parameter");
        }
        // Retain Flink's DataTypeHint annotations, overloads and checked exceptions verbatim.
        int offset = start(method);
        StringBuilder header = new StringBuilder(source.substring(offset, start(method.getBody())));
        Collections.reverse(signature);
        for (Tree type : signature) {
          if (!(type instanceof PrimitiveTypeTree)) continue;
          PrimitiveType primitive =
              types.getPrimitiveType(((PrimitiveTypeTree) type).getPrimitiveTypeKind());
          String boxed = types.boxedClass(primitive).getSimpleName().toString();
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
}
