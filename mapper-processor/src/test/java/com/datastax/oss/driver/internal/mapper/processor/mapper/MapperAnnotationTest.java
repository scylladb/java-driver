/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package com.datastax.oss.driver.internal.mapper.processor.mapper;

import static com.google.testing.compile.CompilationSubject.assertThat;

import com.datastax.oss.driver.api.mapper.annotations.Mapper;
import com.datastax.oss.driver.internal.mapper.processor.MapperProcessorTest;
import com.google.testing.compile.Compilation;
import com.squareup.javapoet.AnnotationSpec;
import com.squareup.javapoet.ClassName;
import com.squareup.javapoet.TypeSpec;
import javax.lang.model.element.Modifier;
import javax.tools.StandardLocation;
import org.junit.Test;

/** Checks that the mapper correctly processes nested annotated types. */
public class MapperAnnotationTest extends MapperProcessorTest {

  @Test
  public void should_work_on_nested_interface() {
    Compilation compilation =
        compileWithMapperProcessor(
            "test",
            TypeSpec.classBuilder(ClassName.get("test", "Foo"))
                .addModifiers(Modifier.PUBLIC)
                .addType(
                    TypeSpec.interfaceBuilder("Bar")
                        .addModifiers(Modifier.PUBLIC, Modifier.STATIC)
                        .addAnnotation(Mapper.class)
                        .build())
                .build());

    assertThat(compilation).succeededWithoutWarnings();
    assertThat(compilation)
        .generatedFile(StandardLocation.SOURCE_OUTPUT, "test", "Foo_BarImpl__MapperGenerated.java")
        .contentsAsUtf8String()
        .contains("class Foo_BarImpl__MapperGenerated implements Foo.Bar");
    assertThat(compilation)
        .generatedFile(StandardLocation.SOURCE_OUTPUT, "test", "Foo_BarBuilder.java");
  }

  @Test
  public void should_generate_custom_builder_in_unnamed_package() {
    Compilation compilation = compileMapper("", "CustomBuilder");

    assertThat(compilation).succeededWithoutWarnings();
    assertThat(compilation).generatedFile(StandardLocation.SOURCE_OUTPUT, "", "CustomBuilder.java");
  }

  @Test
  public void should_generate_qualified_custom_builder() {
    Compilation compilation = compileMapper("test", "custom.CustomBuilder");

    assertThat(compilation).succeededWithoutWarnings();
    assertThat(compilation)
        .generatedFile(StandardLocation.SOURCE_OUTPUT, "custom", "CustomBuilder.java");
  }

  @Test
  public void should_reject_unnamed_builder_for_mapper_in_named_package() {
    Compilation compilation = compileMapper("test", "CustomBuilder");

    assertThat(compilation)
        .hadErrorContaining(
            "Mapper and builder must both use named packages or both use the unnamed package");
    assertThat(compilation).hadErrorCount(1);
  }

  @Test
  public void should_reject_leading_dot_builder_for_mapper_in_named_package() {
    Compilation compilation = compileMapper("test", ".CustomBuilder");

    assertThat(compilation)
        .hadErrorContaining(
            "Mapper and builder must both use named packages or both use the unnamed package");
    assertThat(compilation).hadErrorCount(1);
  }

  @Test
  public void should_reject_named_builder_for_mapper_in_unnamed_package() {
    Compilation compilation = compileMapper("", "custom.CustomBuilder");

    assertThat(compilation)
        .hadErrorContaining(
            "Mapper and builder must both use named packages or both use the unnamed package");
    assertThat(compilation).hadErrorCount(1);
  }

  @Test
  public void should_generate_default_builder_in_unnamed_package() {
    Compilation compilation =
        compileWithMapperProcessor(
            "",
            TypeSpec.interfaceBuilder("TestMapper")
                .addModifiers(Modifier.PUBLIC)
                .addAnnotation(Mapper.class)
                .build());

    assertThat(compilation).succeededWithoutWarnings();
    assertThat(compilation)
        .generatedFile(StandardLocation.SOURCE_OUTPUT, "", "TestMapperBuilder.java");
  }

  private Compilation compileMapper(String packageName, String builderName) {
    return compileWithMapperProcessor(
        packageName,
        TypeSpec.interfaceBuilder("TestMapper")
            .addModifiers(Modifier.PUBLIC)
            .addAnnotation(
                AnnotationSpec.builder(Mapper.class)
                    .addMember("builderName", "$S", builderName)
                    .build())
            .build());
  }

  @Test
  public void should_fail_on_class() {
    should_fail_with_expected_error(
        "Only INTERFACE elements can be annotated with Mapper",
        "test",
        TypeSpec.classBuilder(ClassName.get("test", "Foo"))
            .addModifiers(Modifier.PUBLIC)
            .addAnnotation(Mapper.class)
            .build());
  }
}
