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
package com.datastax.oss.driver.internal.mapper.processor.dao;

import static com.google.testing.compile.CompilationSubject.assertThat;
import static org.mockito.Mockito.mock;

import com.datastax.oss.driver.api.mapper.annotations.Dao;
import com.datastax.oss.driver.api.mapper.annotations.Query;
import com.datastax.oss.driver.api.mapper.annotations.Select;
import com.datastax.oss.driver.internal.mapper.processor.ProcessorContext;
import com.datastax.oss.driver.shaded.guava.common.collect.ImmutableList;
import com.google.testing.compile.Compilation;
import com.squareup.javapoet.AnnotationSpec;
import com.squareup.javapoet.ClassName;
import com.squareup.javapoet.CodeBlock;
import com.squareup.javapoet.MethodSpec;
import com.squareup.javapoet.ParameterizedTypeName;
import com.squareup.javapoet.TypeName;
import com.squareup.javapoet.TypeSpec;
import com.tngtech.java.junit.dataprovider.DataProvider;
import com.tngtech.java.junit.dataprovider.DataProviderRunner;
import com.tngtech.java.junit.dataprovider.UseDataProvider;
import java.util.Collections;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletionStage;
import javax.lang.model.element.Modifier;
import org.junit.Test;
import org.junit.runner.RunWith;

@RunWith(DataProviderRunner.class)
public class DaoSelectMethodGeneratorTest extends DaoMethodGeneratorTest {

  @Test
  @Override
  @UseDataProvider("invalidSignatures")
  public void should_fail_with_expected_error(String expectedError, MethodSpec method) {
    super.should_fail_with_expected_error(expectedError, method);
  }

  @DataProvider
  public static Object[][] invalidSignatures() {
    return new Object[][] {
      {
        "Invalid return type: Select methods must return one of [ENTITY, OPTIONAL_ENTITY, "
            + "FUTURE_OF_ENTITY, FUTURE_OF_OPTIONAL_ENTITY, PAGING_ITERABLE, STREAM, "
            + "FUTURE_OF_ASYNC_PAGING_ITERABLE, FUTURE_OF_STREAM, MAPPED_REACTIVE_RESULT_SET]",
        MethodSpec.methodBuilder("select")
            .addAnnotation(Select.class)
            .addModifiers(Modifier.PUBLIC, Modifier.ABSTRACT)
            .returns(Integer.class)
            .build(),
      },
      {
        "Invalid return type: Select methods must return one of [ENTITY, OPTIONAL_ENTITY, "
            + "FUTURE_OF_ENTITY, FUTURE_OF_OPTIONAL_ENTITY, PAGING_ITERABLE, STREAM, "
            + "FUTURE_OF_ASYNC_PAGING_ITERABLE, FUTURE_OF_STREAM, MAPPED_REACTIVE_RESULT_SET]",
        MethodSpec.methodBuilder("select")
            .addAnnotation(Select.class)
            .addModifiers(Modifier.PUBLIC, Modifier.ABSTRACT)
            .returns(ParameterizedTypeName.get(CompletionStage.class, Integer.class))
            .build(),
      },
      {
        "Select methods that don't use a custom clause must match the primary key components "
            + "in the exact order (expected primary key of Product: [java.util.UUID]). Mismatch "
            + "at index 0: java.lang.String should be java.util.UUID",
        MethodSpec.methodBuilder("select")
            .addAnnotation(Select.class)
            .addModifiers(Modifier.PUBLIC, Modifier.ABSTRACT)
            .addParameter(String.class, "id")
            .returns(ENTITY_CLASS_NAME)
            .build(),
      },
      {
        "Invalid "
            + "USING TIMEOUT"
            + " value: "
            + "'15zz' is not a bind marker name and can't be parsed as a CqlDuration "
            + "either",
        MethodSpec.methodBuilder("select")
            .addAnnotation(
                AnnotationSpec.builder(Select.class).addMember("usingTimeout", "\"15zz\"").build())
            .addModifiers(Modifier.PUBLIC, Modifier.ABSTRACT)
            .addParameter(UUID.class, "id")
            .returns(ENTITY_CLASS_NAME)
            .build(),
      },
    };
  }

  @Test
  @UseDataProvider("customResultsOptions")
  public void should_fail_if_custom_result_does_not_identify_entity(List<String> options) {
    for (TypeName returnType :
        ImmutableList.of(
            ClassName.get(String.class), ParameterizedTypeName.get(List.class, String.class))) {
      Compilation compilation =
          compileWithMapperProcessor(
              "test",
              options,
              daoWithMethod(
                  MethodSpec.methodBuilder("select")
                      .addAnnotation(Select.class)
                      .addModifiers(Modifier.PUBLIC, Modifier.ABSTRACT)
                      .returns(returnType)
                      .build()));
      assertThat(compilation).failed();
      assertThat(compilation).hadErrorCount(1);
      assertThat(compilation)
          .hadErrorContaining(
              "Invalid return type: Select methods must return an entity or a type that contains an entity")
          .inFile(compilation.sourceFiles().get(0));
    }
  }

  @Test
  @UseDataProvider("customResultsOptions")
  public void should_accept_custom_result_containing_entity(List<String> options) {
    Compilation compilation =
        compileWithMapperProcessor(
            "test",
            options,
            ENTITY_SPEC,
            daoWithMethod(
                MethodSpec.methodBuilder("select")
                    .addAnnotation(Select.class)
                    .addModifiers(Modifier.PUBLIC, Modifier.ABSTRACT)
                    .returns(
                        ParameterizedTypeName.get(ClassName.get(List.class), ENTITY_CLASS_NAME))
                    .build()));
    assertThat(compilation).succeededWithoutWarnings();
  }

  @Test
  public void should_accept_entity_result() {
    should_succeed_without_warnings(
        MethodSpec.methodBuilder("select")
            .addAnnotation(Select.class)
            .addModifiers(Modifier.PUBLIC, Modifier.ABSTRACT)
            .returns(ENTITY_CLASS_NAME)
            .build());
  }

  @Test
  @UseDataProvider("customResultsOptions")
  public void should_accept_custom_query_result_without_entity(List<String> options) {
    Compilation compilation =
        compileWithMapperProcessor(
            "test",
            options,
            daoWithMethod(
                MethodSpec.methodBuilder("query")
                    .addAnnotation(
                        AnnotationSpec.builder(Query.class)
                            .addMember("value", "$S", "SELECT count(*) FROM products")
                            .build())
                    .addModifiers(Modifier.PUBLIC, Modifier.ABSTRACT)
                    .returns(String.class)
                    .build()));
    assertThat(compilation).succeededWithoutWarnings();
  }

  @DataProvider
  public static Object[][] customResultsOptions() {
    return new Object[][] {
      {ImmutableList.of("-Acom.datastax.oss.driver.mapper.customResults.enabled=true")},
      {Collections.<String>emptyList()}
    };
  }

  private TypeSpec daoWithMethod(MethodSpec method) {
    return TypeSpec.interfaceBuilder("ProductDao")
        .addModifiers(Modifier.PUBLIC)
        .addAnnotation(Dao.class)
        .addMethod(method)
        .build();
  }

  @Test
  @UseDataProvider("usingTimeoutProvider") // superclass method
  public void should_process_timeout(String timeout, CodeBlock expected) {
    // given
    ProcessorContext processorContext = mock(ProcessorContext.class);
    DaoMethodGenerator daoSelectMethodGenerator =
        new DaoSelectMethodGenerator(null, null, null, null, processorContext);
    super.should_process_timeout(daoSelectMethodGenerator, timeout, expected);
  }

  @Test
  public void should_process_bypass_cache() {
    MethodSpec.methodBuilder("select")
        .addAnnotation(
            AnnotationSpec.builder(Select.class).addMember("bypassCache", "true").build())
        .addModifiers(Modifier.PUBLIC, Modifier.ABSTRACT)
        .returns(ParameterizedTypeName.get(CompletionStage.class, Integer.class))
        .build();
  }
}
