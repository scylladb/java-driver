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

import com.datastax.oss.driver.api.core.MappedAsyncPagingIterable;
import com.datastax.oss.driver.api.core.cql.AsyncResultSet;
import com.datastax.oss.driver.api.mapper.annotations.Dao;
import com.datastax.oss.driver.api.mapper.annotations.Delete;
import com.datastax.oss.driver.api.mapper.annotations.Select;
import com.google.testing.compile.Compilation;
import com.squareup.javapoet.ClassName;
import com.squareup.javapoet.MethodSpec;
import com.squareup.javapoet.ParameterizedTypeName;
import com.squareup.javapoet.TypeName;
import com.squareup.javapoet.TypeSpec;
import com.tngtech.java.junit.dataprovider.DataProvider;
import com.tngtech.java.junit.dataprovider.DataProviderRunner;
import com.tngtech.java.junit.dataprovider.UseDataProvider;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.stream.Stream;
import javax.lang.model.element.Modifier;
import org.junit.Test;
import org.junit.runner.RunWith;

@RunWith(DataProviderRunner.class)
public class DefaultDaoReturnTypeParserTest extends DaoMethodGeneratorTest {

  @DataProvider
  public static Object[][] futureTypes() {
    return new Object[][] {{CompletionStage.class}, {CompletableFuture.class}};
  }

  @Test
  @UseDataProvider("futureTypes")
  public void should_report_invalid_return_type_for_raw_future(Class<?> futureType) {
    for (String customResults : new String[] {"default", "true", "false"}) {
      List<String> options =
          customResults.equals("default")
              ? Collections.emptyList()
              : Collections.singletonList(
                  "-Acom.datastax.oss.driver.mapper.customResults.enabled=" + customResults);
      TypeSpec dao =
          dao(
              MethodSpec.methodBuilder("delete")
                  .addAnnotation(Delete.class)
                  .addModifiers(Modifier.PUBLIC, Modifier.ABSTRACT)
                  .addParameter(ENTITY_CLASS_NAME, "entity")
                  .returns(futureType)
                  .build());
      Compilation compilation = compileWithMapperProcessor("test", options, ENTITY_SPEC, dao);
      assertThat(compilation).failed();
      assertThat(compilation).hadErrorCount(1);
      assertThat(compilation)
          .hadErrorContaining("Invalid return type: Delete methods must return one of");
    }
  }

  @Test
  @UseDataProvider("futureTypes")
  public void should_accept_parameterized_futures(Class<?> futureType) {
    TypeSpec.Builder dao =
        TypeSpec.interfaceBuilder("ProductDao")
            .addModifiers(Modifier.PUBLIC)
            .addAnnotation(Dao.class);
    int index = 0;
    for (Class<?> resultType : new Class<?>[] {Void.class, Boolean.class, AsyncResultSet.class}) {
      dao.addMethod(
          MethodSpec.methodBuilder("delete" + index++)
              .addAnnotation(Delete.class)
              .addModifiers(Modifier.PUBLIC, Modifier.ABSTRACT)
              .addParameter(ENTITY_CLASS_NAME, "entity")
              .returns(ParameterizedTypeName.get(futureType, resultType))
              .build());
    }
    for (TypeName resultType :
        new TypeName[] {
          ENTITY_CLASS_NAME,
          ParameterizedTypeName.get(ClassName.get(Optional.class), ENTITY_CLASS_NAME),
          ParameterizedTypeName.get(ClassName.get(Stream.class), ENTITY_CLASS_NAME),
          ParameterizedTypeName.get(
              ClassName.get(MappedAsyncPagingIterable.class), ENTITY_CLASS_NAME)
        }) {
      dao.addMethod(
          MethodSpec.methodBuilder("select" + index++)
              .addAnnotation(Select.class)
              .addModifiers(Modifier.PUBLIC, Modifier.ABSTRACT)
              .returns(ParameterizedTypeName.get(ClassName.get(futureType), resultType))
              .build());
    }
    Compilation compilation = compileWithMapperProcessor("test", ENTITY_SPEC, dao.build());
    assertThat(compilation).succeededWithoutWarnings();
  }

  private TypeSpec dao(MethodSpec method) {
    return TypeSpec.interfaceBuilder("ProductDao")
        .addModifiers(Modifier.PUBLIC)
        .addAnnotation(Dao.class)
        .addMethod(method)
        .build();
  }
}
