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
package com.datastax.oss.driver.internal.mapper.processor.entity;

import static com.google.testing.compile.CompilationSubject.assertThat;

import com.datastax.oss.driver.api.mapper.annotations.Dao;
import com.datastax.oss.driver.api.mapper.annotations.Entity;
import com.datastax.oss.driver.api.mapper.annotations.Query;
import com.datastax.oss.driver.internal.mapper.processor.MapperProcessorTest;
import com.google.testing.compile.Compilation;
import com.squareup.javapoet.AnnotationSpec;
import com.squareup.javapoet.ClassName;
import com.squareup.javapoet.MethodSpec;
import com.squareup.javapoet.ParameterizedTypeName;
import com.squareup.javapoet.TypeName;
import com.squareup.javapoet.TypeSpec;
import com.squareup.javapoet.WildcardTypeName;
import com.tngtech.java.junit.dataprovider.DataProvider;
import com.tngtech.java.junit.dataprovider.DataProviderRunner;
import com.tngtech.java.junit.dataprovider.UseDataProvider;
import java.util.List;
import java.util.Map;
import java.util.Set;
import javax.lang.model.element.Modifier;
import javax.tools.StandardLocation;
import org.junit.Test;
import org.junit.runner.RunWith;

@RunWith(DataProviderRunner.class)
public class EntityCollectionTypeTest extends MapperProcessorTest {

  @DataProvider
  public static Object[][] collectionTypes() {
    ClassName list = ClassName.get(List.class);
    ClassName set = ClassName.get(Set.class);
    ClassName map = ClassName.get(Map.class);
    ClassName string = ClassName.get(String.class);
    ClassName entity = ClassName.get("test", "Nested");
    TypeName wildcard = WildcardTypeName.subtypeOf(Object.class);
    return new Object[][] {
      {list},
      {set},
      {map},
      {ParameterizedTypeName.get(list, list)},
      {ParameterizedTypeName.get(set, set)},
      {ParameterizedTypeName.get(map, list, set)},
      {ParameterizedTypeName.get(list, map)},
      {ParameterizedTypeName.get(map, map, string)},
      {ParameterizedTypeName.get(map, string, map)},
      {ParameterizedTypeName.get(map, list, entity)},
      {ParameterizedTypeName.get(map, entity, set)},
      {ParameterizedTypeName.get(list, wildcard)},
      {ParameterizedTypeName.get(set, wildcard)},
      {ParameterizedTypeName.get(map, wildcard, wildcard)},
      {ParameterizedTypeName.get(list, WildcardTypeName.subtypeOf(entity))},
      {ParameterizedTypeName.get(list, string)},
      {ParameterizedTypeName.get(set, string)},
      {ParameterizedTypeName.get(map, string, string)},
      {ParameterizedTypeName.get(list, entity)},
      {ParameterizedTypeName.get(set, entity)},
      {ParameterizedTypeName.get(map, entity, entity)},
      {
        ParameterizedTypeName.get(
            map, ParameterizedTypeName.get(list, entity), ParameterizedTypeName.get(set, entity))
      },
    };
  }

  @Test
  @UseDataProvider("collectionTypes")
  public void should_process_collection_property(TypeName type) {
    Compilation compilation =
        compileWithMapperProcessor(
            "test", entity("Container", type), entity("Nested", TypeName.INT));

    assertThat(compilation).succeeded();
    assertThat(compilation)
        .generatedFile(
            StandardLocation.SOURCE_OUTPUT, "test", "ContainerHelper__MapperGenerated.java");
  }

  @Test
  @UseDataProvider("collectionTypes")
  public void should_process_collection_query_parameter(TypeName type) {
    Compilation compilation =
        compileWithMapperProcessor(
            "test",
            entity("Nested", TypeName.INT),
            TypeSpec.interfaceBuilder("TestDao")
                .addModifiers(Modifier.PUBLIC)
                .addAnnotation(Dao.class)
                .addMethod(
                    MethodSpec.methodBuilder("write")
                        .addModifiers(Modifier.PUBLIC, Modifier.ABSTRACT)
                        .addAnnotation(
                            AnnotationSpec.builder(Query.class)
                                .addMember("value", "$S", "INSERT INTO t (v) VALUES (:value)")
                                .build())
                        .addParameter(type, "value")
                        .build())
                .build());

    assertThat(compilation).succeeded();
    assertThat(compilation)
        .generatedFile(StandardLocation.SOURCE_OUTPUT, "test", "TestDaoImpl__MapperGenerated.java");
  }

  private static TypeSpec entity(String name, TypeName type) {
    return TypeSpec.classBuilder(name)
        .addModifiers(Modifier.PUBLIC)
        .addAnnotation(Entity.class)
        .addMethod(
            MethodSpec.methodBuilder("getValue")
                .addModifiers(Modifier.PUBLIC)
                .returns(type)
                .addStatement("return $L", type.isPrimitive() ? "0" : "null")
                .build())
        .addMethod(
            MethodSpec.methodBuilder("setValue")
                .addModifiers(Modifier.PUBLIC)
                .addParameter(type, "value")
                .build())
        .build();
  }
}
