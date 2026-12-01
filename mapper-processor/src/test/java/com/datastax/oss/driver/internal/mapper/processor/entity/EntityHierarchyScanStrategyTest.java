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

import com.datastax.oss.driver.api.mapper.annotations.Entity;
import com.datastax.oss.driver.api.mapper.annotations.HierarchyScanStrategy;
import com.datastax.oss.driver.api.mapper.annotations.PartitionKey;
import com.datastax.oss.driver.api.mapper.annotations.PropertyStrategy;
import com.datastax.oss.driver.internal.mapper.processor.MapperProcessorTest;
import com.squareup.javapoet.AnnotationSpec;
import com.squareup.javapoet.FieldSpec;
import com.squareup.javapoet.MethodSpec;
import com.squareup.javapoet.TypeSpec;
import com.tngtech.java.junit.dataprovider.DataProvider;
import com.tngtech.java.junit.dataprovider.DataProviderRunner;
import com.tngtech.java.junit.dataprovider.UseDataProvider;
import javax.lang.model.element.Modifier;
import org.junit.Test;
import org.junit.runner.RunWith;

@RunWith(DataProviderRunner.class)
public class EntityHierarchyScanStrategyTest extends MapperProcessorTest {

  @Test
  @UseDataProvider("strategies")
  public void should_compile_immutable_entity_without_object_properties(AnnotationSpec strategy) {
    TypeSpec.Builder entity =
        TypeSpec.classBuilder("Product")
            .addModifiers(Modifier.PUBLIC)
            .addAnnotation(Entity.class)
            .addAnnotation(
                AnnotationSpec.builder(PropertyStrategy.class)
                    .addMember("mutable", "false")
                    .build())
            .addField(
                FieldSpec.builder(int.class, "id", Modifier.PRIVATE, Modifier.FINAL)
                    .addAnnotation(PartitionKey.class)
                    .build())
            .addMethod(
                MethodSpec.constructorBuilder()
                    .addModifiers(Modifier.PUBLIC)
                    .addParameter(int.class, "id")
                    .addStatement("this.id = id")
                    .build())
            .addMethod(
                MethodSpec.methodBuilder("getId")
                    .addModifiers(Modifier.PUBLIC)
                    .returns(int.class)
                    .addStatement("return id")
                    .build());
    if (strategy != null) {
      entity.addAnnotation(strategy);
    }
    should_succeed_without_warnings("test", entity.build());
  }

  @DataProvider
  public static Object[][] strategies() {
    return new Object[][] {
      {null},
      {AnnotationSpec.builder(HierarchyScanStrategy.class).build()},
      {
        AnnotationSpec.builder(HierarchyScanStrategy.class)
            .addMember("scanAncestors", "false")
            .build()
      },
      {
        AnnotationSpec.builder(HierarchyScanStrategy.class)
            .addMember("scanAncestors", "true")
            .build()
      },
      {
        AnnotationSpec.builder(HierarchyScanStrategy.class)
            .addMember("includeHighestAncestor", "false")
            .build()
      },
      {
        AnnotationSpec.builder(HierarchyScanStrategy.class)
            .addMember("highestAncestor", "$T.class", Object.class)
            .build()
      }
    };
  }
}
