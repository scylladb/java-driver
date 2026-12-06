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
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.datastax.oss.driver.api.core.CqlIdentifier;
import com.datastax.oss.driver.api.querybuilder.select.Select;
import com.google.testing.compile.Compiler;
import com.squareup.javapoet.ClassName;
import com.squareup.javapoet.CodeBlock;
import com.squareup.javapoet.JavaFile;
import com.squareup.javapoet.MethodSpec;
import com.squareup.javapoet.TypeSpec;
import java.util.Collections;
import javax.lang.model.element.Modifier;
import org.junit.Test;

public class EntityHelperSelectStartMethodGeneratorTest {

  @Test
  public void should_compile_select_start_with_only_computed_properties() {
    EntityDefinition entity = mock(EntityDefinition.class);
    PropertyDefinition computed = mock(PropertyDefinition.class);
    when(entity.getAllColumns()).thenReturn(Collections.emptyList());
    when(entity.getComputedValues()).thenReturn(Collections.singletonList(computed));
    when(computed.getSelector()).thenReturn(CodeBlock.of("$S", "count(*)"));
    when(computed.getCqlName()).thenReturn(CodeBlock.of("$S", "total"));

    TypeSpec base =
        TypeSpec.classBuilder("Base")
            .addModifiers(Modifier.STATIC, Modifier.ABSTRACT)
            .addField(CqlIdentifier.class, "keyspaceId")
            .addField(CqlIdentifier.class, "tableId")
            .addMethod(MethodSpec.methodBuilder("throwIfKeyspaceMissing").build())
            .addMethod(
                MethodSpec.methodBuilder("selectStart")
                    .addModifiers(Modifier.PUBLIC, Modifier.ABSTRACT)
                    .returns(Select.class)
                    .build())
            .build();
    TypeSpec helper =
        TypeSpec.classBuilder("Helper")
            .addModifiers(Modifier.STATIC)
            .superclass(ClassName.get("test", "ComputedOnlyFixture", "Base"))
            .addMethod(new EntityHelperSelectStartMethodGenerator(entity).generate().get())
            .build();
    JavaFile fixture =
        JavaFile.builder(
                "test",
                TypeSpec.classBuilder("ComputedOnlyFixture").addType(base).addType(helper).build())
            .build();

    assertThat(Compiler.javac().withOptions("-proc:none").compile(fixture.toJavaFileObject()))
        .succeededWithoutWarnings();
  }
}
