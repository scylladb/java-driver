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
package com.datastax.oss.driver.internal.mapper.processor;

import static com.google.testing.compile.CompilationSubject.assertThat;

import com.datastax.oss.driver.api.mapper.annotations.Mapper;
import com.google.testing.compile.Compilation;
import com.squareup.javapoet.TypeSpec;
import com.tngtech.java.junit.dataprovider.DataProvider;
import com.tngtech.java.junit.dataprovider.DataProviderRunner;
import com.tngtech.java.junit.dataprovider.UseDataProvider;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import javax.lang.model.element.Modifier;
import org.junit.Test;
import org.junit.runner.RunWith;

@RunWith(DataProviderRunner.class)
public class MapperProcessorOptionsTest extends MapperProcessorTest {
  @DataProvider
  public static Object[][] validIndents() {
    return new Object[][] {
      {null, false, "  "},
      {null, true, "\t"},
      {"0", false, ""},
      {"0", true, ""},
      {"3", false, "   "},
      {"3", true, "\t\t\t"}
    };
  }

  @Test
  @UseDataProvider("validIndents")
  public void should_generate_with_configured_indent(String amount, boolean tabs, String indent)
      throws IOException {
    Compilation compilation = compileWithIndent(amount, tabs);
    assertThat(compilation).succeededWithoutWarnings();
    assertGeneratedIndent(compilation, indent);
  }

  @DataProvider
  public static Object[][] invalidIndents() {
    return new Object[][] {
      {"-1", false},
      {"-1", true},
      {"-2147483648", false},
      {"-2147483648", true},
      {"abc", false},
      {"abc", true},
      {"2147483648", false},
      {"2147483648", true}
    };
  }

  @Test
  @UseDataProvider("invalidIndents")
  public void should_warn_and_generate_with_default_indent(String amount, boolean tabs)
      throws IOException {
    Compilation compilation = compileWithIndent(amount, tabs);
    assertThat(compilation).succeeded();
    assertThat(compilation).hadWarningCount(1);
    assertThat(compilation)
        .hadWarningContaining(
            "Could not parse com.datastax.oss.driver.mapper.indent: expected a non-negative integer, got '"
                + amount
                + "'. Defaulting to "
                + (tabs ? "1 tab" : "2 spaces")
                + ".");
    assertGeneratedIndent(compilation, tabs ? "\t" : "  ");
  }

  private Compilation compileWithIndent(String amount, boolean tabs) {
    List<String> options = new ArrayList<>();
    if (amount != null) {
      options.add("-Acom.datastax.oss.driver.mapper.indent=" + amount);
    }
    if (tabs) {
      options.add("-Acom.datastax.oss.driver.mapper.indentWithTabs");
    }
    return compileWithMapperProcessor(
        "test",
        options,
        TypeSpec.interfaceBuilder("TestMapper")
            .addModifiers(Modifier.PUBLIC)
            .addAnnotation(Mapper.class)
            .build());
  }

  private void assertGeneratedIndent(Compilation compilation, String indent) throws IOException {
    String source =
        compilation
            .generatedSourceFile("test.TestMapperBuilder")
            .get()
            .getCharContent(false)
            .toString();
    org.assertj.core.api.Assertions.assertThat(source)
        .contains("\n" + indent + "public TestMapperBuilder(CqlSession session) {");
  }
}
