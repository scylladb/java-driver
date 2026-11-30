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
package com.datastax.oss.driver.internal.core.ssl;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.datastax.oss.driver.api.core.config.DefaultDriverOption;
import com.datastax.oss.driver.api.core.config.DriverConfig;
import com.datastax.oss.driver.api.core.config.DriverExecutionProfile;
import com.datastax.oss.driver.api.core.context.DriverContext;
import com.datastax.oss.driver.internal.core.metadata.DefaultEndPoint;
import java.io.InputStream;
import java.io.OutputStream;
import java.lang.reflect.Field;
import java.net.InetSocketAddress;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyStore;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicReference;
import javax.net.ssl.X509ExtendedKeyManager;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

public class ReloadingKeyManagerFactoryPasswordTest {
  @Rule public TemporaryFolder temporaryFolder = new TemporaryFolder();

  @Test
  public void should_initialize_without_keystore_password() throws Exception {
    Path path = temporaryFolder.newFile().toPath();
    writeCertificateStore(path, "first", "changeit");
    try (ReloadingKeyManagerFactory factory =
        ReloadingKeyManagerFactory.create(path, null, Optional.empty())) {
      assertThat(factory.getKeyManagers()).hasSize(1);
    }
  }

  @Test
  public void should_reload_without_keystore_password() throws Exception {
    Path path = temporaryFolder.newFile().toPath();
    writeCertificateStore(path, "first", "changeit");
    try (ReloadingKeyManagerFactory factory =
        ReloadingKeyManagerFactory.create(path, null, Optional.empty())) {
      X509ExtendedKeyManager manager = (X509ExtendedKeyManager) factory.getKeyManagers()[0];
      Field delegateField = manager.getClass().getDeclaredField("delegate");
      delegateField.setAccessible(true);
      AtomicReference<?> delegate = (AtomicReference<?>) delegateField.get(manager);
      Object original = delegate.get();

      writeCertificateStore(path, "second", "changeit");
      factory.reload();
      assertThat(delegate.get()).isNotSameAs(original);

      Object reloaded = delegate.get();
      factory.reload();
      assertThat(delegate.get()).isSameAs(reloaded);
    }
  }

  @Test
  public void should_initialize_with_explicit_empty_password() throws Exception {
    Path path = temporaryFolder.newFile().toPath();
    writeCertificateStore(path, "first", "");
    try (ReloadingKeyManagerFactory factory =
        ReloadingKeyManagerFactory.create(path, "", Optional.empty())) {
      assertThat(factory.getKeyManagers()).hasSize(1);
    }
  }

  @Test
  public void should_initialize_default_ssl_factory_with_omitted_store_passwords()
      throws Exception {
    Path path = temporaryFolder.newFile().toPath();
    writeCertificateStore(path, "first", "changeit");
    DriverContext context = mock(DriverContext.class);
    DriverConfig config = mock(DriverConfig.class);
    DriverExecutionProfile profile = mock(DriverExecutionProfile.class);
    when(context.getConfig()).thenReturn(config);
    when(config.getDefaultProfile()).thenReturn(profile);
    when(profile.isDefined(DefaultDriverOption.SSL_KEYSTORE_PATH)).thenReturn(true);
    when(profile.isDefined(DefaultDriverOption.SSL_TRUSTSTORE_PATH)).thenReturn(true);
    when(profile.getString(DefaultDriverOption.SSL_KEYSTORE_PATH)).thenReturn(path.toString());
    when(profile.getString(DefaultDriverOption.SSL_TRUSTSTORE_PATH)).thenReturn(path.toString());
    try (DefaultSslEngineFactory factory = new DefaultSslEngineFactory(context)) {
      assertThat(
              factory.newSslEngine(
                  new DefaultEndPoint(InetSocketAddress.createUnresolved("localhost", 9042))))
          .isNotNull();
    }
  }

  private static void writeCertificateStore(Path path, String alias, String password)
      throws Exception {
    KeyStore source = KeyStore.getInstance("JKS");
    try (InputStream input =
        Files.newInputStream(ReloadingKeyManagerFactoryTest.CLIENT_TRUSTSTORE_PATH)) {
      source.load(input, ReloadingKeyManagerFactoryTest.CERTSTORE_PASSWORD.toCharArray());
    }
    KeyStore store = KeyStore.getInstance("JKS");
    store.load(null, null);
    store.setCertificateEntry(alias, source.getCertificate(source.aliases().nextElement()));
    try (OutputStream output = Files.newOutputStream(path)) {
      store.store(output, password.toCharArray());
    }
  }
}
