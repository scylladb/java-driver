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

import java.io.InputStream;
import java.io.OutputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.security.KeyStore;
import java.security.cert.Certificate;
import java.util.Optional;

/** Standalone timing harness for the production unchanged-keystore reload operation. */
public class KeystoreReloadBenchmark {
  public static void main(String[] args) throws Exception {
    Path sourcePath = Paths.get(args[0]);
    int entries = Integer.parseInt(args[1]);
    KeyStore source = KeyStore.getInstance("JKS");
    try (InputStream input = Files.newInputStream(sourcePath)) {
      source.load(input, "changeit".toCharArray());
    }
    Certificate certificate = source.getCertificate(source.aliases().nextElement());
    KeyStore store = KeyStore.getInstance("JKS");
    store.load(null, null);
    for (int i = 0; i < entries; i++) {
      store.setCertificateEntry("certificate-" + i, certificate);
    }
    Path path = Files.createTempFile("keystore-reload-benchmark", ".jks");
    try {
      try (OutputStream output = Files.newOutputStream(path)) {
        store.store(output, "changeit".toCharArray());
      }
      try (ReloadingKeyManagerFactory factory =
          ReloadingKeyManagerFactory.create(path, "changeit", Optional.empty())) {
        measure(factory, 1_000_000_000L);
        for (int sample = 0; sample < 5; sample++) {
          long[] result = measure(factory, 500_000_000L);
          System.out.printf(
              "entries=%d bytes=%d sample=%d operations=%d ns_per_check=%.1f%n",
              entries, Files.size(path), sample, result[0], (double) result[1] / result[0]);
        }
      }
    } finally {
      Files.deleteIfExists(path);
    }
  }

  private static long[] measure(ReloadingKeyManagerFactory factory, long duration) {
    long start = System.nanoTime();
    long operations = 0;
    long elapsed;
    do {
      factory.reload();
      operations++;
      elapsed = System.nanoTime() - start;
    } while (elapsed < duration);
    return new long[] {operations, elapsed};
  }
}
