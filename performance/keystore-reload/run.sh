#!/usr/bin/env bash
set -euo pipefail
# Arguments: driver target/classes, dependency classpath file, entry count, output directory.
classes=$(realpath "$1")
dependencies=$(cat "$2")
entries=$3
output=$(realpath -m "$4")
root=$(git rev-parse --show-toplevel)
mkdir -p "$output/classes"
cat > "$output/logback.xml" <<'XML'
<configuration><root level="OFF"/></configuration>
XML
"${JAVA_HOME:?Set JAVA_HOME to JDK 17}/bin/javac" -proc:none \
  -cp "$classes:$dependencies" -d "$output/classes" \
  "$root/core/src/test/java/com/datastax/oss/driver/internal/core/ssl/KeystoreReloadBenchmark.java"
"$JAVA_HOME/bin/java" -Xms256m -Xmx256m \
  -Dlogback.configurationFile="$output/logback.xml" \
  -cp "$output/classes:$classes:$dependencies" \
  com.datastax.oss.driver.internal.core.ssl.KeystoreReloadBenchmark \
  "$root/core/src/test/resources/ReloadingKeyManagerFactoryTest/certs/client.truststore" "$entries"
