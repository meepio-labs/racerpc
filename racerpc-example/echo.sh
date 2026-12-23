#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
example=racerpc-example/target
case "${1:-}" in
  build)
    mvn -pl racerpc-example -am package -DskipTests \
      org.apache.maven.plugins:maven-dependency-plugin:3.7.0:build-classpath \
      -DincludeScope=runtime -Dmdep.outputFile=target/echo-classpath.txt
    ;;
  provider|client)
    if [[ ! -s "$example/echo-classpath.txt" ]]; then
      echo "Run bash racerpc-example/echo.sh build first." >&2
      exit 1
    fi
    java_bin=java
    if [[ -n "${JAVA_HOME:-}" ]]; then java_bin="$JAVA_HOME/bin/java"; fi
    exec "$java_bin" -Drpc.transport.port=18888 -Drpc.registry.type=static -Drpc.serialize.type=PROTOBUF \
      -cp "$example/classes:$(cat "$example/echo-classpath.txt")" \
      com.meepio.middleware.rpc.example.quickstart.EchoDemo "$1"
    ;;
  *) echo "Usage: bash racerpc-example/echo.sh {build|provider|client}" >&2; exit 2 ;;
esac
