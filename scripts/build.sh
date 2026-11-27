#!/usr/bin/env bash
# Zero-dependency build (JDK 17+): compiles main + tests with javac, no Maven needed.
set -euo pipefail
cd "$(dirname "$0")/.."
JAVAC="${JAVAC:-javac}"; command -v javac >/dev/null || JAVAC="java -m jdk.compiler/com.sun.tools.javac.Main"
rm -rf out out-test; mkdir -p out out-test
$JAVAC -d out $(find src/main -name '*.java')
$JAVAC -cp out -d out-test $(find src/test -name '*.java')
echo "built -> out/ out-test/"
