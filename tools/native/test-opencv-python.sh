#!/usr/bin/env bash
set -euo pipefail

: "${RUNTIME_JAVA_HOME:?set the Spark runtime JDK}"
log=$(mktemp)
trap 'rm -f "$log"' EXIT
sbt core/codegen opencv/codegen \
  'show core/Compile/packageBin' 'show opencv/Compile/packageBin' \
  'export opencv/Compile/externalDependencyClasspath' |
  sed 's/\x1B\[[0-9;]*[a-zA-Z]//g' | tee "$log"

core=$(sed -nE 's/^\[info\] (.*\/synapseml-core_[^/]+\.jar)$/\1/p' "$log")
opencv=$(sed -nE 's/^\[info\] (.*\/synapseml-opencv_[^/]+\.jar)$/\1/p' "$log")
# PySpark supplies its own Spark jars. Use the OpenCV and JSON versions resolved by sbt.
classpath=$(grep '^/.*\.jar:/' "$log" | tr ':' '\n')
native=$(grep -E '/opencv-[^/]+\.jar$' <<< "$classpath")
spray=$(grep -E '/spray-json_[^/]+\.jar$' <<< "$classpath")
for jar in "$core" "$opencv" "$native" "$spray"; do
  test -s "$jar" || { echo "Expected one nonempty jar: $jar" >&2; exit 1; }
done

export JAVA_HOME="$RUNTIME_JAVA_HOME"
export PYTHONPATH="${core%/*}/generated/src/python:${opencv%/*}/generated/src/python"
export PYSPARK_SUBMIT_ARGS="--jars $core,$opencv,$native,$spray pyspark-shell"
export SYNAPSEML_CONSUMER_JAR="$opencv"
python -m pytest -q opencv/src/test/python/synapsemltest/opencv/test_image_conversion.py
