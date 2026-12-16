#!/usr/bin/env bash
# Run after the bundled jar check with the same SBT output directory.
set -euo pipefail

bundle="${SYNAPSEML_LIGHTGBM_ARM64_NATIVES_DIR:?verified native bundle required}"
if [[ $# != 1 || $1 != lightgbm/target/scala-*/synapseml-lightgbm_*.jar ]]; then
  echo "Expected one bundled synapseml-lightgbm jar from lightgbm/package" >&2
  exit 2
fi
export BUNDLED_JAR="$PWD/$1"
output="$(dirname "$BUNDLED_JAR")"
resources=com/microsoft/ml/lightgbm/linux/aarch64
scratch="$(mktemp -d)"
cleanup() {
  rm -f "$scratch"/{lib_lightgbm.so,lib_lightgbm_swig.so,SHA256SUMS,build.log,entries}
  rmdir "$scratch"
}
trap cleanup EXIT

jar tf "$BUNDLED_JAR" > "$scratch/entries"
for lib in lib_lightgbm.so lib_lightgbm_swig.so; do
  grep -Fx "$resources/$lib" "$scratch/entries"
  test -s "$output/resource_managed/main/$resources/$lib"
  test -s "$output/classes/$resources/$lib"
done

expect_rejection() {
  if sbt 'lightgbm/Compile/managedResources' >"$scratch/build.log" 2>&1; then
    echo "Packaging accepted invalid input: $1" >&2
    exit 1
  fi
  if ! grep -F -- "$1" "$scratch/build.log"; then
    tail -40 "$scratch/build.log" >&2
    exit 1
  fi
}

export SYNAPSEML_REQUIRE_LIGHTGBM_ARM64_NATIVES=true
unset SYNAPSEML_LIGHTGBM_ARM64_NATIVES_DIR
expect_rejection 'requires SYNAPSEML_LIGHTGBM_ARM64_NATIVES_DIR'

cp "$bundle"/{lib_lightgbm.so,lib_lightgbm_swig.so,SHA256SUMS} "$scratch/"
printf 'corrupt' >> "$scratch/lib_lightgbm_swig.so"
export SYNAPSEML_LIGHTGBM_ARM64_NATIVES_DIR="$scratch"
expect_rejection "SHA-256 mismatch for $scratch/lib_lightgbm_swig.so"

unset SYNAPSEML_LIGHTGBM_ARM64_NATIVES_DIR SYNAPSEML_REQUIRE_LIGHTGBM_ARM64_NATIVES
# Snapshot names can change between SBT invocations. Exercise replacement of the original jar.
sbt 'set lightgbm / Compile / packageBin / artifactPath := file(sys.env("BUNDLED_JAR"))' \
  'lightgbm/Compile/packageBin'
jar tf "$BUNDLED_JAR" > "$scratch/entries"
grep -Fx 'com/microsoft/azure/synapse/ml/lightgbm/LightGBMRegressor.class' "$scratch/entries"
if grep -E '^com/microsoft/ml/lightgbm/linux/aarch64/.*\.so$' "$scratch/entries"; then
  echo "The unbundled jar retained ARM64 libraries from the previous build" >&2
  exit 1
fi
for root in resource_managed/main classes; do
  for lib in lib_lightgbm.so lib_lightgbm_swig.so; do
    if [[ -e "$output/$root/$resources/$lib" ]]; then
      echo "The unbundled build retained $root/$resources/$lib" >&2
      exit 1
    fi
  done
done
