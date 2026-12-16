#!/usr/bin/env bash
# Run after the bundled jar check, without cleaning the build between packages.
set -euo pipefail

bundle="${SYNAPSEML_LIGHTGBM_ARM64_NATIVES_DIR:?verified native bundle required}"
scratch="$(mktemp -d)"
cleanup() {
  rm -f "$scratch"/{lib_lightgbm.so,lib_lightgbm_swig.so,SHA256SUMS,build.log,unbundled.jar,entries}
  rmdir "$scratch"
}
trap cleanup EXIT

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
export UNBUNDLED_JAR="$scratch/unbundled.jar"
sbt 'set lightgbm / Compile / packageBin / artifactPath := file(sys.env("UNBUNDLED_JAR"))' \
  'lightgbm/Compile/packageBin'
jar tf "$UNBUNDLED_JAR" > "$scratch/entries"
grep -Fx 'com/microsoft/azure/synapse/ml/lightgbm/LightGBMRegressor.class' "$scratch/entries"
if grep -E '^com/microsoft/ml/lightgbm/linux/aarch64/.*\.so$' "$scratch/entries"; then
  echo "The unbundled jar retained ARM64 libraries from the previous build" >&2
  exit 1
fi
