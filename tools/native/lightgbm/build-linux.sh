#!/usr/bin/env bash
# Builds Linux LightGBM natives that match the lightgbmlib dependency.
# Usage: build-linux.sh <aarch64|x86_64> <output-dir>
set -euo pipefail

ARCH="${1:?architecture (aarch64 or x86_64) required}"
OUT_DIR="${2:?output directory required}"
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

# lightgbmlib 3.3.510 was built from this LightGBM commit: the C API and SWIG
# bindings are identical from here through v4.0.0, and SynapseML adopted 3.3.510
# on 2023-06-20.
LIGHTGBM_COMMIT=0957ab72f7e46649dc0e48daf15d1c2a9381c6a3
SWIG_VERSION=4.0.2
SWIG_SHA256=d53be9730d8d58a16bf0cbd1f8ac0c0c3e1090573168bfa151b01eb47fa906fc

case "${ARCH}" in
  aarch64)
    PLATFORM=linux/arm64
    IMAGE=quay.io/pypa/manylinux_2_28_aarch64@sha256:daedec8eee37001857cff8e048a301ccb6b70ac8e3c7200b6c431a8748028e96
    ;;
  x86_64)
    PLATFORM=linux/amd64
    IMAGE=quay.io/pypa/manylinux_2_28_x86_64@sha256:a68affc83eb85ea2d53c3ae9a72166148da53633b0a0e78b09b4ada08d958f5e
    ;;
  *)
    echo "Unsupported architecture: ${ARCH}" >&2
    exit 2
    ;;
esac

mkdir -p "${OUT_DIR}"
OUT_DIR="$(cd "${OUT_DIR}" && pwd)"

docker run --rm --platform "${PLATFORM}" \
  -e LIGHTGBM_COMMIT="${LIGHTGBM_COMMIT}" \
  -e SWIG_VERSION="${SWIG_VERSION}" \
  -e SWIG_SHA256="${SWIG_SHA256}" \
  -e IMAGE="${IMAGE}" \
  -v "${SCRIPT_DIR}/build-in-container.sh:/build.sh:ro" \
  -v "${SCRIPT_DIR}/lightgbmlib-3.3.510-exports.txt:/expected-exports.txt:ro" \
  -v "${OUT_DIR}:/out" \
  "${IMAGE}" bash /build.sh

cat "${OUT_DIR}/BUILD_INFO" "${OUT_DIR}/SHA256SUMS"
