#!/usr/bin/env bash
# Builds a Linux Vowpal Wabbit JNI shared library (libvw_jni.so) that matches
# the com.github.vowpalwabbit:vw-jni:9.3.0 dependency for java.library.path.
# Usage: build-linux.sh <aarch64|x86_64> <output-dir>
set -euo pipefail

ARCH="${1:?architecture (aarch64 or x86_64) required}"
OUT_DIR="${2:?output directory required}"
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

# Upstream VowpalWabbit/vowpal_wabbit tag 9.3.0 ("chore: update version to 9.3.0 (#4105)").
VW_VERSION=9.3.0
VW_COMMIT=36e2335b5234562c1d3c9f71fc6c2936840c45b0
# Official vw-jni:9.3.0 links FlatBuffers 1.12.0 (-DBUILD_FLATBUFFERS=On).
FLATBUFFERS_VERSION=1.12.0
FLATBUFFERS_SHA256=62f2223fb9181d1d6338451375628975775f7522185266cd5296571ac152bc45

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

to_docker_host_path() {
  if command -v cygpath >/dev/null 2>&1; then
    cygpath -m "$1"
  else
    printf '%s\n' "$1"
  fi
}

HOST_SCRIPT_DIR="$(to_docker_host_path "${SCRIPT_DIR}")"
HOST_OUT_DIR="$(to_docker_host_path "${OUT_DIR}")"

MSYS_NO_PATHCONV=1 docker run --rm --platform "${PLATFORM}" \
  -e VW_VERSION="${VW_VERSION}" \
  -e VW_COMMIT="${VW_COMMIT}" \
  -e FLATBUFFERS_VERSION="${FLATBUFFERS_VERSION}" \
  -e FLATBUFFERS_SHA256="${FLATBUFFERS_SHA256}" \
  -e IMAGE="${IMAGE}" \
  -v "${HOST_SCRIPT_DIR}/build-in-container.sh:/build.sh:ro" \
  -v "${HOST_SCRIPT_DIR}/vw-jni-9.3.0-exports.txt:/expected-exports.txt:ro" \
  -v "${HOST_OUT_DIR}:/out" \
  "${IMAGE}" bash /build.sh

cat "${OUT_DIR}/BUILD_INFO" "${OUT_DIR}/SHA256SUMS"
