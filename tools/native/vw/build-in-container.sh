#!/usr/bin/env bash
# Builds libvw_jni.so for Vowpal Wabbit 9.3.0 inside a manylinux_2_28 container.
# Run through build-linux.sh; see README.md in this directory.
set -euo pipefail

: "${VW_VERSION:?}"
: "${VW_COMMIT:?}"
: "${FLATBUFFERS_VERSION:?}"
: "${FLATBUFFERS_SHA256:?}"
: "${IMAGE:?}"

OUT_DIR=/out
WORK_DIR=/work
EXPECTED_EXPORTS=/expected-exports.txt
TOOLCHAIN_PACKAGES="gcc-toolset-12-gcc-c++ gcc-toolset-12-binutils java-1.8.0-openjdk-devel"

# Match the manylinux_2_28 GCC 12 + JDK 8 JNI header toolchain used by SynapseML's
# LightGBM native builder. Mirrors only carry current package releases, so the ABI
# and exported-symbol gates below guard compatibility and BUILD_INFO records exact RPMs.
# shellcheck disable=SC2086
dnf install -y -q --setopt=install_weak_deps=False ${TOOLCHAIN_PACKAGES} >/dev/null
set +u
# shellcheck disable=SC1091
source /opt/rh/gcc-toolset-12/enable
set -u
export JAVA_HOME=/usr/lib/jvm/java-1.8.0-openjdk

mkdir -p "${WORK_DIR}"
cd "${WORK_DIR}"

# Build pinned FlatBuffers 1.12.0 (headers + flatc) matching official vw-jni:9.3.0.
curl -fsSL -o flatbuffers.tar.gz \
  "https://github.com/google/flatbuffers/archive/refs/tags/v${FLATBUFFERS_VERSION}.tar.gz"
echo "${FLATBUFFERS_SHA256}  flatbuffers.tar.gz" | sha256sum -c -
# GNU tar can fail with EINVAL under QEMU user-mode emulation; Python's tarfile works everywhere.
python3 - <<'PY'
import sys, tarfile
with tarfile.open("flatbuffers.tar.gz") as tf:
    if sys.version_info >= (3, 12):
        tf.extractall(filter="data")
    else:
        tf.extractall()
PY
mkdir -p "flatbuffers-${FLATBUFFERS_VERSION}/build"
cd "flatbuffers-${FLATBUFFERS_VERSION}/build"
cmake .. \
  -DCMAKE_BUILD_TYPE=Release \
  -DCMAKE_POLICY_VERSION_MINIMUM=3.5 \
  -DCMAKE_INSTALL_PREFIX=/opt/flatbuffers \
  -DFLATBUFFERS_BUILD_TESTS=OFF \
  -DFLATBUFFERS_BUILD_FLATHASH=OFF \
  -DFLATBUFFERS_BUILD_FLATLIB=OFF \
  -DFLATBUFFERS_INSTALL=ON >/dev/null
make -j"$(nproc)" install >/dev/null

# Fetch Vowpal Wabbit at the exact 9.3.0 commit and initialize only the vendored submodules
# required for vw_jni (avoiding large unused submodules such as vcpkg and eigen).
mkdir -p "${WORK_DIR}/src"
cd "${WORK_DIR}/src"
git init -q
git remote add origin https://github.com/VowpalWabbit/vowpal_wabbit.git
git fetch -q --depth 1 origin "${VW_COMMIT}"
git checkout -q --detach FETCH_HEAD
test "$(git rev-parse HEAD)" = "${VW_COMMIT}"
git submodule update -q --init --depth 1 \
  ext_libs/rapidjson \
  ext_libs/spdlog \
  ext_libs/fmt \
  ext_libs/boost_math \
  ext_libs/zlib

# Remove the POST_BUILD `mvn -B verify` custom command from java/CMakeLists.txt so
# building vw_jni does not download Maven plugins or build vw_cli_bin inside the
# isolated native container while keeping JNI header generation intact.
python3 - <<'PY'
from pathlib import Path
import re

cmake_path = Path("java/CMakeLists.txt")
text = cmake_path.read_text(encoding="utf-8")
pattern = re.compile(
    r'  add_custom_command\(TARGET vw_jni POST_BUILD\s*'
    r'COMMAND cp \$<TARGET_FILE:vw_jni> target/bin/natives/linux_64\s*'
    r'COMMAND echo \$<TARGET_FILE:vw_cli_bin>.*?'
    r'COMMENT "Copying shared libary dependencies to output directory"\)',
    re.DOTALL,
)
updated, count = pattern.subn("  # Maven POST_BUILD verification skipped for standalone native build.", text)
if count != 1:
    raise SystemExit(f"Expected 1 mvn POST_BUILD block in java/CMakeLists.txt, found {count}")
cmake_path.write_text(updated, encoding="utf-8")
PY

# GCC 12 on AArch64 crashes in vect_transform_reduction for this source file.
if [[ "$(uname -m)" == aarch64 ]]; then
  printf '\nset_property(SOURCE src/reductions/oja_newton.cc APPEND PROPERTY COMPILE_OPTIONS -fno-tree-loop-vectorize)\n' \
    >> vowpalwabbit/core/CMakeLists.txt
fi

mkdir -p "${WORK_DIR}/src/build"
cd "${WORK_DIR}/src/build"

# Mirror VW 9.3.0's .scripts/linux/build-static-java.sh:
# statically link libgcc, libstdc++, and vendored zlib/fmt/spdlog while hiding
# non-JNI symbols (-Wl,--exclude-libs,ALL) and marking stack non-executable
# (-Wl,-z,noexecstack) for Azure Linux 4 (glibc 2.41+).
LDFLAGS="-Wl,--exclude-libs,ALL -static-libgcc -static-libstdc++ -Wl,-z,noexecstack" \
  cmake .. \
    -DCMAKE_BUILD_TYPE=Release \
    -DCMAKE_POLICY_VERSION_MINIMUM=3.5 \
    -DCMAKE_PREFIX_PATH=/opt/flatbuffers \
    -DCMAKE_SKIP_RPATH=ON \
    -DCMAKE_SKIP_BUILD_RPATH=ON \
    -DWARNINGS=OFF \
    -DBUILD_JAVA=ON \
    -DBUILD_DOCS=OFF \
    -DBUILD_FLATBUFFERS=ON \
    -DBUILD_PYTHON=OFF \
    -DSTATIC_LINK_VW_JAVA=ON \
    -DBUILD_TESTING=OFF \
    -DVW_ZLIB_SYS_DEP=OFF \
    -DBUILD_SHARED_LIBS=OFF >/dev/null

make -j"$(nproc)" vw_jni >/dev/null

LIB_PATH="${WORK_DIR}/src/build/java/libvw_jni.so"
if [ ! -f "${LIB_PATH}" ]; then
  echo "Expected built library at ${LIB_PATH}, but it was not found." >&2
  exit 1
fi

# Verify ELF machine architecture, DT_NEEDED allowlist, glibc <= 2.28 ceiling,
# absence of RPATH/RUNPATH, and non-executable GNU_STACK (RW).
python3 - "${LIB_PATH}" "$(uname -m)" <<'PY'
import re
import subprocess
import sys

lib_path, machine = sys.argv[1], sys.argv[2]

def run(*cmd):
    return subprocess.check_output(cmd, text=True)

header = run("readelf", "-h", lib_path)
expected_machine = {
    "aarch64": "AArch64",
    "x86_64": "Advanced Micro Devices X86-64",
}.get(machine)
if not expected_machine or expected_machine not in header:
    raise SystemExit(f"Unexpected ELF machine for {machine}:\n{header}")

dynamic = run("readelf", "-d", lib_path)
if re.search(r"\((RPATH|RUNPATH)\)", dynamic):
    raise SystemExit(f"Native library must not embed RPATH/RUNPATH:\n{dynamic}")

needed = re.findall(r"\(NEEDED\)\s+Shared library:\s+\[([^\]]+)\]", dynamic)
allowed_needed = {
    "libc.so.6",
    "libm.so.6",
    "libdl.so.2",
    "libpthread.so.0",
    "librt.so.1",
    "ld-linux-aarch64.so.1",
    "ld-linux-x86-64.so.2",
}
unexpected = [lib for lib in needed if lib not in allowed_needed]
if unexpected:
    raise SystemExit(f"Unexpected DT_NEEDED dependencies: {unexpected} (all: {needed})")

phdrs = run("readelf", "-lW", lib_path)
stack_lines = [line for line in phdrs.splitlines() if "GNU_STACK" in line]
if not stack_lines or not all(re.search(r"\bRW\b", line) and not re.search(r"\bRWE\b", line) for line in stack_lines):
    raise SystemExit(f"GNU_STACK must be non-executable (RW):\n{stack_lines}")

vers = run("readelf", "-V", lib_path)
bad_symvers = sorted(set(re.findall(r"\b(?:GLIBCXX|CXXABI)_[0-9.]+\b", vers)))
if bad_symvers:
    raise SystemExit(f"Dynamic C++ runtime symbol versions found (expected static libstdc++): {bad_symvers}")

glibc_vers = sorted(set(re.findall(r"\bGLIBC_([0-9]+(?:\.[0-9]+)*)\b", vers)))
for v in glibc_vers:
    parts = tuple(int(p) for p in v.split("."))
    if parts > (2, 28):
        raise SystemExit(f"GLIBC_{v} exceeds manylinux_2_28 ceiling (2.28): all={glibc_vers}")

print(f"ABI gate passed: machine={machine}, needed={needed}, max_glibc={max(glibc_vers, key=lambda x: tuple(int(p) for p in x.split('.')))}, gnu_stack=RW")
PY

# Verify exact Java_* JNI export parity with Maven Central com.github.vowpalwabbit:vw-jni:9.3.0.
nm -D --defined-only "${LIB_PATH}" | awk '{print $NF}' | grep '^Java_' | LC_ALL=C sort -u > "${WORK_DIR}/exports.txt"
if ! diff -u "${EXPECTED_EXPORTS}" "${WORK_DIR}/exports.txt"; then
  echo "Exported Java_* JNI symbols differ from vw-jni:${VW_VERSION}; see diff above." >&2
  exit 1
fi

strip --strip-unneeded "${LIB_PATH}"
cp "${LIB_PATH}" "${OUT_DIR}/libvw_jni.so"
(cd "${OUT_DIR}" && sha256sum libvw_jni.so > SHA256SUMS)

{
  echo "image=${IMAGE}"
  echo "vw_version=${VW_VERSION}"
  echo "vw_commit=${VW_COMMIT}"
  echo "flatbuffers_version=${FLATBUFFERS_VERSION}"
  echo "flatbuffers_sha256=${FLATBUFFERS_SHA256}"
  echo "compiler=$(g++ --version | head -1)"
  echo "glibc=$(ldd --version | head -1)"
  echo "machine=$(uname -m)"
  # shellcheck disable=SC2086
  rpm -q ${TOOLCHAIN_PACKAGES} | sed 's/^/package=/'
} > "${OUT_DIR}/BUILD_INFO"
