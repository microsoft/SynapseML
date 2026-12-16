#!/usr/bin/env bash
# Builds lib_lightgbm and lib_lightgbm_swig inside a manylinux_2_28 container.
# Run through build-linux.sh; see README.md in this directory.
set -euo pipefail

: "${LIGHTGBM_COMMIT:?}"
: "${SWIG_VERSION:?}"
: "${SWIG_SHA256:?}"
: "${IMAGE:?}"
OUT_DIR=/out
EXPECTED_EXPORTS=/expected-exports.txt
TOOLCHAIN_PACKAGES="gcc-toolset-12-gcc-c++ gcc-toolset-12-binutils java-1.8.0-openjdk-devel pcre-devel"

# Match the toolchain of the lightgbmlib x86_64 natives: GCC 12, SWIG 4.0.2, JDK 8 headers.
# Mirrors only carry current package releases, so the exported-ABI check below guards compatibility
# and BUILD_INFO records the exact packages used.
# shellcheck disable=SC2086
dnf install -y -q --setopt=install_weak_deps=False ${TOOLCHAIN_PACKAGES} >/dev/null
set +u
# shellcheck disable=SC1091
source /opt/rh/gcc-toolset-12/enable
set -u
export JAVA_HOME=/usr/lib/jvm/java-1.8.0-openjdk

cd /tmp
curl -fsSL -o swig.tar.gz \
  "https://sourceforge.net/projects/swig/files/swig/swig-${SWIG_VERSION}/swig-${SWIG_VERSION}.tar.gz/download"
echo "${SWIG_SHA256}  swig.tar.gz" | sha256sum -c -
# GNU tar fails with EINVAL under some QEMU user-mode emulators; Python's tarfile works everywhere.
python3 -c 'import tarfile; tarfile.open("swig.tar.gz").extractall()'
(cd "swig-${SWIG_VERSION}" && ./configure -q --prefix=/opt/swig && make -s -j"$(nproc)" && make -s install) >/dev/null

git clone -q https://github.com/microsoft/LightGBM.git /src
cd /src
git checkout -q "${LIGHTGBM_COMMIT}"
git submodule update -q --init --recursive

mkdir build
cd build
# CMake 4 rejects the old minimum version declared by this LightGBM revision.
# Skipping the build RPATH keeps build-tree search paths out of the shipped libraries.
cmake -DUSE_SWIG=ON -DSWIG_EXECUTABLE=/opt/swig/bin/swig -DCMAKE_POLICY_VERSION_MINIMUM=3.5 \
  -DCMAKE_SKIP_BUILD_RPATH=ON .. >/dev/null
make -j"$(nproc)" _lightgbm _lightgbm_swig >/dev/null

cd /src
objdump -T lib_lightgbm.so > objdump.log
objdump -T lib_lightgbm_swig.so >> objdump.log
python3 helpers/check_dynamic_dependencies.py objdump.log

if readelf -d lib_lightgbm.so lib_lightgbm_swig.so | grep -E '\((RPATH|RUNPATH)\)'; then
  echo "Native libraries must not embed library search paths." >&2
  exit 1
fi

# The lightgbmlib Java classes bind to these exact exports, so any difference breaks the JNI contract.
{
  nm -D --defined-only lib_lightgbm.so | awk '{print $NF}' | grep '^LGBM_'
  nm -D --defined-only lib_lightgbm_swig.so | awk '{print $NF}' | grep '^Java_'
} | LC_ALL=C sort -u > exports.txt
if ! diff -u "${EXPECTED_EXPORTS}" exports.txt; then
  echo "Exported symbols differ from lightgbmlib; see the diff above." >&2
  exit 1
fi

strip --strip-unneeded lib_lightgbm.so lib_lightgbm_swig.so
cp lib_lightgbm.so lib_lightgbm_swig.so "${OUT_DIR}/"
(cd "${OUT_DIR}" && sha256sum lib_lightgbm.so lib_lightgbm_swig.so > SHA256SUMS)
# The generated JNI declarations let callers verify compatibility with the published lightgbmlib classes.
find /src/build -name lightgbmlibJNI.java -exec cp {} "${OUT_DIR}/" \;
{
  echo "image=${IMAGE}"
  echo "lightgbm_commit=${LIGHTGBM_COMMIT}"
  echo "swig_version=${SWIG_VERSION}"
  echo "compiler=$(g++ --version | head -1)"
  echo "glibc=$(ldd --version | head -1)"
  echo "machine=$(uname -m)"
  # shellcheck disable=SC2086
  rpm -q ${TOOLCHAIN_PACKAGES} | sed 's/^/package=/'
} > "${OUT_DIR}/BUILD_INFO"
