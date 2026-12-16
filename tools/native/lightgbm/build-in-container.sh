#!/usr/bin/env bash
# Builds lib_lightgbm and lib_lightgbm_swig inside a manylinux_2_28 container.
# Run through build-linux.sh; see README.md in this directory.
set -euo pipefail

: "${LIGHTGBM_COMMIT:?}"
: "${SWIG_VERSION:?}"
: "${SWIG_SHA256:?}"
OUT_DIR=/out

# Match the toolchain of the lightgbmlib x86_64 natives: GCC 12, SWIG 4.0.2, JDK 8 headers.
dnf install -y -q gcc-toolset-12-gcc-c++ java-1.8.0-openjdk-devel pcre-devel >/dev/null
set +u
# shellcheck disable=SC1091
source /opt/rh/gcc-toolset-12/enable
set -u
export JAVA_HOME=/usr/lib/jvm/java-1.8.0-openjdk

cd /tmp
curl -fsSL -o swig.tar.gz \
  "https://sourceforge.net/projects/swig/files/swig/swig-${SWIG_VERSION}/swig-${SWIG_VERSION}.tar.gz/download"
echo "${SWIG_SHA256}  swig.tar.gz" | sha256sum -c -
tar -xzf swig.tar.gz
(cd "swig-${SWIG_VERSION}" && ./configure -q --prefix=/opt/swig && make -s -j"$(nproc)" && make -s install) >/dev/null

git clone -q https://github.com/microsoft/LightGBM.git /src
cd /src
git checkout -q "${LIGHTGBM_COMMIT}"
git submodule update -q --init --recursive

mkdir build
cd build
# CMake 4 rejects the old minimum version declared by this LightGBM revision.
cmake -DUSE_SWIG=ON -DSWIG_EXECUTABLE=/opt/swig/bin/swig -DCMAKE_POLICY_VERSION_MINIMUM=3.5 .. >/dev/null
make -j"$(nproc)" _lightgbm _lightgbm_swig >/dev/null

cd /src
objdump -T lib_lightgbm.so > objdump.log
objdump -T lib_lightgbm_swig.so >> objdump.log
python3 helpers/check_dynamic_dependencies.py objdump.log

strip --strip-unneeded lib_lightgbm.so lib_lightgbm_swig.so
cp lib_lightgbm.so lib_lightgbm_swig.so "${OUT_DIR}/"
# The generated JNI declarations let callers verify compatibility with the published lightgbmlib classes.
find /src/build -name lightgbmlibJNI.java -exec cp {} "${OUT_DIR}/" \;
{
  echo "lightgbm_commit=${LIGHTGBM_COMMIT}"
  echo "swig_version=${SWIG_VERSION}"
  echo "compiler=$(g++ --version | head -1)"
  echo "glibc=$(ldd --version | head -1)"
  echo "machine=$(uname -m)"
} > "${OUT_DIR}/BUILD_INFO"
