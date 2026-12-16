# Linux LightGBM Native Libraries

This directory contains reproducible Docker build scripts for the Linux native
shared libraries (`lib_lightgbm.so` and `lib_lightgbm_swig.so`) bundled with
`synapseml-lightgbm`.

## Why these exist

The Maven dependency `com.microsoft.ml.lightgbm:lightgbmlib:3.3.510` ships only
`x86_64` native libraries under `com/microsoft/ml/lightgbm/{linux,windows,osx}/x86_64/`.

At runtime, `LightGBMUtils.initializeNativeLibrary()` loads `_lightgbm` and
`_lightgbm_swig` through `NativeLoader("/com/microsoft/ml/lightgbm", "LightGBM")`.
On Linux ARM64 (`aarch64`), `NativeLoader` looks for resources under
`com/microsoft/ml/lightgbm/linux/aarch64/`. Bundling the ARM64 shared libraries
at that resource path inside the `synapseml-lightgbm` jar allows LightGBM to
work out of the box on Linux ARM64 without modifying `lightgbmlib`.

## Provenance and compatibility

The build matches the ABI, JNI surface, and toolchain of `lightgbmlib` 3.3.510:

- **LightGBM source commit**: `0957ab72f7e46649dc0e48daf15d1c2a9381c6a3`
  (`0957ab72`). Its C API and SWIG bindings match `lightgbmlib` 3.3.510
  (unchanged through v4.0.0; SynapseML adopted 3.3.510 on 2023-06-20).
- **SWIG**: `4.0.2`, built from source after verifying SHA-256
  `d53be9730d8d58a16bf0cbd1f8ac0c0c3e1090573168bfa151b01eb47fa906fc`.
- **Compiler & JDK headers**: `gcc-toolset-12-gcc-c++` (GCC 12) and
  `java-1.8.0-openjdk-devel` (JDK 8 JNI headers).
- **Base container images** (digest-pinned `manylinux_2_28`, establishing a
  **glibc 2.28** floor, checked during the build with LightGBM's
  `helpers/check_dynamic_dependencies.py`):
  - `aarch64` (`linux/arm64`):
    `quay.io/pypa/manylinux_2_28_aarch64@sha256:daedec8eee37001857cff8e048a301ccb6b70ac8e3c7200b6c431a8748028e96`
  - `x86_64` (`linux/amd64`):
    `quay.io/pypa/manylinux_2_28_x86_64@sha256:a68affc83eb85ea2d53c3ae9a72166148da53633b0a0e78b09b4ada08d958f5e`
- **Symbol-export parity gate**: the container build verifies that the exported
  `LGBM_*` and `Java_*` symbols match `lightgbmlib-3.3.510-exports.txt` and
  fails if any symbols are missing or unexpected.
- **No embedded search paths**: the build fails if either library carries an
  `RPATH` or `RUNPATH` entry, so loading never depends on build-tree paths.
- **Runtime requirement**: requires `libgomp.so.1` (GNU OpenMP runtime) on the
  host, matching the official `lightgbmlib` `x86_64` Linux natives.

Each build outputs:

- `lib_lightgbm.so` and `lib_lightgbm_swig.so` (stripped with `strip --strip-unneeded`)
- `SHA256SUMS` (SHA-256 checksums for both shared libraries, written inside the container)
- `BUILD_INFO` (commit, SWIG version, base image, toolchain RPMs, compiler, glibc, machine architecture)
- `lightgbmlibJNI.java` (generated SWIG JNI declarations for verifying parity
  with `lightgbmlib`)

## How to build

Requires Docker. Cross-building `aarch64` on an `x86_64` host works via QEMU
user-mode emulation (`--platform linux/arm64`) but takes significantly longer
than building on a native ARM64 host.

```bash
# Build Linux ARM64 natives
bash tools/native/lightgbm/build-linux.sh aarch64 <output-dir>

# Optional: build Linux x86_64 natives for toolchain/JNI parity verification
bash tools/native/lightgbm/build-linux.sh x86_64 <output-dir>
```

## SBT packaging environment variables

`project/LightGBMArmNatives.scala` attaches a `Compile` resource generator to
the `lightgbm` project controlled by two environment variables:

- **`SYNAPSEML_LIGHTGBM_ARM64_NATIVES_DIR`**: Path to a directory containing
  `lib_lightgbm.so`, `lib_lightgbm_swig.so`, and `SHA256SUMS`. When set, the
  build verifies both libraries against `SHA256SUMS` (accepting both
  `<hash>  <file>` and `<hash> *<file>` formats) and packages them as
  `com/microsoft/ml/lightgbm/linux/aarch64/<name>` in the `synapseml-lightgbm`
  jar and test classpath. When unset, the build succeeds without bundling ARM64
  natives.
- **`SYNAPSEML_REQUIRE_LIGHTGBM_ARM64_NATIVES`**: Set to `true` (used by
  release publishing) to fail the build if `SYNAPSEML_LIGHTGBM_ARM64_NATIVES_DIR`
  is unset, missing required files, or fails checksum verification.
