# Vowpal Wabbit on Linux ARM64

The `vw-jni:9.3.0` jar contains an x64 library only. Its loader first searches
`java.library.path` for `libvw_jni.so`. If that fails, it extracts the x64
library from the jar, even on ARM64. Install the ARM64 library **before**
you start the Spark driver and executors. A second jar does not change the
loader's search path.

## Build and verify

Use Docker on a Linux ARM64 host. From the repository root, run:

```bash
out="$PWD/vw-linux-aarch64"
bash tools/native/vw/build-linux.sh aarch64 "$out"
(cd "$out" && sha256sum -c SHA256SUMS)
```

The build uses [VW 9.3.0](https://github.com/VowpalWabbit/vowpal_wabbit/tree/36e2335b5234562c1d3c9f71fc6c2936840c45b0)
and FlatBuffers 1.12.0. It checks the ELF architecture, glibc 2.28 ceiling,
runtime dependencies, stack permissions and JNI exports. The export list
comes from the Linux x64 library in `com.github.vowpalwabbit:vw-jni:9.3.0`.
`BUILD_INFO` records the source revision, container image and toolchain.

## Deploy

Install `libvw_jni.so` in the same directory on each ARM64 node or in
the shared machine image. For example, if the directory is `/opt/vw/lib`,
set these options before you start Spark:

```text
--conf spark.driver.extraLibraryPath=/opt/vw/lib
--conf spark.executor.extraLibraryPath=/opt/vw/lib
```

These options do not copy files to the nodes. If the JVM has an explicit
`-Djava.library.path`, add the directory to that path without removing existing
entries. A notebook cannot change the search path after the driver JVM starts.
Linux x64 needs no change.

To test a local build on ARM64, use the JDK for the target branch:

```bash
export SYNAPSEML_VW_ARM64_NATIVES_DIR="$out"
export LD_LIBRARY_PATH="$out${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
sbt 'vw/testOnly *VowpalWabbitArmNativeSuite'
```

The suite trains a regressor, checks its predictions and runs progressive
prediction. With `SYNAPSEML_VW_ARM64_NATIVES_DIR` set, it also checks which
library the JVM loaded. This variable selects the expected file for the test.
It does not change the search path.
