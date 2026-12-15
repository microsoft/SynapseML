# Spark 4.3 branch context

Use the [shared Spark 4 rules](branch-spark4-common.md) and
[live configuration sources](../SKILL.md#sources-of-truth).
Treat non-version-specific fixes as candidates for master, Spark 4.0, and Spark 4.1.

## Preserve these differences

- Target runtime is Apache Spark `4.3.0`, Scala `2.13.18`, Python `3.15`, and
  Fabric Runtime `2.1` (renamed from `2.2` in December 2026; Azure Linux 4
  `BBC-VHD` `dev/spark43` ships `msopenjdk-25` `25.0.5.1` as its runtime JDK
  while SynapseML builds with JDK 17).
- Delta Lake: Fabric's `dev/spark43` VHD ships an internal Delta `4.4.0` build
  compiled against Spark 4.3; on Maven Central, `io.delta:delta-spark_2.13:4.5.0`
  is the first release targeting Spark `4.3.0`, so OSS `pipeline.yaml`
  `AIPromptRecovery` uses `4.5.0`.
- Netty: Spark `4.3.0` ships Netty `4.2.13.Final` upstream. Do not restore the
  Spark 3.5 Netty `4.1.96 -> 4.1.118` override in `tools/docker/demo/Dockerfile`.
- `LongOffset` is in `...execution.streaming.runtime`. The Spark 4.0 import
  does not compile here.
- Python `BinaryType` values are `bytes`, not Spark 4.0's `bytearray`.
  Preserve `ImageTransformer.toNDArray`'s `np.frombuffer` handling;
  `np.asarray(..., dtype=np.uint8)` treats `bytes` as a scalar string.
- Align Python `3.15` pins with Fabric Spark 4.3 VHD (`Synapse-Conda`
  `Environments/Spark43_fabric/default/Python/FabricCPU/Input.yml`):
  `requests=2.34.2`, `pyarrow==26.0.1`, `pandas==3.1.1`, `mlflow==3.18.1`,
  `onnxmltools==1.17.0`, and PEP 508 `x86_64`/`aarch64` markers for
  `torch 2.15.0+cpu` (`cp315`) and `torchvision 0.29.2+cpu`. Preserve the
  deliberate unpinned NumPy policy rather than importing master's pin.
- Horovod `0.28.1` has no Python 3.15 wheel yet. Keep `environment.yml` free of
  the `cp313` Horovod wheel and rely on `synapse.ml.dl._horovod` optional
  imports/stubs until a Python 3.15 wheel is published. Databricks GPU E2E
  runs on DBR `19.x-gpu-ml-scala2.13` (`Python 3.12`, `torch 2.12.0+cu130`,
  `CUDA 13.0`, `NCCL 2.29`) and the two Fine-tune quickstart notebooks pin the
  DBR 19 wheel `horovod-0.28.1-2-cp312-cp312-linux_x86_64.whl` (distinct from
  `spark4.1`'s `-1-` DBR 18 wheel) and import `torch` in the driver before
  calling `horovod.common.util.{extension_available,gloo_built,nccl_built}` so
  DBR 19's `torch.distributed` post-import hook does not run inside a forked
  child process.
- `build.sbt` keeps `-Dspark.buffer.pageSize=1m` in `Test / javaOptions` so
  Spark 4.3's `LongToUnsafeRowMap` does not allocate 64 MiB pages under the
  3g test heap.
- `DatabricksUtilities.scala` removes `protobuf==5.29.4` on DBR 19 (incompatible
  with DBR 19's bundled gRPC/protobuf Python REPL) while retaining
  `pytorch-lightning==1.5.0`.
- `black==22.3.0` requires Python `<=3.13` because Python 3.14+ removed
  implicit `asyncio.get_event_loop()` creation; CI formatting jobs
  (`pipeline.yaml` `Style` and `.github/workflows/pr-validation.yml`) run
  `black==22.3.0` on Python `3.11`.
- ARM64 (`aarch64`) support:
  - `environment.yml` selects Linux `x86_64` or `aarch64` PyTorch/TorchVision
    wheels via PEP 508 `platform_machine` markers.
  - `tools/docker/{demo,minimal}/Dockerfile` parameterize `JAVA_HOME` via
    `TARGETARCH` and download Miniconda via `$(uname -m)`.
  - `project/OnnxRuntimeDependency.scala` pins `onnxruntime:1.17.3`, which
    bundles `linux-aarch64` natives.
  - Maven Central `lightgbmlib:3.3.510`, `vw-jni:9.3.0`, and `opencv:3.2.0-1`
    remain x86-64-only (tracked in ADO `5855382`; actionable ARM64 diagnostics
    land on `master` via `microsoft/SynapseML#2858` and flow here by merging
    `master`). On Azure Linux 4 (`glibc 2.41+`), `BBC-VHD` clears OpenCV's
    legacy `GNU_STACK` execstack bit in
    `Components/MMLSpark/spark43/clear-opencv-execstack.py`.
- Petastorm's local and worker-side compatibility paths are shared Spark 4
  requirements, not an interpreter-specific workaround.
- SAR uses `Seq[Row]` affinity pairs here, matching Spark 4.1.

## Fabric and validation

- Fabric workspace runtime maps Spark `4.3` to Fabric Runtime `2.1` in
  `FabricWorkspaceRuntime.scala`, with an isolated `spark4.3-scala2.13`
  workspace name in `FabricTestConstants.scala`.
- Fabric runtime availability is separate from this branch's support. Check the
  job condition and workspace Spark selection in `FabricOperations.scala`;
  a disabled job or mismatched selection is not Spark 4.3 evidence.
- Check streaming-suite scheduling and shared GPU capacity as described in the
  common rules. Replay compilation is not full Spark 4.3 validation.
