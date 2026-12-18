---
title: Docker Setup
sidebar_label: Docker Setup
description: Build a local SynapseML demo image and run Jupyter with Spark.
---

## Build the demo image locally

Install [Docker](https://docs.docker.com/get-started/get-docker/) and open
Bash at the root of your SynapseML checkout. The demo copies the notebooks
from `docs/` and downloads Spark. It does **not** compile the checkout or
require a published SynapseML container image.

The demo requires `linux/amd64`: the Dockerfile uses an x86-64 Miniconda
installer and an amd64 Java installation. On ARM64 hosts, enable amd64
emulation in Docker before building and running the image.

Choose the checkout for your Spark runtime. For example, use `master` for
SynapseML 1.2.1 on Spark 3.5, or `spark4.1` for Spark 4.1. The Dockerfile
selects Spark and the notebook startup script selects the Scala binary version.
Changing only the image tag won't switch runtimes.

Read the checkout's default SynapseML JVM version:

```bash
version=$(sed -n 's/^ARG SYNAPSEML_VERSION=//p' tools/docker/demo/Dockerfile)
echo "$version"
```

Check the [published builds](../Get%20Started/Install%20SynapseML.md) before
building. If the default hasn't been published, set `version` to a published
Maven version for the same Spark and Scala pair. Keep the full suffix on Spark
4 ports (for example, `-spark4.1`).

```bash
image="synapseml-demo:$version"
docker build -f tools/docker/demo/Dockerfile \
  --platform linux/amd64 \
  --build-arg PYTHON_VERSION="$(bash tools/ci/get_python_version.sh)" \
  --build-arg SYNAPSEML_VERSION="$version" \
  -t "$image" .
```

## Start Jupyter

In the same shell, run the image you just built. The Dockerfile doesn't
start Jupyter automatically. The shell inside the container expands the
filename of Spark's bundled Py4J archive before Python starts.

```bash
docker run --rm -it --pull=never \
  --platform linux/amd64 \
  -p 127.0.0.1:8888:8888 -p 127.0.0.1:4040:4040 \
  "$image" bash -c '
    py4j=("$SPARK_HOME"/python/lib/py4j-*.zip)
    export PYTHONPATH="$SPARK_HOME/python:${py4j[0]}"
    exec jupyter notebook ./ --allow-root --ip=0.0.0.0
  '
```

Open [Jupyter](http://127.0.0.1:8888/) to browse `/docs`. Keep the ports
bound to `127.0.0.1`: the demo runs as root and configures Jupyter without
a token. Use it only on a trusted machine.

When you start a Python kernel, `init_notebook.py` requests the SynapseML
JVM package from Maven and creates a local `spark` session. The first start
needs network access. Try `spark.range(3).show()` and open the
[Spark UI](http://127.0.0.1:4040/) while the session is running. The
Dockerfile doesn't install the `synapseml` Python wheel. For notebooks that
import `synapse.ml`, install the [matching Python package](../Get%20Started/Install%20SynapseML.md#python)
in the kernel environment.

Stop Jupyter with `Ctrl+C` and confirm shutdown. `--rm` removes the container,
not the image. To keep your work, create a `work` directory in the checkout
and add `-v "$PWD/work:/docs/work"` before `"$image"` in the run command.
Save your notebooks in `work` rather than overwriting the bundled examples.
