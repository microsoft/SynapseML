# SynapseML demo image

Build and run the demo locally from the repository root in Bash. The
[Dockerfile](Dockerfile) copies the checkout's [notebooks](../../../docs)
into `/docs`. It doesn't build SynapseML from source.

Use the checkout for your target Spark version. For example, use `master`
for SynapseML 1.2.1 on Spark 3.5. Spark 4 ports use their own Spark distribution,
Scala binary version and Maven suffix (for example, `-spark4.1` on `spark4.1`).

The image requires `linux/amd64` for Miniconda and Java. On ARM64 hosts,
enable x86-64 emulation before you build or run the image.

## Build

Check the Dockerfile default against the [published builds](../../../docs/Get%20Started/Install%20SynapseML.md).
If needed, replace `version` below with the full published JVM version for
this checkout before setting `image`. The Python version comes from `environment.yml`.

```bash
version=$(sed -n 's/^ARG SYNAPSEML_VERSION=//p' tools/docker/demo/Dockerfile)
image="synapseml-demo:$version"
docker build -f tools/docker/demo/Dockerfile \
  --platform linux/amd64 \
  --build-arg PYTHON_VERSION="$(bash tools/ci/get_python_version.sh)" \
  --build-arg SYNAPSEML_VERSION="$version" \
  -t "$image" .
```

## Run

In the same shell, start Jupyter explicitly. Expand the Py4J filename inside
the container because Python doesn't expand wildcards in `PYTHONPATH`.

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

Open [Jupyter](http://127.0.0.1:8888/). Keep both ports local: the image
runs as root and configures Jupyter without a token. When a Python kernel
starts, [init_notebook.py](init_notebook.py) resolves the JVM package from
Maven and creates `spark`. The [Spark UI](http://127.0.0.1:4040/) is available
while the session runs. See [Docker setup](../../../docs/Reference/Docker%20Setup.md)
for Python package and notebook storage instructions.
