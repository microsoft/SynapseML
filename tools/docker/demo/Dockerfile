FROM mcr.microsoft.com/mirror/docker/library/ubuntu:22.04@sha256:104ae83764a5119017b8e8d6218fa0832b09df65aae7d5a6de29a85d813da2fb

ARG SYNAPSEML_VERSION=1.2.1-spark4.3
ARG PYTHON_VERSION
ARG TARGETARCH=amd64
ARG DEBIAN_FRONTEND=noninteractive

ENV SPARK_VERSION=4.3.0
ENV HADOOP_VERSION=3
ENV SYNAPSEML_VERSION=${SYNAPSEML_VERSION}
ENV JAVA_HOME=/usr/lib/jvm/java-1.17.0-openjdk-${TARGETARCH}

# Install required packages
RUN apt-get -qq update \
    && apt-get -qq -y install \
      curl \
      bzip2 \
      wget \
      openjdk-17-jre \
      openmpi-bin \
    && apt-get upgrade -y \
    && apt-get clean -y \
    && apt-get -qq -y autoremove \
    && apt-get autoclean \
    && rm -rf /var/lib/apt/lists/* /var/log/dpkg.log

# Install the shared conda bootstrap before image-specific packages.
RUN curl -sSL "https://repo.anaconda.com/miniconda/Miniconda3-latest-Linux-$(uname -m).sh" -o /tmp/miniconda.sh \
    && bash /tmp/miniconda.sh -bfp /usr/local \
    && rm -rf /tmp/miniconda.sh \
    && conda config --set auto_activate_base false \
    && conda tos accept --override-channels --channel https://repo.anaconda.com/pkgs/main \
    && conda tos accept --override-channels --channel https://repo.anaconda.com/pkgs/r \
    && conda update -y conda \
    && conda clean --all --yes

ENV PATH=/usr/local/bin:${PATH}

# Download and install Spark
RUN wget https://archive.apache.org/dist/spark/spark-${SPARK_VERSION}/spark-${SPARK_VERSION}-bin-hadoop${HADOOP_VERSION}.tgz \
    && tar -xzf spark-${SPARK_VERSION}-bin-hadoop${HADOOP_VERSION}.tgz \
    && mv spark-${SPARK_VERSION}-bin-hadoop${HADOOP_VERSION} /opt/spark \
    && rm spark-${SPARK_VERSION}-bin-hadoop${HADOOP_VERSION}.tgz

# SYNAPSEML_BOOTSTRAP_END
# Install image-specific Python dependencies into a dedicated environment so
# conda-forge can solve Python versions newer than Miniconda base.
RUN test -n "${PYTHON_VERSION}" \
      || (echo "PYTHON_VERSION build argument is required" >&2; exit 1) \
    && conda create -y -p /opt/conda-env -c conda-forge --override-channels \
      "python=${PYTHON_VERSION}" pip jupyter \
    && /opt/conda-env/bin/pip install --no-cache-dir --upgrade "PyJWT>=2.12.0" \
    && conda clean --all --yes

ENV PATH=/opt/conda-env/bin:${PATH}

# Spark 4.3.0 ships Netty 4.2.13.Final upstream (the Spark 3.5 Netty 4.1.96 -> 4.1.118 patch does not apply).

ENV SPARK_HOME=/opt/spark
ENV PYTHONPATH=${SPARK_HOME}/python/:${SPARK_HOME}/python/lib/py4j*
ENV PATH=${SPARK_HOME}/bin/:${SPARK_HOME}/python/:${PATH}

RUN apt-get remove --purge -y \
        curl \
        bzip2 \
        wget \
    && apt-get -qq -y autoremove \
    && apt-get autoclean \
    && rm -rf /var/lib/apt/lists/* /var/log/dpkg.log

# Setup Jupyter
RUN jupyter-notebook --generate-config \
    && ipython profile create \
    && echo "c.NotebookApp.token = ''" >> ~/.jupyter/jupyter_notebook_config.py \
    && echo "c.NotebookApp.ip = '0.0.0.0'" >> ~/.jupyter/jupyter_notebook_config.py \
    && echo "c.NotebookApp.allow_root = True" >> ~/.jupyter/jupyter_notebook_config.py \
    && conda clean --all --yes

# Copy the init script for jupyter startup.
COPY tools/docker/demo/init_notebook.py /root/.ipython/profile_default/startup/init_notebook.py
COPY docs docs
WORKDIR /docs

# Jupyter Notebook UI
EXPOSE 8888

# Synapse UI
EXPOSE 4040
