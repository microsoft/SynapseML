---
title: Spark Serving
hide_title: true
sidebar_label: About
---

<img src="https://mmlspark.blob.core.windows.net/graphics/SparkServing3.svg" width="90" align="left" />

# Spark Serving

### An Engine for Deploying Spark Jobs as Distributed Web Services

-   **Distributed**: Takes full advantage of Node, JVM, and thread level
    parallelism that Spark is famous for.
-   **Fast**: No single node bottlenecks, no round trips to Python.
    Requests can be routed directly to and from worker JVMs through
    network switches.  Spin up a web service in a matter of seconds.
-   **Low Latency**: When using continuous serving,
    you can achieve latencies as low as 1 millisecond.
-   **Deployable Anywhere**: Works anywhere that runs Spark such as
    Databricks, HDInsight, AZTK, DSVMs, local, or on your own
    cluster.  Usable from Spark, PySpark, and SparklyR.
-   **Lightweight**: No dependence on costly Kafka or
    Kubernetes clusters.
-   **Idiomatic**: Uses the same API as batch and structured streaming.
-   **Flexible**: Spin up and manage several services on a single Spark
    cluster.  Synchronous and Asynchronous service management and
    extensibility.  Deploy any spark job that is expressible as a
    structured streaming query.  Use serving sources/sinks with other
    Spark data sources/sinks for more complex deployments.

## Usage

### Jupyter Notebook Examples

-   [Deploy a classifier trained on the Adult Census Dataset](../Quickstart%20-%20Deploying%20a%20Classifier)
-   More coming soon!

### Spark Serving Hello World

```python
import synapse.ml
import pyspark
from pyspark.sql.functions import udf, col, length
from pyspark.sql.types import *

df = spark.readStream.server() \
    .address("localhost", 8888, "my_api") \
    .load() \
    .parseRequest(StructType().add("foo", StringType()).add("bar", IntegerType()))

replies = df.withColumn("fooLength", length(col("foo")))\
    .makeReply("fooLength")

server = replies\
    .writeStream \
    .server() \
    .replyTo("my_api") \
    .queryName("my_query") \
    .option("checkpointLocation", "file:///path/to/checkpoints") \
    .start()
```

### Deploying a Deep Network with the CNTKModel

```python
import synapse.ml
from synapse.ml.cntk import CNTKModel
import pyspark
from pyspark.sql.functions import udf, col

df = spark.readStream.server() \
       .address("localhost", 8888, "my_api")
       .load()
       .parseRequest(<Insert your models input schema here>)

# See notebook examples for how to create and save several
# examples of CNTK models
network = CNTKModel.load("file:///path/to/my_cntkmodel.mml")

transformed_df = network.transform(df).makeReply(<Whatever column you wish to send back>)

server = transformed_df \
           .writeStream \
           .server() \
           .replyTo("my_api") \
           .queryName("my_query") \
           .option("checkpointLocation", "file:///path/to/checkpoints") \
           .start()
```

## Architecture

Spark Serving adds special streaming sources and sinks to turn any
structured streaming job into a web service.  Spark Serving comes
with two deployment options that vary based on what form of load balancing
is being used. 

In brief you can use:
`spark.readStream.server()`: For head node load balanced services
`spark.readStream.distributedServer()`: For custom load balanced services
`spark.readStream.continuousServer()`: For a custom load balanced, submillisecond-latency continuous server

to create the various different serving dataframes and use the equivalent statements after `df.writeStream`
for replying to the web requests.

### Head Node Load Balanced

You can deploy head node load balancing with the `HTTPSource` and
`HTTPSink` classes.  This mode spins up a queue on the head node,
distributes work across partitions, then collects response data back to
the head node.  All HTTP requests are kept and replied to on the head
node. In both Python and Scala these classes can be accessed by using
`spark.readStream.server()` after importing SynapseML.
This mode allows for more complex windowing, repartitioning, and
SQL operations.  This option is also ideal for rapid setup and testing,
as it doesn't require any further load balancing or network
switches.  A diagram of this configuration can be seen in this image:

<p align="center">
  <img src="https://mmlspark.blob.core.windows.net/graphics/HeadNodeDistributed2.png" width="600" />
</p>

### Fully Distributed (Custom Load Balancer)

You can configure Spark Serving for a custom load balancer using the
`DistributedHTTPSource` and `DistributedHTTPSink` classes.  This mode
spins up servers on each executor JVM.
In both Python and Scala these classes can be accessed by using
`spark.readStream.distributedServer()` after importing SynapseML.
Each server will feed its
executor's partitions in parallel.  This mode is key for high throughput
and low latency as data doesn't need to be transferred to and from the
head node.  This deployment results in several web services that all
route into the same spark computation.  You can deploy an external load
balancer to unify the executor's services under a single IP address.
Support for automatic load balancer management and deployment is
targeted for the next release of SynapseML.  A diagram of this
configuration can be seen here:

<p align="center">
  <img src="https://mmlspark.blob.core.windows.net/graphics/FullyDistributed2.png" width="600" />
</p>

Queries that involve data movement across workers, such as a nontrivial
SQL join, need special consideration.  The user must ensure that the
right machine replies to each request.  One can route data back to the
originating partition with a broadcast join.  In the future, request
routing will be automatically handled by the sink.

### Sub-Millisecond Latency with Continuous Processing

<p align="center">
  <img src="https://mmlspark.blob.core.windows.net/graphics/latency_comparison.png" width="600" />
</p>

Continuous processing can be enabled by hooking into the `HTTPSourceV2` class using:

    spark.readStream.continuousServer()
      ...

In continuous serving, much like continuous streaming you need to add a trigger to your write statement:

     df.writeStream
      .continuousServer()
      .trigger(continuous="1 second")
      ...

The architecture is similar to the custom load balancer setup described earlier.
More specifically, Spark will manage a web service on each partition.
These webservices can be unified together using an Azure Load Balancer,
Kubernetes Service Endpoint, Azure Application gateway or any other way to load balance a distributed service.
It's currently the user's responsibility to optionally unify these services as they see fit.
In the future, we'll include options to dynamically spin up and manage a load balancer.

#### Databricks Setup

If your cluster restricts inbound traffic, use your workspace's approved
private networking options. Leave built-in SSH forwarding disabled: it does
not verify the gateway's host key. Never put private key download links in
Spark reader options, which can appear in job diagnostics.

## Parameters

| Parameter Name      | Description                                                                                                                                                                                 | Necessary | Default Value | Applicable When                                                                                       |
| ------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | --------- | ------------- | ----------------------------------------------------------------------------------------------------- |
| host                | The host to spin up a server on                                                                                                                                                             | Yes       |               |                                                                                                       |
| port                | The starting port when creating the web services.  Web services will increment this port several  times to find an open port.  In the future, the flexibility of this param will be expanded | yes       |               |                                                                                                       |
| name                | The Path of the api a user would call. The format is `hostname:port/name`                                                                                                                   | yes       |               |                                                                                                       |
