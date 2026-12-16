---
title: Historical .NET setup
hide_title: true
sidebar_label: .NET setup (historical)
description: How older SynapseML applications used .NET for Apache Spark.
---

# Historical .NET setup

:::caution
SynapseML 1.2.0 does not publish .NET NuGet packages or a .NET API reference.
This page describes an older integration, not a supported installation path.
For new applications, follow [Install SynapseML](../Get%20Started/Install%20SynapseML.md)
for Python or Scala.
:::

## How the integration worked

The [former .NET bindings](https://github.com/microsoft/SynapseML/tree/139b13bda19b7c364c5cc076123690f4aa054adb/core/src/main/dotnet)
let C# applications call SynapseML stages through .NET for Apache Spark.
An application needed matching components on both sides of the bridge:

- The console application referenced `Microsoft.Spark` and generated SynapseML
  wrappers, such as `SynapseML.Cognitive`.
- `spark-submit` launched `DotnetRunner` with the .NET for Apache Spark bridge
  JAR and the SynapseML JVM libraries for that Spark and Scala runtime.
- `DOTNET_WORKER_DIR` identified the extracted `Microsoft.Spark.Worker` binaries.

When maintaining an existing application, check its project file, package
lock file and submission script together. Updating the JVM libraries alone
doesn't provide the C# wrappers.

## Historical example: sentiment analysis

The original example created a DataFrame with `text` and `language` columns.
Given that DataFrame and a `TextSentiment` instance already configured for the
service, the C# application selected the input and output columns like this:

```csharp
var output = model
    .SetTextCol("text")
    .SetLanguageCol("language")
    .SetOutputCol("sentiment")
    .SetErrorCol("error")
    .Transform(df);

output.Show();
```

`Transform` described the new DataFrame. `Show` triggered evaluation and
displayed each row's sentiment or error. The [historical LightGBM example](./Quickstart%20-%20LightGBM%20in%20Dotnet.md)
shows how the same bindings exposed a trainable estimator.
