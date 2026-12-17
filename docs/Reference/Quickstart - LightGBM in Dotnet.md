---
title: LightGBM in .NET (historical)
sidebar_label: LightGBM in .NET (historical)
description: How the former SynapseML .NET bindings trained a binary LightGBM classifier.
---

:::caution
SynapseML 1.2.0 does not publish the .NET NuGet packages used by this example.
The C# excerpt below is for readers of [older applications](./Dotnet%20Setup.md),
not a runnable quickstart. For new projects, [install SynapseML](../Get%20Started/Install%20SynapseML.md)
and see [LightGBM on Apache Spark](../Explore%20Algorithms/LightGBM/Overview.md).
:::

## Historical example: binary classification

The original application used the Adult Census Income dataset. It combined
14 input columns into a `features` vector with `Featurize`, one-hot encoded
categorical values, and mapped income to a numeric `label`: `0` for income
at or below $50,000 and `1` for higher income.

With a 75/25 split into `trainDf` and `testDf`, the application used the
former C# wrapper to fit and score a binary classifier:

```csharp
var classifier = new LightGBMClassifier()
    .SetFeaturesCol("features")
    .SetLabelCol("label")
    .SetObjective("binary")
    .SetNumLeaves(30)
    .SetNumIterations(200)
    .SetLeafPredictionCol("leafPrediction")
    .SetFeaturesShapCol("featuresShap");

var model = classifier.Fit(trainDf);
model.Transform(testDf).Show(50);
```

Alongside the predicted class and probabilities, `leafPrediction` identified
the leaf reached in each tree and `featuresShap` reported the feature
contributions to the prediction.
