// Copyright (C) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License. See LICENSE in project root for information.

package com.microsoft.azure.synapse.ml.train

import com.microsoft.azure.synapse.ml.core.metrics.MetricConstants
import com.microsoft.azure.synapse.ml.core.schema.{SchemaConstants, SparkSchema}
import com.microsoft.azure.synapse.ml.core.test.base.TestBase
import com.microsoft.azure.synapse.ml.train.TrainClassifierTestUtilities._
import com.microsoft.azure.synapse.ml.train.TrainRegressorTestUtilities._
import org.apache.spark.ml.classification.LogisticRegression
import org.apache.spark.ml.feature.FastVectorAssembler
import org.apache.spark.ml.linalg.{Vector, Vectors}
import org.apache.spark.ml.param.ParamMap
import org.apache.spark.sql._

/** Tests to validate the functionality of Compute Per Instance Statistics module. */
class VerifyComputePerInstanceStatistics extends TestBase {

  val labelColumn = "label"
  lazy val predictionColumn = SchemaConstants.SparkPredictionColumn
  lazy val dataset = spark.createDataFrame(Seq(
    (0.0, 2, 0.50, 0.60, 0.0),
    (1.0, 3, 0.40, 0.50, 1.0),
    (2.0, 4, 0.78, 0.99, 2.0),
    (3.0, 5, 0.12, 0.34, 3.0),
    (0.0, 1, 0.50, 0.60, 0.0),
    (1.0, 3, 0.40, 0.50, 1.0),
    (2.0, 3, 0.78, 0.99, 2.0),
    (3.0, 4, 0.12, 0.34, 3.0),
    (0.0, 0, 0.50, 0.60, 0.0),
    (1.0, 2, 0.40, 0.50, 1.0),
    (2.0, 3, 0.78, 0.99, 2.0),
    (3.0, 4, 0.12, 0.34, 3.0)))
    .toDF(labelColumn, "col1", "col2", "col3", predictionColumn)

  test("Copy preserves the UID and configured parameters") {
    val stage = configuredStage()
    val copied = stage.copy(ParamMap.empty).asInstanceOf[ComputePerInstanceStatistics]

    assert(copied.uid === stage.uid)
    assert(copied.getLabelCol === "label")
    assert(copied.getScoresCol === "scores")
    assert(copied.getScoredLabelsCol === "scoredLabels")
    assert(copied.getScoredProbabilitiesCol === "scoredProbabilities")
    assert(copied.getEvaluationMetric === MetricConstants.RegressionMetricsName)
  }

  test("Copy applies extra parameters without dropping configured parameters") {
    val stage = configuredStage()
    val copied = stage.copy(ParamMap(stage.labelCol -> "otherLabel"))
      .asInstanceOf[ComputePerInstanceStatistics]

    assert(copied.uid === stage.uid)
    assert(copied.getLabelCol === "otherLabel")
    assert(copied.getScoresCol === "scores")
    assert(copied.getScoredLabelsCol === "scoredLabels")
    assert(copied.getScoredProbabilitiesCol === "scoredProbabilities")
    assert(copied.getEvaluationMetric === MetricConstants.RegressionMetricsName)
  }

  test("Transform with a parameter map uses the copied configuration") {
    val regressionData = spark.createDataFrame(Seq(
      (1.0, 3.0, 0.5),
      (2.0, 0.0, 2.5)))
      .toDF("label", "otherLabel", "scores")
    val stage = configuredStage()

    def losses(df: DataFrame): Seq[(Double, Double)] =
      df.select(MetricConstants.L1LossMetric, MetricConstants.L2LossMetric)
        .collect().map(row => (row.getDouble(0), row.getDouble(1))).toSeq

    assert(losses(stage.transform(regressionData)) === Seq((0.5, 0.25), (0.5, 0.25)))
    assert(losses(stage.transform(regressionData, ParamMap(stage.labelCol -> "otherLabel"))) ===
      Seq((2.5, 6.25), (2.5, 6.25)))
    assert(stage.getLabelCol === "label")
  }

  test("Smoke test for evaluating a dataset") {
    val scoreModelName = SchemaConstants.ScoreModelPrefix + "_test model"

    val datasetWithLabel =
      SparkSchema.setLabelColumnName(dataset, scoreModelName, labelColumn, SchemaConstants.RegressionKind)
    val datasetWithScores =
      SparkSchema.updateColumnMetadata(datasetWithLabel, scoreModelName, predictionColumn,
                                      SchemaConstants.RegressionKind)

    val evaluatedData = new ComputePerInstanceStatistics().transform(datasetWithScores)
    validatePerInstanceRegressionStatistics(evaluatedData)
  }

  test("Verify computing per instance statistics on generic spark ML estimators is supported") {
    val scoredLabelsCol = "LogRegScoredLabelsCol"
    val scoresCol = "LogRegScoresCol"
    val probCol = "LogRegProbCol"
    val featuresCol = "features"
    val logisticRegression = new LogisticRegression()
      .setRegParam(0.3)
      .setElasticNetParam(0.8)
      .setMaxIter(10)
      .setLabelCol(labelColumn)
      .setPredictionCol(scoredLabelsCol)
      .setRawPredictionCol(scoresCol)
      .setProbabilityCol(probCol)
      .setFeaturesCol(featuresCol)
    val assembler = new FastVectorAssembler()
      .setInputCols(Array("col1", "col2", "col3"))
      .setOutputCol(featuresCol)
    val assembledDataset = assembler.transform(dataset)
    val model = logisticRegression.fit(assembledDataset)
    val scoredData = model.transform(assembledDataset)
    val cms = new ComputePerInstanceStatistics()
      .setLabelCol(labelColumn)
      .setScoredLabelsCol(scoredLabelsCol)
      .setScoresCol(scoresCol)
      .setScoredProbabilitiesCol(probCol)
      .setEvaluationMetric(MetricConstants.ClassificationMetricsName)
    val evaluatedData = cms.transform(scoredData)
    validatePerInstanceClassificationStatistics(evaluatedData)
  }

  test("Smoke test to train regressor, score and evaluate on a dataset using all three modules") {
    val dataset = spark.createDataFrame(Seq(
      (0, 2, 0.50, 0.60, 0),
      (1, 3, 0.40, 0.50, 1),
      (2, 4, 0.78, 0.99, 2),
      (3, 5, 0.12, 0.34, 3),
      (0, 1, 0.50, 0.60, 0),
      (1, 3, 0.40, 0.50, 1),
      (2, 3, 0.78, 0.99, 2),
      (3, 4, 0.12, 0.34, 3),
      (0, 0, 0.50, 0.60, 0),
      (1, 2, 0.40, 0.50, 1),
      (2, 3, 0.78, 0.99, 2),
      (3, 4, 0.12, 0.34, 3)
    )).toDF(labelColumn, "col1", "col2", "col3", "col4")

    val linearRegressor = createLinearRegressor(labelColumn)
    val scoredDataset =
      TrainRegressorTestUtilities.trainScoreDataset(labelColumn, dataset, linearRegressor)

    val evaluatedData = new ComputePerInstanceStatistics().transform(scoredDataset)
    validatePerInstanceRegressionStatistics(evaluatedData)
  }

  test("Smoke test to train classifier, score and evaluate on a dataset using all three modules") {
    val dataset = spark.createDataFrame(Seq(
      (0, 2, 0.50, 0.60, 0),
      (1, 3, 0.40, 0.50, 1),
      (0, 4, 0.78, 0.99, 2),
      (1, 5, 0.12, 0.34, 3),
      (0, 1, 0.50, 0.60, 0),
      (1, 3, 0.40, 0.50, 1),
      (0, 3, 0.78, 0.99, 2),
      (1, 4, 0.12, 0.34, 3),
      (0, 0, 0.50, 0.60, 0),
      (1, 2, 0.40, 0.50, 1),
      (0, 3, 0.78, 0.99, 2),
      (1, 4, 0.12, 0.34, 3)
    )).toDF(labelColumn, "col1", "col2", "col3", "col4")

    val logisticRegressor = createLR.setLabelCol(labelColumn)
    val scoredDataset = TrainClassifierTestUtilities.trainScoreDataset(labelColumn, dataset, logisticRegressor)
    val evaluatedData = new ComputePerInstanceStatistics().transform(scoredDataset)
    validatePerInstanceClassificationStatistics(evaluatedData)
  }

  test("Verify log loss uses the distinct label count when levels metadata is absent") {
    // numLevels is derived from a distinct count over the label column. Pin that here: the label
    // has three distinct values, and the final row is scored with a label equal to that count, so
    // it must fall into the "no label seen in training" branch instead of indexing the vector.
    // An off-by-one in the distinct count shows up either as an index error or as a wrong loss.
    val probs: Vector = Vectors.dense(0.7, 0.2, 0.1)
    val scoredData = spark.createDataFrame(Seq(
      (0.0, probs, probs, 0.0),
      (1.0, probs, probs, 1.0),
      (2.0, probs, probs, 2.0),
      (0.0, probs, probs, 0.0),
      (1.0, probs, probs, 1.0),
      (2.0, probs, probs, 3.0)))
      .toDF(labelColumn, "scoresCol", "probabilitiesCol", "scoredLabelsCol")

    val evaluatedData = new ComputePerInstanceStatistics()
      .setLabelCol(labelColumn)
      .setScoredLabelsCol("scoredLabelsCol")
      .setScoresCol("scoresCol")
      .setScoredProbabilitiesCol("probabilitiesCol")
      .setEvaluationMetric(MetricConstants.ClassificationMetricsName)
      .transform(scoredData)

    val penalized = -Math.log(ComputePerInstanceStatistics.Epsilon)
    val rows = evaluatedData.select("scoredLabelsCol", MetricConstants.LogLossMetric).collect()
    assert(rows.length === 6)
    assert(rows.count(r => r.getDouble(1) === penalized) === 1)
    rows.foreach { row =>
      val scoredLabel = row.getDouble(0).toInt
      val logLoss = row.getDouble(1)
      val expected = if (scoredLabel < 3) -Math.log(probs(scoredLabel)) else penalized
      assert(logLoss === expected)
    }
  }

  private def validatePerInstanceRegressionStatistics(evaluatedData: DataFrame): Unit = {
    // Validate the per instance statistics
    evaluatedData.collect().foreach(row => {
      val labelUncast = row(0)
      val label =
        labelUncast match {
          case i: Int => i.toDouble
          case _ => labelUncast.asInstanceOf[Double]
        }
      val score = row.getDouble(row.length - 3)
      val l1Loss = row.getDouble(row.length - 2)
      val l2Loss = row.getDouble(row.length - 1)
      val loss = math.abs(label - score)
      assert(l1Loss === loss)
      assert(l2Loss === loss * loss)
    })
  }

  private def configuredStage(): ComputePerInstanceStatistics = {
    new ComputePerInstanceStatistics()
      .setLabelCol("label")
      .setScoresCol("scores")
      .setScoredLabelsCol("scoredLabels")
      .setScoredProbabilitiesCol("scoredProbabilities")
      .setEvaluationMetric(MetricConstants.RegressionMetricsName)
  }

  private def validatePerInstanceClassificationStatistics(evaluatedData: DataFrame): Unit = {
    // Validate the per instance statistics
    evaluatedData.collect().foreach(row => {
      val labelUncast = row(0)
      val label =
        labelUncast match {
          case i: Int => i.toDouble
          case _ => labelUncast.asInstanceOf[Double]
        }
      val probabilities = row.get(row.length - 3).asInstanceOf[org.apache.spark.ml.linalg.Vector]
      val scoredLabel = row.getDouble(row.length - 2).toInt
      val logLoss = row.getDouble(row.length - 1)
      val computedLogLoss = -Math.log(Math.min(1, Math.max(ComputePerInstanceStatistics.Epsilon,
        probabilities(scoredLabel.toInt))))
      assert(computedLogLoss === logLoss)
    })
  }

}
