// Copyright (C) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License. See LICENSE in project root for information.

package com.microsoft.azure.synapse.ml.lightgbm.split6

import com.microsoft.azure.synapse.ml.lightgbm._
import com.microsoft.azure.synapse.ml.lightgbm.params.{LightGBMParams, LightGBMPredictionParams}
import com.microsoft.azure.synapse.ml.lightgbm.split1.LightGBMTestUtils
import org.apache.commons.lang3.exception.ExceptionUtils
import org.apache.spark.ml.linalg.{Vector, Vectors}
import org.apache.spark.ml.{Estimator, Model}
import org.apache.spark.sql.DataFrame

import scala.util.Try

// scalastyle:off magic.number

/** predictDisableShapeCheck applies to leaf indices and SHAP values just as it applies to predictions. */
class PredictShapeCheckSuite extends LightGBMTestUtils {
  private type FittedModel = Model[_] with LightGBMModelMethods with LightGBMPredictionParams

  private val shapeCheckError = "The number of features in data (4) is not the same as it was in training data (3)"

  private val rows: Seq[Array[Double]] = (0 until 60).map { i =>
    Array((i % 7).toDouble, (i % 5).toDouble, (i % 2).toDouble)
  }

  // The scored rows add a fourth, nonzero feature that the model never saw. LightGBM ignores it.
  private def widen(x: Array[Double], i: Int): Array[Double] = x :+ (1 + i % 3).toDouble

  private def frame(toVector: (Array[Double], Int) => Vector): DataFrame = {
    import spark.implicits._
    rows.zipWithIndex.map { case (x, i) =>
      (i, if (x(0) + 2 * x(2) > 4) 1.0 else 0.0, i / 6, toVector(x, i))
    }.toDF("id", "label", "group", "features").coalesce(1)
  }

  private lazy val training = frame((x, _) => Vectors.dense(x))
  private lazy val wideDenseRows = frame((x, i) => Vectors.dense(widen(x, i)))
  private lazy val wideSparseRows = frame((x, i) => Vectors.dense(widen(x, i)).toSparse)

  private def fit(name: String): FittedModel = {
    val estimator: Estimator[_ <: FittedModel] with LightGBMParams = name match {
      case "classifier" => new LightGBMClassifier()
      case "regressor" => new LightGBMRegressor()
      case "ranker" => new LightGBMRanker().setGroupCol("group")
    }
    estimator.setDefaultListenPort(getAndIncrementPort())
      .setNumTasks(1)
      .setNumThreads(1)
      .setNumIterations(5)
      .setNumLeaves(3)
      .setMinDataInLeaf(1)
      .setMinDataPerBin(1)
      .setSeed(42)
      .setVerbosity(-1)
      .setLeafPredictionCol("leaf")
      .setFeaturesShapCol("shap")
      .fit(training)
  }

  /** Every column the model adds, in row order. */
  private def outputs(model: FittedModel, data: DataFrame): Map[String, Seq[Any]] = {
    val scored = model.transform(data)
    val columns = scored.columns.diff(data.columns).toSeq
    val values = scored.orderBy("id").select(columns.map(scored.col): _*).collect()
    columns.zipWithIndex.map { case (column, index) => column -> values.map(_.get(index)).toSeq }.toMap
  }

  /** Describes why a call fails, if it does. */
  private def failure(call: () => Any): Option[String] = Try(call()).failed.toOption.map { error =>
    if (ExceptionUtils.getStackTrace(error).contains(shapeCheckError)) "feature-count check" else error.toString
  }

  /** Every output column for wider dense and sparse rows, and every public SHAP method for a wider row. */
  private def wideCalls(model: FittedModel, columns: Seq[String]): Seq[(String, () => Any)] = {
    val wide = widen(rows.head, 0)
    val sparse = Vectors.dense(wide).toSparse
    columns.flatMap { column =>
      Seq("dense" -> wideDenseRows, "sparse" -> wideSparseRows).map { case (kind, data) =>
        s"$column for $kind rows" -> (() => model.transform(data).select(column).collect())
      }
    } ++ Seq(
      "getFeatureShaps(dense)" -> (() => model.getFeatureShaps(Vectors.dense(wide))),
      "getFeatureShaps(sparse)" -> (() => model.getFeatureShaps(sparse)),
      "getDenseFeatureShaps" -> (() => model.getDenseFeatureShaps(wide)),
      "getSparseFeatureShaps" -> (() => model.getSparseFeatureShaps(sparse.size, sparse.indices, sparse.values)))
  }

  Seq("classifier", "regressor", "ranker").foreach { name =>
    test(s"$name leaf indices and SHAP values follow predictDisableShapeCheck") {
      val model = fit(name)
      try {
        val columns = outputs(model, training).keys.toSeq.sorted
        assert(Seq("leaf", "prediction", "shap").forall(columns.contains))
        val calls = wideCalls(model, columns)

        // By default, every output keeps LightGBM's feature-count check.
        assert(!model.getPredictDisableShapeCheck)
        calls.foreach { case (call, run) => assert(failure(run).contains("feature-count check"), call) }

        model.setPredictDisableShapeCheck(true)
        val failing = calls.flatMap { case (call, run) => failure(run).map(reason => s"$call: $reason") }
        assert(failing.isEmpty, s"calls that fail with predictDisableShapeCheck=true: ${failing.mkString("; ")}")

        // LightGBM ignores the extra feature, so the wider rows score exactly like the training rows.
        val expected = outputs(model, training)
        assert(expected("prediction").distinct.length > 1)
        assert(expected("leaf").forall(_.asInstanceOf[Vector].size == model.getBoosterNumTotalModel()))
        assert(expected("shap").forall(_.asInstanceOf[Vector].size == 4))
        Seq("dense" -> wideDenseRows, "sparse" -> wideSparseRows).foreach { case (kind, data) =>
          val actual = outputs(model, data)
          val differences = expected.map { case (column, values) =>
            column -> values.zip(actual(column)).count { case (left, right) => left != right }
          }
          assert(differences.values.forall(_ == 0), s"wider $kind rows that score unlike training rows: $differences")
        }
        rows.zipWithIndex.foreach { case (x, i) =>
          val expectedShaps = model.getDenseFeatureShaps(x)
          val sparse = Vectors.dense(widen(x, i)).toSparse
          assert(model.getDenseFeatureShaps(widen(x, i)).sameElements(expectedShaps))
          assert(model.getFeatureShaps(Vectors.dense(widen(x, i))).sameElements(expectedShaps))
          assert(model.getFeatureShaps(sparse).sameElements(expectedShaps))
          assert(model.getSparseFeatureShaps(sparse.size, sparse.indices, sparse.values).sameElements(expectedShaps))
        }
      } finally {
        model.getModel.freeNativeMemory()
      }
    }
  }

  test("a saved model keeps predictDisableShapeCheck for leaf indices and SHAP values") {
    val model = fit("regressor").asInstanceOf[LightGBMRegressionModel].setPredictDisableShapeCheck(true)
    try {
      val path = tmpDir.resolve("predict-shape-check-model").toString
      model.write.overwrite().save(path)
      val loaded = LightGBMRegressionModel.load(path)
      try {
        assert(loaded.getPredictDisableShapeCheck)
        val failing = Seq("leaf", "shap").flatMap { column =>
          failure(() => loaded.transform(wideSparseRows).select(column).collect()).map(reason => s"$column: $reason")
        }
        assert(failing.isEmpty, s"outputs that fail after loading: ${failing.mkString("; ")}")
        assert(outputs(loaded, wideSparseRows) == outputs(model, training))
      } finally {
        loaded.getModel.freeNativeMemory()
      }
    } finally {
      model.getModel.freeNativeMemory()
    }
  }
}
