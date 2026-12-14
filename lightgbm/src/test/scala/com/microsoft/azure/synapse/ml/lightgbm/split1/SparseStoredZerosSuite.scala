// Copyright (C) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License. See LICENSE in project root for information.

package com.microsoft.azure.synapse.ml.lightgbm.split1

import com.microsoft.azure.synapse.ml.lightgbm._
import com.microsoft.azure.synapse.ml.lightgbm.params.{LightGBMParams, LightGBMPredictionParams}
import org.apache.spark.ml.linalg.{SparseVector, Vector, Vectors}
import org.apache.spark.ml.{Estimator, Model}
import org.apache.spark.sql.DataFrame

import scala.collection.mutable.ArrayBuffer

// scalastyle:off magic.number

/** A Spark sparse vector can store zeros as entries. LightGBM must read every stored entry, so that scoring
  * and training see the same values as for the equivalent dense vector.
  */
class SparseStoredZerosSuite extends LightGBMTestUtils {
  private type FittedModel = Model[_] with LightGBMModelMethods with LightGBMPredictionParams

  private val learners = Seq("classifier", "regressor", "ranker")

  // Many rows store a zero ahead of a nonzero entry, for example (0, 1, 1).
  private val rows: Seq[Array[Double]] = (0 until 60).map { i =>
    Array((i % 7).toDouble, (i * 3 % 5).toDouble, (i % 2).toDouble)
  }

  private def withStoredZeros(x: Array[Double]): SparseVector = new SparseVector(x.length, x.indices.toArray, x)

  private def withoutStoredZeros(x: Array[Double]): SparseVector = Vectors.dense(x).toSparse

  private def frame(toVector: Array[Double] => Vector): DataFrame = {
    import spark.implicits._
    rows.zipWithIndex.map { case (x, i) =>
      (i, if (x(0) + 2 * x(2) > 4) 1.0 else 0.0, i / 6, toVector(x))
    }.toDF("id", "label", "group", "features").coalesce(1)
  }

  private lazy val denseRows = frame(x => Vectors.dense(x))
  private lazy val rowsWithoutStoredZeros = frame(withoutStoredZeros)
  private lazy val rowsWithStoredZeros = frame(withStoredZeros)
  // The values LightGBM sees if it reads only the first numNonzeros stored entries of each row.
  private lazy val firstNonzeroCountEntries = frame { x =>
    val count = x.count(_ != 0.0)
    Vectors.dense(x.indices.map(i => if (i < count) x(i) else 0.0).toArray)
  }

  private def fit(name: String, data: DataFrame)(configure: LightGBMParams => Unit): FittedModel = {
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
    configure(estimator)
    estimator.fit(data)
  }

  /** Every column the model adds, in row order. */
  private def outputs(model: FittedModel, data: DataFrame): Map[String, Seq[Any]] = {
    val scored = model.transform(data)
    val columns = scored.columns.diff(data.columns).toSeq
    val values = scored.orderBy("id").select(columns.map(scored.col): _*).collect()
    columns.zipWithIndex.map { case (column, index) => column -> values.map(_.get(index)).toSeq }.toMap
  }

  private def numbers(value: Any): Seq[Double] = value match {
    case vector: Vector => vector.toArray.toSeq
    case number: Double => Seq(number)
  }

  /** Counts, per output column, the rows that differ from the expected output by more than the tolerance. */
  private def differingRows(actual: Map[String, Seq[Any]],
                            expected: Map[String, Seq[Any]],
                            tolerance: Double = 0.0): Map[String, Int] = {
    assert(actual.keySet == expected.keySet)
    expected.map { case (column, values) =>
      column -> values.zip(actual(column)).count { case (left, right) =>
        val (leftNumbers, rightNumbers) = (numbers(left), numbers(right))
        leftNumbers.length != rightNumbers.length ||
          leftNumbers.zip(rightNumbers).exists { case (a, b) => math.abs(a - b) > tolerance }
      }
    }
  }

  /** Counts the rows whose SHAP values from the public sparse methods differ from those for the dense row. */
  private def differingShapMethodRows(model: FittedModel,
                                      toSparse: Array[Double] => SparseVector): Map[String, Int] = {
    def differs(x: Array[Double], shaps: SparseVector => Array[Double]): Boolean =
      !shaps(toSparse(x)).sameElements(model.getDenseFeatureShaps(x))
    Map(
      "getFeatureShaps" -> rows.count(x => differs(x, model.getFeatureShaps(_))),
      "getSparseFeatureShaps" -> rows.count(x =>
        differs(x, vector => model.getSparseFeatureShaps(vector.size, vector.indices, vector.values))))
  }

  learners.foreach { name =>
    test(s"$name scores sparse vectors with stored zeros like dense vectors") {
      val model = fit(name, denseRows)(_ => ())
      try {
        val expected = outputs(model, denseRows)
        assert(Set("prediction", "leaf", "shap").subsetOf(expected.keySet))
        assert(expected("prediction").distinct.length > 1)
        // The rows expose the issue: reading only the first numNonzeros entries changes the results.
        assert(differingRows(outputs(model, firstNonzeroCountEntries), expected).values.sum > 0)
        val withoutZeros = differingRows(outputs(model, rowsWithoutStoredZeros), expected) ++
          differingShapMethodRows(model, withoutStoredZeros)
        assert(withoutZeros.values.forall(_ == 0), s"rows without stored zeros that differ: $withoutZeros")
        val withZeros = differingRows(outputs(model, rowsWithStoredZeros), expected) ++
          differingShapMethodRows(model, withStoredZeros)
        assert(withZeros.values.forall(_ == 0), s"rows with stored zeros that differ from dense rows: $withZeros")
      } finally {
        model.getModel.freeNativeMemory()
      }
    }
  }

  for {
    mode <- Seq("bulk", "streaming")
    name <- learners
  } {
    test(s"$name $mode training reads every stored entry of sparse vectors with stored zeros") {
      val models = ArrayBuffer.empty[FittedModel]
      try {
        Seq(denseRows -> "dense", rowsWithoutStoredZeros -> "sparse", rowsWithStoredZeros -> "sparse").foreach {
          case (data, matrixType) => models += fit(name, data) { estimator =>
            estimator.setDataTransferMode(mode).setMatrixType(matrixType).setChunkSize(16).setMicroBatchSize(16)
          }
        }
        // Score every model on dense rows, so that only the training input differs.
        val Seq(expected, fromRowsWithoutZeros, fromRowsWithZeros) = models.map(outputs(_, denseRows)).toSeq
        assert(expected("prediction").distinct.length > 1)
        val withoutZeros = differingRows(fromRowsWithoutZeros, expected, 1e-9)
        assert(withoutZeros.values.forall(_ == 0), s"model trained without stored zeros, differing rows: $withoutZeros")
        val withZeros = differingRows(fromRowsWithZeros, expected, 1e-9)
        assert(withZeros.values.forall(_ == 0), s"model trained with stored zeros, differing rows: $withZeros")
      } finally {
        models.foreach(_.getModel.freeNativeMemory())
      }
    }
  }
}
