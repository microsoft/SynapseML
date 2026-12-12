// Copyright (C) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License. See LICENSE in project root for information.

package com.microsoft.azure.synapse.ml.recommendation

import com.microsoft.azure.synapse.ml.core.test.fuzzing.{EstimatorFuzzing, TestObject, TransformerFuzzing}
import org.apache.spark.ml.param.ParamMap
import org.apache.spark.ml.recommendation.{ALS, ALSModel}
import org.apache.spark.ml.tuning.ParamGridBuilder
import org.apache.spark.ml.util.{Identifiable, MLReadable}
import org.apache.spark.sql.{DataFrame, Dataset, Row}
import org.apache.spark.sql.types.{DoubleType, StringType}

import java.util.concurrent.ConcurrentLinkedQueue

class RankingTrainValidationSplitSpec extends RankingTestBase with EstimatorFuzzing[RankingTrainValidationSplit] {
  import RankingTrainValidationSplitSpec._

  private def sortedRows(parts: Array[DataFrame]): Seq[Seq[Row]] = {
    parts.map(_.orderBy("user", "item", "rating").collect().toSeq).toSeq
  }

  test("testALS") {

    val tvRecommendationSplit = new RankingTrainValidationSplit()
      .setEstimator(als)
      .setEvaluator(evaluator)
      .setEstimatorParamMaps(paramGrid)
      .setTrainRatio(0.8)
      .setUserCol(recommendationIndexer.getUserOutputCol)
      .setItemCol(recommendationIndexer.getItemOutputCol)
      .setRatingCol("rating")

    val tvModel = tvRecommendationSplit.fit(transformedDf)

    val model = tvModel.getBestModel.asInstanceOf[ALSModel]

    val items = model.recommendForAllUsers(3)
    assert(items.collect()(0)(0) == 1)

    val users = model.recommendForAllItems(3)
    assert(users.collect()(0)(0) == 4)

  }

  test("splitDF preserves string identifiers with and without ratings") {
    import spark.implicits._
    val stringRatings = Seq(
      ("user-a", "item-a", 1.0),
      ("user-a", "item-b", 2.0),
      ("user-b", "item-a", 3.0),
      ("user-b", "item-c", 4.0)
    ).toDF("user", "item", "rating")
    val splitter = new RankingTrainValidationSplit()
      .setUserCol("user")
      .setItemCol("item")
      .setRatingCol("rating")
      .setTrainRatio(0.5)

    val ratedParts = splitter.splitDF(stringRatings)
    ratedParts.foreach(part => {
      assert(part.schema("user").dataType == StringType)
      assert(part.schema("item").dataType == StringType)
      assert(part.schema("rating").dataType == DoubleType)
      assert(part.filter(part("item").isNull).count() == 0)
    })
    val recombinedRatings = ratedParts.reduce(_.unionByName(_))
    assert(recombinedRatings.exceptAll(stringRatings).count() == 0)
    assert(stringRatings.exceptAll(recombinedRatings).count() == 0)

    val stringInteractions = stringRatings.select("user", "item")
    val interactionParts = splitter.splitDF(stringInteractions)
    interactionParts.foreach(part => {
      assert(part.schema("user").dataType == StringType)
      assert(part.schema("item").dataType == StringType)
      assert(part.filter(part("item").isNull).count() == 0)
    })
    val recombinedInteractions = interactionParts.reduce(_.unionByName(_))
    assert(recombinedInteractions.exceptAll(stringInteractions).count() == 0)
    assert(stringInteractions.exceptAll(recombinedInteractions).count() == 0)
  }

  test("splitDF uses the configured seed") {
    import spark.implicits._
    val ratings = (for {
      user <- 1 to 8
      item <- 1 to 32
    } yield (user, item, user.toDouble + item)).toDF("user", "item", "rating")
    val coalescedRatings = ratings.coalesce(1).cache()
    val repartitionedRatings = ratings.repartition(4).cache()
    val reverseOrderedRatings = ratings.orderBy($"item".desc, $"user".desc).coalesce(1).cache()
    try {
      Seq(coalescedRatings, repartitionedRatings, reverseOrderedRatings).foreach(_.count())
      val splitter = new RankingTrainValidationSplit()
        .setUserCol("user")
        .setItemCol("item")
        .setRatingCol("rating")
        .setTrainRatio(0.75)
        .setSeed(2936L)

      def assertSplitIntegrity(input: DataFrame, parts: Array[DataFrame]): Unit = {
        val Array(training, validation) = parts
        val recombined = training.unionByName(validation)
        assert(training.intersect(validation).count() == 0)
        assert(recombined.exceptAll(input).count() == 0)
        assert(input.exceptAll(recombined).count() == 0)
      }

      val coalescedParts = splitter.splitDF(coalescedRatings)
      val repartitionedParts = splitter.splitDF(repartitionedRatings)
      val reverseOrderedParts = splitter.splitDF(reverseOrderedRatings)
      val expectedRows = sortedRows(coalescedParts)

      assert(expectedRows == sortedRows(splitter.splitDF(coalescedRatings)))
      assert(expectedRows == sortedRows(repartitionedParts))
      assert(expectedRows == sortedRows(reverseOrderedParts))
      assertSplitIntegrity(coalescedRatings, coalescedParts)
      assertSplitIntegrity(repartitionedRatings, repartitionedParts)
      assertSplitIntegrity(reverseOrderedRatings, reverseOrderedParts)

      val differentSeedParts = splitter.copy(ParamMap.empty).setSeed(-2936L).splitDF(coalescedRatings)
      // With 8 users and 32 items each, equal 75% training subsets for both seeds are negligibly likely.
      assert(sortedRows(coalescedParts).head != sortedRows(differentSeedParts).head)
    } finally {
      coalescedRatings.unpersist()
      repartitionedRatings.unpersist()
      reverseOrderedRatings.unpersist()
    }
  }

  test("splitDF varies repeated user-item ratings by seed") {
    import spark.implicits._
    val ratings = (1 to 20).map(rating => (1, 1, rating.toDouble)).toDF("user", "item", "rating")
    val coalescedRatings = ratings.coalesce(1).cache()
    val repartitionedRatings = ratings.repartition(4).cache()
    val reverseOrderedRatings = ratings.orderBy($"rating".desc).coalesce(1).cache()
    try {
      Seq(coalescedRatings, repartitionedRatings, reverseOrderedRatings).foreach(_.count())
      val splitter = new RankingTrainValidationSplit()
        .setUserCol("user")
        .setItemCol("item")
        .setRatingCol("rating")
        .setTrainRatio(0.75)

      val topRatings = (16 to 20).map(_.toDouble).toSet
      val validationRatingsBySeed = (0L to 9L).map { seed =>
        splitter.setSeed(seed).splitDF(coalescedRatings)(1)
          .select("rating").as[Double].collect().toSet
      }
      assert(validationRatingsBySeed.exists(_.exists(rating => !topRatings.contains(rating))))

      splitter.setSeed(0L)
      val expectedRows = sortedRows(splitter.splitDF(coalescedRatings))
      assert(expectedRows == sortedRows(splitter.splitDF(repartitionedRatings)))
      assert(expectedRows == sortedRows(splitter.splitDF(reverseOrderedRatings)))
    } finally {
      coalescedRatings.unpersist()
      repartitionedRatings.unpersist()
      reverseOrderedRatings.unpersist()
    }
  }

  test("fit trains and validates on disjoint ratings when minimum-rating filters drop rows") {
    import spark.implicits._
    // Each rating set is fitted once: a later fit on the same data reuses the cached filter results.
    (0 to 3).foreach { dataSeed =>
      // Every user rates the three popular items, so the item filter keeps only those 90 ratings.
      val random = new scala.util.Random(dataSeed)
      val ratings = (for {
        user <- 0 until 30
        item <- 0 until 12
        if item < 3 || random.nextDouble() < 0.6
      } yield (user, item, (1 + random.nextInt(5)).toDouble)).toDF("user", "item", "rating")
      val als = new TrainingRecordingALS()
        .setUserCol("user")
        .setItemCol("item")
        .setRatingCol("rating")
        .setRank(3)
        .setMaxIter(2)
        .setNumUserBlocks(1)
        .setNumItemBlocks(1)
        .setSeed(0)
      val splitter = new ValidationRecordingSplit()
        .setEstimator(als)
        .setEvaluator(new RankingEvaluator().setK(3))
        .setEstimatorParamMaps(new ParamGridBuilder().addGrid(als.regParam, Array(0.1)).build())
        .setUserCol("user")
        .setItemCol("item")
        .setRatingCol("rating")
        .setMinRatingsU(8)
        .setMinRatingsI(25)
      SplitRecorder.clear()
      try {
        splitter.fit(ratings)
        assert(!SplitRecorder.TrainingSplits.isEmpty && !SplitRecorder.ValidationSplits.isEmpty,
          s"data $dataSeed: no splits recorded")
        // fit first trains on the training split, then refits the best parameters on all ratings.
        val training = SplitRecorder.TrainingSplits.peek()
        val validation = SplitRecorder.ValidationSplits.peek()
        val filtered = splitter.filterRatings(ratings.dropDuplicates())
          .select("user", "item", "rating").as[(Int, Int, Double)].collect().toSet
        assert(filtered.size < ratings.count(), s"data $dataSeed: the filters should drop ratings")
        assert(validation.nonEmpty, s"data $dataSeed: no validation ratings")
        assert(training.intersect(validation).isEmpty,
          s"data $dataSeed: ${training.intersect(validation).size} ratings are in both training and validation")
        assert(training ++ validation == filtered,
          s"data $dataSeed: ${(filtered -- training -- validation).size} filtered ratings are in neither split")
      } finally {
        ratings.unpersist()
      }
    }
  }

  override def testObjects(): Seq[TestObject[RankingTrainValidationSplit]] = {
    List(new TestObject(rankingTrainValidationSplit, transformedDf))
  }

  override def reader: MLReadable[_] = RankingTrainValidationSplit

  override def modelReader: MLReadable[_] = RankingTrainValidationSplitModel
}

object RankingTrainValidationSplitSpec {
  type Rating = (Int, Int, Double)

  /** Ratings that fit trained and validated on, recorded at the moment fit used them. */
  object SplitRecorder {
    val TrainingSplits = new ConcurrentLinkedQueue[Set[Rating]]()
    val ValidationSplits = new ConcurrentLinkedQueue[Set[Rating]]()

    def record(queue: ConcurrentLinkedQueue[Set[Rating]], ratings: DataFrame): Unit = {
      queue.add(ratings.select("user", "item", "rating").collect()
        .map(row => (row.getInt(0), row.getInt(1), row.getDouble(2))).toSet)
    }

    def clear(): Unit = {
      TrainingSplits.clear()
      ValidationSplits.clear()
    }
  }

  // These stages live in an object, so FuzzingTest skips them as nested test classes.
  class TrainingRecordingALS(uid: String) extends ALS(uid) {
    def this() = this(Identifiable.randomUID("TrainingRecordingALS"))

    override def fit(dataset: Dataset[_]): ALSModel = {
      SplitRecorder.record(SplitRecorder.TrainingSplits, dataset.toDF())
      super.fit(dataset)
    }
  }

  class ValidationRecordingSplit(uid: String) extends RankingTrainValidationSplit(uid) {
    def this() = this(Identifiable.randomUID("ValidationRecordingSplit"))

    override def prepareTestData(validationDataset: DataFrame, recs: DataFrame, k: Int): Dataset[_] = {
      SplitRecorder.record(SplitRecorder.ValidationSplits, validationDataset)
      super.prepareTestData(validationDataset, recs, k)
    }
  }
}

class RankingTrainValidationSplitModelSpec extends RankingTestBase with
  TransformerFuzzing[RankingTrainValidationSplitModel] {
  override def testObjects(): Seq[TestObject[RankingTrainValidationSplitModel]] = {
    List(new TestObject(rankingTrainValidationSplit.fit(transformedDf), transformedDf))
  }

  override def reader: MLReadable[_] = RankingTrainValidationSplitModel
}
