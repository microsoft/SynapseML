// Copyright (C) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License. See LICENSE in project root for information.

package com.microsoft.azure.synapse.ml.recommendation

import com.microsoft.azure.synapse.ml.core.test.fuzzing.{EstimatorFuzzing, TestObject, TransformerFuzzing}
import org.apache.spark.ml.param.ParamMap
import org.apache.spark.ml.recommendation.ALSModel
import org.apache.spark.ml.util.MLReadable
import org.apache.spark.sql.{DataFrame, Row}
import org.apache.spark.sql.types.{DoubleType, StringType}

class RankingTrainValidationSplitSpec extends RankingTestBase with EstimatorFuzzing[RankingTrainValidationSplit] {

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

      def sortedRows(parts: Array[DataFrame]): Seq[Seq[Row]] = {
        parts.map(_.orderBy("user", "item", "rating").collect().toSeq).toSeq
      }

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

      def sortedRows(parts: Array[DataFrame]): Seq[Seq[Row]] = {
        parts.map(_.orderBy("user", "item", "rating").collect().toSeq).toSeq
      }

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

  override def testObjects(): Seq[TestObject[RankingTrainValidationSplit]] = {
    List(new TestObject(rankingTrainValidationSplit, transformedDf))
  }

  override def reader: MLReadable[_] = RankingTrainValidationSplit

  override def modelReader: MLReadable[_] = RankingTrainValidationSplitModel
}

class RankingTrainValidationSplitModelSpec extends RankingTestBase with
  TransformerFuzzing[RankingTrainValidationSplitModel] {
  override def testObjects(): Seq[TestObject[RankingTrainValidationSplitModel]] = {
    List(new TestObject(rankingTrainValidationSplit.fit(transformedDf), transformedDf))
  }

  override def reader: MLReadable[_] = RankingTrainValidationSplitModel
}
