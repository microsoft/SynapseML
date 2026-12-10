// Copyright (C) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License. See LICENSE in project root for information.

package com.microsoft.azure.synapse.ml.recommendation

import com.microsoft.azure.synapse.ml.core.test.base.TestBase

class RankingEvaluatorSpec extends TestBase {

  import spark.implicits._

  test("documented metrics evaluate through the public API") {
    val df = Seq((Array(2, 1, 3), Array(1, 3)))
      .toDF("prediction", "label")

    val evaluator = new RankingEvaluator()
      .setK(2)
      .setNItems(3)
    val metrics = evaluator.getMetricsMap(df)
    val metricsInMap = Seq("ndcgAt", "map", "mapk", "precisionAtk", "recallAtK", "diversityAtK",
      "maxDiversity", "mrr", "fcp")

    metricsInMap.foreach { metricName =>
      assert(evaluator.setMetricName(metricName).evaluate(df) == metrics(metricName))
    }

    // The only hit in the top 2 is at rank 2: MAP@2 = (1/2) / min(2, 2), while precision@2 is 0.5.
    val expectedMapAtTwo = 0.25
    assert(evaluator.setMetricName("mapk").evaluate(df) == expectedMapAtTwo)
  }

  test("metric names survive save and load") {
    val df = Seq((Array(1, 2, 3), Array(1, 3)))
      .toDF("prediction", "label")

    Seq("precisionAtk", "mapk").foreach { metricName =>
      val path = tmpDir.resolve(metricName).toString
      val evaluator = new RankingEvaluator()
        .setK(2)
        .setNItems(3)
        .setMetricName(metricName)

      evaluator.write.overwrite().save(path)

      val loaded = RankingEvaluator.load(path)
      assert(loaded.getMetricName == metricName)
      assert(loaded.getK == 2)
      assert(loaded.getNItems == 3)
      assert(loaded.evaluate(df) == evaluator.evaluate(df))
    }
  }

  test("unknown metric names are rejected") {
    assertThrows[IllegalArgumentException](new RankingEvaluator().setMetricName("precisionAtK"))
  }

  test("testAllTrue") {
    val df = Seq((Array(1, 2, 3), Array(1, 2, 3)))
      .toDF("prediction", "label")

    val evaluator = new RankingEvaluator()
      .setK(3)
      .setNItems(3)

    val map = evaluator.getMetricsMap(df)
    assert(map("map") == 1.0)
    assert(map("maxDiversity") == 1.0)
    assert(map("diversityAtK") == 1.0)
    assert(map("ndcgAt") == 1.0)
    assert(map("precisionAtk") == 1.0)
    assert(map("mrr") == 1.0)
    assert(map("fcp") == 1.0)
  }

  test("testAllMiss") {
    val df = Seq((Array(4, 5, 6), Array(1, 2, 3)))
      .toDF("prediction", "label")

    val evaluator = new RankingEvaluator()
      .setK(3)
      .setNItems(6)

    val map = evaluator.getMetricsMap(df)
    assert(map("map") == 0.0)
    assert(map("maxDiversity") == 1.0)
    assert(map("diversityAtK") == 0.5)
    assert(map("ndcgAt") == 0.0)
    assert(map("precisionAtk") == 0.0)
    assert(map("mrr") == 0.0)
    assert(map("fcp") == 0.0)
  }

  test("testOrder") {
    val df = Seq((Array(3, 2, 1), Array(1, 2, 3)))
      .toDF("prediction", "label")

    val evaluator = new RankingEvaluator()
      .setK(3)
      .setNItems(3)

    val map = evaluator.getMetricsMap(df)
    assert(map("map") == 1.0)
    assert(map("maxDiversity") == 1.0)
    assert(map("diversityAtK") == 1.0)
    assert(map("ndcgAt") == 1.0)
    assert(map("precisionAtk") == 1.0)
    assert(map("mrr") == 1.0)
    assert(map("fcp") == 0.3333333333333333)
  }

  test("testExtra") {
    val df = Seq((Array(1, 2, 3, 4, 5, 6), Array(1, 2, 3)))
      .toDF("prediction", "label")

    val evaluator = new RankingEvaluator()
      .setK(6)
      .setNItems(6)

    val map = evaluator.getMetricsMap(df)
    assert(map("map") == 1.0)
    assert(map("maxDiversity") == 1.0)
    assert(map("diversityAtK") == 1.0)
    assert(map("recallAtK") == 0.5)
    assert(map("ndcgAt") == 1.0)
    assert(map("precisionAtk") == 0.5)
    assert(map("mrr") == 1.0)
    assert(map("fcp") == 1.0)
  }
  test("testMapk") {
    val df = Seq((Array(1, 2, 3), Array(1, 2, 3)))
      .toDF("prediction", "label")

    val evaluator = new RankingEvaluator()
      .setK(3)
      .setNItems(3)
      .setMetricName("mapk")

    assert(evaluator.evaluate(df) == 1.0)
  }
}
