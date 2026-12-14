// Copyright (C) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License. See LICENSE in project root for information.

package com.microsoft.azure.synapse.ml.services.ai

import com.microsoft.azure.synapse.ml.services.durable.{DurableRunManifest, DurableRunSpec, DurableRunStore}
import org.apache.spark.sql.functions.{col, concat, lit}
import org.apache.spark.sql.types.{StringType, StructField, StructType}

import java.util.UUID
import scala.collection.mutable

/** Shared durable storage that AIPrompt does not exercise: caller-supplied STRING keys and two outcome tables. */
class AIPromptDurableStoreSuite extends AIPromptOutputTestBase {
  private val key = "documentId"
  private val store = new DurableRunStore(
    DurableRunSpec("Durable", "path", StringType, ".durable-control.lock", AIPromptStorageCodec))
  private val outcomes = Map("handles" -> ("handle", concat(lit("op-"), col(key))),
    "results" -> ("answer", concat(lit("answer-"), col("text"))))

  private def keyed(manifest: DurableRunManifest, field: String): StructType =
    manifest.keyed(StructType(Seq(StructField(field, StringType))))

  test("string-keyed runs commit sequential outcome tables in bounded batches and resume pending keys") {
    delta()
    val session = spark
    import session.implicits._
    val root = store.qualify(spark, path())
    val owner = UUID.randomUUID().toString
    val manifest = DurableRunManifest(UUID.randomUUID().toString, "test", spark.version, "fingerprint",
      AIPromptStorageCodec.schemaJson(StructType(Seq(StructField("text", StringType)))),
      AIPromptStorageCodec.schemaJson(StructType(Seq(StructField("answer", StringType)))), "{}", key,
      "initializing", None, None, Some(owner))(store.spec)
    store.create(spark, root, manifest, () => ())
    store.writeInput(root, Seq("doc-c" -> "three", "doc-a" -> "one", "doc-b" -> "two").toDF(key, "text"))
    val (inputVersion, snapshot) = store.pinInput(spark, root, manifest)
    outcomes.foreach { case (name, (field, _)) => store.createOutcomes(spark, root, name, keyed(manifest, field)) }
    val ready = store.ready(spark, root, manifest, owner, inputVersion, store.keyCount(snapshot, key))

    val batches = mutable.ArrayBuffer.empty[Seq[Any]]
    def commit(token: String, table: String, event: String => Unit = _ => ()): Unit = {
      val (field, value) = outcomes(table)
      store.commitBatches(spark, root, ready, token, table, keyed(ready, field), 2, event) { (input, keys) =>
        batches += keys
        input.filter(store.column(key).isin(keys: _*)).select(store.column(key), value.as(field))
      }
    }
    intercept[IllegalStateException] {
      commit(owner, "handles", event => if (event == "batch_committed") throw new IllegalStateException("stop"))
    }
    assert(store.ledger(spark, root, ready, "handles", keyed(ready, "handle")).count == 2)
    store.releaseOwner(spark, root, owner, confirmStopped = true)
    val resumed = store.acquire(spark, root, store.control(spark, root))
    commit(resumed, "handles")
    commit(resumed, "results")
    assert(batches.map(_.size) == Seq(2, 1, 2, 1))
    assert(batches.take(2).flatten.toSet == Set("doc-a", "doc-b", "doc-c"))
    store.complete(spark, root, ready, resumed)

    val (_, done) = store.open(spark, root)
    assert(done.state == "complete" && done.owner.isEmpty)
    val answers = store.ledger(spark, root, done, "results", keyed(done, "answer")).rows.collect()
      .map(row => row.getString(0) -> row.getString(1)).toMap
    assert(answers == Map("doc-a" -> "answer-one", "doc-b" -> "answer-two", "doc-c" -> "answer-three"))
    Seq("doc-z" -> "op-doc-z").toDF(key, "handle").write.format("delta").mode("append")
      .save(store.child(root, "handles"))
    val error = intercept[IllegalArgumentException] {
      store.ledger(spark, root, done, "handles", keyed(done, "handle"))
    }
    assert(error.getMessage.contains("Durable handles contain unknown row keys"))
  }
}
