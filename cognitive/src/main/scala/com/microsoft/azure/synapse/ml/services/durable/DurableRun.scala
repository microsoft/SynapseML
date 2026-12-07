// Copyright (C) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License. See LICENSE in project root for information.

package com.microsoft.azure.synapse.ml.services.durable

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.types.{DataType, StructField, StructType}

/** Maps a stage's logical schemas to the Delta schemas stored in a durable run. */
private[ml] trait DurableSchemaCodec {
  /** Parses and validates a schema saved in the control table. */
  def readSchema(json: String): StructType

  /** Normalizes the nullability of a schema read back from Delta. */
  def nullable(dataType: DataType): DataType

  /** Returns the stored representation of a logical type. */
  def physical(dataType: DataType): DataType
}

/**
  * Stage conventions for a durable run directory: the stage label and path parameter named in diagnostics,
  * the Spark type of the row key shared by the input snapshot and every outcome table, the same-host lock
  * file and the schema codec.
  */
private[ml] final case class DurableRunSpec(label: String,
                                            pathName: String,
                                            keyType: DataType,
                                            lockFile: String,
                                            codec: DurableSchemaCodec)

/** The single control-table row of a run. The spec only interprets stored schemas, so equality ignores it. */
private[ml] final case class DurableRunManifest(runId: String,
                                                libraryVersion: String,
                                                sparkVersion: String,
                                                fingerprint: String,
                                                inputSchema: String,
                                                outputSchema: String,
                                                bindings: String,
                                                keyColumn: String,
                                                state: String,
                                                inputVersion: Option[Long],
                                                inputCount: Option[Long],
                                                owner: Option[String])(spec: DurableRunSpec) {
  def inputType: StructType = spec.codec.readSchema(inputSchema)
  def outputType: StructType = spec.codec.readSchema(outputSchema)
  def keyed(schema: StructType): StructType =
    StructType(StructField(keyColumn, spec.keyType) +: schema.fields.toSeq)
}

/** A pinned version of an outcome table with its validated number of committed keys. */
private[ml] final case class DurableLedger(version: Long, rows: DataFrame, count: Long)
