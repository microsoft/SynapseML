// Copyright (C) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License. See LICENSE in project root for information.

package com.microsoft.azure.synapse.ml.services.ai

import com.microsoft.azure.synapse.ml.services.durable.{DurableRunSpec, DurableRunStore}
import org.apache.spark.sql.types.LongType

/** AIPrompt durable output: the shared run format keyed by generated LONG row identifiers. */
private[ai] object AIPromptDelta extends DurableRunStore(DurableRunSpec(label = "AIPrompt", pathName = "outputPath",
  keyType = LongType, lockFile = ".aiprompt-control.lock", codec = AIPromptStorageCodec))
