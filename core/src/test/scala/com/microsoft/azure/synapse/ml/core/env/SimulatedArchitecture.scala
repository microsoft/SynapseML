// Copyright (C) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License. See LICENSE in project root for information.

package com.microsoft.azure.synapse.ml.core.env

/** Simulates os.arch for SynapseML native loading on the calling thread only.
  * Other threads, including Spark task threads, keep the host architecture.
  */
object SimulatedArchitecture {
  def withArchitecture[T](architecture: String)(body: => T): T = {
    val previous = NativeLoader.setArchitectureOverride(architecture)
    try {
      body
    } finally {
      NativeLoader.setArchitectureOverride(previous)
    }
  }
}
