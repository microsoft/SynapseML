# Copyright (C) Microsoft Corporation. All rights reserved.
# Licensed under the MIT License. See LICENSE in the project root for information.

import sys

if sys.version >= "3":
    basestring = str

from synapse.ml.recommendation._RankingTrainValidationSplitModel import (
    _RankingTrainValidationSplitModel,
)
from pyspark.ml.util import *


# Load information from java_stage to the instance.
@inherit_doc
class RankingTrainValidationSplitModel(_RankingTrainValidationSplitModel):
    def _transfer_params_from_java(self, include_defaults=False):
        super()._transfer_params_from_java(include_defaults=include_defaults)
        # py4j returns the JVM Seq[Double] as an opaque JavaObject; copy it into a list.
        java_param = self._java_obj.getParam("validationMetrics")
        if self._java_obj.isSet(java_param):
            metrics = self._java_obj.getOrDefault(java_param)
            values = [float(metrics.apply(i)) for i in range(metrics.size())]
            self._set(validationMetrics=values)

    def recommendForAllUsers(self, numItems):
        return self._call_java("recommendForAllUsers", numItems)

    def recommendForAllItems(self, numUsers):
        return self._call_java("recommendForAllItems", numUsers)
