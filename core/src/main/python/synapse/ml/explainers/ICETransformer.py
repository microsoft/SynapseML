# Copyright (C) Microsoft Corporation. All rights reserved.
# Licensed under the MIT License. See LICENSE in project root for information.

import json
from typing import Dict, List, Union

from pyspark.ml.common import inherit_doc

from synapse.ml.explainers._ICETransformer import _ICETransformer


@inherit_doc
class ICETransformer(_ICETransformer):
    def _get_features(self, param):
        java_param = self._java_obj.getParam(param.name)
        features = self._java_obj.getOrDefault(java_param)
        return json.loads(java_param.jsonEncode(features))

    def setCategoricalFeatures(self, values: List[Union[str, Dict]]):
        """
        Args:
        values: The list of values that represent categorical features to explain.
        Values are list of dicts with parameters or just a list of names of categorical features
        """
        list_values = []
        for value in values:
            if isinstance(value, str):
                list_values.append({"name": value})
            elif isinstance(value, dict):
                list_values.append(value)
            else:
                pass
        self._java_obj.setCategoricalFeaturesPy(list_values)
        self._set(categoricalFeatures=self._java_obj.getCategoricalFeatures())
        return self

    def getCategoricalFeatures(self):
        return self._get_features(self.categoricalFeatures)

    def setNumericFeatures(self, values: List[Union[str, Dict]]):
        """
        Args:
        values: The list of values that represent numeric features to explain.
        Values are list of dicts with parameters or just a list of names of numeric features
        """
        list_values = []
        for value in values:
            if isinstance(value, str):
                list_values.append({"name": value})
            elif isinstance(value, dict):
                list_values.append(value)
            else:
                pass
        self._java_obj.setNumericFeaturesPy(list_values)
        self._set(numericFeatures=self._java_obj.getNumericFeatures())
        return self

    def getNumericFeatures(self):
        return self._get_features(self.numericFeatures)
