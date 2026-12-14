# Copyright (C) Microsoft Corporation. All rights reserved.
# Licensed under the MIT License. See LICENSE in project root for information.

import sys

if sys.version >= "3":
    basestring = str

from synapse.ml.onnx._ImageFeaturizer import _ImageFeaturizer
from pyspark import SparkContext
from pyspark.ml.common import inherit_doc


@inherit_doc
class ImageFeaturizer(_ImageFeaturizer):
    """

    Args:
        name (str): The name of the model in the OnnxHub
        location (str): The location of the model, either on local or HDFS
    """

    def _sync_python_onnx_model(self):
        if self.isSet(self.onnxModel):
            self._set(onnxModel=self._java_obj.getOnnxModel())

    def _copy_python_onnx_model_to_java(self):
        if self.isSet(self.onnxModel):
            empty_param_map = (
                SparkContext._jvm.org.apache.spark.ml.param.ParamMap.empty()
            )
            copied_model = self._java_obj.getOnnxModel().copy(empty_param_map)
            copied_batcher = copied_model.getMiniBatcher().copy(empty_param_map)
            copied_model.setMiniBatcher(copied_batcher)
            self._java_obj.setOnnxModel(copied_model)

    def setModelLocation(self, location):
        self._transfer_params_to_java()
        self._copy_python_onnx_model_to_java()
        self._java_obj = self._java_obj.setModelLocation(location)
        self._sync_python_onnx_model()
        return self

    def setModel(self, name):
        self._transfer_params_to_java()
        self._copy_python_onnx_model_to_java()
        self._java_obj = self._java_obj.setModel(name)
        self._sync_python_onnx_model()
        for param_name in (
            "imageHeight",
            "imageWidth",
            "imageTensorName",
            "outputTensorName",
            "featureTensorName",
        ):
            java_param = self._java_obj.getParam(param_name)
            if self._java_obj.isSet(java_param):
                getter_name = "get" + param_name[0].upper() + param_name[1:]
                getter = getattr(self._java_obj, getter_name)
                self._set(**{param_name: getter()})
        return self

    def setMiniBatchSize(self, size):
        self._transfer_params_to_java()
        self._copy_python_onnx_model_to_java()
        self._java_obj = self._java_obj.setMiniBatchSize(size)
        self._sync_python_onnx_model()
        return self
