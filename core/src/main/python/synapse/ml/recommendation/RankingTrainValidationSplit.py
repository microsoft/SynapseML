# Copyright (C) Microsoft Corporation. All rights reserved.
# Licensed under the MIT License. See LICENSE in the project root for information.

import sys
import warnings

if sys.version >= "3":
    basestring = str

from pyspark.ml.param import Params
from pyspark.ml.tuning import _ValidatorParams
from pyspark.ml.wrapper import JavaParams
from synapse.ml.recommendation._RankingTrainValidationSplit import (
    _RankingTrainValidationSplit,
)


class RankingTrainValidationSplit(_ValidatorParams, _RankingTrainValidationSplit):
    """
    Python wrapper which delegates most behavior to the generated
    `_RankingTrainValidationSplit`, but integrates with PySpark's
    `_ValidatorParams` machinery so that `estimatorParamMaps` is always
    available for `_to_java` and for persistence.
    """

    def __init__(self, estimatorParamMaps=None, evaluator=None, **kwargs):
        # Ensure we always have at least one ParamMap so that
        # _ValidatorParams._to_java_impl(self) can call
        # getEstimatorParamMaps() without hitting a KeyError, and so that
        # the Scala side's require(nonEmpty) passes.
        if estimatorParamMaps is None:
            estimatorParamMaps = [dict()]

        # Provide a sensible default evaluator that matches the Scala side
        # expectations if the caller does not supply one explicitly.
        if evaluator is None:
            from synapse.ml.recommendation import RankingEvaluator

            evaluator = RankingEvaluator().setK(3).setNItems(10)

        _RankingTrainValidationSplit.__init__(
            self, estimatorParamMaps=estimatorParamMaps, **kwargs
        )

        # Seed the evaluator Param used by PySpark's _ValidatorParams
        # implementation so that getEvaluator/getOrDefault work correctly
        # under PySpark 4.
        self._set(evaluator=evaluator)

    def getEstimatorParamMaps(self):
        # Delegate to the generated implementation so that there is a single
        # source of truth for this parameter; _ValidatorParams._to_java_impl
        # will call this method.
        return _RankingTrainValidationSplit.getEstimatorParamMaps(self)

    def _transfer_params_from_java(self, include_defaults=False):
        super()._transfer_params_from_java(include_defaults)

        validator_params = (self.estimator, self.estimatorParamMaps, self.evaluator)
        set_validator_params = [
            self._java_obj.isSet(self._java_obj.getParam(param.name))
            for param in validator_params
        ]
        if not all(set_validator_params):
            if any(set_validator_params):
                warnings.warn(
                    f"RankingTrainValidationSplit {self.uid} kept raw Java validator "
                    "values "
                    "because estimator, evaluator, and estimatorParamMaps are not "
                    "all set on the Java object; fit()/save() will fail while these "
                    "raw values remain.",
                    UserWarning,
                    stacklevel=6,
                )
            return

        try:
            estimator, epms, evaluator = _ValidatorParams._from_java_impl(
                self._java_obj,
            )
        except (
            ImportError,
            ValueError,
            TypeError,
            AttributeError,
            NotImplementedError,
        ) as exc:
            warnings.warn(
                f"RankingTrainValidationSplit {self.uid} kept raw Java validator "
                "values "
                "because PySpark could not build Python wrappers: "
                f"{type(exc).__name__}: {exc}; fit()/save() will fail while these "
                "raw values remain.",
                UserWarning,
                stacklevel=6,
            )
            return

        java_epms = self._java_obj.getEstimatorParamMaps()
        if any(len(epm) < java_epm.size() for epm, java_epm in zip(epms, java_epms)):
            warnings.warn(
                f"RankingTrainValidationSplit {self.uid} kept raw Java validator "
                "values because a grid entry could not be mapped to the estimator's "
                "params (lossy grid); fit()/save() will fail while these raw values "
                "remain.",
                UserWarning,
                stacklevel=6,
            )
            return

        self._set(
            estimator=estimator,
            estimatorParamMaps=epms,
            evaluator=evaluator,
        )

    def copy(self, extra=None):
        if extra is None:
            extra = {}
        copied = Params.copy(self, extra)
        if self._java_obj is not None:
            copied._java_obj = self._java_obj.copy(self._empty_java_param_map())
        if copied.isSet(copied.estimator) and isinstance(copied.getEstimator(), Params):
            copied.setEstimator(copied.getEstimator().copy(extra))
        if copied.isSet(copied.evaluator) and isinstance(copied.getEvaluator(), Params):
            copied.setEvaluator(copied.getEvaluator().copy(extra))
        return copied

    def _to_java(self):
        estimator, epms, evaluator = _ValidatorParams._to_java_impl(self)

        _java_obj = JavaParams._new_java_obj(
            "com.microsoft.azure.synapse.ml.recommendation.RankingTrainValidationSplit",
            self.uid,
        )
        _java_obj.setEstimatorParamMaps(epms)
        _java_obj.setEvaluator(evaluator)
        _java_obj.setEstimator(estimator)
        _java_obj.setTrainRatio(self.getTrainRatio())
        _java_obj.setSeed(self.getSeed())
        _java_obj.setItemCol(self.getItemCol())
        _java_obj.setUserCol(self.getUserCol())
        _java_obj.setRatingCol(self.getRatingCol())
        _java_obj.setMinRatingsU(self.getMinRatingsU())
        _java_obj.setMinRatingsI(self.getMinRatingsI())
        _java_obj.setParallelism(self.getParallelism())

        return _java_obj

    def _fit(self, dataset):
        model = self._to_java().fit(dataset._jdf)
        return self._create_model(model)
