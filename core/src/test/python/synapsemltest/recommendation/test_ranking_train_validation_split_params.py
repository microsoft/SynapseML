# Copyright (C) Microsoft Corporation. All rights reserved.
# Licensed under the MIT License. See LICENSE in project root for information.

import shutil
import tempfile
import unittest
import warnings
from unittest.mock import MagicMock, patch

from pyspark.ml import Pipeline
from pyspark.ml.param import Params
from pyspark.ml.recommendation import ALS
from pyspark.ml.tuning import ParamGridBuilder, _ValidatorParams
from synapse.ml.core.init_spark import init_spark
from synapse.ml.core.schema.Utils import ComplexParamsMixin
from synapse.ml.recommendation import RankingEvaluator
from synapse.ml.recommendation import RankingTrainValidationSplit
from synapse.ml.recommendation import RankingTrainValidationSplitModel

spark = init_spark()


class RankingTrainValidationSplitParamsSpec(unittest.TestCase):
    def test_custom_params_survive_save_load(self):
        als = ALS(userCol="user", itemCol="item", ratingCol="rating")
        param_grid = ParamGridBuilder().addGrid(als.regParam, [0.1]).build()
        split = (
            RankingTrainValidationSplit(
                estimator=als,
                evaluator=RankingEvaluator(),
            )
            .setEstimatorParamMaps(param_grid)
            .setMinRatingsU(11)
            .setMinRatingsI(13)
            .setParallelism(4)
        )

        java_split = split._to_java()  # the JVM estimator that fit() and save() use
        self.assertEqual(java_split.getMinRatingsU(), 11)
        self.assertEqual(java_split.getMinRatingsI(), 13)
        self.assertEqual(java_split.getParallelism(), 4)

        key = "spark.synapseml.legacy.allowUnsafeJavaDeserialization"
        previous = spark.conf.get(key, None)
        directory = tempfile.mkdtemp()

        try:
            path = directory + "/ranking-train-validation-split"
            split.write().overwrite().save(path)
            # estimatorParamMaps is Java-serialized; this test trusts the file it just wrote.
            spark.conf.set(key, "true")
            loaded = RankingTrainValidationSplit.load(path)

            self.assertEqual(loaded.getMinRatingsU(), 11)
            self.assertEqual(loaded.getMinRatingsI(), 13)
            self.assertEqual(loaded.getParallelism(), 4)
        finally:
            if previous is None:
                spark.conf.unset(key)
            else:
                spark.conf.set(key, previous)
            shutil.rmtree(directory)

    def test_public_load_warns_when_wrapper_conversion_is_not_implemented(self):
        als = ALS(userCol="user", itemCol="item", ratingCol="rating")
        split = RankingTrainValidationSplit(
            estimator=als,
            evaluator=RankingEvaluator(),
        ).setEstimatorParamMaps(
            ParamGridBuilder().addGrid(als.regParam, [0.1]).build(),
        )

        key = "spark.synapseml.legacy.allowUnsafeJavaDeserialization"
        previous = spark.conf.get(key, None)
        try:
            with tempfile.TemporaryDirectory() as directory:
                path = directory + "/ranking-train-validation-split"
                split.write().overwrite().save(path)
                # estimatorParamMaps is Java-serialized; this test trusts its own artifact.
                spark.conf.set(key, "true")

                with warnings.catch_warnings(record=True) as caught:
                    warnings.simplefilter("always")
                    with patch.object(
                        _ValidatorParams,
                        "_from_java_impl",
                        side_effect=NotImplementedError("no wrapper"),
                    ):
                        loaded = RankingTrainValidationSplit.load(path)

                fallback_warnings = [
                    warning
                    for warning in caught
                    if warning.category is UserWarning
                    and "kept raw Java validator values" in str(warning.message)
                ]
                self.assertEqual(len(fallback_warnings), 1)
                fallback_warning = fallback_warnings[0]
                self.assertIn(split.uid, str(fallback_warning.message))
                self.assertIn(
                    "NotImplementedError: no wrapper",
                    str(fallback_warning.message),
                )
                self.assertNotIsInstance(loaded.getEstimator(), Params)
                self.assertEqual(fallback_warning.filename, __file__)
        finally:
            if previous is None:
                spark.conf.unset(key)
            else:
                spark.conf.set(key, previous)

    def test_loaded_splitter_can_fit_and_save_inside_pipeline(self):
        ratings = spark.createDataFrame(
            [
                (user, item, float(1 + (user * item) % 5))
                for user in range(10)
                for item in range(8)
            ],
            "user int, item int, rating double",
        )
        als = ALS(
            userCol="user",
            itemCol="item",
            ratingCol="rating",
            maxIter=1,
            seed=0,
        )
        split = RankingTrainValidationSplit(
            estimator=als,
            evaluator=RankingEvaluator(k=3),
        ).setEstimatorParamMaps(
            ParamGridBuilder().addGrid(als.regParam, [0.1]).build(),
        )

        key = "spark.synapseml.legacy.allowUnsafeJavaDeserialization"
        previous = spark.conf.get(key, None)
        try:
            with tempfile.TemporaryDirectory() as directory:
                split_path = directory + "/split"
                resaved_path = directory + "/resaved-split"
                pipeline_path = directory + "/pipeline"
                copied_pipeline_path = directory + "/copied-pipeline"
                split.write().overwrite().save(split_path)
                Pipeline(stages=[split]).write().overwrite().save(pipeline_path)

                # estimatorParamMaps is Java-serialized; this test trusts its own artifacts.
                spark.conf.set(key, "true")
                loaded = RankingTrainValidationSplit.load(split_path)

                self.assertIsInstance(loaded.getEstimator(), ALS)
                self.assertEqual(loaded.getEstimator().getMaxIter(), 1)
                self.assertIsInstance(loaded.getEvaluator(), RankingEvaluator)
                self.assertEqual(
                    loaded.getEstimatorParamMaps()[0][loaded.getEstimator().regParam],
                    0.1,
                )
                self.assertEqual(loaded.getEvaluator().getK(), 3)
                loaded_copy = loaded.copy()
                self.assertIsNot(loaded_copy._java_obj, loaded._java_obj)
                self.assertIsInstance(loaded_copy.getEstimator(), ALS)
                self.assertEqual(loaded_copy.getEvaluator().getK(), 3)
                model = loaded.fit(ratings)
                self.assertIsInstance(model, RankingTrainValidationSplitModel)
                loaded.fit(ratings, {loaded.trainRatio: 0.8})
                loaded.write().overwrite().save(resaved_path)

                reloaded = RankingTrainValidationSplit.load(resaved_path)
                self.assertIsInstance(reloaded.getEstimator(), ALS)
                self.assertIsInstance(reloaded.getEvaluator(), RankingEvaluator)
                self.assertEqual(
                    reloaded.getEstimatorParamMaps()[0][
                        reloaded.getEstimator().regParam
                    ],
                    0.1,
                )
                self.assertEqual(reloaded.getEvaluator().getK(), 3)

                split.fit(ratings, {split.trainRatio: 0.8})

                loaded_pipeline = Pipeline.load(pipeline_path)
                loaded_pipeline.fit(ratings)
                loaded_stage = loaded_pipeline.getStages()[0]
                self.assertIsInstance(loaded_stage.getEstimator(), ALS)
                self.assertEqual(
                    loaded_stage.getEstimatorParamMaps()[0][
                        loaded_stage.getEstimator().regParam
                    ],
                    0.1,
                )
                self.assertEqual(loaded_stage.getEvaluator().getK(), 3)
                loaded_pipeline.copy().write().overwrite().save(copied_pipeline_path)
        finally:
            if previous is None:
                spark.conf.unset(key)
            else:
                spark.conf.set(key, previous)

    def test_java_transfer_keeps_raw_values_when_validator_params_are_incomplete(self):
        self._assert_java_transfer_falls_back(
            is_set=[True, False, True],
            warning_pattern="not all set on the Java object",
        )

    def test_java_transfer_does_not_warn_when_validator_params_are_unset(self):
        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always")
            self._assert_java_transfer_falls_back(is_set=[False, False, False])

        self._assert_no_java_transfer_fallback_warning(caught)

    def test_java_transfer_keeps_raw_values_when_wrapper_conversion_fails(self):
        for error in (
            ImportError,
            ValueError,
            TypeError,
            AttributeError,
            NotImplementedError,
        ):
            with self.subTest(error=error.__name__):
                self._assert_java_transfer_falls_back(
                    conversion_error=error("wrapper conversion failed"),
                    warning_pattern=(
                        "PySpark could not build Python wrappers: "
                        f"{error.__name__}: wrapper conversion failed"
                    ),
                )

    def test_java_transfer_keeps_raw_values_when_grid_conversion_is_lossy(self):
        self._assert_java_transfer_falls_back(
            java_grid_size=2,
            warning_pattern="lossy grid",
        )

    def test_java_transfer_does_not_warn_when_conversion_succeeds(self):
        split = RankingTrainValidationSplit()
        java_obj = MagicMock()
        java_obj.getParam.side_effect = lambda name: name
        java_obj.isSet.return_value = True
        java_epm = MagicMock()
        java_epm.size.return_value = 1
        java_obj.getEstimatorParamMaps.return_value = [java_epm]
        split._java_obj = java_obj

        estimator = object()
        epms = [{split.trainRatio: 0.8}]
        evaluator = object()
        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always")
            with patch.object(
                ComplexParamsMixin, "_transfer_params_from_java"
            ), patch.object(
                _ValidatorParams,
                "_from_java_impl",
                return_value=(estimator, epms, evaluator),
            ):
                split._transfer_params_from_java()

        self._assert_no_java_transfer_fallback_warning(caught)
        self.assertIs(split.getEstimator(), estimator)
        self.assertIs(split.getEstimatorParamMaps(), epms)
        self.assertIs(split.getEvaluator(), evaluator)

    def test_copy_keeps_raw_non_params_estimator_and_evaluator(self):
        split = RankingTrainValidationSplit()
        raw_estimator = object()
        raw_evaluator = object()
        split._set(estimator=raw_estimator, evaluator=raw_evaluator)

        copied = split.copy()

        self.assertIs(copied.getEstimator(), raw_estimator)
        self.assertIs(copied.getEvaluator(), raw_evaluator)

    def test_copy_deep_copies_estimator_and_evaluator_overrides(self):
        original_estimator = ALS(rank=3)
        original_evaluator = RankingEvaluator(k=5)
        split = RankingTrainValidationSplit(
            estimator=original_estimator,
            evaluator=original_evaluator,
        )
        estimator_override = ALS(rank=7)
        evaluator_override = RankingEvaluator(k=10)

        copied = split.copy(
            {
                split.evaluator: evaluator_override,
                split.estimator: estimator_override,
            },
        )

        self.assertEqual(copied.getEvaluator().getK(), 10)
        self.assertEqual(copied.getEstimator().getRank(), 7)
        self.assertIsNot(copied.getEvaluator(), evaluator_override)
        self.assertIsNot(copied.getEstimator(), estimator_override)
        self.assertIs(split.getEvaluator(), original_evaluator)
        self.assertIs(split.getEstimator(), original_estimator)
        self.assertEqual(split.getEvaluator().getK(), 5)
        self.assertEqual(split.getEstimator().getRank(), 3)

    def _assert_java_transfer_falls_back(
        self,
        is_set=None,
        conversion_error=None,
        java_grid_size=None,
        warning_pattern=None,
    ):
        split = RankingTrainValidationSplit()
        raw_estimator = object()
        raw_epms = object()
        raw_evaluator = object()
        split._set(
            estimator=raw_estimator,
            estimatorParamMaps=raw_epms,
            evaluator=raw_evaluator,
        )

        java_obj = MagicMock()
        java_obj.getParam.side_effect = lambda name: name
        java_obj.isSet.side_effect = is_set or [True, True, True]
        java_epm = MagicMock()
        java_epm.size.return_value = java_grid_size or 1
        java_obj.getEstimatorParamMaps.return_value = [java_epm]
        split._java_obj = java_obj

        converted = (object(), [{split.trainRatio: 0.8}], object())
        conversion = patch.object(
            _ValidatorParams,
            "_from_java_impl",
            side_effect=conversion_error,
            return_value=converted,
        )
        with patch.object(
            ComplexParamsMixin, "_transfer_params_from_java"
        ), conversion as convert:
            if warning_pattern is None:
                split._transfer_params_from_java()
            else:
                with self.assertWarnsRegex(
                    UserWarning,
                    f"{split.uid}.*{warning_pattern}",
                ):
                    split._transfer_params_from_java()

        if is_set is None:
            convert.assert_called_once_with(java_obj)
        else:
            convert.assert_not_called()
        self.assertIs(split.getEstimator(), raw_estimator)
        self.assertIs(split.getEstimatorParamMaps(), raw_epms)
        self.assertIs(split.getEvaluator(), raw_evaluator)

    def _assert_no_java_transfer_fallback_warning(self, caught):
        self.assertFalse(
            any(
                "kept raw Java validator values" in str(warning.message)
                for warning in caught
            )
        )


if __name__ == "__main__":
    unittest.main()
