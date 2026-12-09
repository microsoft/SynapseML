# Copyright (C) Microsoft Corporation. All rights reserved.
# Licensed under the MIT License. See LICENSE in project root for information.

import unittest

import matplotlib

matplotlib.use("Agg")

import matplotlib.pyplot as plt
import numpy as np
import pandas as pd

from synapse.ml.plot.plot import confusionMatrix


class ConfusionMatrixTest(unittest.TestCase):
    def tearDown(self):
        plt.close("all")

    def test_missing_class_is_preserved(self):
        data = pd.DataFrame(
            {
                "label": [0.0, 0.0, 1.0],
                "prediction": [0.0, 1.0, 1.0],
            },
        )

        confusionMatrix(data, "label", "prediction", ["cat", "dog", "bird"])

        normalized = np.asarray(plt.gca().images[-1].get_array())
        np.testing.assert_allclose(
            normalized,
            np.array(
                [
                    [0.5, 0.5, 0.0],
                    [0.0, 1.0, 0.0],
                    [0.0, 0.0, 0.0],
                ],
            ),
        )
        self.assertFalse(np.isnan(normalized).any())

    def test_missing_middle_class_keeps_label_positions(self):
        data = pd.DataFrame(
            {
                "label": [0.0, 0.0, 0.0, 2.0, 2.0],
                "prediction": [0.0, 0.0, 2.0, 2.0, 2.0],
            },
        )

        confusionMatrix(data, "label", "prediction", ["cat", "dog", "bird"])

        normalized = np.asarray(plt.gca().images[-1].get_array())
        np.testing.assert_allclose(
            normalized,
            np.array(
                [
                    [2 / 3, 0.0, 1 / 3],
                    [0.0, 0.0, 0.0],
                    [0.0, 0.0, 1.0],
                ],
            ),
        )
        self.assertFalse(np.isnan(normalized).any())

    def test_all_classes_present_is_unchanged(self):
        data = pd.DataFrame(
            {
                "label": [0.0, 0.0, 1.0, 1.0, 2.0, 2.0],
                "prediction": [0.0, 1.0, 1.0, 2.0, 2.0, 0.0],
            },
        )

        confusionMatrix(data, "label", "prediction", ["cat", "dog", "bird"])

        normalized = np.asarray(plt.gca().images[-1].get_array())
        np.testing.assert_allclose(
            normalized,
            np.array(
                [
                    [0.5, 0.5, 0.0],
                    [0.0, 0.5, 0.5],
                    [0.5, 0.0, 0.5],
                ],
            ),
        )
        self.assertFalse(np.isnan(normalized).any())

    def test_string_classes_keep_inferred_labels(self):
        data = pd.DataFrame(
            {
                "label": ["cat", "cat", "dog", "dog", "bird", "bird"],
                "prediction": ["cat", "dog", "dog", "bird", "bird", "cat"],
            },
        )

        confusionMatrix(data, "label", "prediction", ["bird", "cat", "dog"])

        normalized = np.asarray(plt.gca().images[-1].get_array())
        np.testing.assert_allclose(
            normalized,
            np.array(
                [
                    [0.5, 0.5, 0.0],
                    [0.0, 0.5, 0.5],
                    [0.5, 0.0, 0.5],
                ],
            ),
        )
        self.assertFalse(np.isnan(normalized).any())

    def test_value_labels_match_by_value(self):
        cases = {
            # Class 3 is absent; the values must not be read as 0-based indices.
            "numeric": (
                [1.0, 1.0, 2.0, 2.0],
                [1.0, 2.0, 2.0, 2.0],
                [1, 2, 3],
                [[0.5, 0.5, 0.0], [0.0, 1.0, 0.0], [0.0, 0.0, 0.0]],
            ),
            # "bird" is absent and the labels are not in sorted order.
            "string": (
                ["cat", "cat", "dog"],
                ["cat", "dog", "dog"],
                ["dog", "bird", "cat"],
                [[1.0, 0.0, 0.0], [0.0, 0.0, 0.0], [0.5, 0.0, 0.5]],
            ),
            # Mixed-type labels must not reach scikit-learn as one label array.
            "mixed": (
                [0.0, 0.0, 1.0],
                [0.0, 1.0, 1.0],
                [0, 1, "other"],
                [[0.5, 0.5, 0.0], [0.0, 1.0, 0.0], [0.0, 0.0, 0.0]],
            ),
        }
        for name, (label, prediction, labels, expected) in cases.items():
            with self.subTest(name):
                plt.close("all")
                data = pd.DataFrame({"label": label, "prediction": prediction})

                confusionMatrix(data, "label", "prediction", labels)

                normalized = np.asarray(plt.gca().images[-1].get_array())
                np.testing.assert_allclose(normalized, np.array(expected))
