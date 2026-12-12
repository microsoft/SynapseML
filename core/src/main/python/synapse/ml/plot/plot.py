# Copyright (C) Microsoft Corporation. All rights reserved.
# Licensed under the MIT License. See LICENSE in project root for information.

import sys

if sys.version >= "3":
    basestring = str

import pyspark
from pyspark import SparkContext
from pyspark import sql
from pyspark.sql import DataFrame
import warnings
import numpy as np
import itertools


def confusionMatrix(df, y_col, y_hat_col, labels):
    """Plot a confusion matrix whose rows and columns follow ``labels``.

    If every value in both columns appears in ``labels``, values are matched by
    value. Otherwise, numeric columns are treated as 0-based indices into
    ``labels``, as produced by ``StringIndexer``. Classes missing from the data
    keep a zero row and column. Other inputs fall back to the classes found in
    the data.
    """
    from sklearn.metrics import confusion_matrix
    import matplotlib.pyplot as plt
    from pandas.api.types import is_numeric_dtype

    if isinstance(df, pyspark.sql.dataframe.DataFrame):
        df = df.select([y_col, y_hat_col]).toPandas()

    y, y_hat = df[y_col], df[y_hat_col]
    accuracy = np.mean([1.0 if pred == true else 0.0 for (pred, true) in zip(y_hat, y)])
    observed = set(y).union(y_hat)
    class_indices = list(range(len(labels)))
    if observed.issubset(set(labels)):
        # Labels are the class values themselves: match them by value, in order.
        # Positions keep mixed-type labels away from scikit-learn's label checks.
        positions = {label: i for i, label in enumerate(labels)}
        cm = confusion_matrix(
            [positions[value] for value in y],
            [positions[value] for value in y_hat],
            labels=class_indices,
        )
    elif (
        is_numeric_dtype(y)
        and is_numeric_dtype(y_hat)
        and observed.issubset(class_indices)
    ):
        # Indexed label columns: keep a row and column for every label.
        cm = confusion_matrix(y, y_hat, labels=class_indices)
    else:
        cm = confusion_matrix(y, y_hat)
    row_sums = cm.sum(axis=1)[:, np.newaxis]
    cmn = np.divide(
        cm,
        row_sums,
        out=np.zeros_like(cm, dtype=float),
        where=row_sums != 0,
    )
    plt.text(
        -0.3,
        -0.55,
        "$Accuracy$ $=$ ${}\%$".format(round(accuracy * 100, 1)),
        fontsize=18,
    )
    tick_marks = np.arange(len(labels))
    plt.xticks(tick_marks, labels, rotation=0)
    plt.yticks(tick_marks, labels, rotation=90)
    plt.imshow(cmn, interpolation="nearest", cmap=plt.cm.Blues, vmin=0, vmax=1)

    thresh = 0.1
    for i, j in itertools.product(range(cm.shape[0]), range(cm.shape[1])):
        plt.text(
            j,
            i,
            cm[i, j],
            horizontalalignment="center",
            fontsize=18,
            color="white" if cmn[i, j] > thresh else "black",
        )

    plt.colorbar()
    plt.xlabel("Predicted Label", fontsize=18)
    plt.ylabel("True Label", fontsize=18)


def roc(df, y_col, y_hat_col, thresh=0.5):
    from sklearn.metrics import roc_curve
    import matplotlib.pyplot as plt

    if isinstance(df, pyspark.sql.dataframe.DataFrame):
        df = df.select([y_col, y_hat_col]).toPandas()

    def f2i(X):
        return [int(x > thresh) for x in X]

    y, y_hat = f2i(df[y_col]), df[y_hat_col]
    fpr, tpr, thresholds = roc_curve(y, y_hat)
    plt.plot(fpr, tpr)
    plt.xlabel("False Positive Rate", fontsize=20)
    plt.ylabel("True Positive Rate", fontsize=20)
