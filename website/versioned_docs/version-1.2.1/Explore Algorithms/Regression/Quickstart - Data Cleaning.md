---
title: Quickstart - Data Cleaning
hide_title: true
status: stable
---
## Regression -  Flight Delays with DataCleaning

Use `DataConversion` to cast numeric columns after loading the flight data.
Then fit a `StringIndexer` on the training set to encode categorical features
consistently when training and scoring the regressor.

This sample demonstrates how to use the following APIs:
- [`TrainRegressor`
  ](https://mmlspark.blob.core.windows.net/docs/1.2.1/pyspark/synapse.ml.train.html?#module-synapse.ml.train.TrainRegressor)
- [`ComputePerInstanceStatistics`
  ](https://mmlspark.blob.core.windows.net/docs/1.2.1/pyspark/synapse.ml.train.html?#module-synapse.ml.train.ComputePerInstanceStatistics)
- [`DataConversion`
  ](https://mmlspark.blob.core.windows.net/docs/1.2.1/pyspark/synapse.ml.featurize.html?#module-synapse.ml.featurize.DataConversion)

Next, import the CSV dataset: retrieve the file if needed, save it locally,
read the data into a pandas dataframe via `read_csv()`, then convert it to
a Spark dataframe.

Print the schema of the dataframe, and note the columns that are `long`.


```python
flightDelay = spark.read.parquet(
    "wasbs://publicwasb@mmlspark.blob.core.windows.net/On_Time_Performance_2012_9.parquet"
)
# print some basic info
print("records read: " + str(flightDelay.count()))
print("Schema: ")
flightDelay.printSchema()
flightDelay.limit(10).toPandas()
```

Use the `DataConversion` transform API to convert the columns listed to
double.

The `DataConversion` API accepts the following types for the `convertTo`
parameter:
* `boolean`
* `byte`
* `short`
* `integer`
* `long`
* `float`
* `double`
* `string`
* `toCategorical`
* `clearCategorical`
* `date` -- converts a string or long to a date of the format
  "yyyy-MM-dd HH:mm:ss" unless another format is specified by
the `dateTimeFormat` parameter.

Again, print the schema and note that the columns are now `double`
instead of long.


```python
from synapse.ml.featurize import DataConversion

flightDelay = DataConversion(
    cols=[
        "Quarter",
        "Month",
        "DayofMonth",
        "DayOfWeek",
        "OriginAirportID",
        "DestAirportID",
        "CRSDepTime",
        "CRSArrTime",
    ],
    convertTo="double",
).transform(flightDelay)
flightDelay.printSchema()
flightDelay.limit(10).toPandas()
```

Split the dataset into train and test sets.


```python
train, test = flightDelay.randomSplit([0.75, 0.25])
```

Create a regressor model and train it on the dataset.

Fit one multi-column `StringIndexer` on the training set only. Reuse it for
both splits so a carrier or time block always has the same index, even if
some categories are missing from the test set. `handleInvalid="keep"` assigns
unseen or null values to an extra category in each column instead of dropping
rows. Remove the original strings so the regressor uses only their indices.

Create a LinearRegression model using the Limited-memory BFGS solver
(`l-bfgs`), an `ElasticNet` mixing parameter of `0.3`, and a `Regularization`
of `0.1`.

Train the model with the `TrainRegressor` API fit on the training dataset.


```python
from synapse.ml.train import TrainRegressor
from pyspark.ml.feature import StringIndexer
from pyspark.ml.regression import LinearRegression

categoricalCols = ["Carrier", "DepTimeBlk", "ArrTimeBlk"]
indexer = StringIndexer(
    inputCols=categoricalCols,
    outputCols=[col + "Index" for col in categoricalCols],
    handleInvalid="keep",
).fit(train)
trainCat = indexer.transform(train).drop(*categoricalCols)
testCat = indexer.transform(test).drop(*categoricalCols)

lr = LinearRegression().setRegParam(0.1).setElasticNetParam(0.3)
model = TrainRegressor(model=lr, labelCol="ArrDelay").fit(trainCat)
```

Score the regressor on the test data.


```python
scoredData = model.transform(testCat)
scoredData.limit(10).toPandas()
```

Compute model metrics against the entire scored dataset


```python
from synapse.ml.train import ComputeModelStatistics

metrics = ComputeModelStatistics().transform(scoredData)
metrics.toPandas()
```

Finally, compute and show statistics on individual predictions in the test
dataset, demonstrating the usage of `ComputePerInstanceStatistics`


```python
from synapse.ml.train import ComputePerInstanceStatistics

evalPerInstance = ComputePerInstanceStatistics().transform(scoredData)
evalPerInstance.select("ArrDelay", "prediction", "L1_loss", "L2_loss").limit(
    10
).toPandas()
```
