---
title: Quickstart - Fine-tune a Text Classifier
hide_title: true
status: stable
---
## Deep Learning - Deep Text Classifier

### Environment Setup on databricks


```python
# install cloudpickle 2.0.0 to add synapse module for usage of horovod
# and reinstall horovod to ensure compatibility with the cluster's version of pytorch
%pip install cloudpickle==2.0.0 horovod==0.28.1 --force-reinstall --no-deps
```


```python
import synapse
import cloudpickle

cloudpickle.register_pickle_by_value(synapse)

ci_smoke = False
if "dbutils" in globals():
    dbutils.widgets.text("synapseml_ci_smoke", "false")
    ci_smoke = dbutils.widgets.get("synapseml_ci_smoke").lower() == "true"
```


```python
! horovodrun --check-build
```

### Read Dataset


```python
import urllib

urllib.request.urlretrieve(
    "https://mmlspark.blob.core.windows.net/publicwasb/text_classification/Emotion_classification.csv",
    "/tmp/Emotion_classification.csv",
)

import pandas as pd
from pyspark.ml.feature import StringIndexer

df = pd.read_csv("/tmp/Emotion_classification.csv")
df = spark.createDataFrame(df)

indexer = StringIndexer(inputCol="Emotion", outputCol="label")
indexer_model = indexer.fit(df)
df = indexer_model.transform(df).drop(("Emotion"))

train_df, test_df = df.randomSplit([0.85, 0.15], seed=1)
display(train_df)
```

### Training


```python
from horovod.spark.common.store import DBFSLocalStore
from pytorch_lightning.callbacks import ModelCheckpoint
from synapse.ml.dl import *
import uuid

checkpoint = "bert-base-uncased"
run_output_dir = f"/dbfs/FileStore/test/{checkpoint}/{str(uuid.uuid4())[:8]}"
store = DBFSLocalStore(run_output_dir)

epochs = 2 if ci_smoke else 1

callbacks = [ModelCheckpoint(filename="{epoch}-{train_loss:.2f}")]
```


```python
deep_text_classifier = DeepTextClassifier(
    checkpoint=checkpoint,
    store=store,
    callbacks=callbacks,
    num_classes=6,
    batch_size=16,
    epochs=epochs,
    validation=0.1,
    text_col="Text",
)

training_rows = 1000 if ci_smoke else 6000
deep_text_model = deep_text_classifier.fit(
    train_df.limit(training_rows).repartition(50)
)
```

### Prediction


```python
from pyspark.ml.evaluation import MulticlassClassificationEvaluator

prediction_rows = 100 if ci_smoke else 500
pred_df = deep_text_model.transform(test_df.limit(prediction_rows))
evaluator = MulticlassClassificationEvaluator(
    predictionCol="prediction", labelCol="label", metricName="accuracy"
)
print("Test accuracy:", evaluator.evaluate(pred_df))
```


```python
# Cleanup the output dir for test
dbutils.fs.rm(run_output_dir, True)
```
