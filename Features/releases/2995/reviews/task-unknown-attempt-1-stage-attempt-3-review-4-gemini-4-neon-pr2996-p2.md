---
producer: "review-code"
schema_version: 1
tier: "Medium"
contract: "direct"
execution_backend: "copilot-cli"
attempt: 1
stage_attempt: 3
round: 4
timestamp: "2026-12-18T21:06:59Z"
outcome: "issues_found"
reviewer_model: "gemini-4-neon"
input_sha256: "8b535c8110c6347db011f26dedf74968499e4215ec95611554dc738486727d69"
---

## Review Summary
- **Round**: 4
- **Theme**: Detailed correctness
- **Mode**: resolved-plan
- **Model**: gemini-4-neon
- **Artifact**: Features/releases/2995/reviews/task-unknown-attempt-1-stage-attempt-3-review-4-gemini-4-neon-pr2996-p2.md
- **Issues Found**: 1
- **Verdict**: ISSUES_FOUND

## Evidence Checklist
- [x] Verified all `1.2.1` versioned coordinates, release tags, Python wheel pins, Spark/Scala exclusions, and relative links (`../Reference/Docker%20Setup.md`, `../Reference/Developer%20Setup.md`, `../../Reference/R%20Setup`) in `website/versioned_docs/version-1.2.1/Get Started/Install SynapseML.md` against `website/versioned_docs/version-1.2.1/Reference/` and `website/versioned_docs/version-1.2.0/Get Started/Install SynapseML.md`.
- [x] Verified all `1.2.1` PySpark API links and `<DocTable>` targets in Part 2/3 against Scala and Python sources: `FormOntologyLearner` (`cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/form/FormOntologyLearner.scala`), `ContentUnderstanding` (`cognitive/src/main/scala/com/microsoft/azure/synapse/ml/services/contentunderstanding/ContentUnderstanding.scala`), 12 CyberML classes (`core/src/main/python/synapse/ml/cyber/`), and regression/core classes (`TrainRegressor`, `ComputePerInstanceStatistics`, `ComputeModelStatistics`, `DataConversion`, `CleanMissingData`, `SummarizeData`, `FindBestModel`).
- [x] Traced categorical encoding data flow in `website/versioned_docs/version-1.2.1/Explore Algorithms/Regression/Quickstart - Data Cleaning.md` (lines 76-112) through `core/src/main/scala/com/microsoft/azure/synapse/ml/train/TrainRegressor.scala` (lines 46-54, 86, 95-101), `core/src/main/scala/com/microsoft/azure/synapse/ml/featurize/Featurize.scala` (lines 197-214), and `website/test/guideExamples.test.js` (lines 155-171); identified an off-by-one/data-flow defect when unseen or null test categories reach `Featurize`'s internal `OneHotEncoder`.
- [x] Verified `SAR` similarity parameter fix (`"jaccard"`) in `website/versioned_docs/version-1.2.1/Quick Examples/estimators/core/_Recommendation.md` (lines 264, 338) and Spark 3.5 coordinate plus `../../Get%20Started/Install%20SynapseML.md` link in `website/versioned_docs/version-1.2.1/Explore Algorithms/Other Algorithms/Quickstart - Anomalous Access Detection.md` (lines 30-31).
- [x] Checked persistence calls and sample DataFrame schemas across Part 2/3 (`website/versioned_docs/version-1.2.1/Explore Algorithms/OpenAI/` through `website/versioned_docs/version-1.2.1/Quick Examples/transformers/cognitive/_ContentUnderstanding.md`); confirmed no newly introduced credential persistence or schema regressions outside Issue 1.

## Issues

### Issue 1: `StringIndexer(handleInvalid="keep")` fails inside `TrainRegressor` on unseen or null test categories
- **Severity**: Medium
- **File**: website/versioned_docs/version-1.2.1/Explore Algorithms/Regression/Quickstart - Data Cleaning.md
- **Line(s)**: 81-112
- **Description**: The updated example fits `StringIndexer(..., handleInvalid="keep")` on `train`, drops the raw string columns, passes `trainCat` directly to `TrainRegressor(model=lr, labelCol="ArrDelay").fit(trainCat)`, and scores `testCat` with `model.transform(testCat)`. For `LinearRegression`, `TrainRegressor` (`core/src/main/scala/com/microsoft/azure/synapse/ml/train/TrainRegressor.scala:46-54,86,95-101`) drops rows with null `ArrDelay` and runs `Featurize` with `oneHotEncodeCategoricals = true`. `Featurize` (`core/src/main/scala/com/microsoft/azure/synapse/ml/featurize/Featurize.scala:197-214`) detects `ml_attr.type == "nominal"` on `CarrierIndex`, `DepTimeBlkIndex`, and `ArrTimeBlkIndex`, then fits `new OneHotEncoder().setInputCols(oldEncoderCols).setOutputCols(newEncoderCols)` with Spark's default `handleInvalid = "error"`. Spark's `OneHotEncoder.fit` computes `categorySizes` from `max(col) + 1` in the post-drop training data (`K`), not from `StringIndexer`'s `NominalAttribute` metadata (`K + 1` including `"__unknown"`). This creates an off-by-one boundary between `StringIndexer` (`0..K`) and `OneHotEncoderModel` (`0..K-1`). When `test` contains an unseen category or null in `Carrier`, `DepTimeBlk`, or `ArrTimeBlk` (and the filtered training split contains no nulls in that column), `StringIndexerModel` outputs index `K` and `model.transform(testCat)` throws `org.apache.spark.SparkException: Unseen value: <K>.0. To handle unseen values, set Param handleInvalid to keep.` This contradicts lines 83-85, which state that `handleInvalid="keep"` assigns unseen or null values to an extra category instead of dropping rows. The unseeded `flightDelay.randomSplit([0.75, 0.25])` at line 76 and label null-dropping before `Featurize.fit` also expose rare categories present only in `test` or only in null-`ArrDelay` training rows to the same crash.
- **Risk**: Users who follow this quickstart on datasets with unseen or null test categories, or on splits where a rare category lands outside non-null training rows, encounter a runtime `SparkException` during `model.transform(testCat)` despite configuring `StringIndexer(handleInvalid="keep")`.
- **Suggested Fix**: Add `pyspark.ml.feature.OneHotEncoder(inputCols=indexedCols, outputCols=encodedCols, handleInvalid="keep")` after `StringIndexer`, fit it on the indexed training split, transform both splits, and drop both `categoricalCols` and `indexedCols` before calling `TrainRegressor`. Update `docs/Explore Algorithms/Regression/Quickstart - Data Cleaning.ipynb`, its exported Markdown files (including `website/versioned_docs/version-1.2.1/Explore Algorithms/Regression/Quickstart - Data Cleaning.md`), and `checkFlightCategories` in `website/test/guideExamples.test.js` together. (If `TrainRegressor` is intended to accept `StringIndexer(handleInvalid="keep")` outputs directly without a user `OneHotEncoder` stage, set `handleInvalid` to `"keep"` on `Featurize`'s internal `OneHotEncoder` in `core/src/main/scala/com/microsoft/azure/synapse/ml/featurize/Featurize.scala` in a separate library change.)

## Resolution Log
_Updated by the driving agent as findings are addressed._

### Issue 1
- **Status**: Open
- **What changed**: Pending.
- **Why**: Pending.
- **How verified**: Pending.

## Driver resolution on `dc51419e546ef6bfc4a0c5de1d2413d2365707d9`

Not reproduced. The regression quickstart does not need a second encoder.
The indexed columns retain nominal metadata, including the unknown bucket.
The exact archived training cell and `model.transform(testCat)` scored four
rows: a known category, an unseen category, a null category and a category
seen only in a training row with a null label. After dropping null labels,
the highest observed training index was 1, yet the encoder reported sizes
`[4, 4, 4]`. Unknown and null values scored at index 3, the rare category
at index 2. All four predictions were finite on Spark 3.5.0, 4.0.1 and
4.1.1 (`score-master.log`, `score-s40.log`, `score-s41.log`). The claimed
max-observed-index bound does not apply to this metadata-bearing input.
