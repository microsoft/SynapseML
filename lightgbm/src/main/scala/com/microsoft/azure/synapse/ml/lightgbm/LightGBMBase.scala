// Copyright (C) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License. See LICENSE in project root for information.

package com.microsoft.azure.synapse.ml.lightgbm

import com.microsoft.azure.synapse.ml.core.utils.{ClusterUtil, ParamsStringBuilder}
import com.microsoft.azure.synapse.ml.io.http.SharedSingleton
import com.microsoft.azure.synapse.ml.lightgbm.booster.LightGBMBooster
import com.microsoft.azure.synapse.ml.lightgbm.dataset._
import com.microsoft.azure.synapse.ml.lightgbm.params._
import com.microsoft.azure.synapse.ml.logging.SynapseMLLogging
import org.apache.spark.broadcast.Broadcast
import org.apache.spark.ml.attribute._
import org.apache.spark.ml.linalg.SQLDataTypes.VectorType
import org.apache.spark.ml.linalg.{DenseVector, SparseVector}
import org.apache.spark.ml.param.shared.{HasFeaturesCol => HasFeaturesColSpark, HasLabelCol => HasLabelColSpark}
import org.apache.spark.ml.{ComplexParamsWritable, Estimator, Model}
import org.apache.spark.sql._
import org.apache.spark.sql.functions.{lit, raise_error, when}
import org.apache.spark.sql.types._

import scala.collection.immutable.HashSet
import scala.language.existentials
import scala.math.min
import scala.util.control.NonFatal
import scala.util.matching.Regex

// scalastyle:off file.size.limit
trait LightGBMBase[TrainedModel <: Model[TrainedModel] with LightGBMModelParams] extends Estimator[TrainedModel]
  with LightGBMParams with ComplexParamsWritable
  with HasFeaturesColSpark with HasLabelColSpark with LightGBMPerformance with SynapseMLLogging {

  private val forcedHistogramModes = Set("force_col_wise", "force_row_wise")

  /** Trains the LightGBM model.  If batches are specified, breaks training dataset into batches for training.
    *
    * @param dataset The input dataset to train.
    * @return The trained model.
    */
  protected def train(dataset: Dataset[_]): TrainedModel = {
    LightGBMUtils.initializeNativeLibrary()
    logReproducibilityWarnings(dataset)

    val isMultiBatch = getNumBatches > 0
    val numBatches = if (isMultiBatch) getNumBatches else 1
    setBatchPerformanceMeasures(Array.fill(numBatches)(None))

    logFit({
      getOptGroupCol.foreach(DatasetUtils.validateGroupColumn(_, dataset.schema))
      if (isMultiBatch) {
        val ratio = 1.0 / numBatches
        val datasetBatches = dataset.randomSplit((0 until numBatches).map(_ => ratio).toArray)
        datasetBatches.zipWithIndex.foldLeft(None: Option[TrainedModel]) { (model, datasetWithIndex) =>
          if (model.isDefined) {
            setModelString(stringFromTrainedModel(model.get))
          }
          val batchDataset = datasetWithIndex._1
          val batchIndex = datasetWithIndex._2

          beforeTrainBatch(batchIndex, batchDataset, model)
          val newModel = trainOneDataBatch(batchDataset, batchIndex, numBatches)
          afterTrainBatch(batchIndex, batchDataset, newModel)

          Some(newModel)
        }.get
      } else {
        trainOneDataBatch(dataset, batchIndex = 0, 1)
      }
    }, dataset.columns.length)
  }

  private[lightgbm] def reproducibilityWarningMessages(dataset: Dataset[_]): Seq[String] = {
    val warnings = scala.collection.mutable.ArrayBuffer[String]()
    val configuredArgs = get(passThroughArgs).getOrElse("")
    val configuredParameters =
      LightGBMUtils.parameterValues(configuredArgs, forcedHistogramModes + "deterministic")
    val deterministicTraining = configuredParameters.get("deterministic")
      .map(LightGBMUtils.isEnabledParameterValue)
      .orElse(get(deterministic))
      .contains(true)
    if (deterministicTraining) {
      if (getEffectiveDeviceType == LightGBMConstants.CPUDeviceType) {
        val histogramModes = configuredParameters.filter { case (name, _) => forcedHistogramModes.contains(name) }
        if (!histogramModes.values.exists(LightGBMUtils.isEnabledParameterValue)) {
          warnings +=
            "deterministic=true does not by itself select a stable LightGBM histogram strategy. " +
              "For reproducibility on CPU, set passThroughArgs to force_col_wise=true or force_row_wise=true, " +
              "as required by LightGBM's deterministic parameter documentation."
        }
        if (histogramModes.values.count(LightGBMUtils.isEnabledParameterValue) > 1) {
          warnings +=
            "Both force_col_wise and force_row_wise are enabled in passThroughArgs. LightGBM requires choosing " +
              "exactly one histogram strategy for deterministic CPU training."
        }
      }

      if (!dataset.queryExecution.optimizedPlan.deterministic) {
        warnings +=
          "The training DataFrame contains nondeterministic Spark expressions. Repeated fit() calls can consume " +
            "different rows or row order even when LightGBM seeds and deterministic=true are set. Materialize and " +
            "reload the exact training snapshot, or persist it and complete one materializing action, before fit()."
      }
    }
    warnings.toSeq
  }

  private def logReproducibilityWarnings(dataset: Dataset[_]): Unit = {
    reproducibilityWarningMessages(dataset).foreach(log.warn)
  }

  def beforeTrainBatch(batchIndex: Int, dataset: Dataset[_], model: Option[TrainedModel]): Unit = {
    if (getDelegate.isDefined) {
      val previousBooster: Option[LightGBMBooster] = model match {
        case Some(_) => Option(new LightGBMBooster(stringFromTrainedModel(model.get)))
        case None => None
      }

      getDelegate.get.beforeTrainBatch(batchIndex, log, dataset, previousBooster)
    }
  }

  def afterTrainBatch(batchIndex: Int, dataset: Dataset[_], model: TrainedModel): Unit = {
    if (getDelegate.isDefined) {
      val booster = new LightGBMBooster(stringFromTrainedModel(model))
      getDelegate.get.afterTrainBatch(batchIndex, log, dataset, booster)
    }
  }

  protected def castColumns(dataset: Dataset[_], trainingCols: Array[(String, Seq[DataType])]): DataFrame = {
    val schema = dataset.schema
    // Cast columns to correct types
    dataset.select(
      trainingCols.map {
        case (name, datatypes: Seq[DataType]) =>
          val index = schema.fieldIndex(name)
          // Note: We only want to cast if original column was of numeric type

          schema.fields(index).dataType match {
            case numericDataType: NumericType =>
              // If more than one datatype is allowed, see if any match
              if (datatypes.contains(numericDataType)) {
                dataset(name)
              } else {
                // If none match, cast to the first option
                dataset(name).cast(datatypes.head)
              }
            case _ => dataset(name)
          }
      }: _*
    ).toDF()
  }

  protected def prepareDataframe(dataset: Dataset[_], numTasks: Int): DataFrame = {
    val df = castColumns(dataset, getTrainingCols)
    // Reduce number of partitions to number of executor tasks
    /* Note: with barrier execution mode we must use repartition instead of coalesce when
     * running on spark standalone.
     * Using coalesce, we get the error:
     *
     * org.apache.spark.scheduler.BarrierJobUnsupportedRDDChainException:
     * [SPARK-24820][SPARK-24821]: Barrier execution mode does not allow the following
     * pattern of RDD chain within a barrier stage:
     * 1. Ancestor RDDs that have different number of partitions from the resulting
     * RDD (eg. union()/coalesce()/first()/take()/PartitionPruningRDD). A workaround
     * for first()/take() can be barrierRdd.collect().head (scala) or barrierRdd.collect()[0] (python).
     * 2. An RDD that depends on multiple barrier RDDs (eg. barrierRdd1.zip(barrierRdd2)).
     *
     * Without repartition, we may hit the error:
     * org.apache.spark.scheduler.BarrierJobSlotsNumberCheckFailed: [SPARK-24819]:
     * Barrier execution mode does not allow run a barrier stage that requires more
     * slots than the total number of slots in the cluster currently. Please init a
     * new cluster with more CPU cores or repartition the input RDD(s) to reduce the
     * number of slots required to run this barrier stage.
     *
     * Hence we still need to estimate the number of tasks and repartition even when using
     * barrier execution, which is unfortunate as repartition is more expensive than coalesce.
     */
    if (getUseBarrierExecutionMode) {
      val numPartitions = inputPartitionCount(df)
      if (numPartitions > numTasks) {
        df.repartition(numTasks)
      } else {
        df
      }
    } else {
      fitNonBarrierPartitions(df, numTasks)
    }
  }

  /** Reads the partition count of the planned input. This only inspects the physical plan on the driver
    * (Spark has no Dataset-level equivalent); it does not process data through the RDD API. Under adaptive
    * execution it can run pending upstream shuffle stages early.
    */
  protected def inputPartitionCount(dataset: Dataset[_]): Int = dataset.rdd.getNumPartitions

  /** Gives non-barrier training exactly numTasks partitions.
    *
    * Without barrier execution the driver waits for exactly numTasks workers, so fewer partitions leave
    * it waiting for tasks that never start. coalesce can only merge partitions, so an explicit numTasks
    * above the input partition count needs a shuffle. An automatic numTasks is already capped at the input
    * partition count. The count is only read for an explicit numTasks because reading it can run the
    * input's adaptive shuffle stages early.
    */
  private def fitNonBarrierPartitions(df: DataFrame, numTasks: Int): DataFrame = {
    if (getNumTasks > 0) {
      val numPartitions = inputPartitionCount(df)
      if (numPartitions < numTasks) {
        log.warn(s"Repartitioning $numPartitions input partitions to numTasks=$numTasks, because training " +
          "without barrier execution mode waits for exactly numTasks workers. This adds a shuffle; give the " +
          "input at least numTasks partitions to avoid it")
        expandPartitions(df, numTasks)
      } else {
        df.coalesce(numTasks)
      }
    } else {
      df.coalesce(numTasks)
    }
  }

  /** Splits the training data into numTasks partitions when the input has fewer. */
  protected def expandPartitions(df: DataFrame, numTasks: Int): DataFrame = df.repartition(numTasks)

  protected def getTrainingCols: Array[(String, Seq[DataType])] = {
    val colsToCheck: Array[(Option[String], Seq[DataType])] = Array(
      (Some(getLabelCol), Seq(DoubleType)),
      (Some(getFeaturesCol), Seq(VectorType)),
      (get(weightCol), Seq(DoubleType)),
      (getOptGroupCol, Seq(IntegerType, LongType, StringType)),
      (get(validationIndicatorCol), Seq(BooleanType)),
      (get(initScoreCol), Seq(DoubleType, VectorType)))

    colsToCheck.flatMap {
      case (col: Option[String], colType: Seq[DataType]) =>
        if (col.isDefined) Some(col.get, colType) else None
    }
  }

  /**
    * Retrieves the categorical indexes in the features column.
    *
    * @param featuresSchema The schema of the features column
    * @return the categorical indexes in the features column.
    */
  protected def getCategoricalIndexes(featuresSchema: StructField): Array[Int] = {
    val categoricalColumnSlotNames = get(categoricalSlotNames).getOrElse(Array.empty[String])
    val categoricalIndexes = if (getSlotNames.nonEmpty) {
      categoricalColumnSlotNames.map(getSlotNames.indexOf(_))
    } else {
      val categoricalSlotNamesSet = HashSet(categoricalColumnSlotNames: _*)
      val attributes = AttributeGroup.fromStructField(featuresSchema).attributes
      if (attributes.isEmpty) {
        Array[Int]()
      } else {
       attributes.get.zipWithIndex.flatMap {
          case (null, _) => None  // scalastyle:ignore null
          case (attr, idx) =>
            if (attr.name.isDefined && categoricalSlotNamesSet.contains(attr.name.get)) {
              Some(idx)
            } else {
              attr match {
                case _: NumericAttribute | UnresolvedAttribute => None
                // Note: it seems that BinaryAttribute is not considered categorical,
                // since all OHE cols are marked with this, but StringIndexed are always Nominal
                case _: BinaryAttribute => None
                case _: NominalAttribute => Some(idx)
              }
            }
        }
      }
    }

    get(categoricalSlotIndexes)
      .getOrElse(Array.empty[Int])
      .union(categoricalIndexes).distinct.toArray
  }

  private def getSlotNamesWithMetadata(featuresSchema: StructField): Option[Array[String]] = {
    if (getSlotNames.nonEmpty) {
      Some(ensureUniqueFeatureNames(getSlotNames))
    } else {
      AttributeGroup.fromStructField(featuresSchema).attributes.flatMap(attributes =>
        if (attributes.isEmpty) {
          None
        } else {
          val colNames = attributes.indices.map(_.toString).toArray
          attributes.foreach(attr =>
            attr.index.foreach(index => colNames(index) = attr.name.getOrElse(index.toString)))
          // Ensure unique feature names to avoid LightGBM error:
          // "Feature (Column_) appears more than one time"
          // This can occur in Spark 3.5+ due to changes in AttributeGroup metadata handling
          Some(ensureUniqueFeatureNames(colNames))
        }
      )
    }
  }

  /**
    * Maps a feature name to the form LightGBM compares internally. LightGBM replaces every space
    * with an underscore before checking for duplicates, so "a b" and "a_b" are the same feature
    * as far as the native library is concerned even though they differ in Scala.
    */
  private def normalizeFeatureName(name: String): String = name.replace(' ', '_')

  /**
    * Ensures all feature names are unique by appending a numeric suffix to repeated names.
    * LightGBM rejects a Dataset whose feature names repeat, failing the native
    * LGBM_DatasetSetFeatureNames call with "Feature (X) appears more than one time", and Spark
    * can surface repeated names through AttributeGroup metadata on the features column.
    *
    * Uniqueness is decided on the normalized form (see normalizeFeatureName), because that is
    * what LightGBM compares. The original names are what get emitted, so this only affects which
    * names are considered to collide.
    *
    * Every original name is reserved up front, so a generated name can never collide with an
    * original that appears later in the array. Generated names are reserved as they are handed
    * out, so they cannot collide with each other either. Order is preserved, which matters
    * because feature names are positional in LightGBM.
    *
    * @param names The array of feature names that may contain duplicates.
    * @return An array of unique feature names, in the original order.
    */
  private def ensureUniqueFeatureNames(names: Array[String]): Array[String] = {
    val reserved = scala.collection.mutable.HashSet[String](names.map(normalizeFeatureName): _*)
    val emitted = scala.collection.mutable.HashSet[String]()
    val renamed = scala.collection.mutable.ArrayBuffer[String]()

    val uniqueNames = names.map { name =>
      if (emitted.add(normalizeFeatureName(name))) {
        name
      } else {
        // Terminates because only finitely many names are reserved.
        val uniqueName = Iterator.from(1)
          .map(suffix => s"${name}_$suffix")
          .find(candidate => !reserved.contains(normalizeFeatureName(candidate)))
          .get
        reserved.add(normalizeFeatureName(uniqueName))
        emitted.add(normalizeFeatureName(uniqueName))
        renamed += name
        uniqueName
      }
    }

    if (renamed.nonEmpty) {
      log.warn(s"Duplicate feature names detected and renamed: ${renamed.distinct.mkString(", ")}. " +
        "Set the 'slotNames' parameter explicitly to control feature naming.")
    }

    uniqueNames
  }

  private def validateSlotNames(featuresSchema: StructField): Unit = {
    val slotNamesOpt = getSlotNamesWithMetadata(featuresSchema)
    val pattern = new Regex("[\",:\\[\\]{}]")
    slotNamesOpt.foreach(slotNames => {
      val badSlotNames = slotNames.flatMap(slotName =>
        if (pattern.findFirstIn(slotName).isEmpty) None else Option(slotName))
      if (!badSlotNames.isEmpty) {
        throw new IllegalArgumentException(
          s"Invalid slot names detected in features column: ${badSlotNames.mkString(",")}" +
          " \n Special characters \" , : [ ] { } will cause unexpected behavior in LGBM unless changed." +
          " This error can be fixed by renaming the problematic columns prior to vector assembly.")
      }
    })
  }

  /**
    * Constructs the DartModeParams
    *
    * @return DartModeParams object containing parameters related to dart mode.
    */
  protected def getDartParams: DartModeParams = {
    DartModeParams(getDropRate, getMaxDrop, getSkipDrop, getXGBoostDartMode, getUniformDrop)
  }

  /**
    * Constructs the GeneralParams.
    *
    * @return GeneralParams object containing parameters related to general LightGBM parameters.
    */
  protected def getGeneralParams(numTasks: Int, featuresSchema: StructField): GeneralParams = {
    GeneralParams(
      getParallelism,
      get(topK),
      getNumIterations,
      getLearningRate,
      get(numLeaves),
      get(maxBin),
      get(binSampleCount),
      get(baggingFraction),
      get(posBaggingFraction),
      get(negBaggingFraction),
      get(baggingFreq),
      get(baggingSeed),
      getEarlyStoppingRound,
      getImprovementTolerance,
      get(featureFraction),
      get(featureFractionByNode),
      get(maxDepth),
      get(minSumHessianInLeaf),
      numTasks,
      if (getModelString == null || getModelString.isEmpty) None else get(modelString),
      getCategoricalIndexes(featuresSchema),
      getVerbosity,
      getBoostingType,
      get(lambdaL1),
      get(lambdaL2),
      get(metric),
      get(minGainToSplit),
      get(maxDeltaStep),
      getMaxBinByFeature,
      get(minDataPerBin),
      get(minDataInLeaf),
      get(topRate),
      get(otherRate),
      getMonotoneConstraints,
      get(monotoneConstraintsMethod),
      get(monotonePenalty),
      getSlotNames)
  }

  /**
    * Constructs the DatasetParams.
    *
    * @return DatasetParams object containing parameters related to LightGBM Dataset parameters.
    */
  protected def getDatasetParams: DatasetParams = {
    DatasetParams(
      get(isEnableSparse),
      get(useMissing),
      get(zeroAsMissing)
    )
  }

  /**
    * Constructs the ExecutionParams.
    *
    * @return ExecutionParams object containing parameters related to LightGBM execution.
    */
  protected def getExecutionParams(numTasksPerExec: Int): ExecutionParams = {
    val execNumThreads =
      if (getUseSingleDatasetMode) get(numThreads).getOrElse(numTasksPerExec - 1)
      else getNumThreads
    ExecutionParams(getChunkSize,
                    getMatrixType,
                    execNumThreads,
                    getDataTransferMode,
                    getSamplingMode,
                    getSamplingSubsetSize,
                    getMicroBatchSize,
                    getUseSingleDatasetMode,
                    getMaxStreamingOMPThreads)
  }

  /** Adds an explicitly requested accelerator to the native parameter string.
    *
    * The default CPU path returns the caller's pass-through arguments unchanged. This keeps the
    * existing CPU parameter string and ExecutionParams API intact. LightGBM also accepts "device"
    * as an alias for "device_type", so either spelling in passThroughArgs takes precedence.
    */
  protected def getEffectivePassThroughArgs: Option[String] = {
    val configuredArgs = get(passThroughArgs)
    if (getDeviceType == LightGBMConstants.CPUDeviceType ||
        configuredArgs.exists(LightGBMUtils.hasDeviceParameter)) {
      configuredArgs
    } else {
      val deviceArg = s"device_type=$getDeviceType"
      configuredArgs.filter(_.trim.nonEmpty).map(args => s"$args $deviceArg").orElse(Some(deviceArg))
    }
  }

  protected def getEffectiveDeviceType: String = {
    getEffectivePassThroughArgs.flatMap(LightGBMUtils.effectiveDeviceType)
      .getOrElse(getDeviceType)
  }

  /**
    * Constructs the ColumnParams.
    *
    * @return ColumnParams object containing the parameters related to LightGBM columns.
    */
  protected def getColumnParams: ColumnParams = {
    ColumnParams(getLabelCol, getFeaturesCol, get(weightCol), get(initScoreCol), getOptGroupCol)
  }

  /**
    * Constructs the ObjectiveParams.
    *
    * @return ObjectiveParams object containing parameters related to the objective function.
    */
  protected def getObjectiveParams: ObjectiveParams = {
    ObjectiveParams(getObjective, if (isDefined(fobj)) Some(getFObj) else None)
  }

  /**
    * Constructs the SeedParams.
    *
    * @return SeedParams object containing the parameters related to LightGBM seeds and determinism.
    */
  protected def getSeedParams: SeedParams = {
    SeedParams(
      get(seed),
      get(deterministic),
      get(baggingSeed),
      get(featureFractionSeed),
      get(extraSeed),
      get(dropSeed),
      get(dataRandomSeed),
      get(objectiveSeed),
      getBoostingType,
      getObjective)
  }

  /**
    * Constructs the CategoricalParams.
    *
    * @return CategoricalParams object containing the parameters related to LightGBM categorical features.
    */
  protected def getCategoricalParams: CategoricalParams = {
    CategoricalParams(
      get(minDataPerGroup),
      get(maxCatThreshold),
      get(catl2),
      get(catSmooth),
      get(maxCatToOnehot))
  }

  protected def getDatasetCreationParams(categoricalIndexes: Array[Int], numThreads: Int): String = {
    val effectiveDeviceType = getEffectiveDeviceType
    val maxBins = getMaxBinByFeature
    new ParamsStringBuilder(prefix = "", delimiter = "=")
      .appendParamValueIfNotThere("is_pre_partition", Option("True"))
      .appendParamValueIfNotThere("device_type",
        if (effectiveDeviceType == LightGBMConstants.CPUDeviceType) None else Option(effectiveDeviceType))
      .appendParamValueIfNotThere("max_bin", Option(getMaxBin))
      .appendParamListIfNotThere("max_bin_by_feature", maxBins)
      .appendParamValueIfNotThere("bin_construct_sample_cnt", Option(getBinSampleCount))
      .appendParamValueIfNotThere("min_data_in_bin", if (isSet(minDataPerBin)) get(minDataPerBin) else None)
      .appendParamValueIfNotThere("min_data_in_leaf", Option(getMinDataInLeaf))
      .appendParamValueIfNotThere("is_enable_sparse", if (isSet(isEnableSparse)) get(isEnableSparse) else None)
      .appendParamValueIfNotThere("use_missing", if (isSet(useMissing)) get(useMissing) else None)
      .appendParamValueIfNotThere("zero_as_missing", if (isSet(zeroAsMissing)) get(zeroAsMissing) else None)
      .appendParamValueIfNotThere("num_threads", Option(numThreads))
      .appendParamListIfNotThere("categorical_feature", categoricalIndexes)
      .appendParamValueIfNotThere("data_random_seed", get(dataRandomSeed).orElse(get(seed)))
      .result()
  }

  private def validateMaxBinByFeature(numCols: Int): Unit = {
    val maxBins = getMaxBinByFeature
    if (maxBins.nonEmpty && maxBins.length != numCols) {
      throw new IllegalArgumentException(
        s"maxBinByFeature must contain one value per feature: expected $numCols but found ${maxBins.length}.")
    }
    if (maxBins.exists(_ <= 1)) {
      throw new IllegalArgumentException("Every maxBinByFeature value must be greater than 1.")
    }
  }

  /**
    * Inner train method for LightGBM learners.  Calculates the number of workers,
    * creates a driver thread, and runs mapPartitions on the dataset.
    *
    * @param dataset    The dataset to train on.
    * @param batchIndex In running in batch training mode, gets the batch number.
    * @return The LightGBM Model from the trained LightGBM Booster.
    */
  private def trainOneDataBatch(dataset: Dataset[_], batchIndex: Int, batchCount: Int): TrainedModel = {
    val measures = new InstrumentationMeasures()
    setBatchPerformanceMeasure(batchIndex, measures)

    val numTasksPerExecutor = ClusterUtil.getNumTasksPerExecutor(dataset.sparkSession, log)
    val numTasks = determineNumTasks(dataset, getNumTasks, numTasksPerExecutor)
    if (getEffectiveDeviceType == LightGBMConstants.CUDADeviceType) {
      throw new IllegalArgumentException(
        "deviceType=cuda is not supported by SynapseML's LightGBM 3.3.510 integration. " +
          "The upstream CUDA objective dereferences missing CUDA metadata for SynapseML streaming Datasets and " +
          "can crash the Spark executor. Use deviceType=gpu with an OpenCL-enabled custom native library.")
    }
    val df = prepareDataframe(dataset, numTasks)

    val (trainingData, validationData) = splitTrainingAndValidationData(df)

    val preprocessedDF = preprocessData(trainingData)

    val (numCols, numInitScoreClasses) = calculateColumnStatistics(preprocessedDF, measures)
    validateMaxBinByFeature(numCols)

    val featuresSchema = dataset.schema(getFeaturesCol)
    // Validate before any native LightGBM call that consumes feature names (e.g. reference
    // Dataset creation below), so an invalid name surfaces as an actionable error naming the
    // offending columns rather than an opaque native failure.
    validateSlotNames(featuresSchema)
    val generalTrainParams: BaseTrainParams = getTrainParams(numTasks, featuresSchema, numTasksPerExecutor)
    val trainParams = addCustomTrainParams(generalTrainParams, dataset)
    log.info(s"LightGBM batch $batchIndex of $batchCount, parameters: ${trainParams.toString()}")

    val isStreamingMode = getDataTransferMode == LightGBMConstants.StreamingDataTransferMode
    val (serializedReferenceDataset: Option[Array[Byte]], partitionCounts: Option[Array[Long]]) =
      if (isStreamingMode) {
        val (referenceDataset, partitionCounts) =
          calculateRowStatistics(trainingData, trainParams, numCols, featuresSchema, measures)

        // Save the reference Dataset so it's available to client and other batches
        if (getReferenceDataset.isEmpty) {
          log.info(s"Saving reference dataset of length: ${referenceDataset.length}")
          setReferenceDataset(referenceDataset)
        }
        (Some(referenceDataset), Some(partitionCounts))
      } else (None, None)

    val checkedValidationData = checkValidationFeatures(validationData, numCols, isStreamingMode)
    withValidationDataServer(checkedValidationData, dataset.sparkSession, numTasks, measures) { validationParams =>
      executeTraining(preprocessedDF,
                      validationParams,
                      serializedReferenceDataset,
                      partitionCounts,
                      trainParams,
                      numCols,
                      numInitScoreClasses,
                      batchIndex,
                      numTasks,
                      numTasksPerExecutor,
                      measures)
    }
  }

  private def checkValidationFeatures(validationData: Option[DataFrame],
                                      numCols: Int,
                                      isStreamingMode: Boolean): Option[DataFrame] = {
    if (isStreamingMode) {
      validationData.map { data =>
        val featureIndex = data.schema.fieldIndex(getFeaturesCol)
        data.mapPartitions(rows => DatasetUtils.validateFeatureRows(rows, featureIndex, numCols))(
          Encoders.row(data.schema))
      }
    } else validationData
  }

  private def withValidationDataServer[T](validationData: Option[DataFrame],
                                          spark: SparkSession,
                                          partitionCount: Int,
                                          measures: InstrumentationMeasures)
                                         (train: Option[Broadcast[Array[Row]]] => T): T = {
    val server = LightGBMValidationDataSupport.measureCollection(validationData.isDefined, measures) {
      validationData.map(data =>
        ValidationDataServer.create(data, ClusterUtil.getDriverHost(spark), partitionCount, getTimeout))
    }
    LightGBMValidationDataSupport.withResources(
      server.map(validationServer => spark.sparkContext.broadcast(validationServer.params.toRows)),
      (params: Option[Broadcast[Array[Row]]]) => params.foreach(_.destroy()),
      server.foreach(_.close())) { params =>
        train(params)
    }
  }

  private def splitTrainingAndValidationData(df: DataFrame): (DataFrame, Option[DataFrame]) = {
    if (get(validationIndicatorCol).isDefined && df.columns.contains(getValidationIndicatorCol)) {
      val validationColumn = df(getValidationIndicatorCol)
      val checkedValidationColumn = when(
        validationColumn.isNull,
        raise_error(lit(s"Validation indicator column '$getValidationIndicatorCol' contains null")).cast(BooleanType))
        .otherwise(validationColumn)
      (df.filter(!checkedValidationColumn), Some(preprocessData(df.filter(checkedValidationColumn))))
    } else {
      (df, None)
    }
  }

  private def determineNumTasks(dataset: Dataset[_], configNumTasks: Int, numTasksPerExecutor: Int) = {
    // By default, we try to intelligently calculate the number of executors, but user can override this with numTasks
    if (configNumTasks > 0) configNumTasks
    else {
      val numExecutorTasks = ClusterUtil.getNumExecutorTasks(dataset.sparkSession, numTasksPerExecutor, log)
      min(numExecutorTasks, inputPartitionCount(dataset))
    }
  }

  /**
    * Extract column counts from the dataset.
    *
    * @param dataframe The dataset to train on.
    * @return The number of feature columns and initial score classes
    */
  private def calculateColumnStatistics(dataframe: DataFrame, measures: InstrumentationMeasures): (Int, Int) = {
    measures.markColumnStatisticsStart()
    // Use the first row to get the column count
    val firstRow: Row = dataframe.first()

    val featureData = firstRow.getAs[Any](getFeaturesCol)
    val numCols = featureData match {
      case sparse: SparseVector => sparse.size
      case dense: DenseVector => dense.size
      case _ => throw new IllegalArgumentException("Unknown row data type to push")
    }

    val numInitScoreClasses =
      if (get(initScoreCol).isEmpty) 1
      else if (dataframe.schema(getInitScoreCol).dataType == VectorType)
        firstRow.getAs[DenseVector](getInitScoreCol).size
      else 1

    measures.markColumnStatisticsStop()
    (numCols, numInitScoreClasses)
  }

  /**
    * Calculate row statistics for streaming mode. Gets reference data set and partition counts.
    *
    * @param dataframe The dataset to train on.
    * @param trainingParams The training parameters.
    * @param numCols The number of feature columns.
    * @param featuresSchema The schema of the features column.
    * @param measures Instrumentation measures.
    * @return The serialized Dataset reference and an array of partition counts.
    */
  private def calculateRowStatistics(dataframe: DataFrame,
                                     trainingParams: BaseTrainParams,
                                     numCols: Int,
                                     featuresSchema: StructField,
                                     measures: InstrumentationMeasures): (Array[Byte], Array[Long]) = {
    measures.markRowStatisticsStart()

    // Get the row counts per partition
    measures.markRowCountsStart()
    // Check every row during the existing count action, before shared native preparation starts.
    val rowCounts = DatasetUtils.validatedRowCounts(dataframe, getFeaturesCol, numCols)
    val totalNumRows = rowCounts.sum
    measures.markRowCountsStop()

    val datasetParams = getDatasetCreationParams(
      trainingParams.generalParams.categoricalFeatures,
      trainingParams.executionParams.numThreads)

    // Get feature names to set on the reference dataset (ensures unique names for Spark 3.5+)
    val featureNames = getSlotNamesWithMetadata(featuresSchema)

    // Either get a reference dataset (as bytes) from params, or calculate it
    val precalculatedDataset = getReferenceDataset
    val serializedReference = if (precalculatedDataset.nonEmpty) {
      log.info(s"Using precalculated reference Dataset of length: ${precalculatedDataset.length}")
      precalculatedDataset
    } else {
      // Get sample data rows
      measures.markSamplingStart()
      val collectedSampleData = getSampledRows(dataframe, totalNumRows, trainingParams)
      log.info(s"Using ${collectedSampleData.length} sample rows")
      measures.markSamplingStop()

      ReferenceDatasetUtils.createReferenceDatasetFromSample(
        datasetParams,
        getFeaturesCol,
        totalNumRows,
        numCols,
        collectedSampleData,
        featureNames,
        measures,
        log)
    }

    measures.markRowStatisticsStop()
    (serializedReference, rowCounts)
  }

  /**
  * Run a parallel job via map partitions to initialize the native library and network,
  * translate the data to the LightGBM in-memory representation and train the models.
  *
  * @param dataframe The dataset to train on.
  * @param validationData The dataset to use as validation. (optional)
  * @param serializedReferenceDataset The serialized reference dataset (optional).
  * @param partitionCounts The count per partition for streaming mode (optional).
  * @param trainParams Training parameters.
  * @param numCols Number of columns.
  * @param numInitValueClasses Number of classes for initial values (used only for multiclass).
  * @param batchIndex In running in batch training mode, gets the batch number.
  * @param numTasks Number of tasks/partitions.
  * @param numTasksPerExecutor Number of tasks per executor.
  * @param measures Instrumentation measures to populate.
  * @return The LightGBM Model from the trained LightGBM Booster.
  */
  private def executeTraining(dataframe: DataFrame,
                                validationData: Option[Broadcast[Array[Row]]],
                                serializedReferenceDataset: Option[Array[Byte]],
                                partitionCounts: Option[Array[Long]],
                                trainParams: BaseTrainParams,
                                numCols: Int,
                                numInitValueClasses: Int,
                                batchIndex: Int,
                                numTasks: Int,
                                numTasksPerExecutor: Int,
                                measures: InstrumentationMeasures): TrainedModel = {
    val networkManager = NetworkManager.create(numTasks,
                                               dataframe.sparkSession,
                                               getDriverListenPort,
                                               getTimeout,
                                               getUseBarrierExecutionMode)
    val ctx = getTrainingContext(dataframe,
                                 validationData,
                                 serializedReferenceDataset,
                                 partitionCounts,
                                 trainParams,
                                 getSlotNamesWithMetadata(dataframe.schema(getFeaturesCol)),
                                 numCols,
                                 numInitValueClasses,
                                 batchIndex,
                                 numTasksPerExecutor,
                                 networkManager)

    // Execute the Tasks on workers
    val lightGBMBooster = try {
      val booster = try {
        executePartitionTasks(ctx, dataframe, measures)
      } catch {
        case NonFatal(jobFailure) =>
          // Tasks that lose the driver report a misleading connection error, so prefer the driver's
          // own explanation when it stopped waiting for tasks that never started.
          throw networkManager.missingTasksFailure(LightGBMMissingTasksException.MaxDriverWait).map { missingTasks =>
            missingTasks.addSuppressed(jobFailure)
            missingTasks
          }.getOrElse(jobFailure)
      }

      // Wait for network to complete (should be done by now)
      networkManager.waitForNetworkCommunicationsDone()
      booster
    } finally {
      // If training failed, the network thread may still be blocked accepting connections that will
      // never arrive. Closing the driver sockets releases it and the port for the next attempt.
      networkManager.closeConnections()
    }
    measures.markTrainingStop()
    val model = getModel(trainParams, lightGBMBooster)
    measures.markExecutionEnd()
    model
  }

  private def executePartitionTasks(ctx: TrainingContext,
                                      dataframe: DataFrame,
                                      measures: InstrumentationMeasures): LightGBMBooster = {
    // Create the object that will manage the mapPartitions function
    val workerTaskHandler: BasePartitionTask =
      if (ctx.isStreaming) new StreamingPartitionTask()
      else new BulkPartitionTask()
    val mapPartitionsFunc = workerTaskHandler.mapPartitionTask(ctx)(_)

    val encoder = Encoders.kryo[PartitionResult]
    measures.markTrainingStart()
    val results: Array[PartitionResult] =
      if (getUseBarrierExecutionMode)
        dataframe.rdd.barrier().mapPartitions(mapPartitionsFunc).collect()
      else
        dataframe.mapPartitions(mapPartitionsFunc)(encoder).collect()

    val lightGBMBooster = results.flatMap(r => r.booster).head
    measures.setTaskMeasures(results.map(r => r.taskMeasures))
    lightGBMBooster
  }

  /**
    * Get the object that holds all relevant context information for the training session.
    *
    * @param dataframe    The dataset to train on.
    * @param validationData The dataset to use as validation. (optional)
    * @param serializedReferenceDataset The serialized reference Dataset. (optional).
    * @param partitionCounts The count per partition for streaming mode (optional).
    * @param trainParams Training parameters.
    * @param numCols Number of columns.
    * @param numInitValueClasses Number of classes for initial values (used only for multiclass).
    * @param batchIndex In running in batch training mode, gets the batch number.
    * @param numTasksPerExecutor Number of tasks per executor.
    * @param networkManager The network manager.
    * @return The context of the training session.
    */
  private def getTrainingContext(dataframe: DataFrame,
                                   validationData: Option[Broadcast[Array[Row]]],
                                   serializedReferenceDataset: Option[Array[Byte]],
                                   partitionCounts: Option[Array[Long]],
                                   trainParams: BaseTrainParams,
                                   featureNames: Option[Array[String]],
                                   numCols: Int,
                                   numInitValueClasses: Int,
                                   batchIndex: Int,
                                   numTasksPerExecutor: Int,
                                   networkManager: NetworkManager): TrainingContext = {
    val networkParams = NetworkParams(
      getDefaultListenPort,
      networkManager.host,
      networkManager.port,
      networkManager.useBarrierExecutionMode)
    val sharedState = SharedSingleton(new SharedState(trainParams))
    val datasetParams = getDatasetCreationParams(
      trainParams.generalParams.categoricalFeatures,
      trainParams.executionParams.numThreads)

    TrainingContext(batchIndex, // TODO log this context?
                    sharedState,
                    dataframe.schema,
                    numCols,
                    numInitValueClasses,
                    trainParams,
                    networkParams,
                    getColumnParams,
                    datasetParams,
                    featureNames,
                    numTasksPerExecutor,
                    validationData,
                    serializedReferenceDataset,
                    partitionCounts)
  }

  /** Optional group column for Ranking, set to None by default.
    *
    * @return None
    */
  protected def getOptGroupCol: Option[String] = None

  /** Gets the trained model given the train parameters and booster.
    *
    * @return trained model.
    */
  protected def getModel(trainParams: BaseTrainParams, lightGBMBooster: LightGBMBooster): TrainedModel

  /** Gets the training parameters.
    *
    * @param numTasks        The total number of tasks.
    * @param featuresSchema  The features column schema.
    * @param numTasksPerExec The number of tasks per executor.
    * @return train parameters.
    */
  protected def getTrainParams(numTasks: Int,
                               featuresSchema: StructField,
                               numTasksPerExec: Int): BaseTrainParams

  protected def addCustomTrainParams(params: BaseTrainParams, dataset: Dataset[_]): BaseTrainParams = params

  protected def stringFromTrainedModel(model: TrainedModel): String

  /** Allow algorithm specific preprocessing of dataset.
    *
    * @param df The dataframe to preprocess prior to training.
    * @return The preprocessed data.
    */
  protected def preprocessData(df: DataFrame): DataFrame = df

  /**
    * Creates an array of Rows to use as sample data.
    *
    * @param dataframe      The dataset to train on.
    * @param totalNumRows   The total number of rows in the dataset.
    * @param trainingParams The training parameters.
    * @return The serialized Dataset reference and an array of partition counts.
    */
  private def getSampledRows(dataframe: DataFrame,
                             totalNumRows: Long,
                             trainingParams: BaseTrainParams): Array[Row] = {
    val sampleCount: Int = getBinSampleCount
    val seed: Int = getSeedParams.dataRandomSeed.getOrElse(0)
    val featureColName = getFeaturesCol
    val fraction = if (sampleCount > totalNumRows) 1.0
    else Math.min(1.0, (sampleCount.toDouble + 10000) / totalNumRows)
    val numSamples = Math.min(sampleCount, totalNumRows).toInt
    val samplingSubsetSize = Math.min(trainingParams.executionParams.samplingSetSize, numSamples)

    val samplingMode = trainingParams.executionParams.samplingMode
    log.info(s"Using sampling mode: $samplingMode (if subset, size is $samplingSubsetSize)")
    samplingMode match {
      case LightGBMConstants.SubsetSamplingModeGlobal =>
        // sample randomly from all rows (expensive for large data sets)
        dataframe.select(dataframe.col(featureColName)).sample(fraction, seed).limit(numSamples).collect()
      case LightGBMConstants.SubsetSamplingModeSubset =>
        // sample randomly from first 'samplingSetSize' rows (optimization to save time on large data sets)
        dataframe.select(dataframe.col(featureColName)).limit(samplingSubsetSize).sample(fraction, seed).collect()
      case LightGBMConstants.SubsetSamplingModeFixed =>
        // just take first 'N' rows.  Quick but assumes data already randomized and representative.
        dataframe.select(dataframe.col(featureColName)).limit(numSamples).collect()
      case _ => throw new NotImplementedError(s"Unknown sampling mode: $samplingMode")
    }
  }
}

private[lightgbm] object LightGBMValidationDataSupport {
  def measureCollection[T](enabled: Boolean, measures: InstrumentationMeasures)(operation: => T): T = {
    if (enabled) measures.markValidDataCollectionStart()
    try operation
    finally if (enabled) measures.markValidDataCollectionStop()
  }

  def withResources[P, T](createParams: => P,
                          destroyParams: P => Unit,
                          closeServer: => Unit)
                         (operation: P => T): T = {
    NetworkManagerSocketSupport.withCleanupPreservingPrimary(closeServer) {
      val params = createParams
      NetworkManagerSocketSupport.withCleanupPreservingPrimary(destroyParams(params)) {
        operation(params)
      }
    }
  }
}
