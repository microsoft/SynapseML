// Copyright (C) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License. See LICENSE in project root for information.

package com.microsoft.azure.synapse.ml.codegen

import com.microsoft.azure.synapse.ml.core.test.base.TestBase
import com.microsoft.azure.synapse.ml.featurize.ValueIndexerModel
import org.apache.spark.ml.linalg.Vector
import org.apache.spark.ml.param.ParamMap
import org.apache.spark.ml.regression.{RegressionModel, Regressor}
import org.apache.spark.ml.util.Identifiable
import org.apache.spark.sql.Dataset

import java.nio.charset.StandardCharsets
import java.nio.file.Files

class WrappableTests extends TestBase {

    test("generated Python defaults do not capture the codegen stage UID") {
        val first = new ValueIndexerModel("stage_one")
        assert(first.pyInitFunc() === new ValueIndexerModel("stage_two").pyInitFunc())
        val conf = CodegenConfig("test-module", None, tmpDir.toString, tmpDir.resolve("generated").toString,
            "1.0.0", "1.0.0", "1.0.0", "synapseml-test")
        first.makePyFile(conf)
        val folder = conf.pySrcDir.toPath.resolve("synapse/ml/featurize")
        val runtime = new String(Files.readAllBytes(folder.resolve("ValueIndexerModel.py")), StandardCharsets.UTF_8)
        val stub = new String(Files.readAllBytes(folder.resolve("ValueIndexerModel.pyi")), StandardCharsets.UTF_8)
        assert(!runtime.contains("stage_one_output"))
        assert(runtime.contains("""self._setDefault(inputCol="input")"""))
        assert(runtime.contains("""self._set_uid_default("outputCol")"""))
        assert(runtime.split("\n").count(_.trim.stripSuffix(",") == "outputCol=None") === 2)
        assert(stub.split("\n").count(_.trim.stripSuffix(",") == "outputCol: Optional[str] = ...") === 2)
        assert(stub.contains("inputCol: str = ..."))
        assert(stub.contains("def getOutputCol(self) -> str: ..."))
    }

    test ("test CompanionModelClassName") {
        val regressorCompanionModelClasName = new TestRegressor().getCompanionModelClassName
        assert(regressorCompanionModelClasName.equals(
            "com.microsoft.azure.synapse.ml.codegen.TestRegressorModel"))
    }
}
