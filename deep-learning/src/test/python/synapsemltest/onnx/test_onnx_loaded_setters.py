# Copyright (C) Microsoft Corporation. All rights reserved.
# Licensed under the MIT License. See LICENSE in project root for information.

from pathlib import Path
from tempfile import TemporaryDirectory

from synapse.ml.core.init_spark import init_spark
from synapse.ml.onnx import ImageFeaturizer, ONNXModel


spark = init_spark()


def test_loaded_onnx_model_location_updates_python_payload_and_persistence():
    with TemporaryDirectory() as temp_dir:
        root = Path(temp_dir)
        old_model = root / "old.onnx"
        new_model = root / "new.onnx"
        old_model.write_bytes(b"old payload")
        new_model.write_bytes(b"new payload")

        original_path = root / "original"
        ONNXModel().setModelLocation(str(old_model)).write().save(str(original_path))

        loaded = ONNXModel.load(str(original_path)).setModelLocation(str(new_model))

        assert bytes(loaded.getModelPayload()) == new_model.read_bytes()

        updated_path = root / "updated"
        loaded.write().save(str(updated_path))
        reloaded = ONNXModel.load(str(updated_path))
        assert bytes(reloaded.getModelPayload()) == new_model.read_bytes()


def test_image_featurizer_python_onnx_model_setters_survive_persistence():
    with TemporaryDirectory() as temp_dir:
        root = Path(temp_dir)
        old_model = root / "old.onnx"
        new_model = root / "new.onnx"
        old_model.write_bytes(b"old featurizer payload")
        new_model.write_bytes(b"new featurizer payload")

        stage = ImageFeaturizer(
            inputCol="image",
            outputCol="features",
            onnxModel=(
                ONNXModel().setModelLocation(str(old_model)).setMiniBatchSize(11)
            ),
        )
        stage.setModelLocation(str(new_model))
        assert stage._java_obj.getMiniBatchSize() == 11
        stage.setMiniBatchSize(17)

        saved_path = root / "featurizer"
        stage.write().save(str(saved_path))
        reloaded = ImageFeaturizer.load(str(saved_path))

        assert bytes(reloaded._java_obj.getModel()) == new_model.read_bytes()
        assert reloaded._java_obj.getMiniBatchSize() == 17


def test_image_featurizer_python_onnx_model_survives_minibatch_setter():
    with TemporaryDirectory() as temp_dir:
        root = Path(temp_dir)
        model = root / "model.onnx"
        model.write_bytes(b"constructor model payload")

        stage = ImageFeaturizer(
            onnxModel=ONNXModel().setModelLocation(str(model)),
        ).setMiniBatchSize(17)

        saved_path = root / "featurizer"
        stage.write().save(str(saved_path))
        reloaded = ImageFeaturizer.load(str(saved_path))

        assert bytes(reloaded._java_obj.getModel()) == model.read_bytes()
        assert reloaded._java_obj.getMiniBatchSize() == 17


def test_image_featurizer_setters_do_not_mutate_constructor_onnx_model():
    class OfflineModelProxy:
        def __init__(self, java_obj, model_path):
            self.java_obj = java_obj
            self.model_path = model_path

        def __getattr__(self, name):
            return getattr(self.java_obj, name)

        def setModel(self, _name):
            return self.java_obj.setModel(self.model_path.read_bytes())

    with TemporaryDirectory() as temp_dir:
        root = Path(temp_dir)
        original_model = root / "original.onnx"
        replacement_model = root / "replacement.onnx"
        original_model.write_bytes(b"caller model payload")
        replacement_model.write_bytes(b"featurizer model payload")
        original = (
            ONNXModel().setModelLocation(str(original_model)).setMiniBatchSize(11)
        )

        def assert_original_unchanged():
            assert bytes(original._java_obj.getModelPayload()) == (
                original_model.read_bytes()
            )
            assert original._java_obj.getMiniBatchSize() == 11

        ImageFeaturizer(onnxModel=original).setMiniBatchSize(17)
        assert_original_unchanged()

        ImageFeaturizer(onnxModel=original).setModelLocation(str(replacement_model))
        assert_original_unchanged()

        stage = ImageFeaturizer(onnxModel=original)
        stage._java_obj = OfflineModelProxy(stage._java_obj, replacement_model)
        stage.setModel("offline-model")
        assert_original_unchanged()


def test_image_featurizer_set_model_updates_python_params_and_persistence():
    class OfflineModelProxy:
        def __init__(self, java_obj, model_path):
            self.java_obj = java_obj
            self.model_path = model_path

        def __getattr__(self, name):
            return getattr(self.java_obj, name)

        def setModel(self, _name):
            return (
                self.java_obj.setModel(self.model_path.read_bytes())
                .setImageHeight(299)
                .setImageWidth(299)
                .setImageTensorName("new_in")
                .setOutputTensorName("new_out")
                .setFeatureTensorName("new_feat")
            )

    with TemporaryDirectory() as temp_dir:
        root = Path(temp_dir)
        old_model = root / "old.onnx"
        new_model = root / "new.onnx"
        old_model.write_bytes(b"old model payload")
        new_model.write_bytes(b"new model payload")
        original_path = root / "original"
        (
            ImageFeaturizer(
                inputCol="image",
                outputCol="features",
                imageHeight=224,
                imageWidth=224,
                imageTensorName="old_in",
                outputTensorName="old_out",
                featureTensorName="old_feat",
            )
            .setModelLocation(str(old_model))
            .setMiniBatchSize(23)
            .write()
            .save(str(original_path))
        )

        loaded = ImageFeaturizer.load(str(original_path))
        loaded._java_obj = OfflineModelProxy(loaded._java_obj, new_model)
        loaded.setModel("offline-model")

        assert loaded.getImageHeight() == 299
        assert loaded.getImageWidth() == 299
        assert loaded.getImageTensorName() == "new_in"
        assert loaded.getOutputTensorName() == "new_out"
        assert loaded.getFeatureTensorName() == "new_feat"
        assert loaded._java_obj.getMiniBatchSize() == 23

        updated_path = root / "updated"
        loaded.write().save(str(updated_path))
        reloaded = ImageFeaturizer.load(str(updated_path))
        assert reloaded.getImageHeight() == 299
        assert reloaded.getImageWidth() == 299
        assert reloaded.getImageTensorName() == "new_in"
        assert reloaded.getOutputTensorName() == "new_out"
        assert reloaded.getFeatureTensorName() == "new_feat"
        assert reloaded._java_obj.getMiniBatchSize() == 23
        assert bytes(reloaded._java_obj.getModel()) == new_model.read_bytes()


def test_image_featurizer_set_model_without_extra_ports_keeps_feature_name():
    class OfflineModelWithoutExtraPortsProxy:
        def __init__(self, java_obj, model_path):
            self.java_obj = java_obj
            self.model_path = model_path

        def __getattr__(self, name):
            return getattr(self.java_obj, name)

        def setModel(self, _name):
            return (
                self.java_obj.setModel(self.model_path.read_bytes())
                .setImageHeight(299)
                .setImageWidth(299)
                .setImageTensorName("new_in")
                .setOutputTensorName("new_out")
            )

    with TemporaryDirectory() as temp_dir:
        root = Path(temp_dir)
        old_model = root / "old.onnx"
        new_model = root / "new.onnx"
        old_model.write_bytes(b"old model payload")
        new_model.write_bytes(b"new model payload")
        original_path = root / "original"
        (
            ImageFeaturizer(featureTensorName="saved")
            .setModelLocation(str(old_model))
            .write()
            .save(str(original_path))
        )

        loaded = ImageFeaturizer.load(str(original_path))
        loaded.setFeatureTensorName("custom")
        loaded._java_obj = OfflineModelWithoutExtraPortsProxy(
            loaded._java_obj,
            new_model,
        )
        loaded.setModel("offline-model-without-extra-ports")

        assert loaded.getFeatureTensorName() == "custom"

        updated_path = root / "updated"
        loaded.write().save(str(updated_path))
        reloaded = ImageFeaturizer.load(str(updated_path))
        assert reloaded.getFeatureTensorName() == "custom"
        assert bytes(reloaded._java_obj.getModel()) == new_model.read_bytes()


def test_fresh_onnx_model_location_does_not_copy_payload_to_python():
    with TemporaryDirectory() as temp_dir:
        model = Path(temp_dir) / "model.onnx"
        model.write_bytes(b"fresh payload")

        stage = ONNXModel().setModelLocation(str(model))

        assert not stage.isSet(stage.modelPayload)
        assert bytes(stage._java_obj.getModelPayload()) == model.read_bytes()
