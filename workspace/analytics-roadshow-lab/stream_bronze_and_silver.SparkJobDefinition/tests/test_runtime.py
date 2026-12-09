import importlib.util
import io
import json
import shlex
import sys
import unittest
from contextlib import redirect_stderr
from pathlib import Path
from unittest.mock import Mock, call, patch


JOB_DIR = Path(__file__).resolve().parents[1]


class RuntimeTests(unittest.TestCase):
    def setUp(self):
        modules = {name: Mock() for name in (
            "arcflow", "lakegen.generators.mcmillan_industrial_group", "notebookutils",
            "pyspark.sql", "pipeline_config", "singleton_lock",
        )}
        spec = importlib.util.spec_from_file_location("job", JOB_DIR / "Main" / "main.py")
        self.job = importlib.util.module_from_spec(spec)
        with patch.dict(sys.modules, modules):
            spec.loader.exec_module(self.job)

        builder = self.job.SparkSession.builder
        builder.appName.return_value = builder.config.return_value = builder
        self.spark = builder.getOrCreate.return_value
        self.spark.sparkContext._jsc.hadoopConfiguration.return_value.get.return_value = "https://onelake"
        self.job.notebookutils.runtime.context = {"currentWorkspaceId": "ws", "defaultLakehouseId": "lh"}
        self.controller = self.job.Controller.return_value
        self.controller.stream_manager.queries = []
        self.generator = self.job.McMillanDataGen.return_value
        self.cleanup = Mock()
        self.cleanup.attach_mock(self.generator.stop, "producer")
        self.cleanup.attach_mock(self.controller.stop_all, "streams")
        self.cleanup.attach_mock(self.job.SingletonJobLock.return_value.release, "lock")
        self.cleanup.attach_mock(self.spark.stop, "spark")
        self.now = 100
        self.job.time = Mock()
        self.job.time.monotonic.side_effect = lambda: self.now

    def assert_orderly_shutdown(self):
        self.assertEqual(self.cleanup.mock_calls, [
            call.producer(timeout=None), call.streams(), call.lock(), call.spark(),
        ])

    def test_lab_and_script_defaults(self):
        definition = json.loads((JOB_DIR / "SparkJobDefinitionV1.json").read_text())
        self.assertEqual(self.job.parse_runtime_seconds(shlex.split(definition["commandLineArguments"])), 7200)
        self.assertEqual(self.job.parse_runtime_seconds([]), 0)
        self.assertEqual(self.job.parse_runtime_seconds(["--max-runtime-seconds", "0"]), 0)

        self.job.run(0)
        self.assertTrue(self.job.Controller.call_args.kwargs["config"]["await_termination"])
        self.controller.run_full_pipeline.assert_called_once_with(zones=["bronze", "silver"])
        self.spark.streams.awaitAnyTermination.assert_not_called()

    def test_invalid_limits_are_argument_errors(self):
        for value in ("-1", "nan", "inf", "two"):
            with self.subTest(value=value), redirect_stderr(io.StringIO()), self.assertRaises(SystemExit) as error:
                self.job.parse_runtime_seconds(["--max-runtime-seconds", value])
            self.assertEqual(error.exception.code, 2)

    def test_deadline_includes_startup_and_survives_finite_query_completion(self):
        finite, continuous = Mock(isActive=True), Mock(isActive=True)
        self.spark.streams.active = [finite, continuous]

        def start(**kwargs):
            self.now += 3

        def wait(seconds):
            if finite.isActive:
                finite.isActive = False
                self.now += 2
                return True
            self.now += seconds
            return False

        self.controller.run_full_pipeline.side_effect = start
        self.spark.streams.awaitAnyTermination.side_effect = wait
        self.job.run(self.job.parse_runtime_seconds(["--max-runtime-seconds", "10.5"]))
        self.assertFalse(self.job.Controller.call_args.kwargs["config"]["await_termination"])
        self.assertEqual(self.spark.streams.awaitAnyTermination.call_args_list, [call(7.5), call(5.5)])
        self.assert_orderly_shutdown()

    def test_expiry_during_generator_start_skips_stream_startup(self):
        def start(**kwargs):
            self.now += 5

        self.generator.start.side_effect = start
        self.job.run(1)
        self.controller.run_full_pipeline.assert_not_called()
        self.assert_orderly_shutdown()

    def test_query_failure_is_not_a_successful_timeout(self):
        self.spark.streams.active = []
        self.spark.streams.awaitAnyTermination.side_effect = RuntimeError("query failed")
        with self.assertRaisesRegex(RuntimeError, "query failed"):
            self.job.run(10)
        self.assert_orderly_shutdown()

    def test_cleanup_continues_if_producer_stop_fails(self):
        self.generator.stop.side_effect = RuntimeError("stop failed")
        with self.assertRaisesRegex(RuntimeError, "stop failed"):
            self.job.run(0)
        self.assert_orderly_shutdown()

    def test_stream_stop_failure_is_reported_even_if_arcflow_clears_its_registry(self):
        queries = [Mock(isActive=True)]
        self.controller.stream_manager.queries = queries
        self.controller.stop_all.side_effect = queries.clear
        with self.assertRaisesRegex(RuntimeError, "did not stop"):
            self.job.run(0)
        self.assert_orderly_shutdown()
