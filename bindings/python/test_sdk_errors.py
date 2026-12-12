"""Testes do SDK Python sem a biblioteca nativa: `ctypes.CDLL` é substituído por um fake."""
import importlib
import unittest
from unittest import mock

sdk = importlib.import_module("stream_engine_sdk")
SDK = next(
    cls for cls in vars(sdk).values()
    if isinstance(cls, type) and cls.__module__ == sdk.__name__
    and cls.__name__ == "NativeStreamEngine"
)


def make_lib(handle=1234):
    lib = mock.MagicMock()
    lib.se_engine_new.return_value = handle
    lib.se_engine_ingest.return_value = 0
    return lib


class ConstructorTests(unittest.TestCase):
    def test_null_handle_reports_window_and_aggregate(self):
        with mock.patch.object(sdk.ctypes, "CDLL", return_value=make_lib(handle=None)):
            with self.assertRaises(ValueError) as cm:
                SDK("libfake.so", window_ms=0, agg_code=sdk.AGG_SUM)
        self.assertIn("window_ms=0", str(cm.exception))
        self.assertIn("agg_code=1", str(cm.exception))

    def test_invalid_aggregate_code_is_reported(self):
        with mock.patch.object(sdk.ctypes, "CDLL", return_value=make_lib(handle=None)):
            with self.assertRaises(ValueError) as cm:
                SDK("libfake.so", window_ms=1000, agg_code=9)
        self.assertIn("agg_code=9", str(cm.exception))

    def test_valid_handle_is_accepted(self):
        with mock.patch.object(sdk.ctypes, "CDLL", return_value=make_lib()):
            engine = SDK("libfake.so", window_ms=1000, agg_code=sdk.AGG_COUNT)
        self.assertIsNotNone(engine)


class IngestTests(unittest.TestCase):
    def setUp(self):
        self.lib = make_lib()
        with mock.patch.object(sdk.ctypes, "CDLL", return_value=self.lib):
            self.engine = SDK("libfake.so", window_ms=1000, agg_code=sdk.AGG_SUM)

    def test_ingest_success_passes_utf8_key(self):
        self.engine.ingest("sensor:é", 42, 100)
        args = self.lib.se_engine_ingest.call_args.args
        self.assertEqual(args[1], "sensor:é".encode("utf-8"))
        self.assertEqual(args[2:], (42, 100))

    def test_ingest_error_code_raises_runtime_error(self):
        self.lib.se_engine_ingest.return_value = -2
        with self.assertRaises(RuntimeError) as cm:
            self.engine.ingest("k", 1, 0)
        self.assertIn("rc=-2", str(cm.exception))


class RecordsInTests(unittest.TestCase):
    def test_records_in_returns_native_count(self):
        lib = make_lib()
        lib.se_engine_records_in.return_value = 7
        with mock.patch.object(sdk.ctypes, "CDLL", return_value=lib):
            engine = SDK("libfake.so", window_ms=1000, agg_code=sdk.AGG_SUM)
        self.assertEqual(engine.records_in(), 7)


if __name__ == "__main__":
    unittest.main()
