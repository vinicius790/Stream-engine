"""Contrato do SDK Python: motor (mock de ctypes) e plano de controle (servidor HTTP real local)."""
import http.server
import io
import os
import pathlib
import sys
import importlib
import json
import threading
import unittest
import urllib.parse
from unittest import mock

sdk = importlib.import_module("stream_engine_sdk")
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent.parent.parent / "tools"))
import streamctl  # noqa: E402

JOB_STATES = {"8": "running", "9": "succeeded"}
TOKEN = "0123456789abcdef"


def make_lib(handle=1234):
    lib = mock.MagicMock()
    lib.se_engine_new.return_value = handle
    lib.se_engine_ingest.return_value = 0
    lib.se_engine_advance_watermark.return_value = 0
    lib.se_engine_close_all.return_value = 0
    lib.se_engine_records_in.return_value = 0
    return lib


def engine(lib):
    with mock.patch.object(sdk.ctypes, "CDLL", return_value=lib):
        return sdk.NativeStreamEngine("libfake.so", window_ms=1000, agg_code=sdk.AGG_SUM)


class NativeContractTests(unittest.TestCase):
    def test_nul_in_key_is_rejected_before_native_call(self):
        lib = make_lib()
        with self.assertRaises(ValueError):
            engine(lib).ingest("a\x00b", 1, 0)
        lib.se_engine_ingest.assert_not_called()

    def test_closed_engine_raises_without_calling_native(self):
        lib = make_lib()
        e = engine(lib)
        e.close()
        calls = [
            lambda: e.ingest("k", 1, 0),
            lambda: e.advance_watermark(0),
            lambda: e.close_all(),
            lambda: e.records_in(),
            lambda: e.drain_results(),
        ]
        for call in calls:
            with self.assertRaises(sdk.StreamEngineError):
                call()
        lib.se_engine_ingest.assert_not_called()
        lib.se_engine_advance_watermark.assert_not_called()
        lib.se_engine_free.assert_called_once()

    def test_close_is_idempotent(self):
        lib = make_lib()
        e = engine(lib)
        e.close()
        e.close()
        lib.se_engine_free.assert_called_once()

    def test_negative_native_return_raises(self):
        lib = make_lib()
        lib.se_engine_advance_watermark.return_value = -3
        with self.assertRaises(sdk.StreamEngineError) as cm:
            engine(lib).advance_watermark(10)
        self.assertIn("rc=-3", str(cm.exception))

    def test_drain_null_pointer_is_error(self):
        lib = make_lib()
        lib.se_engine_drain_json.return_value = None
        with self.assertRaises(sdk.StreamEngineError):
            engine(lib).drain_results()

    def test_context_manager_frees_handle(self):
        lib = make_lib()
        with mock.patch.object(sdk.ctypes, "CDLL", return_value=lib):
            with sdk.NativeStreamEngine("libfake.so", 1000):
                pass
        lib.se_engine_free.assert_called_once()


class _Handler(http.server.BaseHTTPRequestHandler):
    flaky_hits = 0

    def log_message(self, *_args):
        pass

    def _send(self, status, obj=None, text=None):
        body = (text if text is not None else json.dumps(obj)).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _authorized(self):
        return self.path == "/health" or self.headers.get("Authorization") == f"Bearer {TOKEN}"

    def do_GET(self):
        if not self._authorized():
            return self._send(401, {"error": "não autorizado"})
        if self.path == "/health":
            return self._send(200, {"status": "ok"})
        if self.path == "/flaky":
            _Handler.flaky_hits += 1
            if _Handler.flaky_hits == 1:
                return self._send(503, {"error": "ocupado"})
            return self._send(200, {"status": "ok"})
        if self.path == "/jobs":
            return self._send(200, [])
        if self.path.startswith("/jobs/"):
            job_id = urllib.parse.unquote(self.path.rsplit("/", 1)[1])
            state = JOB_STATES.get(job_id)
            return self._send(200, {"id": job_id, "state": state} if state else {"id": job_id})
        if self.path == "/metrics":
            return self._send(200, text='# HELP x\nstream_engine_rest_jobs 0\nstream_engine_x{a="b c"} 2.5\n')
        if self.path == "/state/sku%3AA":
            return self._send(200, {"key": "sku:A", "value": "15"})
        return self._send(404, {"error": "não encontrado"})

    def do_POST(self):
        if not self._authorized():
            return self._send(401, {"error": "não autorizado"})
        if self.path.startswith("/jobs/") and self.path.endswith("/cancel"):
            job_id = urllib.parse.unquote(self.path.split("/")[2])
            return self._send(200, {"id": job_id, "state": "cancelled"})
        size = int(self.headers.get("Content-Length", 0))
        data = json.loads(self.rfile.read(size) or b"{}")
        if self.path != "/jobs":
            return self._send(404, {"error": "não encontrado"})
        return self._send(201, {"id": "7", "name": data.get("name"), "kind": data.get("kind")})


class ControlPlaneTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), _Handler)
        cls.thread = threading.Thread(target=cls.server.serve_forever, daemon=True)
        cls.thread.start()
        cls.url = f"http://127.0.0.1:{cls.server.server_address[1]}"

    @classmethod
    def tearDownClass(cls):
        cls.server.shutdown()
        cls.server.server_close()

    def client(self, token=TOKEN):
        return sdk.ControlPlaneClient(self.url, token, timeout=5)

    def test_health_is_public(self):
        self.assertEqual(self.client(token="").health(), {"status": "ok"})

    def test_protected_routes_need_token(self):
        with self.assertRaises(sdk.StreamEngineError):
            self.client(token="").list_jobs()

    def test_create_list_get_job(self):
        c = self.client()
        self.assertEqual(c.create_job("j1", "etl"), {"id": "7", "name": "j1", "kind": "etl"})
        self.assertEqual(c.list_jobs(), [])
        self.assertEqual(c.get_job("7 x"), {"id": "7 x"})

    def test_metrics_parses_labels_containing_spaces(self):
        m = self.client().metrics()
        self.assertEqual(m["stream_engine_rest_jobs"], 0.0)
        self.assertEqual(m['stream_engine_x{a="b c"}'], 2.5)

    def test_get_state_encodes_key_and_returns_value(self):
        self.assertEqual(self.client().get_state("sku:A"), "15")

    def test_get_state_returns_none_on_404(self):
        self.assertIsNone(self.client().get_state("inexistente"))

    def test_wait_ready_returns_when_healthy(self):
        self.client().wait_ready(timeout=5, interval=0.05)

    def test_wait_ready_times_out_when_unreachable(self):
        c = sdk.ControlPlaneClient("http://127.0.0.1:1", TOKEN, timeout=0.2)
        with self.assertRaises(sdk.StreamEngineError):
            c.wait_ready(timeout=0.5, interval=0.1)

    def test_cancel_job_posts_to_cancel_route(self):
        self.assertEqual(self.client().cancel_job("7")["state"], "cancelled")

    def test_wait_job_returns_terminal_state(self):
        self.assertEqual(self.client().wait_job("9", timeout=2, interval=0.05)["state"], "succeeded")

    def test_wait_job_times_out_when_not_terminal(self):
        with self.assertRaises(sdk.StreamEngineError):
            self.client().wait_job("8", timeout=0.3, interval=0.05)

    def test_retries_503_then_succeeds(self):
        _Handler.flaky_hits = 0
        self.assertEqual(self.client()._json("GET", "/flaky"), {"status": "ok"})
        self.assertEqual(_Handler.flaky_hits, 2)

    def test_without_retries_503_is_an_error(self):
        _Handler.flaky_hits = 0
        c = sdk.ControlPlaneClient(self.url, TOKEN, timeout=5, retries=0)
        with self.assertRaises(sdk.StreamEngineError):
            c._json("GET", "/flaky")

    def test_rejects_non_http_base_url(self):
        with self.assertRaises(ValueError):
            sdk.ControlPlaneClient("file:///etc", TOKEN)

    def test_connection_failure_is_stream_engine_error(self):
        with self.assertRaises(sdk.StreamEngineError):
            sdk.ControlPlaneClient("http://127.0.0.1:1", TOKEN, timeout=2).health()


class StreamCtlTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), _Handler)
        cls.thread = threading.Thread(target=cls.server.serve_forever, daemon=True)
        cls.thread.start()
        cls.url = f"http://127.0.0.1:{cls.server.server_address[1]}"

    @classmethod
    def tearDownClass(cls):
        cls.server.shutdown()
        cls.server.server_close()

    def run_cli(self, argv, token=TOKEN):
        out = io.StringIO()
        env = {"STREAM_ENGINE_TOKEN": token}
        with mock.patch.dict(os.environ, env):
            code = streamctl.main(["--url", self.url, *argv], out=out)
        return code, out.getvalue()

    def test_state_get_prints_value(self):
        code, text = self.run_cli(["state", "get", "sku:A"])
        self.assertEqual(code, 0)
        self.assertEqual(text, "15\n")

    def test_jobs_cancel_prints_state(self):
        code, text = self.run_cli(["jobs", "cancel", "7"])
        self.assertEqual(code, 0)
        self.assertIn('"state": "cancelled"', text)

    def test_invalid_label_is_usage_error(self):
        code, _ = self.run_cli(["jobs", "create", "--name", "x", "--kind", "ndjson", "--label", "semigual"])
        self.assertEqual(code, 2)

    def test_missing_token_is_reported_as_error(self):
        code, _ = self.run_cli(["jobs", "list"], token="")
        self.assertEqual(code, 1)


if __name__ == "__main__":
    unittest.main()
