import http.server, json, sys, threading, unittest
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parent))
from stream_engine_sdk import ControlPlaneClient

class _MockCP(http.server.BaseHTTPRequestHandler):
    TOKEN = "sdk-test-token"
    def log_message(self, format, *args): return  # noqa: A002
    def _send(self, code: int, ct: str, body: str) -> None:
        d = body.encode("utf-8"); self.send_response(code); self.send_header("Content-Type", ct); self.send_header("Content-Length", str(len(d))); self.end_headers(); self.wfile.write(d)
    def do_GET(self) -> None:
        if self.path == "/health": self._send(200, "application/json", json.dumps({"status": "ok"})); return
        if self.headers.get("Authorization") != f"Bearer {self.TOKEN}":
            self._send(401, "application/json", json.dumps({"error": "unauthorized"})); return
        if self.path == "/metrics": self._send(200, "text/plain", "stream_engine_records_in_total 42\n")
        elif self.path == "/state/sku%3AA": self._send(200, "application/json", json.dumps({"key": "sku:A", "value": "120"}))
        else: self._send(404, "application/json", json.dumps({"error": "not_found"}))

class TestSDK(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.srv = http.server.ThreadingHTTPServer(("127.0.0.1", 0), _MockCP)
        cls.port = cls.srv.server_address[1]
        threading.Thread(target=cls.srv.serve_forever, daemon=True).start()
    @classmethod
    def tearDownClass(cls) -> None: cls.srv.shutdown(); cls.srv.server_close()
    def test_endpoints(self) -> None:
        c = ControlPlaneClient(f"http://127.0.0.1:{self.port}", _MockCP.TOKEN)
        self.assertEqual(c.health()["status"], "ok")
        self.assertEqual(c.metrics()["stream_engine_records_in_total"], 42.0)
        self.assertEqual(c.get_state("sku:A"), "120")
        self.assertIsNone(c.get_state("missing"))

if __name__ == "__main__": unittest.main()
