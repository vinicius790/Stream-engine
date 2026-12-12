"""Testes do replay da DLQ (executados pelo check_all e pelo CI)."""
import pathlib
import sys
import unittest

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
import ndjson_dlq  # noqa: E402
import ndjson_replay  # noqa: E402

GOOD = '{"key":"a","value":1,"event_time":100}'


class ReplayTests(unittest.TestCase):
    def setUp(self):
        _, self.dlq = ndjson_dlq.split(['{"key":"a"', '{"value":1}', GOOD])

    def test_fix_recovers_the_record(self):
        fixes = {"1": '{"key":"a","value":1}'}
        recovered, pending = ndjson_replay.replay(
            [e for e in self.dlq if e["line"] == 1], fixes)
        self.assertEqual(recovered, ['{"key":"a","value":1}'])
        self.assertEqual(pending, [])

    def test_unfixed_record_stays_pending_with_its_class(self):
        recovered, pending = ndjson_replay.replay(self.dlq, {"1": '{"key":"a","value":1}'})
        self.assertEqual(len(recovered), 1)
        self.assertEqual(pending[0]["line"], 2)
        self.assertEqual(pending[0]["class"], "campo_obrigatorio")

    def test_wrong_fix_stays_pending_with_new_class(self):
        recovered, pending = ndjson_replay.replay(
            [e for e in self.dlq if e["line"] == 1], {"1": '{"key":"a","value":"x","event_time":"y"'})
        self.assertEqual(recovered, [])
        self.assertEqual(pending[0]["class"], "json_invalido")

    def test_main_writes_replayed_and_still_dlq(self):
        import tempfile
        with tempfile.TemporaryDirectory() as d:
            dlq_path = pathlib.Path(d) / "x.dlq.jsonl"
            import json
            dlq_path.write_text("".join(json.dumps(e) + "\n" for e in self.dlq), encoding="utf-8")
            fixes_path = pathlib.Path(d) / "fixes.json"
            fixes_path.write_text(json.dumps({"1": '{"key":"a","value":1}'}), encoding="utf-8")
            code = ndjson_replay.main(["--dlq", str(dlq_path), "--fixes", str(fixes_path), "--out", str(pathlib.Path(d) / "x")])
            self.assertEqual(code, 0)
            self.assertTrue((pathlib.Path(d) / "x.replayed.jsonl").read_text(encoding="utf-8").strip())


if __name__ == "__main__":
    unittest.main()
