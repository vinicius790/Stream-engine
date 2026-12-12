"""Testes do analisador de NDJSON (executados pelo check_all e pelo CI)."""
import pathlib
import sys
import unittest

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
import ndjson_profile  # noqa: E402


def rec(key, t):
    return f'{{"key":"{key}","value":1,"event_time":{t}}}'


class SimulateTests(unittest.TestCase):
    def test_ordered_stream_has_no_late_records(self):
        s = ndjson_profile.simulate([rec("a", 100), rec("a", 200), rec("a", 300)])
        self.assertEqual((s["pontuais"], s["descartados"], s["tolerancia_necessaria_ms"]), (3, 0, 0))

    def test_out_of_order_record_is_dropped_without_tolerance(self):
        # watermark após 500 é 500; t=200 chega atrasado em 300 e é descartado com tolerância 0.
        s = ndjson_profile.simulate([rec("a", 100), rec("a", 500), rec("a", 200)])
        self.assertEqual((s["atrasados_aceitos"], s["descartados"]), (0, 1))
        self.assertEqual(s["tolerancia_necessaria_ms"], 300)

    def test_tolerance_equal_to_lateness_accepts_the_record(self):
        s = ndjson_profile.simulate([rec("a", 100), rec("a", 500), rec("a", 200)], allowed_lateness=300)
        self.assertEqual((s["atrasados_aceitos"], s["descartados"]), (1, 0))

    def test_out_of_orderness_moves_the_watermark_back(self):
        # com desordem de 300, o watermark após 500 é 200: t=200 deixa de ser atrasado.
        s = ndjson_profile.simulate([rec("a", 100), rec("a", 500), rec("a", 200)], out_of_orderness=300)
        self.assertEqual((s["pontuais"], s["descartados"], s["tolerancia_necessaria_ms"]), (3, 0, 0))

    def test_records_without_event_time_are_counted_apart(self):
        s = ndjson_profile.simulate(['{"key":"a","value":1}', rec("b", 10)])
        self.assertEqual((s["sem_event_time"], s["registros"], s["chaves_distintas"]), (1, 2, 2))


class CliTests(unittest.TestCase):
    def test_main_runs_on_a_file(self):
        import tempfile
        with tempfile.TemporaryDirectory() as d:
            src = pathlib.Path(d) / "in.jsonl"
            src.write_text("\n".join([rec("a", 100), rec("a", 500), rec("a", 200)]) + "\n", encoding="utf-8")
            self.assertEqual(ndjson_profile.main([str(src), "--json"]), 0)


if __name__ == "__main__":
    unittest.main()
