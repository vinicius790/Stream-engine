"""Testes da estimativa de memória por cardinalidade (executados pelo check_all e pelo CI)."""
import pathlib
import sys
import unittest

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
import ndjson_cardinality  # noqa: E402


def rec(key):
    return f'{{"key":"{key}","value":1,"event_time":1}}'


class EstimateTests(unittest.TestCase):
    def test_numbers_match_the_model(self):
        # chaves "a", "bb", "ccc": média de 2 bytes; lateness 2500 / janela 1000 -> ceil(2.5)+1 = 4 janelas.
        r = ndjson_cardinality.estimate([rec("a"), rec("bb"), rec("ccc")], window_ms=1000, allowed_lateness=2500)
        self.assertEqual((r["chaves_distintas"], r["janelas_abertas"], r["entradas_de_estado"]), (3, 4, 12))
        self.assertEqual(r["bytes_estimados"], 12 * (2 + 64))

    def test_no_lateness_means_one_window(self):
        r = ndjson_cardinality.estimate([rec("a")], window_ms=1000)
        self.assertEqual(r["janelas_abertas"], 1)

    def test_out_of_orderness_adds_to_the_window_count(self):
        r = ndjson_cardinality.estimate([rec("a")], window_ms=1000, out_of_orderness=1000, allowed_lateness=1000)
        self.assertEqual(r["janelas_abertas"], 3)

    def test_invalid_window_is_rejected(self):
        with self.assertRaises(ValueError):
            ndjson_cardinality.estimate([rec("a")], window_ms=0)


if __name__ == "__main__":
    unittest.main()
