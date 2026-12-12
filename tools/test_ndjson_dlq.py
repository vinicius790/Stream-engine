"""Testes da DLQ por classe de erro (executados pelo check_all e pelo CI)."""
import json
import pathlib
import sys
import tempfile
import unittest

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
import ndjson_dlq  # noqa: E402

GOOD = '{"key":"sku:A","value":10,"event_time":100}'


class SplitTests(unittest.TestCase):
    def test_valid_lines_pass_and_comments_are_ignored(self):
        valid, dlq = ndjson_dlq.split(["# comentário", "", GOOD])
        self.assertEqual(valid, [GOOD])
        self.assertEqual(dlq, [])

    def test_each_error_class_is_routed(self):
        lines = [
            '{"key":"a"',                              # JSON inválido
            '{"value":1}',                             # campo obrigatório ausente
            '{"key":"","value":1}',                    # chave vazia
            '{"key":"a","value":1,"extra":2}',         # campo não permitido
            '{"key":"a","value":1,"event_time":"x"}',  # tipo inválido
        ]
        valid, dlq = ndjson_dlq.split(lines)
        self.assertEqual(valid, [])
        self.assertEqual(
            [d["class"] for d in dlq],
            ["json_invalido", "campo_obrigatorio", "valor_invalido", "campo_nao_permitido", "tipo_invalido"],
        )
        self.assertEqual([d["line"] for d in dlq], [1, 2, 3, 4, 5])

    def test_raw_line_is_preserved_for_replay(self):
        _, dlq = ndjson_dlq.split(['{"key":"a"'])
        self.assertEqual(dlq[0]["raw"], '{"key":"a"')


class CliTests(unittest.TestCase):
    def test_writes_valid_and_dlq_files(self):
        with tempfile.TemporaryDirectory() as d:
            src = pathlib.Path(d) / "in.jsonl"
            src.write_text(GOOD + "\n{bad\n", encoding="utf-8")
            prefix = pathlib.Path(d) / "out"
            self.assertEqual(ndjson_dlq.main([str(src), "--out", str(prefix)]), 0)
            valid = (pathlib.Path(d) / "out.valid.jsonl").read_text(encoding="utf-8").strip()
            self.assertEqual(valid, GOOD)
            dlq = [json.loads(x) for x in (pathlib.Path(d) / "out.dlq.jsonl").read_text(encoding="utf-8").splitlines()]
            self.assertEqual(dlq[0]["class"], "json_invalido")


if __name__ == "__main__":
    unittest.main()
