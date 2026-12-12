"""Testes do gerador de tipos (executados pelo check_all e pelo CI)."""
import pathlib
import sys
import unittest

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
import gen_types  # noqa: E402

THING = {
    "type": "object",
    "required": ["id"],
    "properties": {
        "id": {"type": "integer"},
        "state": {"type": "string", "enum": ["a", "b"]},
        "labels": {"type": "object", "additionalProperties": {"type": "string"}},
    },
}


class GeneratorTests(unittest.TestCase):
    def test_ts_marks_optional_and_expands_enum_and_labels(self):
        ts = gen_types.ts_decl("Thing", THING)
        self.assertIn("id: number;", ts)
        self.assertIn('state?: "a" | "b";', ts)
        self.assertIn("labels?: Record<string, string>;", ts)

    def test_python_splits_required_and_optional(self):
        py = gen_types.py_decl("Thing", THING)
        self.assertIn("class _ThingRequired(TypedDict):", py)
        self.assertIn("class Thing(_ThingRequired, total=False):", py)
        self.assertIn('state: Literal["a", "b"]', py)
        self.assertIn("labels: Dict[str, str]", py)

    def test_error_schema_is_renamed_to_avoid_global_clash(self):
        self.assertEqual(gen_types.name_of("#/components/schemas/Error"), "ApiError")

    def test_inline_object_with_properties_is_rejected(self):
        with self.assertRaises(ValueError):
            gen_types.ts_type({"type": "object", "properties": {"x": {"type": "string"}}})

    def test_generated_files_match_the_contract(self):
        self.assertEqual(gen_types.check(), [])


if __name__ == "__main__":
    unittest.main()
