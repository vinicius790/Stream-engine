"""Validador mínimo de JSON Schema (subconjunto draft-07 usado pelo projeto), sem dependências."""
from __future__ import annotations

_TYPES = {
    "object": dict,
    "array": list,
    "string": str,
    "boolean": bool,
    "integer": int,
    "number": (int, float),
}


def _type_ok(expected, value):
    names = expected if isinstance(expected, list) else [expected]
    for name in names:
        if name in ("integer", "number") and isinstance(value, bool):
            continue
        if isinstance(value, _TYPES[name]):
            return True
    return False


def validate(schema, value, where="$"):
    """Devolve a lista de erros; lista vazia significa válido."""
    if "type" in schema and not _type_ok(schema["type"], value):
        return [f"{where}: esperado {schema['type']}"]
    errs = []
    if isinstance(value, dict):
        for key in schema.get("required", []):
            if key not in value:
                errs.append(f"{where}: campo obrigatório ausente: {key}")
        props = schema.get("properties", {})
        if schema.get("additionalProperties") is False:
            for key in value:
                if key not in props:
                    errs.append(f"{where}: campo não permitido: {key}")
        for key, sub in props.items():
            if key in value:
                errs += validate(sub, value[key], f"{where}.{key}")
    if isinstance(value, list) and "items" in schema:
        for i, item in enumerate(value):
            errs += validate(schema["items"], item, f"{where}[{i}]")
    if isinstance(value, str) and "minLength" in schema and len(value) < schema["minLength"]:
        errs.append(f"{where}: comprimento mínimo {schema['minLength']}")
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        if "minimum" in schema and value < schema["minimum"]:
            errs.append(f"{where}: menor que {schema['minimum']}")
        if "maximum" in schema and value > schema["maximum"]:
            errs.append(f"{where}: maior que {schema['maximum']}")
    if "enum" in schema and value not in schema["enum"]:
        errs.append(f"{where}: valor fora de {schema['enum']}")
    return errs
