"""Gerado por tools/gen_types.py a partir de docs/openapi.yaml. NÃO EDITE à mão."""
from typing import Any, Dict, List, Literal, TypedDict  # noqa: F401


class ApiError(TypedDict, total=False):
    error: str


class Health(TypedDict):
    status: str


class StateValue(TypedDict):
    key: str
    value: str


class Job(TypedDict):
    id: int
    name: str
    kind: str
    labels: Dict[str, str]
    state: Literal["queued", "running", "succeeded", "failed", "cancelled"]


class _JobCreateRequired(TypedDict):
    name: str
    kind: str


class JobCreate(_JobCreateRequired, total=False):
    labels: Dict[str, str]
