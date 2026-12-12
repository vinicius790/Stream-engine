"""SDK Python do Stream Engine (stdlib pura).

- NativeStreamEngine: motor nativo via C ABI (ctypes). Não é thread-safe.
- ControlPlaneClient: plano de controle REST autenticado por Bearer (exceto /health).
Erros do motor ou da API levantam StreamEngineError (subclasse de RuntimeError).
"""
from __future__ import annotations

import ctypes
import json
import time
import urllib.error
import urllib.parse
import urllib.request
from typing import Any, Dict, List, Optional

from stream_engine_types import Health, Job

AGG_COUNT, AGG_SUM, AGG_MIN, AGG_MAX, AGG_AVG = 0, 1, 2, 3, 4

_INGEST_ERRORS = {-1: "handle nulo ou fechado", -2: "chave não é UTF-8", -3: "panic interno do motor"}
_CALL_ERRORS = {-1: "handle nulo ou fechado", -3: "panic interno do motor"}
# Respostas devolvidas antes do processamento (limite de tentativas e servidor ocupado): seguras para repetir.
RETRYABLE_STATUS = frozenset({429, 503})


def _backoff_seconds(retry_after, attempt):
    """Usa o cabeçalho Retry-After (segundos) quando válido; senão, backoff exponencial de 0,1 s."""
    try:
        return max(0.0, float(retry_after))
    except (TypeError, ValueError):
        return 0.1 * (2 ** attempt)


# Estados finais de um job: a espera (wait_job) termina ao chegar em um deles.
TERMINAL_STATES = frozenset({"succeeded", "failed", "cancelled"})


class StreamEngineError(RuntimeError):
    """Erro devolvido pelo motor nativo ou pela API REST."""


class NativeStreamEngine:
    """Motor nativo carregado via ctypes. Use como context manager ou chame close()."""

    def __init__(self, lib_path: str, window_ms: int, agg_code: int = AGG_SUM) -> None:
        self._h: Optional[int] = None
        self._lib = ctypes.CDLL(lib_path)
        lib = self._lib
        lib.se_engine_new.argtypes, lib.se_engine_new.restype = [ctypes.c_int64, ctypes.c_int], ctypes.c_void_p
        lib.se_engine_free.argtypes = [ctypes.c_void_p]
        lib.se_engine_ingest.argtypes, lib.se_engine_ingest.restype = [ctypes.c_void_p, ctypes.c_char_p, ctypes.c_int64, ctypes.c_int64], ctypes.c_int
        lib.se_engine_advance_watermark.argtypes, lib.se_engine_advance_watermark.restype = [ctypes.c_void_p, ctypes.c_int64], ctypes.c_int64
        lib.se_engine_close_all.argtypes, lib.se_engine_close_all.restype = [ctypes.c_void_p], ctypes.c_int64
        lib.se_engine_drain_json.argtypes, lib.se_engine_drain_json.restype = [ctypes.c_void_p], ctypes.c_void_p
        lib.se_engine_records_in.argtypes, lib.se_engine_records_in.restype = [ctypes.c_void_p], ctypes.c_int64
        lib.se_string_free.argtypes = [ctypes.c_void_p]
        handle = lib.se_engine_new(int(window_ms), int(agg_code))
        if not handle:
            raise ValueError(f"parâmetros inválidos: window_ms={window_ms} (deve ser > 0), agg_code={agg_code} (deve estar em 0..4)")
        self._h = handle

    def _handle(self) -> int:
        if self._h is None:
            raise StreamEngineError("motor fechado: crie uma nova instância")
        return self._h

    @staticmethod
    def _check(rc: int, op: str) -> int:
        if rc < 0:
            raise StreamEngineError(f"{op} rc={rc}: {_CALL_ERRORS.get(rc, 'erro desconhecido')}")
        return int(rc)

    def ingest(self, key: str, value: int, ts_ms: int) -> None:
        if "\x00" in key:
            raise ValueError("a chave não pode conter NUL (\\x00): a string C seria truncada")
        rc = self._lib.se_engine_ingest(self._handle(), key.encode("utf-8"), int(value), int(ts_ms))
        if rc != 0:
            raise StreamEngineError(f"se_engine_ingest rc={rc}: {_INGEST_ERRORS.get(rc, 'erro desconhecido')}")

    def advance_watermark(self, wm: int) -> int:
        return self._check(self._lib.se_engine_advance_watermark(self._handle(), int(wm)), "advance_watermark")

    def close_all(self) -> int:
        return self._check(self._lib.se_engine_close_all(self._handle()), "close_all")

    def records_in(self) -> int:
        return self._check(self._lib.se_engine_records_in(self._handle()), "records_in")

    def drain_results(self) -> List[Dict[str, Any]]:
        ptr = self._lib.se_engine_drain_json(self._handle())
        if not ptr:
            raise StreamEngineError("se_engine_drain_json devolveu NULL (handle inválido ou panic interno)")
        try:
            raw = ctypes.cast(ptr, ctypes.c_char_p).value or b""
            return json.loads(raw.decode("utf-8")) if raw else []
        finally:
            self._lib.se_string_free(ptr)

    def close(self) -> None:
        if self._h is not None:
            self._lib.se_engine_free(self._h)
            self._h = None

    def __enter__(self) -> "NativeStreamEngine":
        return self

    def __exit__(self, *_exc: Any) -> None:
        self.close()

    def __del__(self) -> None:
        if getattr(self, "_h", None) is not None:
            self.close()


class ControlPlaneClient:
    """Cliente do plano de controle REST (`stream-engine serve` ou `platform`)."""

    def __init__(self, base_url: str, bearer_token: str, timeout: float = 5.0, retries: int = 2) -> None:
        if not base_url.startswith(("http://", "https://")):
            raise ValueError("base_url deve começar com http:// ou https://")
        self.base_url = base_url.rstrip("/")
        self.bearer_token = bearer_token
        self.timeout = timeout
        self.retries = max(0, retries)

    def _request(self, method: str, path: str, body: Any = None, auth: bool = True) -> tuple[int, str]:
        headers: Dict[str, str] = {}
        data = None
        if body is not None:
            data = json.dumps(body).encode("utf-8")
            headers["Content-Type"] = "application/json"
        if auth and self.bearer_token:
            headers["Authorization"] = f"Bearer {self.bearer_token}"
        req = urllib.request.Request(f"{self.base_url}{path}", data=data, method=method, headers=headers)
        for attempt in range(self.retries + 1):
            try:
                with urllib.request.urlopen(req, timeout=self.timeout) as resp:
                    return resp.status, resp.read().decode("utf-8")
            except urllib.error.HTTPError as err:
                text = err.read().decode("utf-8", errors="replace")
                # 429 e 503 são devolvidos antes de a requisição ser processada: repetir não duplica efeitos.
                if err.code in RETRYABLE_STATUS and attempt < self.retries:
                    time.sleep(_backoff_seconds(err.headers.get("Retry-After"), attempt))
                    continue
                return err.code, text
            except (urllib.error.URLError, OSError) as err:
                raise StreamEngineError(f"falha de conexão com {self.base_url}: {err}") from err
        raise StreamEngineError("tentativas esgotadas")

    def _json(self, method: str, path: str, body: Any = None, auth: bool = True, ok: tuple = (200,)) -> Any:
        st, text = self._request(method, path, body, auth)
        if st not in ok:
            raise StreamEngineError(f"{method} {path} HTTP {st}: {text[:200]}")
        return json.loads(text) if text else None

    def wait_ready(self, timeout: float = 30.0, interval: float = 0.2) -> None:
        """Espera /health responder, até `timeout` segundos. Levanta StreamEngineError se não ficar pronto."""
        deadline = time.monotonic() + timeout
        last: Optional[Exception] = None
        while time.monotonic() < deadline:
            try:
                self.health()
                return
            except StreamEngineError as err:
                last = err
            time.sleep(interval)
        raise StreamEngineError(f"API não ficou pronta em {timeout}s: {last}")

    def health(self) -> Health:
        return self._json("GET", "/health", auth=False)

    def metrics(self) -> Dict[str, float]:
        st, body = self._request("GET", "/metrics")
        if st != 200:
            raise StreamEngineError(f"/metrics HTTP {st}")
        out: Dict[str, float] = {}
        for line in body.splitlines():
            line = line.strip()
            if not line or line.startswith("#"):
                continue
            name, _, value = line.rpartition(" ")
            if name:
                out[name] = float(value)
        return out

    def get_state(self, key: str) -> Optional[str]:
        st, text = self._request("GET", f"/state/{urllib.parse.quote(key, safe='')}")
        if st == 404:
            return None
        if st != 200:
            raise StreamEngineError(f"/state HTTP {st}")
        return json.loads(text).get("value")

    def list_jobs(self) -> List[Job]:
        return self._json("GET", "/jobs")

    def create_job(self, name: str, kind: str, labels: Optional[Dict[str, str]] = None) -> Job:
        body: Dict[str, Any] = {"name": name, "kind": kind}
        if labels:
            body["labels"] = labels
        return self._json("POST", "/jobs", body, ok=(200, 201))

    def get_job(self, job_id: str) -> Job:
        return self._json("GET", f"/jobs/{urllib.parse.quote(job_id, safe='')}")

    def cancel_job(self, job_id: str) -> Job:
        """Cancela um job `queued` ou `running`. Jobs já concluídos respondem erro."""
        return self._json("POST", f"/jobs/{urllib.parse.quote(job_id, safe='')}/cancel")

    def wait_job(self, job_id: str, timeout: float = 60.0, interval: float = 0.2) -> Job:
        """Espera o job chegar a um estado final (succeeded, failed ou cancelled)."""
        deadline = time.monotonic() + timeout
        while True:
            job = self.get_job(job_id)
            if job.get("state") in TERMINAL_STATES:
                return job
            if time.monotonic() >= deadline:
                raise StreamEngineError(
                    f"job {job_id} não terminou em {timeout}s (estado: {job.get('state')})"
                )
            time.sleep(interval)
