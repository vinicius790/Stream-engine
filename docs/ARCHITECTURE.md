# Arquitetura

O Stream Engine é um motor de processamento de streams com event time, watermarks, estado durável e checkpoints,
exposto por uma CLI, uma API REST de controle, uma ABI C e bindings em Python, Go, C++ e TypeScript.

## Fluxo de dados
1. **Entrada** — `source/` (`FileSource` para arquivos, `SocketSource` para conexões TCP sequenciais; NDJSON) lê registros e confirma posições em `offset/` (`OffsetStore`).
2. **Pipeline** — `pipeline/runtime.rs` (`StreamRuntime`) aplica interceptores (mascaramento de PII, filtro UDF,
   limite de taxa) e encaminha cada registro ao operador de janela.
3. **Janelas** — `operator/window.rs` (`BackedTumblingWindow`) agrega por chave e janela. `watermark.rs` mede o
   progresso do event time e classifica atrasos (dentro de `allowed_lateness` ou descartado).
4. **Estado** — `state/` (WAL, LSM, backends) e `checkpoint.rs`. Checkpoints são concluídos a partir de barreiras.
5. **Saída** — `sink/` (ex.: `FileSink`, `PrintSink`). Sinks com checkpoint só confirmam após checkpoint durável.

## Observabilidade
- `metrics.rs`: contadores do motor (`records_in`, janelas, checkpoints, sink, offsets, atrasos).
- `rest/metrics.rs`: contadores HTTP (`stream_engine_rest_*`).
- `telemetry/`: exportação e SLO.

## Plano de controle
- `rest/` (comando `serve`): servidor HTTP com roteador, limite de conexões, autenticação Bearer e jobs. Com `--data-dir`, `rest/runner.rs` persiste o registro e executa jobs `ndjson` com o `StreamRuntime` (worker sequencial).
- `pipeline/extensions.rs` (comando `platform`): rotas `/health`, `/metrics` e `/state/{key}` sobre uma visão
  materializada (`queryable/`), também protegidas por Bearer.

## Interfaces externas
- `ffi.rs`: C ABI (`se_engine_*`). Nenhum panic atravessa a fronteira; códigos de erro documentados em `include/`.
- `bindings/`: Python (ctypes, stdlib), Go (cgo), C++ (header), TypeScript (cliente REST).

## Implantação
- `Dockerfile`: usuário não-root, `CMD` com `serve` em `0.0.0.0:8080` e token via variável de ambiente.
- `deploy/helm/` e `deploy/k8s/`: Deployment, Service, HPA, PDB, NetworkPolicy e ServiceAccount. Com `pipeline.enabled`, também o Deployment do `platform`, com PVC, Service e NetworkPolicy próprios.
- `deploy/terraform/`: instala o chart em qualquer cluster Kubernetes.
- `docker-compose.prod.yml`: API, Prometheus e Grafana, com portas apenas em loopback.

## Verificação
- `tests/`: testes de integração (servidor REST real, binário `platform` ponta a ponta, atrasos, FFI).
- `tools/`: `verify_vectors.py`, `verify_deploy.py` e `check_all.py`.
- CI (`.github/workflows/ci.yml`): Rust (fmt, clippy, testes, MSRV), Windows, TypeScript, Go, Python e implantação.
