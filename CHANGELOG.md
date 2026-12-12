# Changelog

Formato: [Keep a Changelog](https://keepachangelog.com/pt-BR/1.1.0/); versionamento [SemVer](https://semver.org/).

## [Unreleased]

## [15.0.0] — 2026-12-09
- **Contrato API-first**: o schema `Job` do OpenAPI passou a descrever `id`, `name`, `kind`, `labels` e `state` (enum). `tools/gen_types.py` gera `bindings/typescript/types.ts` e `bindings/python/stream_engine_types.py` a partir do contrato; `--check` falha no CI se divergirem. Os clientes usam os tipos (`Job`, `Health`). Testes em `tools/test_gen_types.py`.
- **Clientes com retry**: Python (`retries`, padrão 2) e TypeScript (2 tentativas) repetem respostas 429 e 503 com backoff (`Retry-After` quando presente). Essas respostas são devolvidas antes do processamento, então repetir não duplica efeitos. Testes nos dois clientes.
- **`check_all` mostra a saída das etapas que falham e limpa os artefatos de build** antes e depois da execução. Causa corrigida: a etapa TypeScript deixava `bindings/typescript/dist/`, e a execução seguinte falhava na checagem de organização.
- **Replay da DLQ (`tools/ndjson_replay.py`)**: aplica correções por linha, revalida com o schema e separa os registros recuperados dos que continuam inválidos. Testes em `tools/test_ndjson_replay.py`.
- **Estimativa de memória de estado (`tools/ndjson_cardinality.py`)**: chaves distintas x janelas abertas x bytes por entrada. É uma estimativa com overhead configurável, não uma medida do motor. Testes em `tools/test_ndjson_cardinality.py`.
- **Análise de entrada (`tools/ndjson_profile.py`)**: simula o watermark do motor sobre um NDJSON (mesmo modelo de `src/watermark.rs`) e informa atrasados, descartados e a `allowed_lateness` que evita descartes. Testes em `tools/test_ndjson_profile.py`.
- **Organização**: `tools/verify_structure.py` garante os arquivos obrigatórios, a ausência de artefatos de build versionados e as regras de ignorar no `.gitignore` e no `.dockerignore`. Incluído no `check_all` e no CI.
- **Otimização**: `.dockerignore` exclui cache Python, artefatos do TypeScript, `data/offsets/` e `tools/`/`bindings/python/`, reduzindo o contexto de build. O `check_all` e o CI rodam com `PYTHONDONTWRITEBYTECODE=1`, sem gerar bytecode.
Esta versão reúne as mudanças desde a 10.0.0. **Atenção:** o código Rust desta versão ainda não foi compilado
neste ambiente; a validação de compilação e de testes acontece no CI do GitHub.
### Added
- Feature `cli` (`default = ["cli"]`) isolando `clap`, `anyhow` e `tracing-subscriber` do uso puro como biblioteca (`--no-default-features`).
- `FileSink::append` e `FileSink::with_max_bytes` (rotação atômica por tamanho), expostos na CLI `run` via `--append` e `--max-output-bytes`.
- `StreamingUnionSource` ($O(K)$ em memória) e `Pipeline::execute_union_to_sink`, substituindo o dreno integral de fontes em `Pipeline::execute_union`.
- Snapshots/restore determinísticos para `SabaSlidingWindow`, `IntervalJoin`, `WindowedCoGroup` e `AsyncIo`, integrados ao `CheckpointSnapshot` e `StateBundle::with_operator_state` com retrocompatibilidade.
- `DiskLsmStateBackend` (`src/state/lsm_disk.rs`), `OwnedStateBackend`, `LruValueCache` e `docs/lsm-format.md`: LSM-Tree real em disco com arquivos `.sst` imutáveis (`SST1` + CRC-32), `manifest.json` atômico, rotação de WAL v1 e compactação L0→L1 com purga de tombstones.
- `BackedTumblingWindow` conectando `TumblingWindow` a qualquer `OwnedStateBackend` (RAM, WAL v1 ou LSM em disco).
- Pontes unificadas em `src/pipeline/extensions.rs`: `InterceptedSource` (`PiiMaskingInterceptor`, `DataQualityInterceptor`, `AuditLedgerInterceptor`, `UdfFilterInterceptor`), `run_jobspec_file`/`run_jobspec_toml` (`--spec` na CLI `run`), `execute_sql_over_ndjson` (`--input`/`--output` na CLI `sql`), `build_authenticated_control_router` (Bearer Token + OpenMetrics `/metrics` + `/state/{key}`) e `execute_parallel_tumbling`.
- Conectores endurecidos: `write_window_results_parquet`, `PostgresWindowSink::{connect_with_retry, invoke_batch}`, `KafkaJsonSource::assign_from_offset_store`, `IcebergRestSink::append_window_results`, `docker-compose.e2e.yml` e `tests/e2e_connectors.rs`.
- Suíte `tests/evolution_complete.rs` e doctest executável em `src/lib.rs`.
- Optional Apache Arrow IPC/Parquet interoperability, a librdkafka-backed JSON source/sink, and an Apache Iceberg REST catalog sink; local simulation modules remain available and are documented as non-interoperable.
- `Pipeline::execute_to_sink`, `execute_flat_to_sink` and `run_saba_sliding_to_sink` avoid retaining every emitted window result in memory for long-lived executions.
- WAL-backed persistent mode for `LsmStateBackend`; the existing in-memory constructor remains available.
- Optional `postgres` feature with a blocking `PostgresWindowSink`, JSONB window results, and idempotent inserts keyed by pipeline, window, and source offset.
### Fixed
- CLI restore now constructs file/socket sources only after checkpoint offsets are restored.
- Event-time windows, interval join, and CoGroup clamp negative lateness settings; SABA commits offsets after successful sink flush.
- Pipeline now coordinates the 2PC sink with durable checkpoints, including a final checkpoint, and refuses transactional execution without a checkpoint directory.
- Verification scripts run Rust formatting, Clippy, tests, docs, and benchmark compilation; static marker scans no longer claim behavioral acceptance.
- LSM metrics now use safe interior mutability and return snapshots; L0 compaction runs automatically at its configured threshold.
- Completed pipeline checkpoints prune older disk snapshots while preserving the newest eight recovery points.
- WAL and file 2PC enforce one active engine writer with stable OS-locked sidecar files.
- File 2PC retries preserve the original commit base, and recovery cleans up a durable `.done` transition without duplicating output.
- File 2PC renames use durable platform-specific operations; Unix directory-sync errors are surfaced.
- FFI (`src/ffi.rs`): todas as funções `extern "C"` capturam panics com `catch_unwind` e devolvem códigos de erro documentados, em vez de abortar o processo hospedeiro.
- FFI: `se_engine_new` rejeita códigos de agregação fora de `0..=4` (antes eram convertidos silenciosamente em `Count`).
- Mensagens de erro do construtor C++ e do SDK Python agora citam também o código de agregação.
- Documentação de segurança: comentários `SAFETY` em blocos `unsafe` de `fs_support.rs` e justificativa de `unsafe impl Send/Sync` em `columnar/abi.rs`.
- Cabeçalho `include/stream_engine.h` documenta o contrato de retorno de cada função.
- `security/envelope_crypto.rs`: lock envenenado do replay guard é recuperado em vez de derrubar o processo.
- **Binário sem servidor**: a CLI não expunha a API REST; `docker run` e os manifestos falhavam. Novo subcomando `serve --bind <addr>` (padrão `127.0.0.1:8080`).
- Dockerfile: `CMD ["serve", "--bind", "0.0.0.0:8080"]` para o contêiner aceitar conexões externas.
- Kubernetes e Helm: probes `/health`, `securityContext` não-root e recursos. Chart Helm ganhou `templates/` (deployment, service, HPA), que estavam ausentes.
- Observabilidade: `prometheus.yml` com scrape e `rule_files`; `alerts.yml` com 6 regras (antes vazio); dashboard Grafana com 10 painéis (antes vazio) e provisionamento de datasource.
- `docker-compose.prod.yml`: portas publicadas só em `127.0.0.1`; Prometheus e Grafana montam suas configs; senha do Grafana obrigatória (sem padrão `admin`).
- `tools/verify_deploy.py` e testes do SDK adicionados ao CI.
- **Bindings sem biblioteca nativa**: `Cargo.toml` agora gera `cdylib` (Python/ctypes) e `staticlib` (Go/C++). Antes só havia `rlib`.
- Binding Go reescrito: expõe `AdvanceWatermark`, `CloseAll` e `RecordsIn` (antes não era possível emitir resultados), mapeia erros nativos e não devolve `nil, nil` em falha.
- TypeScript: `tsconfig.json` e `npm run build` geram `dist/`; `main`/`types`/`exports` apontam para o build (antes apontavam para `.ts`).
- Python SDK: `records_in()`.
- Cliente TypeScript: novos métodos `health`, `metrics`, `listJobs`, `createJob`, `getJob`, token Bearer opcional; `getState` (rota `/state/{key}` do roteador de consulta em `pipeline/extensions.rs`) foi mantido. 10 testes com `node --test`.
- **API REST com autenticação**: `ServerConfig.auth_token` (`AuthToken`, comparação em tempo constante, `Debug` redigido) exige `Authorization: Bearer` em todas as rotas exceto `/health`. CLI: `serve --token-env VAR`; escutar fora do loopback sem token exige `--allow-no-auth`. Contêiner, K8s, Helm, compose e Terraform passam o token via Secret/variável.
- Teste de integração `tests/rest_auth.rs`: servidor real em porta efêmera valida 401 sem token/token errado/token com sufixo, 200 com token e `/health` público; sem token configurado as rotas ficam abertas. CI também roda `test_sdk.py` (cliente REST Python).
- **Novo comando `platform`**: executa um NDJSON no `StreamRuntime` completo (PII, UDF, qualidade, auditoria, SLO, limite de taxa) e expõe o plano de controle autenticado (`/health`, `/metrics` com as métricas reais do motor, `/state/{key}`). Antes, nenhum comando da CLI usava esse runtime. Teste ponta a ponta `tests/platform_cli.rs`.
- `tests/platform_cli.rs` também verifica `/state/{key}`: 200 com o agregado (`sku:A` = 15), 401 sem token e 404 para chave inexistente.
- Prometheus raspa dois alvos (`serve` e `platform`); compose ganhou o serviço `stream-engine-pipeline` (profile `pipeline`).
- `verify_deploy.py` agora falha se um alerta/painel usar métrica do motor sem instrumentação.
- **Eventos atrasados instrumentados**: `BackedTumblingWindow::late_dropped()/late_accepted()` e o runtime atualiza `late_records_dropped/accepted`; alerta e painel de atrasos ativos. Teste `tests/late_metrics.rs` (3 cenários).
- **SDK Python**: motor fechado não chama mais o nativo (levanta `StreamEngineError`); chave com NUL é rejeitada (antes era truncada); retornos negativos do motor levantam erro (antes eram ignorados); `drain_results` com NULL levanta erro. Cliente REST ganhou `create_job`, `list_jobs`, `get_job`, validação de URL, erros de conexão como `StreamEngineError`, e `metrics()` aceita rótulos com espaços. Testes em `test_sdk_contract.py` (servidor HTTP real local).
- **Cliente TypeScript**: timeout em toda requisição (padrão 10 s) e validação da URL base; testes adicionados.
- **Helm**: `ServiceAccount` sem token montado, `PodDisruptionBudget` e `NetworkPolicy` que libera só a porta 8080 para pods com o rótulo `stream-engine.io/access: "true"`. Pods não montam o token da ServiceAccount. Manifestos Kubernetes ganharam ServiceAccount.
- **CI**: permissões somente leitura (`contents: read`), cancelamento de execuções antigas da mesma branch, timeout de 60 min por job; `test_sdk` e `test_sdk_contract` executados.
- **Governança**: `.github/dependabot.yml` (cargo, npm, actions, docker), `SECURITY.md` (modelo de segurança e limites), `tools/check_all.py` (roda localmente tudo o que não exige compilador).
- **Documentação técnica** em `docs/`: `openapi.yaml` (contrato OpenAPI 3.0 de `serve` e `platform`), `OPERATIONS.md` (runbook com procedimento para cada alerta, rotação de token e erros comuns) e `ARCHITECTURE.md` (fluxo de dados, observabilidade, plano de controle e implantação).
- `verify_deploy.py` agora confere que cada rota do OpenAPI existe no código e que cada alerta tem procedimento no runbook.
- Limitação documentada: Helm e Kubernetes implantam só `serve`; as métricas do motor existem apenas no `platform`, então os alertas de motor ficam silenciosos em Kubernetes até que um `platform` seja raspado.
- SDK Python: `wait_ready(timeout)` espera a API responder em `/health` (com testes).
- `tools/verify_contracts.py`: falha se algum cliente (Python ou TypeScript) chamar uma rota que não está em `docs/openapi.yaml`. Incluído no `check_all` e no CI.
- **Pipeline no Helm** (`pipeline.enabled`, desligado por padrão): Deployment do `platform` com PVC para offsets e saída, Service e NetworkPolicy na porta 9090, token via Secret. Torna as métricas do motor disponíveis em Kubernetes sem alterar o `serve`.
- Schema de valores do Helm passou a cobrir o bloco `pipeline`.
- **Ingestão contínua**: `platform --follow [--poll-ms N]` lê o arquivo enquanto ele cresce (como `tail -F`), aguardando linhas parciais até o `\n`. Teste unitário `follow_waits_for_appended_and_partial_lines`. Helm: `pipeline.follow: true` por padrão.
- **Entrada TCP no `platform`**: `--listen <addr>` lê NDJSON de uma conexão TCP (`SocketSource`), alternativa exclusiva a `--input`.
- **`serve --data-dir <DIR>`**: persiste o registro de jobs em `jobs.json` (escrita atômica, restaurado na inicialização; jobs interrompidos viram `failed`) e executa jobs `kind = "ndjson"` com o `StreamRuntime` sobre arquivos do diretório (labels `input`, `output`, `window_ms`, `agg`), com nomes de arquivo validados contra travessia de diretório. Worker sequencial. Testes unitários em `rest/runner.rs`.
- **`platform --listen --max-connections N`**: aceita até N conexões TCP em sequência; cada conexão é processada com `execute` próprio (janelas independentes, métricas e visão de estado acumuladas no runtime). Padrão 1 (comportamento anterior).
- **`kafka-platform` (feature `kafka`)**: lê NDJSON de um tópico Kafka com `KafkaJsonSource`, retoma do offset gravado e expõe o plano de controle. Compilado no CI com `cargo check --features kafka`.
- **Cancelamento de jobs em execução**: `POST /jobs/{id}/cancel` em um job `running` ativa uma flag que faz a fonte parar; o estado final fica `cancelled` (a transição para `succeeded` é recusada). Teste unitário do wrapper de fonte.
- **Limite de tentativas de autenticação**: 10 falhas por IP em 60 s bloqueiam novas tentativas daquele IP com 429; sucesso zera o contador. Teste unitário em `rest/server.rs`.
- **TLS em produção**: serviço `tls` (nginx, TLS 1.2+) no `docker-compose.prod.yml`, com certificados montados de `TLS_CERT_DIR`; a API deixa de ser publicada no host (`expose`). Helm: `ingress.enabled` gera um Ingress com TLS (`tlsSecretName`). Validado por `verify_deploy.py`.
- `bindings/python/pyproject.toml` (pacote `stream-engine-sdk`), com versão verificada contra o Cargo.
- `docs/STATUS.md`: estado consolidado das pendências, com o motivo de cada bloqueio.
- `deploy/k8s/README.md`: o Helm é o caminho de implantação suportado.
- **Clientes**: `cancel_job`/`wait_job` (Python) e `cancelJob`/`waitForJob` (TypeScript); `create_job`/`createJob` aceitam `labels`.
- **CLI `tools/streamctl.py`**: health, métricas, jobs (list, create, get, cancel, wait) e estado. Token por variável de ambiente. Testada contra servidor HTTP local.
- `docs/STATUS.md`: candidatos pesquisados (side output de atrasados, DLQ com replay).
- **DLQ por classe de erro (`tools/ndjson_dlq.py`)**: separa um NDJSON em `.valid.jsonl` e `.dlq.jsonl`, classificando cada rejeição (JSON inválido, campo obrigatório ausente, campo não permitido, tipo inválido, valor inválido) e preservando a linha original para replay. Testes em `tools/test_ndjson_dlq.py`.
- Terraform neutro de nuvem: instala o chart Helm em qualquer cluster (providers `kubernetes` e `helm`), com Secret do token.
- `verify_deploy.py` renderiza os templates do Helm (sem `helm`) e valida o YAML resultante nos dois modos de autoscaling.
- Testes `bindings/python/test_sdk_errors.py` (5 casos, executados) cobrem construtor, mensagens de erro e ingestão do SDK sem biblioteca nativa.

## [10.0.0] — 2026-11-11
Versão maior com consolidação de subsistemas do repositório.
### Added
- **Coordenação de Cluster Distribuído (`src/cluster/`):**
  - Consenso distribuído Raft v2 industrial (`raft_log.rs`) com Pre-Vote, Leases de liderança, ReadIndex e snapshots dinâmicos.
  - Protocolo SWIM Gossip descentralizado com detector de falhas $\varphi$-Accrual (`membership.rs`) e buffer de disseminação exponencial.
  - JobManager com particionamento em regiões pipelined, alta disponibilidade e estratégias de reinício com jitter (`job_manager.rs`).
  - TaskManager com isolamento de slots, pools de páginas gerenciadas e subpartições de rede (`task_manager.rs`).
  - Autoscaler preditivo com alinhamento a key-groups e amortecimento de flapping (`resource_autoscaler.rs`).
  - Catálogo hierárquico de savepoints com desduplicação de SSTables (`savepoint_catalog.rs`).
  - Distribuição dinâmica de splits de leitura inspirada no Flink FLIP-27 (`split_enumerator.rs`).
- **Motor Colunar Vetorizado Arrow & SIMD (`src/columnar/`):**
  - Lotes colunares no padrão Apache Arrow (`arrow_batch.rs`) com fatiamento zero-copy e exportação/importação via Arrow C Data Interface (`abi.rs`).
  - Operações numéricas aceleradas por bit-parallelism SIMD (`simd_kernels.rs`).
  - Pipeline de execução colunar contínua (`VectorizedPipeline` em `executor.rs`).
  - Algoritmos Grace Hash Join e Sort-Merge Join colunares com filtros de Bloom em runtime (`vectorized_join.rs`).
  - Agregação hash vetorizada multi-chave com suporte a Welford online variance (`hash_aggregation.rs`).
  - Codificação por dicionário adaptativo e Run-Length Encoding bit-packed (`dictionary_encoding.rs`).
  - Arena de alocação por blocos e Bump Allocator com guards de auditoria (`memory_arena.rs`).
  - Ordenação externa com Bounded Top-K Heap e mesclagem k-way (`external_sort.rs`).
- **Conectores Enterprise & Lakehouse (`src/connector/`):**
  - Processador CDC Debezium com evolução de schema e ordenação transacional (`cdc_debezium.rs`).
  - Coordenador de grupo Kafka com transações Exactly-Once e deduplicação idempotente (`kafka_protocol.rs`).
  - Sink Apache Iceberg v2 com arquivos Parquet colunares, position deletes e controle de concorrência otimista (`iceberg_sink.rs`).
  - Fonte híbrida unificando backfill de dados históricos e transição contínua para live streaming (`backfill_hybrid.rs`).
  - Roteador de Dead Letter Queue multi-tier com categorias FastRetry, SlowRetry e Archive (`dlq_router.rs`).
  - Dispatcher de webhooks HTTP com idempotência, controle AIMD e backoff AWS jitter (`http_webhook.rs`).
  - Cache LRU concorrente para enriquecimento dimensional com circuit breaker (`lookup_cache.rs`).
- **Streaming SQL & Complex Event Processing (`src/sql/` & `src/operator/`):**
  - Tokenizador, parser e compilador de AST para álgebra relacional lógica (`lexer_parser.rs`).
  - Planejador físico baseado em custo (CBO) com estimativa de seletividade (`physical_planner.rs`).
  - Table-Valued Functions (`TUMBLE`, `HOP`, `SESSION`) para particionamento temporal padronizado (`window_tvf.rs`).
  - Janelas analíticas `OVER` com agregação deslizante em tempo linear (`over_window.rs`).
  - Motor de CEP baseado no padrão SQL `MATCH_RECOGNIZE` com autômato de estados (`match_recognize.rs`).
- **Segurança Zero-Trust & Governança (`src/security/`):**
  - Mecanismo RBAC e ABAC com Row-Level Security (RLS) e mascaramento de colunas (`rbac_acl.rs`).
  - Mascaramento determinístico de PII, Crypto-Shredding e injeção de ruído de Laplace para Differential Privacy (`pii_masker.rs`).
  - Criptografia de envelope baseada em KMS local com derivação HMAC-SHA256 (`envelope_crypto.rs`).
  - Governador de cotas multi-tenant com Token Bucket amortecido (`quota_governor.rs`).
  - Firewall de qualidade de dados com regras de schema e circuit breaker (`data_quality.rs`).
  - Livro-razão de auditoria criptográfico com encadeamento imutável de blocos (`audit_ledger.rs`).
- **Analytics Online & Machine Learning (`src/analytics/`):**
  - Detecção de anomalias em tempo real via ensemble: EWMA, CUSUM, MAD e Half-Space Trees (`anomaly_detector.rs`).
  - Modelos adaptativos de regressão online (SGD, Passive-Aggressive, FTRL-Proximal) com detector de drift ADWIN (`online_regression.rs`).
  - Agrupamento dinâmico Streaming K-Means para vetores multidimensionais (`streaming_kmeans.rs`).
  - Motor de grafos em streaming para cálculo contínuo de conexões (`graph_stream.rs`).
  - Rastreador de funil de conversão e rotatividade de sessões multi-etapas (`session_funnel.rs`).
  - Previsão online Holt-Winters com amortecimento de tendência (`forecasting.rs`).
  - Junção em estrela com Counting Bloom Filter e Cuckoo Filter (`bloom_join.rs`).
  - Cálculo contínuo de Matrix Profile para séries temporais (`matrix_profile.rs`).
- **Armazenamento e Janelas O(1) Integrados (`src/operator/saba.rs`, `src/state/backend.rs`):**
  - Two-Stacks SABA com agregação $O(1)$ amortizada no `Pipeline` (`run_saba_sliding`).
  - `LsmStateBackend` implementando a trait polimórfica `StateBackend` com compactação nivelada e CRC32; os segmentos são em memória.
- **Orquestradores de Ponta a Ponta no Pipeline (`src/pipeline/runner.rs`):**
  - `run_enterprise_lakehouse_pipeline`: Orquestração de CDC, PII, Data Quality, ML Anomaly, Arrow SIMD e Iceberg v2.
  - `execute_streaming_sql_query`: Execução de SQL contínuo com compilador CBO e expressões dinâmicas.
  - `run_distributed_cluster_simulation`: Simulação completa de eleição Raft, SWIM Gossip, JobManager e TaskManager.
### Verificação
- Suítes de testes supremos validadas:
  - `tests/supreme_cluster_columnar.rs` (Consenso Raft, SWIM, Arrow Columnar e SIMD).
  - `tests/supreme_analytics_security.rs` (ML Online, Anomalias, RBAC, PII, KMS, Audit Ledger).
  - `tests/supreme_connectors_sql.rs` (CDC Debezium, Kafka, Iceberg v2, SQL Streaming, CEP).
  - `tests/supreme_integration.rs` (LsmStateBackend, Pipeline SABA O(1), VectorizedPipeline Arrow).
- `tools/verify_vectors.py`: 512/512 vetores FNV-1a-64 validados com sucesso.
- `tools/verify_ac.py`: inventário textual de marcadores (não executa os critérios comportamentais).

## [2.0.0-alpha.1] — 2026-11-11
Abertura formal do ciclo de evolução arquitetural v2.0.0 (conforme o plano normativo `PLANO_MESTRE_EVOLUCAO_V1_A_V10.md`).
### Added
- **Algoritmo Two-Stacks SABA (`src/operator/saba.rs`):** Fila FIFO Two-Stacks com complexidade temporal $O(1)$ amortizada para agregações em janelas deslizantes sobre semigrupos e operadores não-invertíveis (`Min`, `Max`, `Sum`, GCD, multiplicação matricial). Testes de integração em `tests/two_stacks_saba.rs`.
- **Pipeline SABA Integrado (`src/pipeline/builder.rs`):** Método `Pipeline::run_saba_sliding` permitindo a execução de pipelines completos de janelas deslizantes de alta vazão sem recomputação ingênua $O(W)$.
- **Backend de Estado LSM-Tree (`src/state/backend.rs`):** Implementação completa da trait `StateBackend<K, V>` com `LsmStateBackend<K, V>` e função construtora `open_lsm_state_backend()`, unindo MemTable em memória, segmentos SSTable L0/L1 com somas CRC32 e compactação nivelada com purga determinística de marcadores de exclusão (*tombstones*). Re-exportado na raiz do crate (`src/lib.rs`).
- **Executor de Pipeline Colunar Arrow (`src/columnar/executor.rs`):** `VectorizedPipeline` e `VectorizedExecutionStats` para encadeamento e execução contínua de lotes colunares `StreamBatch` com filtros SIMD, projeções zero-copy e propagação de marcas d'água.
- **Suíte de Integração Suprema (`tests/supreme_integration.rs`):** Testes de ponta a ponta validando o ciclo de vida completo do `LsmStateBackend`, execução de streaming com `run_saba_sliding` e o pipeline vetorizado colunar.
- **Exemplo Demonstrativo Supremo (`examples/supreme_pipeline.rs`):** Demonstração unificada dos três motores industriais (`LSM`, `SABA`, `Arrow`).
- Adicionadas flags no `Cargo.toml`; elas são placeholders sem `#[cfg(feature = ...)]` e não implementam feature gating.
### Verificação
- `tools/verify_vectors.py`: 512/512 vetores FNV-1a-64 conferem perfeitamente.
- `tools/verify_ac.py`: inventário textual de marcadores (não executa os critérios comportamentais).

## [1.0.0] — 2026-11-09
Primeira versão estável.
### Added
- 23 módulos autocontidos, cada um com testes unitários, teste de integração e exemplo `<modulo>_demo`: `api`, `sim`, `verify`, `incremental`, `udf`, `compression`, `objstore`, `rest`, `jobspec`, `adaptive`, `feature_store`, `vector`, `geo`, `testkit`, `timeseries`, `format`, `mvcc`, `queryable`, `alerting`, `crdt`, `text`, `stats`, `router`.
- Guia do usuário em `docs/guide/` e plano mestre `docs/plans/PLANO_MESTRE_OMEGA_V5.md`.
- `ProcessPipeline` (process function + estado durável), `SyncPolicy` no WAL, `union`/`connect`/`AsyncIo`, sink 2PC e testes de checkpoint.
- CLI com `clap`; CI com job de MSRV 1.85; `tools/dev.py` e `tools/verify_ac.py`.
- `udf::MAX_DEPTH_CEILING`: teto rígido de profundidade que impede estouro de pilha com `max_depth` alto.
### Changed
- Licença MIT alinhada ao arquivo `LICENSE`; `rust-version = "1.85"`; `Cargo.lock` regenerado. Descrição do pacote corrigida: o motor é de nó único, não distribuído.
- Módulos V3/V4 ajustados para `clippy -D warnings`, sem mudar a API pública (apenas getters e `Default` adicionados).
- Arquivos reorganizados: planos em `docs/plans/`, arquiteturas V3/V4 em `docs/architecture/`, `verify_ac.py` em `tools/`.
### Fixed
- Bugs encontrados ao executar os testes pela primeira vez nos módulos V3/V4:
  - `operator::match_recognize`: matches duplicados e campo `direction` lido com fallback errado.
  - `security::rbac_acl`: regra Allow com condição ABAC reprovada liberava a ação pela capacidade do papel.
  - `security::pii_masker`: Luhn rejeitava números de 11 dígitos; CPF e telefone engoliam e-mails.
  - `security::quota_governor`: DRR sem efeito de prioridade.
  - `cluster::raft_log`, `cluster::membership`, `cluster::job_manager`: pré-voto, detector phi e contagem de reinícios.
  - `columnar::simd_kernels`, `connector::lookup_cache`, `connector::backfill_hybrid`, `telemetry::*`, `analytics::*`.
  - `operator::window::max_timestamp` saturava em `i64::MAX - 1`; `timeseries::reorder` liberava cedo um evento em `i64::MIN`.
- Corrigidos testes com expectativa errada (vetor RFC 8439 do ChaCha20, aritmética, ordem de traços) e o exemplo `session_window`.
- Joins, cogroup, WAL durável, snapshots de checkpoint e fontes revisados após auditoria de segurança (limites de memória, aritmética checada, escrita atômica).
- Removido `src/runtime/` órfão antigo (não declarado no `lib.rs`); `is_multiple_of` (Rust 1.87+) trocado por `%`, por causa do MSRV 1.85.
### Verificação (executada em Windows, toolchain Rust 1.99.1 alvo `x86_64-pc-windows-gnullvm`)
- `cargo test`: 2.219 testes unitários, 287 de integração (40 binários) e os 36 exemplos executados, 0 falhas.
- `cargo test --doc`: 0 testes executáveis (trechos de código marcados como `text`/`ignore`).
- `cargo clippy --all-targets -- -D warnings` e `cargo doc --no-deps` com `RUSTDOCFLAGS=-D warnings`: limpos. `rustfmt --check`: limpo.
- Pacote AC: 512 vetores FNV-1a-64 conferem (`tools/verify_vectors.py`).
### Pendências conhecidas
- Não foram executados: `cargo bench --no-run` e um build no toolchain 1.85.0 real (o MSRV foi checado só pelo lint `incompatible_msrv` do clippy). Não foi testado em Linux/macOS.
- `Pipeline` não aciona o protocolo 2PC sozinho; `DurableKeyedState` não é usado pelos operadores de janela; checkpoint não cobre join/cogroup/async.
- O restore da CLI abre a fonte antes de restaurar o checkpoint (possível dupla contagem com offsets novos).
- `rest` e `queryable` sem TLS/autenticação; `queryable` usa codec JSON próprio (inteiros exatos até 2^53).
- Não há repositório git neste diretório: a tag `v1.0.0` não foi criada.

## [0.2.0] — expansão v0.3 (consolidada)
### Added
- `IntervalJoin` keyed (event-time, eager, cleanup por watermark) + exemplo `interval_join`.
- Graph: `union_*`, `connect`/`CoProcessFunction`, `WindowedCoGroup`; `AsyncIo`; `BroadcastState`/`BroadcastConnect` (docs matriz atualizada).
- Restore: `Pipeline::restore_from_checkpoint_dir`, CLI `run --restore-checkpoint` (exige `--checkpoint-dir`).
- Aggs `Min`/`Max`/`Avg`; `metrics.rs`; CLI `validate`, `bench`, `--print`, `--show-late`, `elapsed`.
- `benches/pipeline.rs` (harness=false, só std) e `cargo bench --no-run` na CI.
- CI: fmt check, `RUSTFLAGS=-D warnings`, execução de todos os exemplos.
### Changed
- README com matriz de features honesta (existe / limitado / roadmap); ARQUITETURA com IntervalJoin, restore, métricas, ProcessFunction/2PC/state backends (roadmap); SPEC e TECNOLOGIAS atualizados.

### Added
- `flat_map` e `Pipeline::execute_flat`.
- Side output de late events (`with_late_side_output`, `route_late`, `route_late_bounded`).
- `SlidingWindow` (size+slide) e `SessionWindow` (gap+merge) em `src/operator/`.
- Checkpoint com keyed tumbling state (`complete_with_state`, `capture_window_state`, `restore_window_state`).
- CLI `run`: `--source file|socket`, `--addr`, `--checkpoint-dir`, `--checkpoint-every`; stats impressas.
- `SocketSource` (connect/accept_once), `FileSource::with_eof_watermark`.
- Snapshots de checkpoint stub em `chk-<id>.json` (`write_snapshot`).
- Config TOML (`src/config.rs`), `tools/verify_vectors.py`.
- Exemplos `sliding_window` / `session_window` (operadores first-class) e `checkpoint_restore` (offsets + tumbling state).
- CI GitHub Actions, `scripts/smoke.ps1`, CONTRIBUTING.
### Changed
- Ordem do pipeline alinhada à doc: map → filter → keyBy → window.
- Commit de offsets inclui records filtrados; commit por fechamento de janela + flush final.
- Docs expandidas (arquitetura, spec comportamental, tecnologias).
### Fixed
- `TECNOLOGIAS.md` citava comando inexistente `file-pipeline`.
- `smoke.sh` não suja o repo (usa diretório temporário).

## [0.1.0]
### Added
- Tumbling windows (Count/Sum) com keyed state em RAM.
- Watermarks e descarte de late events.
- Offset store JSON com semântica at-least-once.
- Sources File/Memory (tópico in-memory particionado); sinks File/Memory/Print.
- CLI `word-count`, `telemetry`, `run`, `offsets`; checkpoint barriers stub.
