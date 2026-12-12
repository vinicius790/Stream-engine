# Arquitetura Industrial — Stream Engine v10.0 Enterprise

O **Stream Engine v10.0 Enterprise** é um motor de processamento contínuo de streams e Lakehouse analítico em Rust projetado segundo o princípio da **Dualidade Determinística**:
1. **Núcleo Canônico Síncrono (`default = []`):** Execução determinística, single-thread e bloqueante sobre fluxo de *records* em *event-time*, preservando integralmente os 512 vetores de verificação FNV-1a-64 e 0 dependências assíncronas ocultas.
2. **Camada Industrial Modular (V2–V10):** Extensões de alto rendimento para janelas $O(1)$ (**Two-Stacks SABA**), persistência em árvore **LSM (`LsmStateBackend`)**, pipelines colunares vetorizados compatíveis com **Apache Arrow (Zero-Copy C ABI)**, consenso **Raft + SWIM**, **Streaming SQL**, conectores **CDC/Iceberg** e **Segurança Zero-Trust**.

Visão geral de funcionalidades: [`README`](../README.md). Mapeamento Flink: [`FLINK_PARITY`](FLINK_PARITY.md). Especificação CLI/Runtime: [`SPEC`](SPEC.md).

---

## 1. Topologia em Camadas (Stack v10.0)

```text
+-----------------------------------------------------------------------------+
| CAMADA 7: GOVERNANÇA, SEGURANÇA ZERO-TRUST & OBSERVABILIDADE                |
|   - RBAC/ACL | Mascaramento PII | GDPR Ledger | SLO Burn-Rate | Metrics     |
+-----------------------------------------------------------------------------+
| CAMADA 6: STREAMING SQL, CEP & CONECTORES LAKEHOUSE                         |
|   - SQL Lexer/Parser | Window TVFs (TUMBLE/HOP/CUMULATE) | MATCH_RECOGNIZE  |
|   - Debezium CDC | Conectores Kafka/Iceberg opcionais | SQL                  |
+-----------------------------------------------------------------------------+
| CAMADA 5: PLANO DE CONTROLE DISTRIBUÍDO & RESILIÊNCIA                       |
|   - Consenso Raft | SWIM Gossip + Phi-Accrual | JobManager | FLIP-27 Splits |
+-----------------------------------------------------------------------------+
| CAMADA 4: EXECUÇÃO VETORIZADA & COLUNAR APACHE ARROW                        |
|   - Lotes internos | Arrow IPC/Parquet opcional | SIMD | C Data ABI          |
+-----------------------------------------------------------------------------+
| CAMADA 3: MOTORES ALGORÍTMICOS O(1) & ANÁLISE CONTÍNUA                      |
|   - Two-Stacks SABA O(1) | MinMax | Welford RunningStats | Sketches         |
+-----------------------------------------------------------------------------+
| CAMADA 2: HIERARQUIA DE ARMAZENAMENTO DURÁVEL (WAL v1 & LSM-TREE)           |
|   - DurableKeyedState (WAL v1) | LsmStateBackend (MemTable -> SST1 L0/L1)   |
+-----------------------------------------------------------------------------+
| CAMADA 1: NÚCLEO CANÔNICO SÍNCRONO (EVENT-TIME, WATERMARKS & 2PC)           |
|   - Source -> Map/Filter/KeyBy -> Window -> Checkpoints -> TwoPhaseSink     |
+-----------------------------------------------------------------------------+
```

---

## 2. Mapa Detalhado de Módulos (`src/`)

| Módulo | Responsabilidade Principal | Arquivos-Chave |
|---|---|---|
| `main.rs` | CLI (`word-count`, `telemetry`, `run`, `validate`, `bench`, `offsets`, `saba`, `lakehouse`, `sql`, `cluster-sim`) | [`main.rs`](../src/main.rs) |
| `pipeline/` | Orquestradores (`builder.rs`, `runner.rs`, `union_connect.rs`), laço de execução, barreiras e `run_saba_sliding` | [`builder.rs`](../src/pipeline/builder.rs), [`runner.rs`](../src/pipeline/runner.rs) |
| `operator/` | Operadores padrão (`map`, `filter`, `flat_map`), janelas (`window`, `sliding`, `session`), **SABA $O(1)$** (`saba.rs`), timers (`process.rs`), CEP (`cep.rs`, `match_recognize.rs`), joins e sketches | [`saba.rs`](../src/operator/saba.rs), [`window.rs`](../src/operator/window.rs) |
| `state/` | Trait `StateBackend<K, V>`, memória (`KeyedState`), WAL v1 (`DurableKeyedState`), **LSM-Tree (`LsmStateBackend`, `LsmStateTree`)**, TTL e Broadcast | [`backend.rs`](../src/state/backend.rs), [`lsm.rs`](../src/state/lsm.rs) |
| `columnar/` | `arrow_batch::RecordBatch` é um formato interno; `arrow_interop` (feature `arrow-columnar`) converte tipos primitivos para Arrow IPC/Parquet. Também há `StreamBatch`, C Data ABI, SIMD e utilitários vetorizados | [`arrow_interop.rs`](../src/columnar/arrow_interop.rs), [`abi.rs`](../src/columnar/abi.rs) |
| `cluster/` | Simulação determinística do plano de controle: Consenso Raft, SWIM Gossip + $\Phi$-Accrual, Autoscaler, Savepoint Catalog e FLIP-27 Splits | [`cluster/`](../src/cluster/) |
| `connector/` | `kafka_protocol` e `iceberg_sink` são modelos locais; `kafka` (feature `kafka`) acessa brokers e `iceberg_rest` (feature `lakehouse`) escreve tabelas via catálogo REST | [`connector/`](../src/connector/) |
| `sql/` | Lexer, Parser AST, Window TVFs, janelas `OVER` e otimizador físico baseado em custo | [`sql/`](../src/sql/) |
| `analytics/` | ML online (SGD + ADWIN, K-Means streaming), Z-Score/EWMA, grafos dinâmicos, Matrix Profile e Holt-Winters | [`analytics/`](../src/analytics/) |
| `security/` | RBAC/ACL, mascaramento PII em tempo real, apagamento GDPR, criptografia de envelope e Ledger de auditoria | [`security/`](../src/security/) |
| `checkpoint.rs` | `CheckpointCoordinator`, barreiras determinísticas e serialização atômica `chk-<id>.json` | [`checkpoint.rs`](../src/checkpoint.rs) |
| `sink/` & `source/`| `FileSource`, `SocketSource`, `MemorySource`, `FileSink`, `MemorySink` e `TwoPhaseCommitSink` (2PC) | [`two_phase.rs`](../src/sink/two_phase.rs) |

---

## 3. Fluxo Canônico de Event-Time & Watermarks

```text
Source ─▶ flat_map / map ─▶ filter ─▶ key_by ─▶ [Janela / Operador SABA] ─▶ Sink ─▶ OffsetStore.commit()
                                                      │
                                           (event_time < WM - allowed)
                                                      ▼
                                                 SideOutput (late.rs)
```

1. **Modelo Temporal:** Cada registro transporta um timestamp lógico `event_time` e uma coordenada monotônica `Offset(partition, seq)`. O *watermark* global avança monotonicamente (`max_event_time - out_of_orderness_ms`).
2. **Fechamento & Tolerância a Atrasos:** Uma janela fecha quando `window_end <= watermark`. Eventos atrasados dentro de `[watermark - allowed_lateness, watermark)` disparam reavaliações (*late firings*); eventos anteriores são desviados com zero poluição de estado para o `SideOutput`.
3. **Exactly-Once local com Two-Phase Commit (2PC):** A pipeline chama `pre_commit()` na barreira e só faz `commit()` depois de gravar o snapshot. O `TwoPhaseSinkAdapter` exige `with_checkpoint_dir`; há também um checkpoint final ao término da fonte. Em recuperação de falhas, o chamador deve restaurar o último snapshot e chamar `recover` no adapter para concluir transações válidas e abortar as demais.

---

## 4. Algoritmo Two-Stacks SABA $O(1)$ Amortizado (`src/operator/saba.rs`)

Recalcular agregações deslizantes sobre janelas de largura $W$ incorre em custo $O(W)$ por elemento, inviável para janelas extensas com alta frequência de slides. Operadores puramente semigrupais não-invertíveis ($\min$, $\max$, variância amostral, sketches probabilísticos) não admitem subtração direta de inverso.

O algoritmo **Two-Stacks SABA** decompõe uma fila FIFO sobre duas pilhas LIFO (`front_stack` e `back_stack`):
- **Inserção (`push`):** Empilha $(x_n, B_{n-1} \oplus x_n)$ em `back_stack` com custo $O(1)$ estrito no pior caso.
- **Consulta (`query`):** Avalia $\text{top}(\text{front}) \oplus \text{top}(\text{back})$ em **tempo constante $O(1)$ no pior caso**, preservando associatividade não-comutativa.
- **Remoção (`pop`):** Desempilha de `front_stack`. Quando vazia, reverte `back_stack` para `front_stack` recalculando prefixos inversos. Como cada item é transferido no máximo uma vez na vida, o custo amortizado é exatamente **$O(1)$**.

Extensões matemáticas embarcadas:
- `MinMax<T>`: Rastreia mínimo e máximo simultâneos em $O(1)$.
- `RunningStats`: Combinador associativo de **Chan-Golub-LeVeque / Welford**, calculando contagem, média, variância populacional/amostral e desvio padrão incrementalmente sem erros de cancelamento numérico em ponto flutuante.

---

## 5. Hierarquia de Armazenamento: WAL v1 & LSM-Tree (`src/state/`)

### 5.1 DurableKeyedState (WAL v1)
Log append-only protegido por checksum **IEEE 802.3 CRC32**, Sequence Numbers (LSN) monotônicos, políticas configuráveis de `fsync` e compactação atômica via troca de arquivo temporário. Especificação binária completa: [`wal-format.md`](wal-format.md).

### 5.2 LsmStateBackend & LsmStateTree
Backend LSM para cargas intensivas de mutação por chave. `LsmStateBackend::new` e `open_lsm_state_backend` são voláteis; `LsmStateBackend::open` e `open_persistent_lsm_state_backend` usam `DurableKeyedState` como WAL e reconstroem a MemTable/segmentos ao abrir. Os segmentos SST1 não são persistidos separadamente e a cópia tipada em RAM é mantida para atender ao contrato emprestado `StateBackend::get -> Option<&V>`.
1. **MemTable Ativa:** `BTreeMap` ordenado em memória. Ao atingir `memtable_capacity`, sofre *flush* síncrono para segmento imutável de Nível 0 (`L0`).
2. **Segmentos Imutáveis `SST1`:** Possuem cabeçalho mágico `b"SST1"`, vetor de chaves/valores ordenados ou *tombstones*, limites `[min_key, max_key]` para *pruning* imediato de leitura, índice esparso em intervalos configuráveis (`DEFAULT_SPARSE_INDEX_INTERVAL = 16`) e rodapé de **CRC32**.
3. **Compactação L0 → L1 & Purga de Tombstones:** Ao exceder `l0_compaction_trigger`, todos os segmentos L0 e L1 sofrem *merge sort* multi-vias determinístico, eliminando versões sobrescritas antigas e removendo marcadores `Tombstone` na camada base L1.

---

## 6. Motor Colunar Vectorizado & Apache Arrow ABI (`src/columnar/`)

Para workloads analíticos e ETL em massa, os lotes internos abandonam a representação linha-a-linha em favor de arranjos colunares. `arrow_batch` usa um codec próprio; não é Apache Arrow IPC. A feature `arrow-columnar` fornece conversão interoperável para `Int64`, `Float64`, `Boolean` e `Utf8`, além de leitura/escrita Arrow IPC e Parquet:
- **`VectorizedPipeline`:** Encadeia implementações de `ColumnarOperator` (`PassThrough`, `Filter`, `Project`, `BatchAccumulator`) propagando watermarks monotonicamente entre lotes e coletando telemetria em tempo real (`VectorizedExecutionStats`).
- **Apache Arrow C Data Interface:** Estruturas `#[repr(C)]` (`ArrowSchemaFFI`, `ArrowArrayFFI`) padronizam a troca zero-copy com frameworks externos (DuckDB, Polars, PyArrow, DataFusion) sem serialização intermediária.

---

## 7. Automação Industrial & Engenharia do Caos (`scripts/`)

O repositório integra mecanismos autônomos de certificação contínua para validar os invariantes descritos acima:
- **`verify_all.ps1` / `verify_all.sh`:** Executa fmt, Clippy, testes Rust, validação de documentação, vetores, inventário estático de marcadores e checks auxiliares. `verify_ac.py` não valida comportamento nem substitui testes.
- **`chaos_drill.ps1` / `chaos_drill.sh`:** Injeta *bit-flips* deliberados em bytes de SSTables (validando bloqueio por CRC32), simula partições minoritárias em consenso Raft (validando bloqueio de *split-brain*), dispara avalanches de eventos atrasados (validando isolamento em Side Output) e submete a fila Two-Stacks SABA a 20.000 operações de fuzzing diferencial.
- **`benchmark_suite.ps1` / `benchmark_suite.sh`:** Aferidor estatístico medindo taxa de vazão (*throughput*) comparativa de SABA $O(1)$ vs $O(W)$, escritas na árvore LSM e varredura colunar Arrow, exportando telemetria estruturada em JSON.
