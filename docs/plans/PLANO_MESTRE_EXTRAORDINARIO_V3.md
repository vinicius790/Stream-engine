# PLANO MESTRE DEFINITIVO E HIPER-EXAUSTIVO INDUSTRIAL V3.0 — HYPER-SCALE STREAM ENGINE
**Classificação:** Arquitetura Industrial de Missão Crítica (Apache Flink 1.20 / Arroyo / Timely Dataflow Parity)  
**Escopo:** 30 Frentes Paralelas de Engenharia Profunda com Invariantes Formais, Serialização de Estado, Recuperação Determinística e Observabilidade Ponta a Ponta.

---

## PARTE I — AXIOMAS FORMAIS E INVARIANTES MATEMÁTICOS DO MOTOR V3.0

### 1.1 Modelo Temporal Dual e Monotonicidade Estrita
Seja $\mathcal{E} = \langle k, v, \tau_e, \tau_p, \omega \rangle$ um evento elementar onde $k \in \mathcal{K}$ é a chave de partição, $v \in \mathcal{V}$ a carga útil, $\tau_e \in \mathbb{Z}_{64}$ o timestamp de tempo de evento em milissegundos, $\tau_p \in \mathbb{Z}_{64}$ o timestamp de processamento e $\omega = (p, o) \in \mathbb{N}_{32} \times \mathbb{N}_{64}$ o offset monotônico por partição.

1. **Invariante de Watermark Multi-Canal ($W_{\text{aligned}}$):**
   Dados $C$ canais de entrada ativos $\mathcal{C}_{\text{active}}(t) \subseteq \{0, \dots, C-1\}$ (excluindo canais em lease de ociosidade $\Delta_{\text{idle}}$), o watermark alinhado do operador satisfaz:
   $$W_{\text{aligned}}(t) = \max\left(W_{\text{aligned}}(t-1),\; \min_{c \in \mathcal{C}_{\text{active}}(t)} W_c(t)\right)$$
2. **Invariante de Drift Limitado ($\Delta_{\text{drift}}$):**
   Qualquer canal $c$ tal que $W_c(t) - W_{\text{aligned}}(t) > \Delta_{\text{drift}}$ entra imediatamente em estado `PausedByDrift`, suspendendo o consumo de créditos até que os canais lentos avancem $W_{\text{aligned}}(t)$.
3. **Invariante de Alinhamento Chandy-Lamport Exatamente-Uma-Vez:**
   Para toda barreira $B_n$ de época $n$:
   - No modo **Aligned**, todo registro $r$ recebido em um canal $c$ após $B_n$ é retido no buffer de alinhamento até que $\forall c' \in \{0, \dots, C-1\}$, $B_n$ tenha sido recebida em $c'$. Se o tempo de alinhamento exceder $\tau_{\text{timeout}}$ ou o buffer atingir $M_{\max}$, o coordenador realiza **fallback determinístico** para **Unaligned Checkpoint**, persistindo os registros em voo ($\text{InFlight}_n$) junto ao snapshot.
   - No modo **Unaligned**, a primeira barreira $B_n$ dispara imediatamente a captura do estado do operador mais o vetor ordenado de buffers de entrada/saída em trânsito.

---

## PARTE II — ESPECIFICAÇÃO PROFUNDA DAS 30 FRENTES DE ENGENHARIA INDUSTRIAL

### Frente 01 — `src/runtime/barrier_aligner.rs`: Chandy-Lamport Multi-Input Barrier Aligner & Timeout Fallback
- **Estruturas Obrigatórias:**
  - `AlignmentMode { Aligned, Unaligned, AlignedWithTimeout { timeout_ms: i64 } }`
  - `ChannelBarrierState { Blocked { barrier_ts: i64 }, Unblocked, Draining }`
  - `AlignedCheckpointTrigger<T>` contendo `checkpoint_id`, `timestamp`, `mode`, `in_flight_records: Vec<(usize, T)>`, `alignment_duration_ms: i64`, `bytes_buffered: usize`.
  - `AlignerMetrics` (`barriers_processed`, `aligned_checkpoints`, `unaligned_fallbacks`, `records_buffered_total`, `peak_buffered_records`).
  - `BarrierAlignerSnapshot<T>` (`Serialize`, `Deserialize`) para restauração exata do estado de alinhamento.
- **Comportamento:** Suporte a barreiras fora de ordem (cancelamento/superseding de época $n$ quando época $n' > n$ chega), fallback automático de `Aligned` para `Unaligned` quando `now_ms - alignment_start_ms >= timeout_ms`, drenagem ordenada pós-barreira e métricas completas.

### Frente 02 — `src/runtime/key_group.rs`: Key-Group Routing, Consistent Hash Ring & Elastic Resharding Planner
- **Estruturas Obrigatórias:**
  - `KeyGroupRange { start: u32, end_inclusive: u32 }` com operações de interseção (`intersection`), divisão (`split_even`), união contígua (`try_merge`) e iterador.
  - `KeyGroupAssigner` com hash duplo (`fnv1a_64` e `murmur3_x86_32`), mapeamento `subtask_for_key_group`, `rescale_plan(new_parallelism)` e `StateMigrationDiff` (calculando exatamente quais `KeyGroupRange` migram de `old_subtask -> new_subtask` durante scale-up/scale-down).
  - `ConsistentHashRing` com nós virtuais (`vnodes_per_node`) para roteamento de estado distribuído com movimento mínimo de chaves.

### Frente 03 — `src/runtime/credit_flow.rs`: Credit-Based Network Flow Control & Floating Buffer Pool
- **Estruturas Obrigatórias:**
  - `NetworkBufferPool` gerenciando cotas de buffers exclusivos por canal e buffers flutuantes compartilhados.
  - `CreditChannel<T>` com fila de saída do produtor, fila de entrada do consumidor, anúncio de `backlog`, concessão dinâmica de créditos, detecção de exaustão (`CreditExhausted`), marcação de eventos prioritários (barreiras/watermarks furam fila de backpressure) e `CreditStats` detalhado.

### Frente 04 — `src/runtime/scheduler.rs`: Operator Fusion Optimizer, Slot Sharing & Work-Stealing Executor
- **Estruturas Obrigatórias:**
  - `ShipStrategy { Forward, Hash, Rebalance, Broadcast, Rescale }`
  - `OperatorSpec` com `slot_sharing_group: String`, `memory_weight_mb: u32`, `cpu_cores: f64`.
  - `ChainedTaskStage` fundindo cadeias `Forward` de mesmo paralelismo e mesmo `slot_sharing_group`, calculando recursos agregados e `SlotAllocationPlan`.
  - `WorkStealingScheduler<T>` com filas deque por worker, prioridade de tarefas de controle (checkpoints/timers), roubo balanceado da metade da fila mais carregada (`steal_batch`) e `SchedulerMetrics` (`tasks_executed`, `steals_succeeded`, `steals_failed`).

### Frente 05 — `src/runtime/watermark_aligner.rs`: Distributed Watermark Aggregator, Idle Lease & Drift Limiter
- **Estruturas Obrigatórias:**
  - `ChannelWatermarkState` rastreando `last_watermark`, `last_activity_processing_ms`, `is_idle`, `is_paused_by_drift`, `events_observed`.
  - `MultiChannelWatermarkAligner` com avanço monotônico garantido, expiração de canais ociosos (`mark_idle_channels`), retomada automática de canal ocioso ao receber evento, bloqueio por drift máximo (`max_drift_ms`), histograma de skew inter-canais (`inter_channel_skew_ms`) e snapshot/restore.

### Frente 06 — `src/state/lsm.rs`: Leveled LSM-Tree State Engine, Sparse Index & Tombstone Compaction
- **Estruturas Obrigatórias:**
  - `LsmEntry { Value { data: Vec<u8>, seq: u64, ts_ms: i64 }, Tombstone { seq: u64, ts_ms: i64 } }`
  - `SsTableSegment` com índice esparso (`sparse_index: Vec<(Vec<u8>, usize)>`), chave mínima/máxima, checksum CRC32 do segmento, filtro de faixa (`may_contain_range`) e serialização binária (`encode_segment` / `decode_segment`).
  - `LsmStateTree` com `MemTable`, níveis $L_0, L_1, L_2$, busca por prefixo (`scan_prefix`), busca por intervalo (`range_scan`), compactação multi-nível com descarte de tombstones na base, número de sequência monotônico e `LsmMetrics`.

### Frente 07 — `src/state/bloom_cache.rs`: Kirsch-Mitzenmacher Bloom Filter, Ribbon Pre-Filter & Clock-Pro/LRU Block Cache
- **Estruturas Obrigatórias:**
  - `BloomFilter` com cálculo ótimo de $k$ hashes ($\ln 2 \cdot (m/n)$), estimativa de taxa de falso positivo empírica (`estimated_fpr`), união bitwise (`union_in_place`), serialização/deserialização compacta com CRC32.
  - `LruBlockCache<K, V>` com limite por contagem de itens e limite opcional por peso em bytes (`max_bytes`), política de promoção, pinagem de blocos críticos (`pin` / `unpin`), invalidação seletiva e `CacheMetrics` (`hits`, `misses`, `evictions`, `bytes_used`, `hit_ratio`).

### Frente 08 — `src/state/incremental_ckpt.rs`: Incremental Checkpoint Coordinator, SSTable Ref-Counting & Orphan GC
- **Estruturas Obrigatórias:**
  - `SstableMetadata { id: u64, size_bytes: u64, min_key: Vec<u8>, max_key: Vec<u8>, crc32: u32 }`
  - `IncrementalManifest` contendo `checkpoint_id`, `parent_checkpoint_id`, `timestamp`, `sstable_ids`, `new_sstable_ids`, `reused_sstable_ids`, `total_bytes`, `delta_bytes`.
  - `IncrementalCheckpointRegistry` com cálculo de taxa de deduplicação (`dedup_savings_ratio`), plano de restauração completa a partir de qualquer manifesto retido (`build_restore_plan`), verificação de integridade de referências e GC determinístico de SSTables órfãs.

### Frente 09 — `src/operator/timer_wheel.rs`: Multi-Level Hierarchical Timing Wheel ($O(1)$ Tick & Cascade)
- **Estruturas Obrigatórias:**
  - Roda hierárquica em 3 níveis (Nível 0: ticks finos; Nível 1: segundos; Nível 2: minutos/overflow) com rebaixamento em cascata (`cascade_down`) quando os ponteiros giram.
  - Suporte a cancelamento de timer (`cancel(& timestamp_ms, &key)`), reprogramação (`reschedule`), deduplicação exata por `(timestamp_ms, key)`, snapshot/restore completo e métricas (`scheduled_total`, `fired_total`, `cancelled_total`, `cascades_total`).

### Frente 10 — `src/operator/cep.rs`: Complex Event Processing (NFA Engine, Quantifiers, Skip Strategies & Timeouts)
- **Estruturas Obrigatórias:**
  - `Contiguity { Strict, Relaxed, NonDeterministicRelaxed }`
  - `AfterMatchSkipStrategy { NoSkip, SkipPastLastEvent, SkipToFirst(String), SkipToLast(String) }`
  - `PatternQuantifier { Exact(usize), OneOrMore, Range(usize, usize), Optional }`
  - `CepPattern<T>` com `.begin()`, `.next()`, `.followed_by()`, `.followed_by_any()`, `.times( n )`, `.one_or_more()`, `.optional()`, `.within(ms)`, `.after_match_skip(strategy)`.
  - `CepOperator<K, T>` com gerenciamento de estados parciais NFA por chave, poda por watermark, emissão de `(Vec<CepMatch<K, T>>, Vec<CepMatch<K, T>>)` e métricas detalhadas.

### Frente 11 — `src/operator/trigger_evictor.rs`: Composable Window Trigger & Evictor Engine
- **Estruturas Obrigatórias:**
  - `TriggerSpec`: `EventTime`, `Count(usize)`, `DeltaThreshold(i64)`, `PurgingCount(usize)`, `ContinuousEventTime { interval_ms: i64 }`, `All(Vec<TriggerSpec>)`, `Any(Vec<TriggerSpec>)`, `EarlyAndLate { early_count: usize, late_every: usize }`.
  - `EvictorSpec`: `KeepLastCount(usize)`, `KeepRecentTimeMs(i64)`, `DeltaThreshold(i64)`, `DropOutliers { min_val: i64, max_val: i64 }`.
  - Executor de janela customizável `TriggeredWindowBuffer<K, T>` combinando `TriggerSpec` + `EvictorSpec` (antes e depois do disparo).

### Frente 12 — `src/operator/changelog.rs`: Dynamic Table Changelog (`+I`, `-U`, `+U`, `-D`) & Materialized Upsert View
- **Estruturas Obrigatórias:**
  - `RowKind { Insert, UpdateBefore, UpdateAfter, Delete }`
  - `RetractSumAggregator<K>` (soma, contagem ativa, mínimo, máximo e média retrátil com recomputação segura quando o extremo atual é retraído via multiset `BTreeMap<i64, usize>`).
  - `ChangelogMaterializer<K, V>` convertendo streams de upsert em pares `-U / +U` ou materializando streams de retração em tabela de estado consistente com verificação de invariantes (rejeição ou log de retração órfã).

### Frente 13 — `src/operator/sketches.rs`: Sub-Linear Streaming Analytics (HyperLogLog++, Count-Min Sketch + Heavy Hitters, T-Digest Quantiles)
- **Estruturas Obrigatórias:**
  - `HyperLogLog` com correção LinearCounting para baixa cardinalidade e bias correction para faixas intermediárias, `merge`, `estimate`, `relative_error`.
  - `CountMinSketch` com Conservative Update (`add_conservative`), rastreador integrado de Top-K Heavy Hitters (`heavy_hitters(min_support)`), `merge` e `inner_product`.
  - `StreamingQuantiles` com compressão de centroides estilo T-Digest/resumo ponderado, `merge`, `quantile`, `cdf`, `iqr`, `mean`, `variance`.

### Frente 14 — `src/operator/temporal_join.rs`: Bitemporal & Event-Time Versioned Table Join (`FOR SYSTEM_TIME AS OF`)
- **Estruturas Obrigatórias:**
  - `TemporalTableJoin<K, R>` suportando lookup pontual `AS OF`, intervalo de validade `[valid_from, valid_to)` com tombstones de versão (fechamento de vigência), fila de espera para probes cujo watermark da tabela de build ainda não alcançou `probe_ts` (`BufferedProbe`), join left-outer opcional e poda cirúrgica por watermark mantendo a versão piso.

### Frente 15 — `src/operator/top_n.rs`: Monotonic & Retracting Partitioned Top-N Operator
- **Estruturas Obrigatórias:**
  - `RankedEntry<K>` e `RankDiff<K> { kind: RowKind, rank: usize, item_key: K, score: i64 }`
  - `StreamingTopN<P, K>` mantendo ranking por partição, emitindo tanto snapshots `Vec<RankedEntry<K>>` quanto diferenciais de changelog `Vec<RankDiff<K>>` (`-U` na posição antiga / `+U` na nova posição), suporte a remoção de item (`remove_item`), corte de memória (`max_tracked_per_partition`) e estatísticas de churn de ranking.

### Frente 16 — `src/operator/dedup.rs`: Bloom-Accelerated Event-Time Deduplication & Idempotency Guard
- **Estruturas Obrigatórias:**
  - `DeduplicationOperator<K>` com modo `KeepFirst` e `KeepLast`, pré-filtro rápido em duas gerações de bits (geração atual + geração anterior) combinado com mapa exato TTL (`HashMap<K, i64>`), limite máximo de chaves em memória com evicção LRU de emergência, side-output de duplicatas detalhado e snapshot/restore.

### Frente 17 — `src/sql/expr.rs`: Vectorized Relational Expression AST, Type Coercion & Null-Safe Three-Valued Logic
- **Estruturas Obrigatórias:**
  - `Datum { Null, Bool(bool), Int64(i64), Float64(f64), Utf8(String), TimestampMs(i64) }`
  - Lógica ternária SQL (`TRUE`, `FALSE`, `UNKNOWN/NULL`) em `And`, `Or`, `Not`, `IsNull`, `IsNotNull`.
  - Expressões `Add`, `Sub`, `Mul`, `Div`, `Mod`, `Eq`, `Neq`, `Gt`, `Gte`, `Lt`, `Lte`, `Coalesce`, `CaseWhen { branches: Vec<(Expr, Expr)>, else_expr: Option<Box<Expr>> }`, `InList`, `Between`, `StringLike`, `Upper`, `Lower`, `Abs`, e avaliador em lote `eval_batch(&self, rows: &[SqlRow]) -> Vec<Datum>`.

### Frente 18 — `src/sql/optimizer.rs`: Relational Streaming Logical Plan, Cost Estimator & Multi-Pass Optimizer
- **Estruturas Obrigatórias:**
  - `LogicalPlan`: `Scan`, `Filter`, `Project`, `WindowAgg`, `Join`, `Limit`.
  - Regras de otimização em ponto fixo: `fold_constants` (simplificação algébrica: `x + 0 -> x`, `x * 1 -> x`, `x * 0 -> 0`, `true AND x -> x`, `false AND x -> false`), `FilterMerge`, `PredicatePushdown` (através de `Project`, `WindowAgg` em colunas de `group_by` e `Join`), `ProjectionPruning` (remoção de colunas mortas) e formatador `explain_plan(&LogicalPlan) -> String` em árvore indentada.

### Frente 19 — `src/resilience/dlq_breaker.rs`: Sliding-Window Circuit Breaker, Jittered Backoff & Quarantine DLQ
- **Estruturas Obrigatórias:**
  - `CircuitBreaker` com máquina de estados `Closed -> Open -> HalfOpen -> Closed`, janela deslizante de taxa de falhas, contadores de transições, tempo restante de cooldown (`remaining_cooldown_ms`).
  - `compute_exponential_backoff_ms` e `compute_decorrelated_jitter_backoff_ms` (algoritmo AWS Decorrelated Jitter determinístico).
  - `DeadLetterQueue<T>` com política de overflow (`DropOldest`, `RejectNew`), filtragem por motivo, reenfileiramento (`requeue_eligible`) e sumário de falhas por categoria.

### Frente 20 — `src/resilience/rate_limiter.rs`: Hierarchical Token Bucket, AIMD Congestion Control & Fair Per-Key Shaper
- **Estruturas Obrigatórias:**
  - `TokenBucketLimiter` com controle AIMD (Additive Increase / Multiplicative Decrease) guiado por utilização de fila e latência alvo (`apply_backpressure_ratio`), cálculo de tempo de espera até disponibilidade (`time_until_available_ms`), e `KeyedFairRateLimiter<K>` garantindo isolamento de cotas entre tenants (evitando noisy-neighbor).

### Frente 21 — `src/resilience/fault_injector.rs`: Deterministic Chaos Engineering Harness, Nemesis Schedules & Checksum Corruptor
- **Estruturas Obrigatórias:**
  - `DeterministicFaultInjector` baseado em `SplitMix64`, com suporte a campanhas de caos (`ChaosCampaign`), janelas de partição de rede (`NetworkPartitionWindow`), corrupção de bytes multi-bit, atraso simulado com distribuição pareto/uniforme, histórico auditável de falhas injetadas (`FaultAuditLog`) e reprodução determinística por semente.

### Frente 22 — `src/codec/wire_frame.rs`: `SEWF` Binary Wire Protocol, Batch Framing, RLE/LZ-Lite Compression & CRC32 Verification
- **Estruturas Obrigatórias:**
  - Codificação `VarInt` (LEB128) e `ZigZag`, framing unitário `WireFrame` e lote `WireFrameBatch` com compressão RLE/BytePack opcional (`FLAG_COMPRESSED`), validação rigorosa de cabeçalho `SEWF`, versão, truncamento e CRC32, além de cursor de leitura incremental (`WireFrameDecoder`) para streams TCP/arquivo fragmentados.

### Frente 23 — `src/codec/schema_registry.rs`: Schema Evolution Engine, Transitive Compatibility & Record Projector
- **Estruturas Obrigatórias:**
  - `CompatibilityMode { None, Backward, Forward, Full, BackwardTransitive, ForwardTransitive, FullTransitive }`
  - `SchemaRegistry` validando adição/remoção de campos, promoção segura de tipos (`Int32 -> Int64 -> Float64`), detecção de violações detalhadas (`CompatibilityViolation`) e `SchemaProjector` capaz de converter registros de uma versão $V_{\text{writer}}$ para $V_{\text{reader}}$ preenchendo valores default.

### Frente 24 — `src/sink/outbox_compactor.rs`: Two-Phase Transactional Outbox, Idempotency Ledger & Tombstone Retention Compactor
- **Estruturas Obrigatórias:**
  - `TransactionalOutboxSink<K, V>` com ledger de idempotência limitado por watermark, suporte a transações explícitas (`begin_epoch`, `stage`, `commit_up_to`, `rollback_uncommitted`), compactação log-structured com retenção configurável de tombstones (`delete_retention_ms`) e geração de changelog diferencial pós-compactação.

### Frente 25 — `src/telemetry/exporter.rs`: HDR-Style Logarithmic Latency Histogram, Prometheus/OpenMetrics & JSON Diagnostics
- **Estruturas Obrigatórias:**
  - `LatencyHistogram` com 64 baldes sub-logarítmicos de alta precisão, cálculo exato de `min`, `max`, `mean`, `std_dev`, `percentile_us` ($p_{50}, p_{90}, p_{95}, p_{99}, p_{99.9}$), fusão (`merge`) e exportação Prometheus (`_bucket`, `_sum`, `_count`).
  - `PrometheusRegistry` suportando `Counter`, `Gauge`, `Histogram`, labels dimensionais (`inc_labeled_counter`), exportação OpenMetrics/Prometheus e snapshot JSON estruturado.

### Frente 26 — `src/telemetry/lineage_profiler.rs`: W3C-Style Provenance Lineage DAG & Hierarchical Flamegraph Profiler
- **Estruturas Obrigatórias:**
  - `LineageTracker` construindo grafo bipartido de proveniência (`source_partition:offset -> operator -> window -> sink_txn_id`), consulta reversa (`trace_sink_txn`), consulta direta (`trace_source_offset` para auditoria de impacto GDPR/reprocessamento) e verificação de completude de linhagem.
  - `FlamegraphProfiler` com spans hierárquicos, cálculo de tempo exclusivo vs inclusivo por operador, detecção automática de gargalos (`hotspots(top_k)`) e exportação no formato padrão Brendan Gregg (`export_folded`).

### Frente 27 — `tests/hyper_runtime_lsm.rs`: Suíte Exaustiva de Integração E2E de Runtime & Estado LSM
- Testes multi-cenário cobrindo alinhamento Chandy-Lamport com fallback por timeout, migração de Key-Groups em rescaling elástico, pressão de créditos, roubo de trabalho, drift de watermark, compactação LSM multi-nível com tombstones, filtro de Bloom e GC de checkpoints incrementais.

### Frente 28 — `tests/hyper_operators_sql.rs`: Suíte Exaustiva de Integração E2E de Operadores Avançados & SQL
- Testes multi-cenário cobrindo cascata na roda de timers, padrões CEP com quantificadores e skip strategies, janelas com triggers/evictors compostos, retração de mínimo/máximo em changelog, HLL/CMS/Quantiles, join temporal `AS OF` com poda segura, Top-N diferencial, deduplicação e otimização algébrica de planos SQL.

### Frente 29 — `tests/hyper_resilience_codec.rs`: Suíte Exaustiva de Integração E2E de Resiliência, Wire Protocol, Schema & Telemetria
- Testes multi-cenário cobrindo máquina de estados do Circuit Breaker + jitter backoff + DLQ, controle de congestionamento AIMD, campanhas determinísticas de caos, framing `SEWF` em lote e fragmentado, evolução transitiva de schemas com projeção, Outbox transacional com rollback e exportação Prometheus/Flamegraph/Lineage.

### Frente 30 — `docs/HYPER_ARCHITECTURE_V3.md`, `examples/cep_fraud_detection.rs` & `examples/streaming_sql_analytics.rs`: Documentação Arquitetural Completa & Showcases Industriais
- Especificação arquitetural completa com diagramas Mermaid (fluxo de barreiras Chandy-Lamport, árvore LSM, autômato NFA do CEP, pipeline de otimização SQL, máquina de estados de resiliência) e dois exemplos industriais completos demonstrando todos os subsistemas operando integrados.
