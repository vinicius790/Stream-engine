# Mapeamento Flink → Stream Engine v10.0 Enterprise

Comparação transparente e atualizada com a DataStream API e SQL/Table API do Apache Flink. Status e testes: [`README`](../README.md); módulos: [`ARQUITETURA`](ARQUITETURA.md).

Legenda: **Completo** · **Parcial / Local** (implementação determinística ou simulação local completa) · **Em Evolução**.

“Completo” descreve apenas o escopo local listado nesta tabela; não implica compatibilidade de protocolo, interoperabilidade com serviços externos ou paridade integral com o Flink.

| Conceito Apache Flink | Status v10.0 | Implementação no Stream Engine | Módulos / Testes |
|---|---|---|---|
| Tumbling / Sliding / Session windows | **Completo** | Event-time, fechamento por watermark, snapshot em checkpoint | `src/operator/{window,sliding,session}.rs` · `tests/windows_*.rs` |
| O(1) Amortized Sliding Aggregation | **Completo** | Algoritmo **Two-Stacks SABA** + `MinMax` + `RunningStats` (Welford) | `src/operator/saba.rs` · `tests/supreme_integration.rs` |
| Count windows | **Parcial / Local** | Operador implementado com testes dedicados | `src/operator/count_window.rs` |
| Watermarks, out-of-orderness, allowed lateness | **Completo** | Watermarks monotônicos heurísticos + roteamento de atrasos | `src/watermark.rs`, `src/late.rs` |
| Side output de late data | **Completo** | OutputTag determinístico isolado do estado ativo | `src/operator/side_output.rs` · `tests/integration.rs` |
| `KeyedProcessFunction` + timers | **Completo** | Event-time e processing-time timers ordenados e deduplicados | `src/operator/process.rs` |
| Interval join & Windowed coGroup | **Parcial / Local** | Joins temporais e agrupamento multi-fluxo | `src/operator/{join,cogroup}.rs` |
| Union / Connect / `CoProcessFunction` | **Parcial / Local** | Conectividade de fluxos heterogêneos | `src/operator/{union,connect}.rs`, `src/pipeline/union_connect.rs` |
| Broadcast state & State TTL | **Parcial / Local** | Estado difuso e expiração por janela temporal | `src/state/{broadcast,ttl}.rs` |
| State backends (Memory, WAL, LSM) | **Parcial / Local** | Memória e WAL local; o LSM persistente é reconstruído do WAL, sem SSTables duráveis independentes | `src/state/{backend,durable,lsm}.rs` · `tests/supreme_integration.rs` |
| Vectorized / Columnar Batching | **Parcial / Local** | Formato colunar interno e C Data ABI; feature `arrow-columnar` oferece interoperabilidade Arrow IPC/Parquet para quatro tipos primitivos | `src/columnar/` · `src/columnar/arrow_interop.rs` |
| Async I/O | **Parcial / Local** | `AsyncIo` determinístico com relógio lógico, capacidade e timeout | `src/operator/async_io.rs` |
| Checkpoint com barreiras & Restore | **Completo** | Barreiras no pipeline síncrono; captura/restore atômico de offsets + janelas | `src/checkpoint.rs`, `src/pipeline/` |
| Delivery: At-least-once & Exactly-once (2PC) | **Completo** | At-least-once via `OffsetStore`; Exactly-once via `TwoPhaseCommitSink` local | `src/offset.rs`, `src/sink/two_phase.rs` |
| Table API / Streaming SQL & CEP | **Parcial / Local** | Parser, planejamento e execução locais para o subconjunto implementado; não equivale à Table API do Flink nem a uma gramática SQL completa | `src/sql/`, `src/operator/{cep,match_recognize}.rs` |
| Lakehouse Sinks & CDC | **Parcial / Local** | Kafka tem adaptador librdkafka opcional; Iceberg tem sink REST/Parquet opcional; Debezium segue como modelo local e falta teste ponta a ponta com serviços reais | `src/connector/{kafka,iceberg_rest}.rs` |
| Cluster, Consenso HA, Savepoints & Autoscaler | **Parcial / Local** | Simulação completa local de consenso **Raft**, **SWIM Gossip**, JobManager e FLIP-27 | `src/cluster/` · `tests/supreme_cluster_columnar.rs` |
| Segurança e governança | **Parcial / Local** | Políticas, mascaramento e ledger locais; sem integração KMS/identidade externa ou certificação de segurança | `src/security/` · `tests/supreme_analytics_security.rs` |
| Diagnóstico, Métricas & Engenharia do Caos | **Parcial / Local** | Métricas e simulações locais; sem exportador Prometheus/OpenTelemetry configurado como dependência no manifesto | `src/telemetry/`, `scripts/{chaos_drill,benchmark_suite}.ps1` |
