# Guia do usuário — `stream_engine` (núcleo estável)

Este guia ensina a usar o **núcleo estável** da crate `stream-engine` (importada no código como `stream_engine`): um motor de processamento de fluxos em *event time*, **síncrono e de nó único**, inspirado na DataStream API do Apache Flink. É um projeto didático/de portfólio, não um substituto do Flink.

Tudo o que está aqui foi escrito a partir do código em `src/`, `examples/` e `docs/wal-format.md`. Quando o código e a documentação existente divergem, o guia segue o código e avisa.

## O que é o "núcleo estável"

Coberto por este guia:

| Área | Código |
|---|---|
| Pipeline `fonte → map → filter → keyBy → janela → sink → commit` | `src/pipeline/` (`Pipeline`, `PipelineConfig`, `WindowKind`) |
| Janelas tumbling, sliding, session (event time) e por contagem | `src/operator/{window,sliding,session,count_window}.rs` |
| Watermarks, atraso (*lateness*) e side output | `src/watermark.rs`, `src/late.rs`, `src/operator/side_output.rs` |
| Estado em memória e durável (WAL v1) | `src/state/{keyed,backend,durable}.rs`, `docs/wal-format.md` |
| Offsets, checkpoints e restore | `src/offset.rs`, `src/checkpoint.rs` |
| Sink transacional two-phase commit | `src/sink/two_phase.rs` |
| CLI `stream-engine` | `src/main.rs`, `src/config.rs` |

Fora do escopo (existem em `src/`, mas **não** são tratados aqui): `cluster`, `columnar`, `analytics`, `security`, `connector`, `sql`, `vector`, `geo`, `timeseries`, `runtime`, `resilience`, `telemetry` e os subcomandos de demonstração `lakehouse`, `sql` e `cluster-sim` da CLI. Também ficam de fora, por terem limites documentados na matriz do [`README.md`](../../README.md) da raiz: `KeyedProcessFunction`/timers, `IntervalJoin`, `union`/`connect`/`cogroup`, `AsyncIo`, `BroadcastState` e `TtlValueState`.

## Ordem de leitura

| # | Capítulo | Você aprende a |
|---|---|---|
| 1 | [Primeiros passos](01-primeiros-passos.md) | instalar, rodar um pipeline em memória e os exemplos |
| 2 | [Conceitos](02-conceitos.md) | modelo de dados, fontes, sinks, agregações, erros |
| 3 | [Tempo e watermarks](03-tempo-e-watermarks.md) | event time, watermarks, atraso, late firings e side output |
| 4 | [Janelas](04-janelas.md) | escolher e configurar tumbling, sliding, session e count |
| 5 | [Estado e WAL](05-estado-e-wal.md) | `KeyedState`, `StateBackend`, `DurableKeyedState` e o formato do WAL |
| 6 | [Checkpoints e exatamente-uma-vez](06-checkpoints-e-exatamente-uma-vez.md) | at-least-once, snapshots, restore e o sink 2PC |
| 7 | [Operação e CLI](07-operacao-e-cli.md) | rodar `stream-engine run`, config TOML, offsets e checkpoints |

## Avisos honestos (leia antes de confiar)

- **Nó único e síncrono.** Um processo, uma thread de processamento. Não há rede entre nós, paralelismo de operadores, rescaling nem cluster manager no núcleo. A única thread auxiliar é o leitor do `SocketSource`.
- **At-least-once é o padrão.** Um crash entre o `flush` do sink e o commit de offsets gera duplicatas no replay.
- **Exatamente-uma-vez é limitado.** O `Pipeline` coordena o sink 2PC com checkpoints duráveis em **arquivo local, um processo**. A recuperação após reinício ainda exige que o chamador invoque `recover` no adapter com o id do último checkpoint completo (capítulo 6).
- **Estado durável não está ligado às janelas.** `DurableKeyedState` (WAL) é um backend independente; os operadores de janela guardam estado em memória e o persistem via snapshots JSON de checkpoint (capítulos 5 e 6).
- **Execução de testes depende do ambiente.** A presença de testes e exemplos não comprova que passaram. Execute `cargo test --all-targets` e `cargo run --example <nome>` no toolchain declarado e consulte a CI antes de tratar um resultado como verificado.
- **Trechos de código** estão marcados ` ```rust,ignore ` (ilustrativos, não são doctests). Os nomes de API citados foram conferidos com busca no código.

## Convenções do guia

- Tempos em **milissegundos** (`i64`). Intervalos de janela são **semiabertos**: `[start, end)`, com `max_timestamp = end - 1`.
- Valores agregados são sempre `i64` (ver `ValueAsI64` no capítulo 2).
- Caminhos como `stream_engine::sink::TwoPhaseSinkAdapter` indicam onde importar. Nem tudo é reexportado na raiz da crate (por exemplo, `SlidingWindow`, `SessionWindow`, `CountWindow`, `WindowKind` e `SyncPolicy` ficam nos submódulos).

## Mapa rápido: conceito → código

| Conceito | Tipo/função principal | Módulo |
|---|---|---|
| Registro | `Record<K, V>`, `Offset` | `stream_engine::types` (e raiz) |
| Elemento de fluxo | `StreamElement` (`Record`, `Watermark`, `CheckpointBarrier`) | `types` |
| Resultado de janela | `WindowResult<K, A>` | `types` |
| Pipeline | `Pipeline::new`, `execute`, `execute_flat` | `pipeline` |
| Janela tumbling | `TumblingWindow` | `operator` (e raiz) |
| Janela sliding / session / count | `SlidingWindow`, `SessionWindow`, `CountWindow` | `operator` |
| Watermark | `WatermarkTracker`, `EventTimeliness` | `watermark` (e raiz) |
| Atraso | `late::{late, within_lateness, classify}`, `Lateness` | `late` |
| Side output | `route_late`, `route_late_bounded`, `LatePolicy` | `operator` (e raiz) |
| Estado | `KeyedState`, `ValueState`, `StateBackend`, `DurableKeyedState` | `state` (e raiz) |
| Offsets | `OffsetStore` | `offset` (e raiz) |
| Checkpoint | `CheckpointCoordinator`, `write_snapshot`, `latest_valid_snapshot` | `checkpoint` |
| Sink 2PC | `TwoPhaseSinkAdapter`, `TwoPhaseCommitDriver`, `FileTwoPhaseSink` | `sink` |

## Outras referências do repositório

[`README.md`](../../README.md) (matriz de funcionalidades e garantias) · [`docs/wal-format.md`](../wal-format.md) (especificação binária do WAL) · [`docs/SPEC.md`](../SPEC.md) · [`examples/README.md`](../../examples/README.md) · [`CONTRIBUTING.md`](../../CONTRIBUTING.md)
