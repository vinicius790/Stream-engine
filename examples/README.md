# Exemplos — Stream Engine

Exemplos executáveis (síncronos, sem rede). Rode com `cargo run --example <nome>`. Matriz de funcionalidades e limites: [`../README.md`](../README.md).

| Exemplo | Comando de Execução | O que demonstra |
|---|---|---|
| `two_phase_sink` | `cargo run --example two_phase_sink` | Protocolo 2PC transacional (`TwoPhaseSinkAdapter`), pré-commit na barreira e visibilidade atômica somente pós-checkpoint (exactly-once local, um processo). |
| `durable_state` | `cargo run --example durable_state` | Persistência em disco via `StateBackend` e `FileStateBackend` (`DurableKeyedState` com WAL v1 canônico, CRC32, LSN e compactação). |
| `keyed_process` | `cargo run --example keyed_process` | `KeyedProcessFunction` e `TimerService` estilo Flink com registro/disparo de timers de event-time e processing-time injetável. |
| `count_window` | `cargo run --example count_window` | Janelas por contagem de elementos (`CountWindow`), suportando tumbling e sliding com agregações `Sum`, `Max`, `Avg`. |
| `sliding_window` | `cargo run --example sliding_window` | `SlidingWindow` de event-time com sobreposição (`size` + `slide`) e fechamento por watermark. |
| `session_window` | `cargo run --example session_window` | `SessionWindow` de event-time com gap de inatividade e merge dinâmico multi-way de sessões ativas. |
| `interval_join` | `cargo run --example interval_join` | `IntervalJoin` temporal entre dois fluxos (pedidos × pagamentos) com bounds relativos e expurgo por watermark. |
| `checkpoint_restore` | `cargo run --example checkpoint_restore` | Captura de snapshots atômicos (`complete_with_state`) para `chk-<id>.json` e restauração integral de estado e offsets. |
| `word_count` | `cargo run --example word_count` | Pipeline clássico de contagem de palavras em stream in-memory com particionamento por chave e tumbling window. |
| `telemetry` | `cargo run --example telemetry` | Processamento analítico de eventos de telemetria de jogadores a partir de arquivo NDJSON (`FileSource`). |

---

## Execução via CLI `stream-engine`

Pipelines também rodam pela CLI (subcomandos `word-count`, `telemetry`, `run`, `validate`, `bench`, `offsets`):

```bash
# Ingestão NDJSON → Tumbling Window → Saída persistente
cargo run -- run -i data/telemetry.jsonl -o /tmp/windows.jsonl --window-ms 1000 --agg count

# Execução com agregação de soma
cargo run -- run -i data/sales.jsonl -o /tmp/sales.jsonl --window-ms 1000 --agg sum

# Checkpoints atômicos a cada 2 registros
cargo run -- run -i data/telemetry.jsonl -o /tmp/w.jsonl --checkpoint-dir /tmp/chk --checkpoint-every 2

# Recuperação e continuação transparente a partir do último checkpoint gravado
cargo run -- run -i data/telemetry.jsonl -o /tmp/w2.jsonl --checkpoint-dir /tmp/chk --restore-checkpoint

# Consulta de offsets commitados
cargo run -- offsets --path /tmp/stream-offsets.json
```
