# 2. Conceitos

Este capítulo apresenta o modelo de dados, os contratos de fonte e sink, a configuração do pipeline e o tratamento de erros.

## Modelo de dados

Definido em `src/types.rs`:

| Tipo | Campos / variantes | Papel |
|---|---|---|
| `Offset` | `partition: u32`, `offset: u64` | posição em uma partição (`Offset::new(p, o)`, `next()`, `Display` como `p0:7`) |
| `Record<K, V>` | `key`, `value`, `event_time: i64`, `offset: Offset` | unidade de dados; `map_value`, `map_key`, `into_parts` |
| `StreamElement<K, V>` | `Record(Record)`, `Watermark(i64)`, `CheckpointBarrier(u64)` | o que uma `Source` entrega ao pipeline |
| `WindowResult<K, A>` | `key`, `window_start`, `window_end`, `aggregate`, `max_offset` | o que a janela entrega ao `Sink` |

`event_time` é o instante em que o evento **aconteceu** (não quando chegou). `window_end` é exclusivo. `max_offset` é o maior offset que contribuiu para o resultado e é a base do commit de offsets (capítulo 6).

## Fontes (`Source`)

```rust,ignore
pub trait Source<K, V> {
    fn next_element(&mut self) -> Result<Option<StreamElement<K, V>>>; // None = fim
    fn name(&self) -> &str;
}
```

| Fonte | Descrição | Notas |
|---|---|---|
| `InMemoryTopic` + `MemorySource` | tópico estilo Kafka em memória, N partições, leitura round-robin | retoma em `OffsetStore::next_offset(p)`; gera watermarks via `with_watermarks(every, out_of_orderness)` |
| `FileSource` | NDJSON linha a linha, só partição 0 | `Strict` por padrão para linhas malformadas; `with_eof_watermark()`, `with_malformed_policy`, `with_base_time` |
| `SocketSource` | NDJSON via TCP (`connect`, `accept_once`, `bind`...) | leitura numa thread auxiliar; `Skip` por padrão; sempre termina com `Watermark(WATERMARK_MAX)` |

Formato de linha NDJSON (`FileSource`/`SocketSource`): `{"key":"sku:A","value":10,"event_time":100}`. `value` não string é convertido para texto JSON; `event_time` ausente vira `base_time + offset * 1000` (`base_time` padrão: `1_000_000` no `FileSource` e `2_000_000` no `SocketSource`; ajustável com `with_base_time`). Linhas vazias e comentários (`#`) não consomem offset; qualquer outra linha, inclusive malformada, consome.

Você pode escrever sua própria `Source`: basta emitir `StreamElement`s, inclusive `Watermark` e `CheckpointBarrier(id)` (o pipeline reage a ambos).

## Sinks (`Sink`)

```rust,ignore
pub trait Sink<K, V> {
    fn invoke(&mut self, result: &WindowResult<K, V>) -> Result<()>;
    fn flush(&mut self) -> Result<()> { Ok(()) }
    fn name(&self) -> &str;
}
```

| Sink | Descrição |
|---|---|
| `MemorySink` | acumula em `results: Vec<WindowResult>` |
| `FileSink` | NDJSON, um `WindowResult` por linha; **trunca** o arquivo ao criar (`FileSink::create`); `flush` faz `sync_all` |
| `PrintSink` | escreve em qualquer `Write`; `PrintFormat::Human` ou `JsonLines` |
| `FnSink` | `FnSink::new("nome", \|r\| { ...; Ok(()) })` |
| `TwoPhaseSinkAdapter` | sink transacional 2PC (capítulo 6) |

O pipeline chama `flush` do sink antes de commitar offsets; isso é o que sustenta o at-least-once.

## O fluxo do pipeline

```text
Source ──► flat_map/map ──► filter ──► key_by ──► janela ──► Sink ──► commit de offsets
              │                                       ▲
              └── Watermark / CheckpointBarrier ──────┘
```

1. Cada `Record` passa por `flat_fn`/`map_fn` (0..N valores, herdando `key`, `event_time` e `offset`).
2. O `filter_fn` vê o record mapeado **com a chave original**; só os aprovados passam por `key_fn`.
3. O record entra no operador de janela escolhido em `PipelineConfig::window`.
4. Janelas disparadas vão ao `Sink`; offsets são commitados (regra no capítulo 6).
5. No fim do stream, `close_all()` emite as janelas ainda não disparadas e há um commit final.

`Pipeline::execute` e `execute_flat` rodam **até o fim da fonte** e devolvem `Vec<WindowResult<NK, i64>>` (a lista cresce com o número de janelas emitidas).

## Configuração: `PipelineConfig` e `WindowKind`

| Campo | Padrão | Significado |
|---|---|---|
| `window` | `WindowKind::Tumbling` | `Tumbling`, `Sliding { slide_ms }`, `Session { gap_ms }` |
| `window_ms` | `1000` | tamanho (tumbling/sliding); ignorado em session |
| `agg` | `AggregateFn::Count` | agregação |
| `auto_watermark` | `false` | avança o watermark pelos próprios records (capítulo 3) |
| `allowed_lateness_ms` | `0` | tolerância a atraso |
| `out_of_orderness_ms` | `0` | defasagem do watermark heurístico |
| `checkpoint_every` | `None` | checkpoint a cada N records (capítulo 6) |

`Pipeline::validate_config(&config)` (chamado no início de `execute*`) devolve `StreamError::Pipeline` para `window_ms <= 0`, `slide_ms <= 0` ou `> window_ms`, panes demais (`window_ms/slide_ms` acima de 10 000), `gap_ms <= 0` e lateness/ooo negativos. Os construtores diretos dos operadores (`TumblingWindow::new` etc.) usam `assert!` e **entram em pânico** com parâmetros inválidos; `CountWindow` é a exceção e devolve `Result`.

`WindowKind` vive em `stream_engine::pipeline`, não na raiz.

## Agregações e `ValueAsI64`

Janelas agregam sempre `i64`. `AggregateFn`:

| Variante | Resultado |
|---|---|
| `Count` | quantidade de elementos |
| `Sum` | soma saturante |
| `Min` / `Max` | menor / maior valor (`0` se vazia) |
| `Avg` | `sum / count` inteiro (trunca em direção a zero) |

O valor do record vira `i64` via o trait `ValueAsI64`, implementado para `i64`, `i32`, `u64` (satura em `i64::MAX`), `String` e `&str` (`parse`, falha vira `0`) e `serde_json::Value` (número, ou string numérica; resto vira `0`). Para outros tipos, faça `map` para um desses antes da janela ou implemente o trait.

## Operadores sobre listas (`Vec<Record>`)

`stream_engine::operator` também exporta funções que operam em lotes (`Vec<Record<K, V>>`), úteis em testes e processamento fora do `Pipeline`: `map`, `filter`, `key_by`, `flat_map`, `reduce_by_key`, `rolling_reduce` e `fold_by_key` (estas três exigem `K: Ord`). Elas **não** são estágios do `Pipeline`; dentro dele, use os closures de `execute`.

## Offsets: `OffsetStore`

`OffsetStore` guarda o último offset commitado por partição, em memória (`in_memory()`) ou em JSON atômico (`open(path)`):

- `committed(p)`: último commitado; `next_offset(p)`: `committed + 1` ou `0`;
- `commit(offset)`: idempotente, **rejeita regressão** (`StreamError::Offset`);
- `commit_max(&[Offset])`: commita o maior por partição, nunca regride;
- `snapshot()`: cópia `HashMap<u32, u64>`.

O arquivo é gravado em temporário + `sync_all` + `rename`; um crash não deixa JSON parcial.

## Métricas de execução

`pipeline.stats` (`RunStats`): `records_in`, `records_filtered`, `records_expanded`, `windows_closed`, `late_dropped`, `late_accepted`, `late_firings`, `checkpoints`, `offset_commits`. `Metrics`/`MetricsSnapshot` (raiz) são contadores atômicos; `Metrics::absorb_run` converte um `RunStats`.

## Erros

- `StreamError` (alias `stream_engine::Result<T>`) é o erro público de toda a API: `Io`, `Pipeline`, `Source`, `Offset`, `Json`, `State`, `Checkpoint`, `Engine(..)` e outras. Ambos os enums são `#[non_exhaustive]`: inclua um braço `_` ao casar variantes.
- `StreamEngineError` é a taxonomia detalhada (corrupção de WAL, magic inválido, opcode inválido...), embrulhada em `StreamError::Engine`.
- Erros de checkpoint (`CheckpointError`) viajam como `StreamError::Io` com `ErrorKind::InvalidData`; recupere a variante com `stream_engine::checkpoint::checkpoint_error(&err)`.

## Glossário

| Termo | Significado |
|---|---|
| Event time | instante em que o evento ocorreu (campo `event_time`) |
| Watermark | afirmação "não esperamos mais eventos com `event_time` menor que este valor" |
| Allowed lateness | quanto atraso além do watermark ainda é aceito |
| Late firing | re-emissão de uma janela já disparada, com agregado atualizado |
| Side output | desvio dos eventos atrasados demais para um fluxo separado |
| Barreira (barrier) | marcador que delimita um checkpoint |
| WAL / LSN | log de escrita antecipada / número de sequência de cada frame |
| 2PC | two-phase commit: pré-commit na barreira, commit após o checkpoint |

Próximo: [Tempo e watermarks](03-tempo-e-watermarks.md).
