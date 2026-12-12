# 1. Primeiros passos

Neste capítulo você compila a crate, roda um pipeline completo em memória e executa os exemplos e a CLI.

## Requisitos

- Rust **1.85** ou superior (`rust-version` do `Cargo.toml`); a CI executa `cargo check` e `cargo test --all-targets --locked` no toolchain 1.85.
- Nenhum serviço externo: o motor é síncrono, de um processo, e as fontes de exemplo são em memória ou arquivo.

```bash
cargo build --release
cargo test --all-targets   # os testes existem; veja o aviso sobre execução no README do guia
```

## Usando como dependência

O pacote se chama `stream-engine`; a biblioteca é importada como `stream_engine`. Use uma dependência por caminho (ou `git`) apontando para este repositório:

```toml
[dependencies]
stream-engine = { path = "../02-03-stream-engine" }
```

> O `Cargo.toml` aponta `documentation = "https://docs.rs/stream-engine"`, mas este guia não afirma que a crate esteja publicada no crates.io. Use `path`/`git`.

## Seu primeiro pipeline

O pipeline lê elementos de uma `Source`, aplica `map → filter → key_by`, agrega por janela e escreve em um `Sink`. O exemplo soma vendas por SKU em janelas tumbling de 1 segundo.

```rust,ignore
use stream_engine::{
    AggregateFn, InMemoryTopic, MemorySink, MemorySource, OffsetStore, Pipeline,
    PipelineConfig, TopicMessage,
};

fn main() -> stream_engine::Result<()> {
    // 1) Uma fonte: tópico em memória com 1 partição (chave, valor, event_time em ms).
    let topic = InMemoryTopic::new("vendas", 1);
    topic.publish_batch([
        TopicMessage::new("sku:A", "10", 100),
        TopicMessage::new("sku:A", "5", 400),
        TopicMessage::new("sku:B", "3", 1500),
    ])?;
    let offsets = OffsetStore::in_memory();
    // Um watermark a cada record, sem tolerância de desordem.
    let mut source = MemorySource::new(topic, &offsets).with_watermarks(1, 0);

    // 2) A configuração: janelas de 1000 ms, agregação Sum.
    let config = PipelineConfig {
        window_ms: 1000,
        agg: AggregateFn::Sum,
        ..Default::default()
    };
    let mut pipeline = Pipeline::new(config, offsets);

    // 3) Um sink e a execução.
    let mut sink = MemorySink::new();
    let results = pipeline.execute(
        &mut source,
        |v| v,               // map: valor String "10" -> usado como i64 pela janela
        |_| true,            // filter: aceita tudo
        |k, _| k.clone(),    // key_by: mantém a chave original
        &mut sink,
    )?;

    for r in &results {
        println!("{} [{}, {}) = {}", r.key, r.window_start, r.window_end, r.aggregate);
    }
    println!("{:?}", pipeline.stats);
    Ok(())
}
```

Saída esperada (pela leitura do código; não executada neste ambiente):

```text
sku:A [0, 1000) = 15
sku:B [1000, 2000) = 3
```

E `pipeline.offsets.snapshot()` deve registrar a partição `0` commitada no offset `2` (o último record lido).

### O que cada argumento de `execute` faz

| Argumento | Papel | Observação |
|---|---|---|
| `source` | `&mut impl Source<SK, SV>` | aqui `MemorySource` (`Source<String, String>`) |
| `map_fn` | `Fn(SV) -> NV` | `NV` precisa implementar `ValueAsI64` (capítulo 2) |
| `filter_fn` | `Fn(&Record<SK, NV>) -> bool` | vê o record **mapeado com a chave original** |
| `key_fn` | `Fn(&SK, &NV) -> NK` | define a chave de agrupamento da janela |
| `sink` | `&mut impl Sink<NK, i64>` | recebe cada `WindowResult` |

Duas armadilhas comuns:

1. **Valores não numéricos viram `0`.** `String` é convertida com `parse::<i64>()`; se falhar, vale `0` (ver `ValueAsI64`). Com `AggregateFn::Count` o valor é irrelevante.
2. **Crie a fonte antes de mover o `OffsetStore` para o `Pipeline` numa execução nova.** `MemorySource::new(topic, &offsets)` lê o ponto de retomada ao ser construída e não mantém o empréstimo. Em uma recuperação, restaure primeiro o checkpoint na pipeline e só então construa a fonte usando `pipeline.offsets`.

`execute_flat` é a variante em que o primeiro estágio é um `flat_map` (cada valor de entrada produz 0..N valores, todos herdando chave, event time e offset).

`execute` e `execute_flat` devolvem todos os resultados numa `Vec`, o que consome memória proporcional ao número de janelas emitidas. Para execuções long-lived, use `execute_to_sink` ou `execute_flat_to_sink`: eles preservam o processamento e os commits, mas devolvem `()` e não acumulam resultados na pipeline. O próprio sink ainda pode armazenar resultados; escolha um sink de arquivo ou outro sink limitado para manter o uso de memória controlado.

O caminho SABA também coleta resultados na API `run_saba_sliding`; `run_saba_sliding_to_sink` envia apenas ao sink e commita os offsets após o flush. Essas janelas são por contagem, ignoram watermarks/barreiras e não têm snapshot de estado; não use essa API como execução recuperável por checkpoint.

## Rodando os exemplos

Os exemplos são determinísticos, sem rede, e usam apenas a API pública (`cargo run --example <nome>`):

| Exemplo | O que mostra | Capítulo |
|---|---|---|
| `word_count` | `run_word_count_pipeline` com tópico em memória | 1, 4 |
| `telemetry` | `FileSource` (NDJSON) + `auto_watermark` | 3, 7 |
| `sliding_window` | `SlidingWindow` (size 10 s, slide 5 s) | 4 |
| `session_window` | `SessionWindow` (gap 5 s) | 4 |
| `count_window` | `CountWindow` tumbling e sliding | 4 |
| `durable_state` | `FileStateBackend` / WAL v1 (CRC, compactação, cauda truncada) | 5 |
| `checkpoint_restore` | snapshot `chk-<id>.json` e restore | 6 |
| `two_phase_sink` | `TwoPhaseSinkAdapter`: invisível até o commit | 6 |

> No momento em que este guia foi escrito, o exemplo `telemetry` usa `|_k, v| v.clone()` como `key_fn`, ou seja, agrupa pelo **valor** (que vale `1` em `data/telemetry.jsonl`) e não pelo jogador. Para agrupar pela chave use `|k, _| k.clone()`.

## Um atalho: `run_word_count_pipeline`

Para um *hello world* de uma linha existe `stream_engine::pipeline::run_word_count_pipeline(messages, window_ms, offsets)`, que monta um tópico de 2 partições, usa `MemorySource::with_watermarks(2, 0)` e devolve um `PipelineStats` com `run` (`RunStats`), `results`, `committed` e `metrics`. É o que o exemplo `word_count` e o subcomando `word-count` fazem.

## Primeiro contato com a CLI

```bash
cargo run -- word-count --window-ms 1000
cargo run -- run -i data/telemetry.jsonl --print human --window-ms 1000
```

O capítulo 7 detalha todos os subcomandos e flags.

## Próximos passos

- Entenda os tipos e o fluxo: [capítulo 2](02-conceitos.md).
- Entenda por que as janelas fecham quando fecham: [capítulo 3](03-tempo-e-watermarks.md).
