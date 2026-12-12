# 7. Operação e CLI

O binário `stream-engine` (`src/main.rs`) roda pipelines sem escrever Rust. Este capítulo cobre os subcomandos do núcleo, o formato de entrada/saída, a configuração em arquivo e o dia a dia de operação.

```bash
cargo run -- --help
cargo build --release   # binário em target/release/stream-engine
```

**Códigos de saída:** `0` sucesso · `1` erro de execução/validação (inclui `--restore-checkpoint` sem `--checkpoint-dir`) · `2` erro de uso detectado pelo parser (`clap`).

Nível de log: variável `RUST_LOG` (ex.: `RUST_LOG=debug`); o padrão é `info`.

## Subcomandos

| Subcomando | Para quê | Flags principais |
|---|---|---|
| `word-count` | demo: tópico em memória, tumbling count | `--window-ms` (padrão 1000) |
| `telemetry` | demo: soma de `damage` por jogador | `--window-ms` (padrão 2000) |
| `run` | processa NDJSON (arquivo ou socket TCP) | ver abaixo |
| `validate` | valida um arquivo de config e checa caminhos | `-c/--config <arquivo>` |
| `bench` | benchmark in-memory com records sintéticos | `-n/--records` (100000), `--keys` (16), `--window-ms` (1000), `--partitions` (1) |
| `offsets` | mostra offsets commitados | `--path` (padrão `data/offsets/offsets.json`) |

Existem ainda `lakehouse`, `sql` e `cluster-sim`: demonstrações de módulos fora do núcleo estável, não cobertas aqui.

## `run`: o fluxo principal

### Entrada NDJSON

Uma linha por evento: `{"key":"sku:A","value":10,"event_time":100}`. `event_time` é opcional (se faltar, vira `1_000_000 + índice*1000`); linhas vazias e as que começam com `#` são ignoradas e não consomem offset. No modo arquivo, uma linha **malformada aborta a execução** com erro que informa a linha e o offset (o `FileSource` usa `MalformedPolicy::Strict`).

Os arquivos `data/sales.jsonl` (5 linhas, SKUs `A` e `B`) e `data/telemetry.jsonl` (7 linhas) servem de amostra.

### Flags de `run`

| Flag | Descrição |
|---|---|
| `-c, --config <arquivo>` | TOML (ou JSON se a extensão for `.json`); **flags explícitas têm precedência** |
| `--source file\|socket` | padrão `file` |
| `-i, --input <arquivo>` | entrada (modo arquivo) |
| `--addr host:port` | endereço (modo socket; lê até EOF) |
| `-o, --output <arquivo>` | saída NDJSON |
| `--print [human\|json]` | imprime cada janela no stdout (sem valor, usa `human`) |
| `--offsets <arquivo>` | arquivo de offsets (padrão `data/offsets/offsets.json`) |
| `--window tumbling\|sliding\|session` | tipo de janela (padrão `tumbling`) |
| `--window-ms <ms>` | tamanho (tumbling/sliding; padrão 1000) |
| `--slide-ms <ms>` | passo; **obrigatório** com `sliding`, `<= window-ms` |
| `--session-gap-ms <ms>` | gap; **obrigatório** com `session` |
| `--agg count\|sum\|min\|max\|avg` | agregação (padrão `count`) |
| `--allowed-lateness <ms>`, `--out-of-orderness <ms>` | tolerâncias (capítulo 3) |
| `--auto-watermark` | watermark heurístico pelos próprios records |
| `--checkpoint-dir <dir>` | habilita snapshots `chk-<id>.json` |
| `--checkpoint-every <N>` | checkpoint a cada N records (padrão 1000 se houver `--checkpoint-dir`) |
| `--restore-checkpoint` | restaura o último snapshot válido (exige `--checkpoint-dir`) |
| `--show-late` | lista os eventos descartados por atraso |
| `--read-timeout-ms`, `--connect-timeout-ms`, `--strict-lines` | só socket |

É obrigatório informar `--output` e/ou `--print`. Por segurança, `--output` não pode ser o mesmo arquivo de `--input` nem de `--offsets`.

### Exemplo completo

```bash
cargo run -- run -i data/sales.jsonl -o /tmp/vendas.jsonl \
  --offsets /tmp/vendas-offsets.json --window-ms 1000 --agg sum
```

Pela leitura do código (não executado aqui), a saída tem 4 janelas, uma por `(sku, janela)`:

```text
sku:A [0,1000) = 15    sku:B [0,1000) = 3
sku:A [1000,2000) = 7  sku:B [1000,2000) = 2
```

Cada linha de `/tmp/vendas.jsonl` é um `WindowResult` serializado, por exemplo:

```json
{"key":"sku:A","window_start":0,"window_end":1000,"aggregate":15,"max_offset":{"partition":0,"offset":1}}
```

Como o `FileSource` da CLI não emite watermarks e `--auto-watermark` está desligado, **todas** as janelas fecham no EOF (`close_all`), e a **ordem de emissão no EOF não é garantida**: ordene por `(window_start, key)` se precisar de determinismo. A saída termina com a linha `ok: windows=4 committed={0: 4}`, as estatísticas (`records_in`, `windows_closed`, `late_dropped`, ...) e o tempo decorrido.

### Efeitos colaterais a conhecer

- **O arquivo de saída é truncado** a cada execução (`FileSink::create` abre com `truncate`). Use um `-o` novo por execução se precisar preservar saídas anteriores.
- **Offsets:** ao final, o arquivo de `--offsets` guarda o último offset processado (`{"committed":{"0":4}}`). Rodar de novo com o **mesmo** arquivo processa **0 registros novos** (`records_in=0`). Para reprocessar, use outro `--offsets` ou apague o arquivo.
- Inspecione com `cargo run -- offsets --path /tmp/vendas-offsets.json`, que imprime `partition=0 committed=4 next=5`.

### Janelas e lateness na CLI

```bash
# sliding: 1000 ms a cada 500 ms
cargo run -- run -i data/sales.jsonl -o /tmp/s.jsonl --offsets /tmp/s-off.json \
  --window sliding --window-ms 1000 --slide-ms 500 --agg sum

# session com gap de 300 ms
cargo run -- run -i data/sales.jsonl -o /tmp/ss.jsonl --offsets /tmp/ss-off.json \
  --window session --session-gap-ms 300 --agg count

# watermark heurístico + tolerâncias + lista de atrasados
cargo run -- run -i data/telemetry.jsonl --print human --offsets /tmp/t-off.json \
  --auto-watermark --out-of-orderness 100 --allowed-lateness 200 --show-late
```

`--allowed-lateness` e `--show-late` só têm efeito quando há watermark antes do EOF, isto é, com `--auto-watermark` (modo arquivo) ou watermarks vindos do socket.

## Configuração em arquivo

`-c config.toml` (ou `.json`) aceita os campos abaixo, todos opcionais. Campos desconhecidos são **rejeitados** e o arquivo não pode passar de 1 MiB.

```toml
window = "tumbling"          # "tumbling" | "sliding" | "session"
window_ms = 1000             # tamanho (tumbling/sliding)
# slide_ms = 500             # obrigatório (e só aceito) com window = "sliding"
# session_gap_ms = 300       # obrigatório (e só aceito) com window = "session"
agg = "sum"                  # "count" | "sum" | "min" | "max" | "avg"
allowed_lateness_ms = 200
out_of_orderness_ms = 100
auto_watermark = true
checkpoint_every = 500
checkpoint_dir = "data/checkpoints"
output = "out.ndjson"
offsets = "data/offsets/offsets.json"

[source]
kind = "file"                # "file" | "socket"
path = "data/input.ndjson"   # kind = "file"
# addr = "127.0.0.1:9000"    # kind = "socket"
```

Valide antes de rodar:

```bash
cargo run -- validate --config config.toml
```

`validate` imprime a configuração resolvida, checa se `source.path` existe, se o diretório de `output` existe e se `checkpoint_dir` não é um arquivo, e sai com código `1` listando os problemas. Uma flag `--auto-watermark` na linha de comando só **liga** o watermark; ela não desliga um `auto_watermark = true` do arquivo.

## Socket TCP

```bash
cargo run -- run --source socket --addr 127.0.0.1:9000 --print json \
  --offsets /tmp/sock-off.json --read-timeout-ms 5000
```

A CLI conecta como cliente e lê NDJSON até o EOF, erro ou timeout; ao terminar o `SocketSource` emite `Watermark(WATERMARK_MAX)`, que fecha todas as janelas. Linhas malformadas são ignoradas e contadas por padrão (`--strict-lines` as transforma em erro); o fim da execução imprime quantas linhas foram ignoradas. Há timeout de conexão (padrão de 10 s segundo a ajuda) e de leitura ociosa (`--read-timeout-ms`).

## Checkpoints pela CLI

```bash
# 1) execução com snapshots a cada 2 records
cargo run -- run -i data/telemetry.jsonl -o /tmp/c1.jsonl --offsets /tmp/c1-off.json \
  --checkpoint-dir /tmp/chk --checkpoint-every 2

# 2) restore (arquivo de offsets NOVO)
cargo run -- run -i data/telemetry.jsonl -o /tmp/c2.jsonl --offsets /tmp/c2-off.json \
  --checkpoint-dir /tmp/chk --restore-checkpoint
```

A execução 2 imprime `restored checkpoint id=<n> from /tmp/chk` (ou `restore: nenhum snapshot em ...` se o diretório estiver vazio).

O `run_cmd` restaura o pipeline antes de criar a fonte, de modo que `FileSource`/`SocketSource` recebem uma cópia dos offsets já restaurados. O teste `cli_restore_checkpoint_e2e` confirma que um restore sem replay começa após o último offset do checkpoint e reproduz a mesma saída. Os snapshots preservam tumbling, sliding ou session; o restore exige o mesmo tipo e parâmetros de janela.

Os snapshots não são apagados pelo engine: faça a rotação do `--checkpoint-dir` por fora. A CLI usa `FileSink` (at-least-once): ela **não** usa o sink 2PC.

## Sink PostgreSQL opcional

O sink Rust grava resultados de janela em JSONB e ignora replays com a mesma combinação de pipeline, janela, chave e offset máximo. Ele não está integrado à CLI e não substitui o sink transacional 2PC.

```toml
# Cargo.toml do consumidor da biblioteca
stream-engine = { version = "10", features = ["postgres"] }
```

```rust,ignore
let dsn = std::env::var("DATABASE_URL")?;
let mut sink = stream_engine::sink::PostgresWindowSink::connect(&dsn, "orders")?;
```

`connect` usa `NoTls`; para uma conexão remota, adicione o driver PostgreSQL e o conector TLS ao `Cargo.toml` consumidor, crie um `postgres::Client` com TLS e passe-o a `PostgresWindowSink::from_client`. Carregue credenciais de um gerenciador de segredos ou variável de ambiente e nunca as registre em logs. A tabela `stream_engine_window_results` é criada automaticamente.

## Lista de verificação operacional

1. `validate` a config antes de subir.
2. Um `--offsets` por pipeline lógico; nunca compartilhe o arquivo entre fluxos diferentes.
3. `-o` não é versionado: cada execução sobrescreve.
4. Decida de onde vêm os watermarks (`--auto-watermark` ou fonte com watermark) e a tolerância.
5. Com checkpoints, planeje rotação de `chk-*.json` e restore com offsets limpos.
6. Monitore `late_dropped`, `late_accepted`, `offset_commits` e `checkpoints` na saída de estatísticas.
7. Benchmarks (`bench`, `cargo bench --bench pipeline`) medem só a máquina local, em um processo e uma thread; não há números publicados.

## Problemas comuns

| Sintoma | Causa provável | Ação |
|---|---|---|
| `informe --output e/ou --print` | nenhum destino de saída | passe `-o` e/ou `--print` |
| `--output ... não pode ser o mesmo arquivo do --input` (ou `--offsets`) | colisão de caminhos | use arquivos distintos |
| `--restore-checkpoint exige --checkpoint-dir` | flag sem diretório | informe `--checkpoint-dir` (ou `checkpoint_dir` no config) |
| `slide_ms é obrigatório com window = "sliding"` | faltou `--slide-ms` | informe-o (e `<= window-ms`) |
| `session_gap_ms é obrigatório ...` | faltou `--session-gap-ms` | informe-o |
| `window_ms/slide_ms = N janelas por elemento (máximo 10000)` | `slide` pequeno demais | aumente o slide |
| `records_in=0` | offsets já commitados até o EOF | novo `--offsets` ou apague o arquivo |
| Execução abortou numa linha | linha NDJSON malformada (modo arquivo é estrito) | corrija a linha indicada na mensagem |
| Nada fecha antes do fim; `--show-late` vazio | sem watermarks antes do EOF | `--auto-watermark` |
| `OffsetsAhead` no restore | arquivo de offsets à frente do checkpoint | use um `--offsets` novo |
| Saída anterior sumiu | `FileSink` trunca o arquivo | use `-o` distinto por execução |

## Limitações

- Nó único, síncrono, um processo: sem rede entre nós, paralelismo, rescaling ou cluster manager.
- At-least-once na CLI; o exatamente-uma-vez (capítulo 6) é limitado à API com sink 2PC em arquivo local. A pipeline coordena os checkpoints; após reinício, o chamador precisa recuperar o adapter antes de retomar a fonte.
- `CountWindow` não está na CLI nem no `Pipeline`.
- A existência dos testes da CLI (`tests/config_cli.rs`) e dos scripts `scripts/smoke.sh`/`smoke.ps1` não comprova sua execução. Consulte os resultados da CI ou execute as verificações localmente.
