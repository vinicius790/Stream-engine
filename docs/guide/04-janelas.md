# 4. Janelas

Uma janela agrupa records de uma mesma chave em um intervalo e emite um `WindowResult` com o agregado (`AggregateFn`, capítulo 2). O núcleo oferece quatro tipos.

| Janela | Fecha por | Estado por chave | No `Pipeline`/CLI | No checkpoint |
|---|---|---|---|---|
| `TumblingWindow` | watermark | 1 acumulador por `(chave, janela)` | sim | sim |
| `SlidingWindow` | watermark | `ceil(size/slide)` acumuladores por evento | sim | sim |
| `SessionWindow` | watermark | lista de sessões abertas | sim | sim |
| `CountWindow` | contagem de elementos | buffer de até `size` elementos | **não** (só operador) | **não** |

## Convenções comuns (event time)

- Intervalo semiaberto `[start, end)`; `max_timestamp = end - 1`.
- Atribuição por `floor` (`div_euclid`): timestamps negativos caem na janela certa (`-1` pertence a `[-W, 0)`, nunca a `[0, W)`).
- Disparo quando `watermark >= end - 1`; purga quando `watermark >= end - 1 + allowed_lateness`.
- Cada operador expõe a mesma API de uso direto:

| Método | Efeito |
|---|---|
| `on_record(&rec)` | avança o watermark pela heurística (`event_time - out_of_orderness`) e devolve janelas disparadas |
| `on_record_no_auto_wm(&rec)` | só ingere; devolve vazio, exceto late firings/disparos imediatos |
| `on_watermark(wm)` | avança o watermark (monotônico) e devolve o que disparou, por `window_start` |
| `close_all()` | EOF: emite o que **ainda não disparou** e limpa o estado |
| `close_all_sorted()` | como `close_all`, ordenado por `(window_start, key)`; exige `K: Ord` |
| `with_lateness(allowed_lateness, out_of_orderness)` | configura tolerância (builder) |

> A ordem de `close_all()` (EOF) segue a iteração de um `HashMap` e **não é garantida**; `on_watermark` ordena só por `window_start`. Use `close_all_sorted()` para saída determinística.

> No uso direto, os valores devolvidos por `on_record*` também carregam resultados: **não os descarte** se quiser todas as emissões.

Todos os construtores (`new`) exigem `K: Eq + Hash + Clone` e os métodos `on_record*` exigem `V: ValueAsI64`. Parâmetros inválidos em `TumblingWindow::new`, `SlidingWindow::new` e `SessionWindow::new` causam **pânico** (`assert!`); no `Pipeline`, `validate_config` devolve erro em vez disso.

## Tumbling

Janelas de tamanho fixo, sem sobreposição: `[0, W)`, `[W, 2W)`, ...

```rust,ignore
use stream_engine::operator::AggregateFn;
use stream_engine::TumblingWindow;

let w = TumblingWindow::<String>::new(1000, AggregateFn::Count)
    .with_lateness(200, 100)        // allowed_lateness, out_of_orderness
    .with_max_open_windows(10_000); // teto de estado (opcional)
```

Recursos próprios: `with_max_future_skew`, `with_max_open_windows` (rejeições em `rejected_state_full`), `window_start(ts)`, `window_end(start)`, `open_windows()`, `retained_windows()` e `state_size()` para observar o estado. O capítulo 3 traz um exemplo completo de late firing.

## Sliding

Janelas de tamanho `size_ms` que começam a cada `slide_ms` (`slide_ms <= size_ms`). Os inícios são múltiplos de `slide_ms`, e um evento pertence a até `ceil(size/slide)` janelas (`SlidingWindow::<()>::panes(size, slide)`), limitado por `SlidingWindow::<()>::MAX_PANES` (10 000).

```rust,ignore
use stream_engine::operator::{AggregateFn, SlidingWindow};
use stream_engine::types::{Offset, Record};

let mut w = SlidingWindow::<String>::new(10_000, 5_000, AggregateFn::Sum);
w.on_record_no_auto_wm(&Record::new("u".to_string(), 10, 2_000, Offset::new(0, 0)));
w.on_record_no_auto_wm(&Record::new("u".to_string(), 25, 7_000, Offset::new(0, 1)));

let fired = w.on_watermark(11_000); // [-5000, 5000) = 10  e  [0, 10000) = 35
let rest  = w.close_all();          // [5000, 15000) = 25
```

O evento em `t = 2000` entra em `[-5000, 5000)` e `[0, 10000)`; o de `t = 7000` entra em `[0, 10000)` e `[5000, 15000)`. É o cenário do exemplo `sliding_window`, que usa `on_record` (watermark heurístico): lá a janela `[-5000, 5000)` dispara dentro da segunda chamada de `on_record`, cujo retorno o exemplo descarta, e por isso só `[0, 10000)` aparece depois do `on_watermark(11_000)`.

Custo: com `size/slide` grande cada record escreve em muitas janelas. Com `size = 10 s` e `slide = 100 ms` são 100 janelas por evento.

## Session

Sessões por inatividade: eventos da mesma chave se agrupam enquanto a distância entre eles não passa de `gap_ms`. A sessão é `[primeiro_evento, ultimo_evento + gap)`; sessões que se tocam ou sobrepõem **são mescladas**, inclusive em cadeia (um evento fora de ordem pode "pontear" duas sessões).

```rust,ignore
use stream_engine::operator::{AggregateFn, SessionWindow};
use stream_engine::types::{Offset, Record};

let mut w = SessionWindow::<String>::new(5_000, AggregateFn::Count);
for (t, o) in [(1_000, 0), (3_000, 1), (15_000, 2)] {
    w.on_record_no_auto_wm(&Record::new("u".to_string(), 1i64, t, Offset::new(0, o)));
}
let s1 = w.on_watermark(10_000); // [1000, 8000)   count = 2
let s2 = w.close_all();          // [15000, 20000) count = 1
```

Pela implementação (`overlaps_or_touches`), dois eventos separados por **exatamente** `gap_ms` também se fundem (os intervalos se tocam). O comentário de topo de `session.rs` fala em "gap < gap_ms"; o código usa `<=`.

Se um evento atrasado cair numa sessão já disparada (e ainda retida por lateness), ela é re-emitida com o agregado atualizado. No `Pipeline`, `window_ms` é ignorado em sessões: só vale `gap_ms`.

## Count (por contagem)

Independente de event time e de watermarks: dispara quando a chave acumula elementos suficientes.

```rust,ignore
use stream_engine::operator::{AggregateFn, CountWindow};
use stream_engine::types::{Offset, Record};

let rec = Record::new("k".to_string(), 10i64, 1_000, Offset::new(0, 0));

// Tumbling: a cada 3 elementos da chave (slide == size)
let mut tumbling = CountWindow::new(3, AggregateFn::Sum)?;
// Sliding: a cada 2 elementos, agrega os últimos 4
let mut sliding = CountWindow::sliding(4, 2, AggregateFn::Max)?;

if let Some(r) = tumbling.on_record(&rec) { /* r.aggregate */ }
let restos = tumbling.flush_partial(); // EOF: emite buffers incompletos
```

Pontos de atenção:

- Construtores devolvem `Result` (`size == 0`, `slide == 0`, `slide > size` ou `size > MAX_COUNT_WINDOW_SIZE` = 1 000 000 são erro, sem pânico).
- `on_record` devolve `Option<WindowResult>` (não `Vec`).
- O resultado usa `window_start = menor event_time` e `window_end = maior event_time + 1` dos elementos agregados.
- No exemplo `count_window`: tumbling `size=3`/`Sum` sobre `10..60` dispara `60` e `150`; sliding `size=4`/`slide=2`/`Max` sobre `1..=5` dispara uma vez (com `4`, no 4º elemento).
- Observáveis: `buffered()`, `keys()`. No tumbling, a chave some do estado ao disparar.
- **Não** está no `Pipeline`, na CLI nem no snapshot de checkpoint.

## Escolhendo a janela

| Pergunta | Use |
|---|---|
| "quanto por minuto?" (cortes fixos) | tumbling |
| "média móvel dos últimos 5 min a cada 1 min" | sliding |
| "atividade de um usuário até ele ficar ocioso" | session |
| "a cada N eventos, independentemente do tempo" | count |

## Janelas no `Pipeline`

Selecione por `PipelineConfig::window`:

```rust,ignore
use stream_engine::pipeline::{PipelineConfig, WindowKind};

let cfg = PipelineConfig {
    window: WindowKind::Sliding { slide_ms: 500 },
    window_ms: 1000,
    allowed_lateness_ms: 200,
    ..Default::default()
};
// ou WindowKind::Session { gap_ms: 300 }
```

`Pipeline::run_sliding(config, offsets, &mut source, map, filter, key_fn, &mut sink)` e `Pipeline::run_session(...)` são atalhos que fixam o tipo de janela (a função de `map` devolve `i64` diretamente). Restaurar um checkpoint de um tipo de janela em um pipeline configurado com outro é rejeitado (`CheckpointError::WindowKindMismatch`, capítulo 6).

## Limitações

- `SlidingWindow::with_lateness` e `SessionWindow::with_lateness` **não** limitam valores negativos (o `TumblingWindow` sim). Pela leitura do código, uma tolerância negativa faria a purga ocorrer antes do disparo. O `Pipeline` já a rejeita em `validate_config`; no uso direto, passe sempre `allowed_lateness >= 0`.
- `with_max_open_windows` e `with_max_future_skew` existem só no `TumblingWindow`.
- Estado de janela é **em memória**; a durabilidade vem dos snapshots de checkpoint (capítulos 5 e 6).

Próximo: [Estado e WAL](05-estado-e-wal.md).
