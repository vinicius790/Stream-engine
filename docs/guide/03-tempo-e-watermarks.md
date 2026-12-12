# 3. Tempo e watermarks

O motor trabalha em **event time**: o relógio que importa é o campo `event_time` de cada `Record`, não a hora em que o processo o recebe. Como os eventos chegam fora de ordem, o motor precisa de um critério para decidir "já vi tudo o que importa para esta janela": o **watermark**.

## Watermark em uma frase

Um watermark `W` afirma que não se esperam mais eventos com `event_time < W`. Quando `W >= window_end - 1` (ou seja, `W >= max_timestamp` da janela), a janela **dispara**.

Regras do motor (iguais para tumbling, sliding e session):

| Evento | Condição |
|---|---|
| Disparo on-time | `watermark >= max_timestamp` (`end - 1`) |
| Retenção (por allowed lateness `L`) | enquanto `watermark < max_timestamp + L` |
| Purga | `watermark >= max_timestamp + L` |
| Watermark | **monotônico**: valores menores que o atual são ignorados |

## `WatermarkTracker`

`stream_engine::WatermarkTracker` é o rastreador usado por todos os operadores de janela (campo público `watermark`).

```rust,ignore
use stream_engine::{EventTimeliness, WatermarkTracker};

let mut wm = WatermarkTracker::new(500);          // allowed_lateness = 500 ms
wm.advance(1000);
wm.advance(900);                                   // ignorado: nunca regride
assert_eq!(wm.current(), Some(1000));
assert_eq!(wm.classify_timestamp(700), EventTimeliness::LateButAccepted);
assert_eq!(wm.classify_timestamp(400), EventTimeliness::Drop);
assert_eq!((wm.late_accepted, wm.late_dropped), (1, 1));
```

Métodos úteis: `advance(ts)`, `current()`, `observe_event_time(ts, lag)` (avança para `ts - lag`), `advance_to_end()` / `is_at_end()` (usam `WATERMARK_END == i64::MAX`), `check_timeliness(ts)` (sem contar), `classify`/`classify_timestamp` (contam), `reset_counters()`.

Uma regressão de watermark **não** gera erro: `advance` simplesmente a ignora. (`StreamEngineError::WatermarkRegression` existe em `error.rs`, mas o núcleo não a produz.)

## De onde vêm os watermarks

| Origem | Como ligar | Comportamento |
|---|---|---|
| Fonte em memória | `MemorySource::with_watermarks(every, out_of_orderness)` | a cada `every` records, emite `min(max_event_time de cada partição ativa) - out_of_orderness`; partições esgotadas não seguram o watermark, mas uma partição ativa **sem dados ainda bloqueia** o avanço; no EOF emite `max_event_time + 1` |
| Fonte NDJSON | `FileSource::with_eof_watermark()` | só no EOF: `max_event_time + 1` |
| Socket | automático | no EOF/erro/timeout emite `Watermark(WATERMARK_MAX)` |
| Heurística do pipeline | `PipelineConfig { auto_watermark: true, out_of_orderness_ms, .. }` | a cada record, `wm = max(wm, event_time - out_of_orderness_ms)` |
| Manual | sua `Source` emite `StreamElement::Watermark(ts)`; ou `window.on_watermark(ts)` | você decide |
| Fim do stream | `close_all()` (automático em `execute`) | emite o que ainda não disparou |

Pontos de atenção:

- **Sem watermark nenhum** (fonte sem watermarks e `auto_watermark: false`) o relógio do operador nunca avança: nada é considerado atrasado e tudo só fecha no `close_all` do EOF. O estado cresce com o número de pares `(chave, janela)`; no `TumblingWindow` use `with_max_open_windows(n)` para impor um teto (records que abririam janela nova passam a ser rejeitados e contados em `rejected_state_full`).
- `out_of_orderness_ms` **só vale** no caminho heurístico (`auto_watermark: true`). Com watermarks vindos da fonte, a tolerância é o segundo argumento de `with_watermarks`.
- No CLI com `-i arquivo`, o `FileSource` não emite watermark; sem `--auto-watermark`, `--allowed-lateness` e `--show-late` não têm efeito prático (capítulo 7).
- Proteção contra *timestamps* absurdos: `TumblingWindow::with_max_future_skew(skew)` rejeita eventos além de `maior_visto + skew` no caminho heurístico (contados em `watermark.future_rejected`), evitando que um único `i64::MAX` avance o watermark e descarte o resto do stream.

### `BoundedOutOfOrdernessGenerator`

`stream_engine::watermark::BoundedOutOfOrdernessGenerator` implementa o padrão Flink: `on_event(ts)` devolve `Some(wm)` só quando há avanço, com `wm = max_visto - max_out_of_orderness - 1`; `on_eof()` devolve `WATERMARK_END` uma vez. Note o `- 1`: o caminho heurístico do pipeline e o `MemorySource` usam `max_visto - ooo` (sem o `- 1`). A diferença é de 1 ms na hora do disparo.

## Quando um evento é atrasado

Regra pura em `stream_engine::late`: `late(event, wm)` é `event < wm`; `within_lateness(event, wm, L)` é `event >= wm - L`.

| Situação | `EventTimeliness` | `Lateness` (`late::classify`) | Destino |
|---|---|---|---|
| `event_time >= wm` (ou wm indefinido) | `OnTime` | `OnTime` | janela normal |
| `wm - L <= event_time < wm` | `LateButAccepted` | `LateWithinAllowed` | entra na janela; pode causar *late firing* |
| `event_time < wm - L` | `Drop` | `TooLate` | descartado (contado em `late_dropped`) ou desviado |

São dois enums paralelos com o mesmo significado: `EventTimeliness` (usado pelo `WatermarkTracker` e pelos operadores) e `Lateness` (usado por `late::classify` e pelo side output).

**Fronteira:** `event_time == watermark` é pontual. Porém, com `L = 0`, um evento com `event_time == end - 1 == watermark` que chega depois de a janela ter sido purgada é descartado pelo operador (conta em `late_dropped`), não reabre a janela nem duplica a emissão.

## Allowed lateness e late firings

Com `L > 0`, a janela dispara no horário (`watermark >= end - 1`) mas **fica retida** até `end - 1 + L`. Um evento atrasado aceito nesse período atualiza o acumulador e provoca uma **re-emissão** (late firing) com o agregado **cumulativo atualizado**, não um delta.

Exemplo com `TumblingWindow` (janela `[0, 1000)`, `L = 500`, agregação `Sum`):

```rust,ignore
use stream_engine::operator::AggregateFn;
use stream_engine::types::{Offset, Record};
use stream_engine::TumblingWindow;

let mut w = TumblingWindow::<String>::new(1000, AggregateFn::Sum).with_lateness(500, 0);
let rec = |t: i64, v: i64, o: u64| Record::new("a".to_string(), v, t, Offset::new(0, o));

w.on_record_no_auto_wm(&rec(100, 10, 0));
let on_time = w.on_watermark(999);                  // dispara [0,1000): aggregate = 10
assert_eq!(on_time[0].aggregate, 10);
let refire = w.on_record_no_auto_wm(&rec(900, 5, 1)); // atrasado (900 < 999), mas 900 >= 999-500
assert_eq!(refire[0].aggregate, 15);                // re-emissão atualizada
w.on_watermark(1500);                               // purga (>= 999 + 500)
let dropped = w.on_record_no_auto_wm(&rec(900, 7, 2)); // 900 < 1500-500: descartado
assert!(dropped.is_empty());
```

Consequências para o seu sink: o mesmo par `(chave, janela)` pode ser emitido **mais de uma vez**; o consumidor deve tratar como *upsert* (a última emissão vence). `RunStats::late_firings` conta essas re-emissões, mas, no `Pipeline`, **só para janelas tumbling** (sliding e session também re-emitem, porém o contador do pipeline não os inclui).

## Side output de eventos atrasados

### No `Pipeline`

```rust,ignore
let mut p = Pipeline::new(config, offsets).with_late_side_output();
// ... p.execute(...)?;
if let Some(late) = &p.late_events {
    for e in late { println!("offset={} event_time={} wm={:?}", e.offset, e.event_time, e.watermark); }
}
```

`LateEvent` guarda `offset`, `event_time` e o `watermark` no momento do descarte. Só **descartes** entram aí (os aceitos por lateness não). A memória cresce com o número de descartes: drene `late_events` entre execuções. Sem `with_late_side_output()` os descartes apenas incrementam `RunStats::late_dropped`.

### Em lotes: `route_late` e `route_late_bounded`

Para classificar listas de records fora do `Pipeline`, com política explícita (`LatePolicy::{Drop, SideOutput, Accept}`; padrão `SideOutput`):

```rust,ignore
use stream_engine::{route_late_bounded, LatePolicy, Offset, Record};

let recs = vec![
    Record::new("k", 1i64, 1000, Offset::new(0, 0)),
    Record::new("k", 1i64, 2000, Offset::new(0, 1)),
    Record::new("k", 1i64,  500, Offset::new(0, 2)), // chega com wm = 2000: atrasado demais
];
let out = route_late_bounded(recs, /* ooo */ 0, /* allowed_lateness */ 100, LatePolicy::SideOutput);
// out.main: 2 records | out.late: 1 record | out.dropped == 0
```

`route_late(records, watermark, allowed_lateness, policy)` usa um watermark fixo; `route_late_bounded` deriva o watermark do próprio stream (`max_visto - ooo`, monotônico), e o primeiro record é sempre aceito. O resultado é um `SideOutputResult { main, late, dropped }`. Para um único record, use `stream_engine::operator::route_record`, que devolve um `SideOutputItem` (`Main`, `Late` ou `Dropped`).

## Resumo prático

1. Defina de onde vêm os watermarks (fonte ou `auto_watermark`).
2. Escolha a tolerância: `out_of_orderness` (quão desordenada é a fonte) e `allowed_lateness` (quanto atraso depois do disparo você ainda quer corrigir).
3. Decida o que fazer com o que ficou além disso: contar (`late_dropped`), coletar (`with_late_side_output`) ou rotear (`route_late*`).
4. Se aceitar late firings, torne o sink idempotente (upsert por `(chave, window_start)`).

Próximo: [Janelas](04-janelas.md).
