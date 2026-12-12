# 6. Checkpoints e exatamente-uma-vez

Este capítulo explica o que o motor garante ao falhar e recomeçar: o at-least-once padrão, os checkpoints (estado + posições) e o sink transacional two-phase commit (2PC).

## Resumo das garantias

| Cenário | Garantia | Condição |
|---|---|---|
| `Pipeline::execute` com sink comum | **at-least-once** | offset só é commitado após `sink.flush()`; crash entre os dois gera duplicatas no replay |
| Restore de checkpoint + fonte retomada das posições do snapshot | **estado exatamente-uma-vez** | fonte reprodutível; fonte criada depois do restore |
| Saída visível sem duplicatas | **exatamente-uma-vez (limitado)** | sink 2PC local; a pipeline conduz checkpoints e a recuperação do adapter é chamada pelo usuário |

Nada disso é garantia ponta a ponta com sistemas externos.

## At-least-once: a regra de commit de offsets

`Pipeline::execute_flat` commita offsets em `pipeline.offsets` (e no arquivo, se o `OffsetStore` for persistente):

1. **Após janelas fechadas por watermark:** faz `sink.flush()` e, *somente se não restar nenhuma janela aberta*, commita o maior offset visto por partição. Commitar o `max_offset` de uma janela isolada enquanto outras seguem abertas poderia pular records ainda não materializados num restart.
2. **Flush final:** depois de `close_all()` + `sink.flush()`, commita a união dos offsets das janelas emitidas e de todos os records vistos (inclusive filtrados e atrasados).

Consequência prática: em um stream longo com janelas quase sempre abertas, o commit intermediário é raro; um restart relê desde o último commit. `RunStats::offset_commits` conta os commits. Para sinks comuns, checkpoints não alteram a regra at-least-once; para sinks 2PC, offsets só são commitados depois do snapshot durável e do commit transacional.

## Checkpoints no `Pipeline`

Dois gatilhos:

- `PipelineConfig::checkpoint_every = Some(n)`: a cada `n` records;
- `StreamElement::CheckpointBarrier(id)` emitido pela sua `Source` (o `id` precisa ser maior que o último, senão `CheckpointError::OutOfOrderCheckpoint`).

Em cada checkpoint o pipeline: (1) valida a ordem do id; (2) captura as **posições processadas** (máximo por partição) e o estado vivo da janela; (3) faz flush; (4) para um sink gerenciado por checkpoint, faz pre-commit; (5) grava `chk-<id>.json` quando há `with_checkpoint_dir(dir)`; e (6) após a gravação, confirma a transação e os offsets desse checkpoint. Sem diretório, snapshots de sinks comuns ficam só em memória (`pipeline.checkpoints.last()`; o coordenador retém os últimos `MAX_RETAINED_SNAPSHOTS` = 8); um sink transacional exige diretório persistente.

```rust,ignore
let mut p = Pipeline::new(
    PipelineConfig { checkpoint_every: Some(1000), ..Default::default() },
    offsets,
)
.with_checkpoint_dir("estado/chk");
```

Detalhes do arquivo:

- Nome `chk-<id>.json`; ids começam em `0` num coordenador novo e crescem estritamente.
- Gravação atômica: temporário `*.json.tmp` + `fsync` + `rename` (+ `fsync` do diretório onde o SO permite). Um leitor nunca vê arquivo parcial.
- Conteúdo (`CheckpointSnapshot`): `barrier { checkpoint_id, timestamp_ms }`, `committed_offsets` (partição → offset **processado**), `keyed_state_size`, `note` e um dentre `window_state`, `sliding_state`, `session_state` (cada um com `format_version`, parâmetros da janela, `watermark` e as entradas).
- Ao concluir um checkpoint em `Pipeline`, snapshots antigos em disco são podados automaticamente mantendo os 8 pontos de recuperação mais recentes (`MAX_RETAINED_SNAPSHOTS = 8`). Arquivos acima de `MAX_SNAPSHOT_BYTES` (256 MiB) são recusados.
- São checkpoints de recuperação, não savepoints portáveis: o formato (`SNAPSHOT_FORMAT_VERSION = 1`) é ligado a esta versão do engine.

## Restore

```rust,ignore
let mut p = Pipeline::new(config, OffsetStore::in_memory()).with_checkpoint_dir("estado/chk");
match p.restore_from_checkpoint_dir("estado/chk")? {
    Some(id) => println!("restaurado checkpoint {id}"),
    None => println!("nenhum snapshot: começando do zero"),
}
// A fonte é criada DEPOIS do restore, a partir de p.offsets:
let mut source = MemorySource::new(topic, &p.offsets).with_watermarks(2, 0);
let results = p.execute(&mut source, |v| v, |_| true, |k, _| k.clone(), &mut sink)?;
```

O que acontece: `restore_from_checkpoint_dir` escolhe o snapshot legível de **maior id** (arquivos corrompidos são pulados com aviso), carrega as posições em `p.offsets` imediatamente e guarda o estado da janela para aplicá-lo no início do próximo `execute*`; os novos checkpoints continuam a numeração após o id restaurado.

Regras e erros (todos tipados em `CheckpointError`; recupere com `stream_engine::checkpoint::checkpoint_error(&err)`):

| Erro | Quando |
|---|---|
| `WindowKindMismatch` | o snapshot é de outro tipo de janela (tumbling × sliding × session) |
| `WindowSizeMismatch`, `SlideMismatch`, `GapMismatch` | parâmetros da janela diferem do snapshot |
| `FormatVersion` | versão do formato diferente de `SNAPSHOT_FORMAT_VERSION` |
| `OffsetsAhead` | o `OffsetStore` já está **à frente** do checkpoint; use um store novo no restore |
| `CorruptState` | acumulador ou alinhamento inválido |
| `SnapshotTooLarge` | arquivo acima do limite |
| `OutOfOrderCheckpoint` | id de barreira `<=` ao último completado |

Semântica: como o snapshot guarda estado e posições **da mesma barreira**, retomar a fonte em `posição + 1` restaura o estado daquela barreira. Janelas emitidas entre o checkpoint e o crash são **re-emitidas** (sink comum: at-least-once; sink 2PC: exatamente-uma-vez local após a recuperação do adapter). Em `tests/checkpoint_windows.rs`, `sliding_split_restore_equals_uninterrupted` e `session_split_restore_equals_uninterrupted` exercitam o contrato de estado.

> A CLI restaura offsets antes de criar a fonte. Ao usar uma fonte diretamente, siga a mesma ordem.

## API de baixo nível

Para controlar tudo você mesmo (como em `examples/checkpoint_restore.rs`):

```rust,ignore
use stream_engine::checkpoint::{
    capture_window_state, read_snapshot, restore_offsets, restore_window_state,
    write_snapshot, CheckpointCoordinator,
};

let mut coord = CheckpointCoordinator::new();
let barrier = coord.trigger(1000);                                  // id 0
let snap = coord.complete_with_state(barrier, &offsets, &window)?;  // offsets + estado tumbling
let path = write_snapshot(dir, &snap)?;                             // dir/chk-0.json

// Após uma falha, em outra instância:
let snap = read_snapshot(&path)?;
restore_window_state(&mut nova_janela, snap.window_state.as_ref().unwrap())?;
restore_offsets(&mut novos_offsets, &snap)?;
coord.resume_after(snap.barrier.checkpoint_id);
```

Peças do módulo `stream_engine::checkpoint`:

| Item | Papel |
|---|---|
| `CheckpointCoordinator` | `trigger`, `complete`, `complete_with_state`, `complete_with_bundle`, `resume_after`, `last_completed_id`, `ensure_newer`, `last` |
| `StateBundle` | monta o estado: `StateBundle::new().tumbling(&w)?` / `.sliding(&w)?` / `.session(&w)?` |
| `capture_*_state` / `restore_*_state` | para tumbling, sliding e session |
| `write_snapshot`, `read_snapshot`, `list_snapshots` | arquivo `chk-<id>.json` |
| `latest_valid_snapshot(dir)` | maior id legível (pula corrompidos); `latest_snapshot` não valida o conteúdo |
| `restore_offsets(store, &snap)` | falha com `OffsetsAhead` se o store estiver à frente |
| `CheckpointSnapshot::state_kind`, `ensure_state_kind` | inspeciona/valida o tipo de janela |

`CheckpointCoordinator::complete` (sem estado) grava só offsets e uma nota "offsets-only"; para estado use `complete_with_state` ou `complete_with_bundle`.

Fora do snapshot: `CountWindow`, `IntervalJoin`, `cogroup`, `AsyncIo`, `BroadcastState` e timers de `KeyedProcessFunction` (README da raiz, seção Limites).

## Exatamente-uma-vez: o sink two-phase commit

At-least-once + checkpoint de estado dão estado correto, mas a **saída** ainda pode duplicar. O 2PC torna a saída visível só quando o checkpoint correspondente está completo.

```text
 invoke(...)            on_checkpoint(n)            snapshot n gravado          on_checkpoint_complete(n)
 ───────────►  [txn aberta] ──────────► [pré-commit] ────────────► [checkpoint n completo] ─────────► [visível em output.jsonl]
   invisível    *.open                   *.pending (durável,                                      rename atômico
                                         ainda invisível)
 falha antes do snapshot  →  abort (descarta)      falha depois do snapshot  →  recover(Some(n)) commita
```

### Peças (`stream_engine::sink`)

| Tipo | Papel |
|---|---|
| `TwoPhaseCommitSink` (trait) | contrato: `begin_transaction`, `invoke`, `flush`, `pre_commit`, `commit` (idempotente), `abort`, e ganchos de recuperação (`finish_interrupted_commits`, `recover_pre_committed`, `abort_orphans`) |
| `FileTwoPhaseSink` | implementação em arquivo; um escritor por diretório |
| `TwoPhaseCommitDriver<S>` | aplica as regras de ordem e a recuperação |
| `TwoPhaseSinkAdapter<S>` | implementa `Sink<K, V>` (cada `WindowResult` vira uma linha JSON na transação corrente) |
| `FileTxn`, `TxnState` | handle/estado de transação (`Open`, `PreCommitted`, `Committed`, `Aborted`) |

Layout de `FileTwoPhaseSink` em `dir`: `output.jsonl` (saída visível), `.stream-engine-2pc.lock` (lock exclusivo; o arquivo permanece após o fechamento, mas o lock do sistema operacional não), `_txn/txn-<id>.open`, `_txn/txn-<id>-chk-<n>.pending`, `_txn/txn-<id>-chk-<n>.commit` e, durante a finalização, `_txn/txn-<id>-chk-<n>.done`. O marcador `.commit` guarda o tamanho da saída anterior e é preservado em retries; `.done` permite distinguir uma transação já publicada da que ainda precisa ser aplicada após um crash.

Operações do driver/adapter:

| Método | Efeito |
|---|---|
| `on_checkpoint(n)` | pré-commit da transação aberta; ids estritamente crescentes (`OutOfOrderCheckpoint`) |
| `on_checkpoint_complete(n)` | commita, em ordem, todas as pré-commitadas com checkpoint `<= n`; repetir o último é `Ok(0)`; id nunca iniciado é `UnknownCheckpoint` |
| `on_checkpoint_aborted(n)` | aborta a transação do checkpoint `n` |
| `driver_mut().abort_all()` | falha do job: aborta aberta e pendentes |
| `recover(last_completed)` | pós-crash: conclui commits interrompidos, commita pré-commits `<= last_completed`, aborta o resto e remove órfãs; devolve `(commitadas, abortadas)`; idempotente |

### Sequência de uso

```rust,ignore
use stream_engine::checkpoint::{write_snapshot, CheckpointCoordinator};
use stream_engine::sink::{Sink, TwoPhaseSinkAdapter};

let mut sink = TwoPhaseSinkAdapter::open("saida")?;
let mut coord = CheckpointCoordinator::new();

sink.invoke(&resultado)?;                                   // invisível
let b = coord.trigger(ts_ms);
sink.on_checkpoint(b.checkpoint_id)?;                       // 1) pré-commit (ainda invisível)
let snap = coord.complete(b.clone(), &offsets, 0);          // 2) posições (só offsets; para incluir o
                                                            //    estado da janela, veja `complete_with_state`)
write_snapshot(dir_chk, &snap)?;                            // 3) checkpoint durável
sink.on_checkpoint_complete(b.checkpoint_id)?;              // 4) agora visível

// Após um restart:
let (_, snap) = stream_engine::checkpoint::latest_valid_snapshot(dir_chk)?.unwrap();
let mut sink = TwoPhaseSinkAdapter::open("saida")?;
let (commitadas, abortadas) = sink.recover(Some(snap.barrier.checkpoint_id))?;
coord.resume_after(snap.barrier.checkpoint_id);
```

O exemplo `two_phase_sink` mostra "0 linhas visíveis antes do commit, 2 depois". Os testes `tests/checkpoint_windows.rs` (`two_phase_crash_before_complete_then_recover_is_exactly_once`), `tests/crash_recovery.rs` e `tests/two_phase_pipeline.rs` cobrem crash antes/depois do commit e recuperação idempotente.

### Integração com `Pipeline`

`TwoPhaseSinkAdapter` informa à pipeline que é transacional. `Pipeline::execute` faz o flush e pre-commit na barreira, grava o snapshot e só então confirma a transação e os offsets. No fim da fonte, fecha as janelas e grava um checkpoint final. O uso exige um diretório durável:

```rust,ignore
let mut pipeline = Pipeline::new(config, offsets).with_checkpoint_dir(dir_chk);
pipeline.execute(&mut source, map, filter, key_by, &mut sink)?;
```

Após reiniciar, restaure a pipeline, leia o id recuperado e chame `sink.recover(Some(id))` (ou `None` se não havia snapshot) antes de construir a fonte a partir dos offsets restaurados e executar novamente. O adapter usado diretamente fora da pipeline continua permitindo coordenar manualmente as chamadas descritas acima.

### Escopo real

- **Um processo, disco local, um escritor por diretório** de saída.
- A fonte precisa ser **reprodutível** a partir de um offset (`MemorySource`, `FileSource` na partição 0). `SocketSource` só recomeça se o par TCP reenviar os dados.
- Late firings (capítulo 3) são emissões distintas do mesmo `(chave, janela)`; o 2PC as entrega uma vez cada, mas o consumidor ainda vê valores sucessivos para a mesma janela.
- Não há coordenação distribuída, Raft ou integração com sistemas externos no núcleo.

Próximo: [Operação e CLI](07-operacao-e-cli.md).
