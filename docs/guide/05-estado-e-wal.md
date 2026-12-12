# 5. Estado e WAL

"Estado" aqui é um mapa `chave → valor` que sobrevive entre records. O núcleo oferece um backend em memória e um backend durável em arquivo (WAL), ambos acessíveis pelo trait `StateBackend`.

> **Importante:** `DurableKeyedState` é um componente **independente**. Os operadores de janela (`TumblingWindow` etc.) guardam seu estado num `KeyedState` em memória e o persistem por **snapshots JSON de checkpoint** (capítulo 6), não por este WAL. Nada em `src/pipeline` ou `src/operator` usa `DurableKeyedState`. Use-o em código seu (ou como base para operadores próprios).

## Estado em memória

### `KeyedState<K, V>` (alias `MemoryStateBackend`)

Um `HashMap` com API estilo Flink. Principais métodos: `new`, `with_capacity`, `insert(k, v)` (devolve o valor anterior), `update(k, v)`, `get(&k)`, `get_mut(&k)`, `remove(&k)`, `contains_key`, `len`, `iter`, `keys`, `values`, `retain`, `as_map`, `to_json`.

Atenção à nomenclatura: `clear(&key)` remove **uma chave**; para esvaziar tudo use `clear_all()`.

### `ValueState<V>`

Um valor opcional, como o `ValueState` do Flink: `new`, `from_value`, `get`, `get_mut`, `set`, `update`, `clear`, `take`, `is_empty`, `is_some`, `into_inner`. `KeyedState::get_value_state(&k)` / `set_value_state(k, state)` fazem a ponte entre os dois.

## O trait `StateBackend<K, V>`

Código genérico que funciona com memória e arquivo:

| Método | Descrição |
|---|---|
| `get(&k) -> Option<&V>` | leitura |
| `put(k, v) -> Result<Option<V>>` | insere/atualiza; no backend em arquivo só confirma após gravar o frame |
| `remove(&k) -> Result<Option<V>>` | remove |
| `contains_key`, `len`, `is_empty` | consultas |
| `clear() -> Result<()>` | remove tudo |
| `flush() -> Result<()>` | garante durabilidade (no-op em memória; `fsync` no arquivo) |

Aliases: `MemoryStateBackend = KeyedState`, `FileStateBackend = DurableKeyedState`, `FsStateBackend = DurableKeyedState` (nome Flink). `open_file_state_backend(path)` abre um `FileStateBackend` com as políticas padrão.

```rust,ignore
use stream_engine::state::{open_file_state_backend, FileStateBackend, MemoryStateBackend, StateBackend};

fn carregar<B: StateBackend<String, i64>>(b: &mut B) -> stream_engine::Result<()> {
    b.put("item_alpha".to_string(), 100)?;
    b.put("item_beta".to_string(), 250)?;
    b.flush()
}

let mut mem: MemoryStateBackend<String, i64> = MemoryStateBackend::new();
carregar(&mut mem)?;
let mut arq: FileStateBackend<String, i64> = open_file_state_backend("estado/inventario.wal")?;
carregar(&mut arq)?;
```

> `DurableKeyedState` tem um `get` **inerente** que devolve `Result<Option<V>>` (cópia). Para obter `Option<&V>` use `get_ref(&k)` ou `StateBackend::get(&backend, &k)`.

## `DurableKeyedState<K, V>`

Requisitos de tipo: `K: Eq + Hash + Clone + Serialize + DeserializeOwned + Debug`, `V: Clone + Serialize + DeserializeOwned + Debug` (serialização com `bincode`).

| Método | Descrição |
|---|---|
| `open(path)` | abre/cria com `RecoveryPolicy::TruncateIncompleteTail` + `SyncPolicy::EveryWrite` |
| `open_with_policy(path, RecoveryPolicy)` | escolhe a política de recuperação |
| `open_with_options(path, RecoveryPolicy, SyncPolicy)` | escolhe as duas |
| `put(k, v)` | grava frame `Put`; aceita `K`/`&K` e `V`/`&V` |
| `get(&k)` / `get_ref(&k)` | cópia / referência |
| `remove(&k)` | grava `Delete` (nada é gravado se a chave não existe) |
| `clear()` | um único frame `ClearNamespace` |
| `checkpoint(id) -> Result<u64>` | grava um `CheckpointMarker` e sincroniza; devolve o LSN |
| `last_checkpoint_id()` | último marcador (gravado ou recuperado) |
| `sync()` | `fsync` das escritas pendentes |
| `compact() -> Result<CompactionStats>` | reescreve o WAL só com as chaves vivas, de forma atômica |
| `snapshot()` | cópia do mapa vivo (`HashMap`) |
| `recovery_stats()` | `RecoveryStats` da última abertura |
| `base_lsn()`, `next_lsn()`, `path()`, `sync_policy()` | introspecção |
| `contains_key`, `len`, `is_empty`, `keys`, `iter` | consultas |

```rust,ignore
use std::num::NonZeroUsize;
use stream_engine::state::{DurableKeyedState, RecoveryPolicy, SyncPolicy};

let mut st: DurableKeyedState<String, i64> = DurableKeyedState::open_with_options(
    "estado/inventario.wal",
    RecoveryPolicy::TruncateIncompleteTail,
    SyncPolicy::EveryNRecords(NonZeroUsize::new(100).unwrap()),
)?;

st.put("item_alpha".to_string(), 100)?;
st.put(&"item_beta".to_string(), &250)?;      // aceita referências
let lsn = st.checkpoint(1)?;                  // marcador + fsync
let c = st.compact()?;                        // c.keys_written, c.old_size_bytes, c.new_size_bytes
drop(st);

let st: DurableKeyedState<String, i64> = DurableKeyedState::open("estado/inventario.wal")?;
let rs = st.recovery_stats();                 // rs.records_recovered, rs.last_checkpoint_id, ...
```

O exemplo `durable_state` percorre todo o ciclo: round trip idêntico à versão em memória, compactação, cauda incompleta truncada e corrupção detectada.

## Políticas de sincronização (`SyncPolicy`, em `stream_engine::state`)

| Política | Comportamento | Troca |
|---|---|---|
| `EveryWrite` (padrão) | `sync_data` após cada mutação | máxima durabilidade, mais lento |
| `EveryNRecords(n)` | `sync_data` a cada *n* mutações | num crash do SO, até *n-1* mutações não sincronizadas podem se perder |
| `OnCheckpoint` | sincroniza em `checkpoint(id)`, `sync()`, `compact()` e, em melhor esforço, no `drop` | o mais rápido; a janela de perda vai até o próximo checkpoint |

`checkpoint(id)` sempre sincroniza, qualquer que seja a política.

## Formato do WAL v1 (resumo)

Especificação completa em [`docs/wal-format.md`](../wal-format.md). Inteiros multi-byte em **little-endian**; chaves e valores em `bincode`.

**Cabeçalho do arquivo (16 bytes):** magic `SEWL` (4) · versão `u16 = 1` · flags `u16 = 0` · `base_lsn` `u64`.

**Frame (23 bytes + payload):** `crc32` `u32` (IEEE, sobre `frame[4..]`) · `lsn` `u64` · `opcode` `u8` · `namespace_len` `u16` · `key_len` `u32` · `value_len` `u32` · `namespace ‖ key ‖ value`.

| Opcode | Nome | Significado |
|---|---|---|
| `0x01` | Put | insere/substitui |
| `0x02` | Delete | remove a chave |
| `0x03` | ClearNamespace | remove todas as chaves |
| `0x04` | CheckpointMarker | `checkpoint_id` (`u64`) em `value` |

Limites: namespace 1 KiB, chave 16 MiB, valor 256 MiB (`MAX_NAMESPACE_LEN`, `MAX_KEY_LEN`, `MAX_VALUE_LEN`). Constantes públicas: `WAL_MAGIC`, `WAL_VERSION`, `FILE_HEADER_SIZE`, `FRAME_HEADER_SIZE`, `OP_PUT`, `OP_DELETE`, `OP_CLEAR_NAMESPACE`, `OP_CHECKPOINT_MARKER`. A v1 usa apenas o namespace padrão (vazio).

Garantias do formato:

- LSNs estritamente sequenciais (`base_lsn + 1, + 2, ...`), validados na recuperação.
- Cada frame é gravado com **uma** chamada `write_all`; se ela falhar, o arquivo é truncado de volta e o LSN não avança. O mapa em memória só muda **depois** do frame gravado.
- Se a truncagem ou um `fsync` falhar, a instância fica *poisoned*: novas escritas retornam erro até reabrir.

## Recuperação (`RecoveryPolicy`)

| Situação na abertura | `TruncateIncompleteTail` (padrão) | `Strict` |
|---|---|---|
| Cauda incompleta (crash no meio do último frame) | trunca o frame parcial; `torn_tail_truncated = true`, `torn_tail_bytes` | erro `WalCorrupted` |
| CRC divergente | erro `WalChecksumMismatch { seq, .. }` | idem |
| Magic inválido | erro `InvalidWalMagic` | idem |
| Opcode desconhecido | erro `InvalidWalOpCode` | idem |
| LSN fora de sequência, namespace/payload incoerente, comprimentos acima dos limites | erro `WalCorrupted` | idem |

Regra de ouro: **corrupção nunca é truncada nem vira "estado vazio"**: a abertura falha e o arquivo fica intacto para inspeção. Para casar os erros:

```rust,ignore
use stream_engine::error::StreamEngineError;
use stream_engine::StreamError;

match open_file_state_backend::<String, i64, _>("estado/inventario.wal") {
    Ok(b) => { /* ... */ }
    Err(StreamError::Engine(StreamEngineError::WalChecksumMismatch { seq, .. })) => {
        eprintln!("frame LSN {seq} corrompido");
    }
    Err(e) => return Err(e),
}
```

Um `<wal>.tmp` órfão (compactação interrompida antes do `rename`) é removido na abertura (`RecoveryStats::stale_temp_removed`).

## Compactação (`compact`)

Protocolo atômico: `sync` → grava `<wal>.tmp` com `base_lsn = next_lsn - 1`, um `Put` por chave viva (e o último marcador de checkpoint) → `sync_all` → fecha o WAL → `rename` sobre o original → `fsync` do diretório (Unix) → reabre. Um crash antes do `rename` deixa o WAL original intacto. Use `CompactionStats` para medir o ganho de espaço. Compacte periodicamente: sem isso o arquivo cresce com cada `put`.

## Limitações

- **Nó único, sem replicação.** O WAL v1 não tem Raft/Paxos nem namespaces múltiplos.
- **O mapa inteiro vive em RAM.** O WAL é só o log de durabilidade; o consumo de memória é proporcional às chaves vivas.
- **Um escritor por arquivo.** Não encontrei lock de arquivo em `durable.rs`; garantir que um único processo abra o WAL é responsabilidade sua.
- **Não está ligado ao `Pipeline`** (ver o aviso no topo).
- Existem outros componentes de estado em `src/state/` (`lsm`, `ttl`, `broadcast`, `incremental_ckpt`, `bloom_cache`) que estão fora do núcleo coberto por este guia.

Próximo: [Checkpoints e exatamente-uma-vez](06-checkpoints-e-exatamente-uma-vez.md).
