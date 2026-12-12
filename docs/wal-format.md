# Layout Canônico do Write-Ahead Log (WAL) — Versão 1

Este documento especifica o formato binário, o protocolo de integridade (CRC/LSN), as políticas de sincronização e os algoritmos de recuperação/compactação do WAL v1 do `stream-engine`, implementado por `DurableKeyedState` (alias `FileStateBackend` / `FsStateBackend`, que implementa o trait `StateBackend`) em `src/state/durable.rs`.

Todos os inteiros multi-byte usam **little-endian**; o formato não depende de `repr(C)` nem do layout de memória do compilador. Chaves e valores são serializados com `bincode` (1.x).

Erros citados abaixo são variantes de `StreamEngineError`, entregues ao usuário como `StreamError::Engine(..)`.

## Exclusividade de Escritor

Cada `DurableKeyedState` mantém um lock exclusivo do sistema operacional no arquivo lateral `<wal>.lock` durante toda a vida da instância. O arquivo lateral permanece no disco após o fechamento, mas o lock é liberado automaticamente quando o processo/handle termina; sua existência, por si só, não significa que o WAL esteja em uso. A compactação substitui o WAL principal, por isso o lock fica no arquivo lateral estável. Não remova nem substitua esse arquivo enquanto houver uma instância aberta. Em Unix, o lock é consultivo: outros programas que escrevam diretamente no WAL sem respeitá-lo podem corromper o estado.

---

## 1. Cabeçalho Fixo do Arquivo (16 bytes)

| Offset | Tamanho | Tipo | Campo | Regra / Semântica |
|---|---|---|---|---|
| `0` | 4 | `[u8; 4]` | **Magic** | ASCII `SEWL`. Outro prefixo → `InvalidWalMagic(u32 LE lido)`. |
| `4` | 2 | `u16` LE | **Version** | `1`. Outra versão → `WalCorrupted`. |
| `6` | 2 | `u16` LE | **Flags** | `0`. Qualquer bit ligado → `WalCorrupted`. |
| `8` | 8 | `u64` LE | **Base LSN** | LSN imediatamente anterior ao primeiro frame do arquivo. `0` num arquivo novo; após compactação, o último LSN emitido antes dela. |

**Arquivos com menos de 16 bytes:**

- Vazio (0 bytes, ex.: pré-criado): inicializado com um cabeçalho novo (`base_lsn = 0`). Nenhum dado existe, nada é perdido.
- 1–15 bytes que são **prefixo exato** do cabeçalho novo (criação interrompida em versões antigas) e política `TruncateIncompleteTail`: reinicializado, com `torn_tail_truncated = true` em `RecoveryStats`.
- Qualquer outro caso: erro. Se houver ≥ 4 bytes com magic errado, `InvalidWalMagic`; caso contrário, `WalCorrupted`. Na política `Strict`, todo cabeçalho parcial é erro.

A criação de um arquivo novo é atômica (temporário + `fsync` + `rename`, ver §6), então cabeçalhos parciais não surgem nesta implementação.

---

## 2. Estrutura de Frames (23 bytes fixos + payload)

| Offset relativo | Tamanho | Tipo | Campo | Regra / Semântica |
|---|---|---|---|---|
| `0` | 4 | `u32` LE | **CRC-32** | IEEE 802.3 (`crc32fast`) sobre `frame[4..]` (cabeçalho restante + payload). |
| `4` | 8 | `u64` LE | **LSN** | Estritamente sequencial: `base_lsn + 1, + 2, ...`. Lacuna ou repetição → `WalCorrupted`. |
| `12` | 1 | `u8` | **OpCode** | `0x01`–`0x04`. Outro valor (com CRC válido) → `InvalidWalOpCode`. |
| `13` | 2 | `u16` LE | **Namespace Len** | Máx. 1 KiB (`MAX_NAMESPACE_LEN`). |
| `15` | 4 | `u32` LE | **Key Len** | Máx. 16 MiB (`MAX_KEY_LEN`). |
| `19` | 4 | `u32` LE | **Value Len** | Máx. 256 MiB (`MAX_VALUE_LEN`). |
| `23` | variável | `[u8]` | **Payload** | `namespace ‖ key ‖ value`, com comprimento exato `namespace_len + key_len + value_len`. |

Cada frame é codificado num único buffer e gravado com **uma** chamada `write_all`. Comprimentos acima dos limites são rejeitados na escrita (sem truncagem silenciosa por cast).

### Namespace

O formato reserva um namespace por frame. `DurableKeyedState` v1 usa apenas o **namespace padrão (vazio, `namespace_len = 0`)**. Na recuperação, um frame com namespace não vazio gera `WalCorrupted` em vez de ser ignorado em silêncio.

### OpCodes

| Código | Nome | Payload exigido (validado na recuperação) |
|---|---|---|
| `0x01` | **Put** | `key = bincode(K)`, `value = bincode(V)`. Insere ou substitui. |
| `0x02` | **Delete** | `value_len == 0`. Remove a chave. Só é gravado se a chave existir. |
| `0x03` | **ClearNamespace** | `key_len == 0`, `value_len == 0`. Remove todas as chaves. |
| `0x04` | **CheckpointMarker** | `key_len == 0`, `value_len == 8`: `checkpoint_id` (`u64` LE). Exposto em `RecoveryStats::last_checkpoint_id`. |

Payload incoerente com o opcode → `WalCorrupted`.

---

## 3. Políticas de Sincronização (`SyncPolicy`)

```rust
pub enum SyncPolicy {
    EveryWrite,                    // padrão
    EveryNRecords(NonZeroUsize),
    OnCheckpoint,
}
```

1. **`EveryWrite`** (padrão de `open`/`open_file_state_backend`): `sync_data` após cada mutação, antes de retornar `Ok`.
2. **`EveryNRecords(n)`**: `sync_data` a cada *n* mutações. Num crash do SO, as mutações do lote ainda não sincronizado podem se perder.
3. **`OnCheckpoint`**: sincroniza só em `checkpoint(id)`, `sync()`, `compact()` e (como melhor esforço) no `drop`.

`checkpoint(id)` sempre sincroniza, qualquer que seja a política. `StateBackend::flush` chama `sync()`.

**Falhas de escrita:** se `write_all` falhar, o arquivo é truncado de volta ao tamanho anterior e o LSN não avança. Um frame parcial nunca fica seguido de frames válidos. Se a truncagem ou um `fsync` falhar, a instância entra em estado *poisoned*: as escritas seguintes retornam erro até o estado ser reaberto. O mapa em memória só muda depois que o frame foi gravado.

---

## 4. Recuperação (`RecoveryPolicy`)

```rust
pub enum RecoveryPolicy {
    TruncateIncompleteTail, // padrão
    Strict,
}
```

O replay valida, nesta ordem, para cada frame:

1. Bytes restantes < 23 → **cauda incompleta**.
2. Comprimentos declarados acima dos limites → `WalCorrupted`. Um cabeçalho completo com comprimento impossível é corrupção, nunca cauda.
3. Frame declarado ultrapassa o fim do arquivo → **cauda incompleta**, a menos que exista, nos bytes restantes, um frame **posterior válido** (LSN = próximo + 1 e CRC correto). Nesse caso o comprimento foi corrompido no meio do arquivo e o resultado é `WalCorrupted`, sem truncar.
4. CRC divergente → `WalChecksumMismatch { seq: lsn, .. }`.
5. Opcode desconhecido → `InvalidWalOpCode`.
6. LSN fora de sequência → `WalCorrupted`.
7. Namespace/payload incoerente → `WalCorrupted`.

**Cauda incompleta:**

- `TruncateIncompleteTail`: o arquivo é truncado no início do frame incompleto (`set_len` + `sync_all`), com `torn_tail_truncated = true` e `torn_tail_bytes` = bytes descartados.
- `Strict`: `WalCorrupted`.

**Corrupção nunca é truncada nem resulta em estado vazio silencioso:** a abertura falha e o arquivo fica intacto para inspeção.

Um `<wal>.tmp` órfão (compactação interrompida antes do `rename`) é removido na abertura (`RecoveryStats::stale_temp_removed`). O WAL principal continua sendo a fonte de verdade.

---

## 5. Protocolo de Compactação Atômica (`compact`)

1. `sync()` das escritas pendentes.
2. `base_lsn' = next_lsn - 1`.
3. Grava `<wal>.tmp` (sufixo `.tmp` acrescentado ao nome completo, no mesmo diretório e volume) com o cabeçalho `base_lsn'`, um `Put` por chave viva com LSNs `base_lsn' + 1, + 2, ...` e, se houver, o último `CheckpointMarker`.
4. `flush` + `sync_all` do temporário.
5. Fecha o handle do WAL atual (exigência do Windows para o `rename`).
6. Rename no mesmo volume, substituindo de forma atômica (`MoveFileExW` com `WRITE_THROUGH` no Windows).
7. `fsync` do diretório pai (Unix; no Windows o NTFS registra o rename no journal de metadados).
8. Reabre o WAL vigente: o novo se o `rename` ocorreu, o original caso contrário. Se a reabertura falhar, a instância fica *poisoned* (nunca escreve num arquivo anônimo). Se a compactação falhar, o temporário é removido e o erro é retornado.
9. `next_lsn` passa a ser o maior LSN emitido + 1.

Um crash antes do passo 6 deixa o WAL original intacto. Depois dele, o arquivo novo está completo e sincronizado.

---

## 6. Criação Atômica

Se o arquivo não existe, `open` cria `<wal>.tmp` com o cabeçalho (`base_lsn = 0`), faz `sync_all`, rename durável e sincroniza o diretório pai em Unix.

---

## 7. Transparência Arquitetural

O WAL v1 foi projetado para confiabilidade determinística em **nó único** (single-node). Não há replicação distribuída (Raft/Paxos), particionamento remoto entre nós nem múltiplos namespaces por arquivo nesta implementação.
