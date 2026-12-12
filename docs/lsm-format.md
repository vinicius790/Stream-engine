# Formato em Disco do LSM-Tree (`DiskLsmStateBackend`)

Este documento especifica o layout durável em disco implementado por [`DiskLsmStateBackend`](../src/state/lsm_disk.rs).

## Estrutura de Diretório

| Arquivo | Papel | Atomicidade / Integridade |
|---|---|---|
| `lsm.lock` | Lock exclusivo do SO (`ExclusiveFileLock`) | Garante escritor único por diretório |
| `manifest.json` | Catálogo ativo de segmentos L0/L1, `next_segment_id` e contadores | Escrito via `manifest.json.tmp` + `sync_all` + `rename_durable` |
| `active.wal` (+ `active.wal.lock`) | WAL v1 (`SEWL`) protegendo mutações da MemTable ativa | Frame CRC-32 IEEE 802.3 + LSN sequencial (`docs/wal-format.md`) |
| `sst-<id:08>.sst` | Segmento imutável `SST1` (chaves ordenadas `bincode`, índice esparso, `[min_key, max_key]`) | Escrito via `.tmp` + `sync_all` + `rename_durable`, rodapé CRC-32 verificado na abertura e leitura |

## Protocolo de Flush, Compactação e Recuperação

1. **Escrita (`put` / `remove`):** grava no `active.wal`, atualiza a `memtable` (`BTreeMap`) e o cache LRU limitado (`LruValueCache`).
2. **Flush (`flush_memtable`):** serializa a `memtable` em um novo `sst-<id>.sst` atômico, registra-o em `manifest.json` (atômico) e **somente após o commit do manifesto** limpa e compacta o `active.wal`.
3. **Compactação (`compact_l0_to_l1`):** mescla L1 + L0 em ordem crescente de ID, purga `Tombstone`, grava o novo `.sst` de L1, comita o novo `manifest.json` atomicamente e só então remove os `.sst` obsoletos.
4. **Recuperação (`open`):** lê `manifest.json`, valida CRC-32 de cada `.sst` referenciado e aplica replay apenas do `active.wal` vigente. Um bit-flip em qualquer `.sst` falha explicitamente na abertura.
